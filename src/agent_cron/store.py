"""The store: SQLite in WAL mode, one file per user, shared by every agent-cron process.

Tables: groups, jobs (full prompt verbatim, schedule, revision, next due time), job_revisions (the version history:
one full snapshot of a job's editable fields per change, kept after the job is removed), runs (one row per scheduled
occurrence or manual run, with its delivery state and the session's report), instances and bindings (who is
running and which groups they serve), meta (schema versions).

Schema versions. Releases before version history (agent-cron 0.2.0, claude-cron 0.1.0) read meta "schema_version"
when they open the store and refuse anything above 1. A change those releases can live with (a table they never
read) leaves "schema_version" alone and moves "layout_version" instead, so a session still on an older release keeps
working beside newer ones. Its writes just leave gaps in the history, which the reader shows as such.

Run states:
    pending      claimed, nothing sent yet (safe to send)
    dispatching  about to write to the session; if the process dies here the run becomes "unknown"
    sent         written to the session (not the same as done: see the report fields)
    held         the session is holding it for its user's approval (never re-sent)
    refused      the session refused it
    unknown      the process failed while writing: it may or may not have arrived (never replayed on its own)
    skipped      a missed occurrence or an unsent run past its delivery deadline
    cancelled    dropped before sending (the job was edited, paused or removed)
    superseded   a newer occurrence of the same job replaced it before it could be sent
"""

from __future__ import annotations

import difflib
import json
import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

from . import paths
from .clock import MAX_AGE, Clock, SystemClock, iso, parse_iso
from .schedule import Schedule, ScheduleError, check_group, check_name, default_catchup, next_after

SCHEMA_VERSION = 2  # the layout this code writes (meta "layout_version"); status reports it as schema_version
COMPAT_VERSION = 1  # the highest meta "schema_version" this code can open
# The meta "schema_version" each layout needs from a reader. Version history (2) only adds a table, so it needs 1.
NEEDS = {1: 1, 2: 1}
MAX_PROMPT_BYTES = 256 * 1024
REPORT_STATUSES = ("ok", "failed", "skipped")
CATCHUP = ("once", "skip")
TERMINAL_STATES = ("sent", "held", "refused", "unknown", "skipped", "cancelled", "superseded")

MIGRATIONS: dict[int, str] = {
    1: """
CREATE TABLE groups (
  name TEXT PRIMARY KEY,
  private INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
CREATE TABLE jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  grp TEXT NOT NULL,
  name TEXT NOT NULL,
  prompt TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('cron', 'once')),
  cron TEXT,
  tz TEXT NOT NULL,
  at TEXT,
  enabled INTEGER NOT NULL DEFAULT 1,
  finished INTEGER NOT NULL DEFAULT 0,
  catchup TEXT NOT NULL CHECK (catchup IN ('once', 'skip')),
  revision INTEGER NOT NULL DEFAULT 1,
  next_due TEXT,
  last_scheduled TEXT,
  note TEXT,
  meta TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  UNIQUE (grp, name)
);
CREATE INDEX jobs_due ON jobs (grp, enabled, finished, next_due);
CREATE TABLE runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id INTEGER NOT NULL,
  grp TEXT NOT NULL,
  job_name TEXT NOT NULL,
  revision INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('scheduled', 'catchup', 'manual', 'skipped')),
  occurrence_key TEXT UNIQUE,
  scheduled_for TEXT,
  missed_from TEXT,
  missed_count INTEGER,
  missed_capped INTEGER NOT NULL DEFAULT 0,
  state TEXT NOT NULL,
  msg_id TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  delivery_status TEXT,
  delivery_reason TEXT,
  delivery_log TEXT,
  owner TEXT,
  retry_of INTEGER,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  dispatch_started_at TEXT,
  sent_at TEXT,
  report_status TEXT,
  report_result TEXT,
  reported_at TEXT
);
CREATE INDEX runs_job ON runs (job_id, id);
CREATE INDEX runs_state ON runs (grp, state);
CREATE INDEX runs_msg ON runs (msg_id);
CREATE TABLE instances (
  id TEXT PRIMARY KEY,
  pid INTEGER NOT NULL,
  session TEXT,
  private_group TEXT,
  transport TEXT,
  transport_ok INTEGER NOT NULL DEFAULT 0,
  version TEXT,
  bound TEXT,
  owner_of TEXT,
  started_at TEXT NOT NULL,
  heartbeat_at TEXT NOT NULL,
  ended_at TEXT
);
CREATE TABLE bindings (
  session TEXT NOT NULL,
  grp TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY (session, grp)
);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
""",
    # Version history. Safe to run again: every statement checks first. Jobs that exist when it runs get one
    # "baseline" row (the job as it is then), since nothing older was kept.
    2: """
CREATE TABLE IF NOT EXISTS job_revisions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id INTEGER NOT NULL,
  grp TEXT NOT NULL,
  name TEXT NOT NULL,
  revision INTEGER NOT NULL,
  action TEXT NOT NULL,
  prompt TEXT NOT NULL,
  kind TEXT NOT NULL,
  cron TEXT,
  tz TEXT NOT NULL,
  at TEXT,
  catchup TEXT NOT NULL,
  enabled INTEGER NOT NULL,
  note TEXT,
  meta TEXT,
  changed_at TEXT NOT NULL,
  via TEXT,
  by_instance TEXT,
  by_session TEXT,
  by_transport TEXT
);
CREATE INDEX IF NOT EXISTS job_revisions_job ON job_revisions (job_id, id);
CREATE INDEX IF NOT EXISTS job_revisions_ref ON job_revisions (grp, name);
INSERT INTO job_revisions (job_id, grp, name, revision, action, prompt, kind, cron, tz, at, catchup, enabled, note,
                           meta, changed_at)
  SELECT id, grp, name, revision, 'baseline', prompt, kind, cron, tz, at, catchup, enabled, note, meta, updated_at
  FROM jobs WHERE NOT EXISTS (SELECT 1 FROM job_revisions r WHERE r.job_id = jobs.id);
""",
}

ACTIONS = ("baseline", "created", "updated", "renamed", "paused", "resumed", "removed")
OLDER = "changed by an older agent-cron; text not recorded"
# The fields compared between revisions: (name in the output, column)
COMPARED = (("name", "name"), ("prompt", "prompt"), ("cron", "cron"), ("at", "at"), ("timezone", "tz"),
            ("catchup", "catchup"), ("enabled", "enabled"), ("note", "note"), ("meta", "meta"))


class StoreError(Exception):
    """A request the store refuses; the message says why in plain words."""


class NotFound(StoreError):
    pass


class Conflict(StoreError):
    """The job changed since the caller read it (its revision moved on)."""


def _json(value) -> str | None:
    return None if value is None else json.dumps(value, ensure_ascii=False, sort_keys=True)


def _unjson(text: str | None):
    if text is None:
        return None
    try:
        return json.loads(text)
    except ValueError:
        return text


def schedule_of(row) -> Schedule:
    return Schedule(kind=row["kind"], tz=row["tz"], cron=row["cron"], at=parse_iso(row["at"]))


def job_dict(row, *, include_prompt: bool = False) -> dict:
    sched = schedule_of(row)
    next_due = parse_iso(row["next_due"])
    out = {
        "id": row["id"],
        "group": row["grp"],
        "name": row["name"],
        "ref": f"{row['grp']}/{row['name']}",
        "kind": row["kind"],
        "cron": row["cron"],
        "at": row["at"],
        "timezone": row["tz"],
        "schedule": sched.describe(),
        "enabled": bool(row["enabled"]),
        "finished": bool(row["finished"]),
        "catchup": row["catchup"],
        "revision": row["revision"],
        "next_due": row["next_due"],
        "next_due_local": next_due.astimezone(sched.zone).isoformat(timespec="seconds") if next_due else None,
        "last_scheduled": row["last_scheduled"],
        "note": row["note"],
        "meta": _unjson(row["meta"]),
        "prompt_chars": len(row["prompt"]),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }
    if include_prompt:
        out["prompt"] = row["prompt"]
    return out


def run_dict(row) -> dict:
    report = None
    if row["report_status"]:
        report = {"status": row["report_status"], "result": row["report_result"], "at": row["reported_at"]}
    missed = None
    if row["missed_from"]:
        missed = {"from": row["missed_from"], "count": row["missed_count"], "capped": bool(row["missed_capped"])}
    delivery = None
    if row["delivery_status"]:
        delivery = {"status": row["delivery_status"], "reason": row["delivery_reason"]}
    return {
        "id": row["id"],
        "job_id": row["job_id"],
        "group": row["grp"],
        "job": row["job_name"],
        "kind": row["kind"],
        "revision": row["revision"],
        "scheduled_for": row["scheduled_for"],
        "missed": missed,
        "state": row["state"],
        "msg_id": row["msg_id"],
        "attempts": row["attempts"],
        "error": row["last_error"],
        "delivery": delivery,
        "retry_of": row["retry_of"],
        "created_at": row["created_at"],
        "sent_at": row["sent_at"],
        "report": report,
        # What a dashboard should show: the session's own report when there is one, else the delivery state.
        # "sent" only ever means delivered, never done.
        "outcome": row["report_status"] or row["state"],
    }


def _state(row) -> dict:
    """A job's editable fields from a jobs or job_revisions row (both use the same column names)."""
    return {
        "group": row["grp"],
        "name": row["name"],
        "ref": f"{row['grp']}/{row['name']}",
        "kind": row["kind"],
        "cron": row["cron"],
        "at": row["at"],
        "timezone": row["tz"],
        "schedule": schedule_of(row).describe(),
        "catchup": row["catchup"],
        "enabled": bool(row["enabled"]),
        "note": row["note"],
        "meta": _unjson(row["meta"]),
        "prompt_chars": len(row["prompt"]),
    }


def _changed(row, prev) -> list[str]:
    out = []
    for label, col in COMPARED:
        a, b = prev[col], row[col]
        if col == "enabled":
            a, b = bool(a), bool(b)
        if a != b:
            out.append(label)
    return out


def _by(row) -> dict | None:
    if not any(row[k] for k in ("via", "by_instance", "by_session", "by_transport")):
        return None
    return {"via": row["via"], "instance": row["by_instance"], "session": row["by_session"],
            "transport": row["by_transport"]}


def _gap(first: int, last: int) -> dict:
    return {"revision": last, "revisions": [first, last], "action": "unrecorded", "recorded": False,
            "changed_at": None, "changed_by": None, "history_note": OLDER}


def prompt_diff(old: str, new: str, old_rev: int, new_rev: int) -> str | None:
    """A unified diff of two prompts, or None when they're the same."""
    if old == new:
        return None
    lines = difflib.unified_diff(old.splitlines(), new.splitlines(), f"revision {old_rev}", f"revision {new_rev}",
                                 lineterm="")
    return "\n".join(lines)


class Store:
    def __init__(self, base: Path | str | None = None, clock: Clock | None = None, *, readonly: bool = False):
        self.base = Path(base) if base is not None else paths.home()
        self.clock = clock or SystemClock()
        self.readonly = readonly
        self.path = paths.db_path(self.base)
        if not readonly:
            paths.ensure_home(self.base)
            self.migrate()

    # -- connections ---------------------------------------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        if self.readonly:
            if not self.path.exists():
                raise NotFound(f"no agent-cron store at {self.path}")
            conn = sqlite3.connect(f"{self.path.resolve().as_uri()}?mode=ro", uri=True, timeout=10,
                                   isolation_level=None, check_same_thread=False)
        else:
            conn = sqlite3.connect(self.path, timeout=10, isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 10000")
        return conn

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """One write transaction (BEGIN IMMEDIATE: writers queue up instead of failing halfway)."""
        if self.readonly:
            raise StoreError("the store is open read-only")
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        finally:
            conn.close()

    @staticmethod
    def _versions(conn: sqlite3.Connection) -> tuple[int, int]:
        """(meta schema_version, layout version). A store written only by older releases has no layout_version:
        its layout is its schema_version."""
        if not conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='meta'").fetchone():
            return 0, 0
        vals = dict(conn.execute("SELECT key, value FROM meta WHERE key IN ('schema_version', 'layout_version')")
                    .fetchall())
        compat = int(vals.get("schema_version") or 0)
        return compat, int(vals.get("layout_version") or compat)

    def migrate(self) -> None:
        """Bring the store's layout up to SCHEMA_VERSION in one transaction (writers queue behind it, and the
        next process to get there finds nothing left to do)."""
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("BEGIN IMMEDIATE")
            try:
                compat, layout = self._versions(conn)
                if compat > COMPAT_VERSION:
                    raise StoreError(f"the store at {self.path} is schema {compat}, newer than this agent-cron "
                                     f"knows ({COMPAT_VERSION}): upgrade agent-cron")
                for v in range(layout + 1, SCHEMA_VERSION + 1):
                    for stmt in MIGRATIONS[v].split(";"):
                        if stmt.strip():
                            conn.execute(stmt)
                    compat = max(compat, NEEDS[v])
                    conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_version', ?)",
                                 (str(compat),))
                    conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('layout_version', ?)", (str(v),))
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        finally:
            conn.close()

    def schema_version(self) -> int:
        """The store's layout version (what status reports)."""
        with self.read() as conn:
            return self._versions(conn)[1]

    @staticmethod
    def _has_history(conn: sqlite3.Connection) -> bool:
        """Whether the store has the version history table (a store no newer release has opened yet doesn't;
        read-only opens never migrate)."""
        return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='job_revisions'").fetchone() \
            is not None

    def now(self) -> datetime:
        return self.clock.now()

    # -- groups --------------------------------------------------------------------------------------------------

    def ensure_group(self, name: str, private: bool = False, conn: sqlite3.Connection | None = None) -> None:
        sql = "INSERT OR IGNORE INTO groups (name, private, created_at) VALUES (?, ?, ?)"
        args = (name, 1 if private else 0, iso(self.now()))
        if conn is not None:
            conn.execute(sql, args)
            return
        with self.tx() as c:
            c.execute(sql, args)

    def groups(self) -> list[dict]:
        with self.read() as conn:
            rows = conn.execute("SELECT name, private, created_at FROM groups ORDER BY name").fetchall()
        return [{"name": r["name"], "private": bool(r["private"]), "created_at": r["created_at"]} for r in rows]

    # -- jobs ----------------------------------------------------------------------------------------------------

    @staticmethod
    def _check_prompt(prompt: str) -> str:
        if not isinstance(prompt, str) or not prompt.strip():
            raise StoreError("the prompt is empty")
        size = len(prompt.encode("utf-8", errors="surrogatepass"))
        if size > MAX_PROMPT_BYTES:
            raise StoreError(f"the prompt is {size} bytes; the limit is {MAX_PROMPT_BYTES}")
        return prompt

    def _first_due(self, sched: Schedule, after: datetime) -> datetime | None:
        if sched.kind == "once":
            return sched.at
        return next_after(sched, after)

    def _record(self, conn: sqlite3.Connection, row, action: str, by: dict | None, when: datetime) -> None:
        """One version history row: `row` is the job after the change (before it, for a removal). `by` says who
        made the change: {"via": "mcp" | "cli", "instance", "session", "transport"}."""
        by = by or {}
        conn.execute(
            "INSERT INTO job_revisions (job_id, grp, name, revision, action, prompt, kind, cron, tz, at, catchup,"
            " enabled, note, meta, changed_at, via, by_instance, by_session, by_transport)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (row["id"], row["grp"], row["name"], row["revision"], action, row["prompt"], row["kind"], row["cron"],
             row["tz"], row["at"], row["catchup"], row["enabled"], row["note"], row["meta"], iso(when),
             by.get("via"), by.get("instance"), by.get("session"), by.get("transport")))

    def add_job(self, group: str, name: str, prompt: str, sched: Schedule, *, catchup: str | None = None,
                enabled: bool = True, note: str | None = None, meta: dict | None = None,
                by: dict | None = None) -> dict:
        group, name = check_group(group), check_name(name)
        prompt = self._check_prompt(prompt)
        now = self.now()
        if sched.kind == "once" and sched.at < now - timedelta(minutes=1):
            raise StoreError(f"that time has passed ({iso(sched.at)})")
        catchup = catchup or default_catchup(sched, now)
        if catchup not in CATCHUP:
            raise StoreError(f"catchup must be one of {CATCHUP}")
        with self.tx() as conn:
            self.ensure_group(group, group.startswith("session-"), conn)
            try:
                cur = conn.execute(
                    "INSERT INTO jobs (grp, name, prompt, kind, cron, tz, at, enabled, catchup, next_due, note, meta,"
                    " created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (group, name, prompt, sched.kind, sched.cron, sched.tz, iso(sched.at), 1 if enabled else 0,
                     catchup, iso(self._first_due(sched, now)), note, _json(meta), iso(now), iso(now)))
            except sqlite3.IntegrityError:
                raise StoreError(f'a job named "{name}" already exists in group "{group}" (update it instead)')
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (cur.lastrowid,)).fetchone()
            self._record(conn, row, "created", by, now)
        return job_dict(row)

    def upsert_job(self, group: str, name: str, prompt: str, sched: Schedule, *, catchup: str | None = None,
                   enabled: bool | None = None, note: str | None = None, meta: dict | None = None,
                   by: dict | None = None) -> tuple[dict, str]:
        """Add the job, or bring the job with this group and name up to date. Returns (job, "created" |
        "updated" | "unchanged"); re-running with the same values changes nothing."""
        group, name = check_group(group), check_name(name)
        existing = self.find_job_row(group, name)
        if existing is None:
            return self.add_job(group, name, prompt, sched, catchup=catchup,
                                enabled=True if enabled is None else enabled, note=note, meta=meta,
                                by=by), "created"
        changes: dict = {"prompt": prompt, "schedule": sched, "note": note, "meta": meta}
        if catchup is not None:
            changes["catchup"] = catchup
        if enabled is not None:
            changes["enabled"] = enabled
        before = existing["revision"], bool(existing["enabled"])
        job = self.update_job(existing["id"], changes, by=by)
        changed = (job["revision"], job["enabled"]) != before
        return job, ("updated" if changed else "unchanged")

    def find_job_row(self, group: str, name: str):
        with self.read() as conn:
            return conn.execute("SELECT * FROM jobs WHERE grp = ? AND name = ?", (group, name)).fetchone()

    def job_row(self, job_id: int, conn: sqlite3.Connection | None = None):
        if conn is not None:
            return conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        with self.read() as c:
            return c.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()

    def get_job(self, job_id: int, *, include_prompt: bool = False) -> dict:
        row = self.job_row(job_id)
        if row is None:
            raise NotFound(f"no job with id {job_id}")
        return job_dict(row, include_prompt=include_prompt)

    def resolve(self, ref: str | int, groups: Iterable[str] | None = None, default_group: str | None = None) -> dict:
        """A job by id ("12"), "group/name", or bare name (the default group first, then any of `groups`)."""
        text = str(ref).strip()
        with self.read() as conn:
            if text.isdigit():
                row = conn.execute("SELECT * FROM jobs WHERE id = ?", (int(text),)).fetchone()
            elif "/" in text:
                g, n = text.split("/", 1)
                row = conn.execute("SELECT * FROM jobs WHERE grp = ? AND name = ?", (g.lower(), n)).fetchone()
            else:
                row = None
                if default_group:
                    row = conn.execute("SELECT * FROM jobs WHERE grp = ? AND name = ?",
                                       (default_group, text)).fetchone()
                if row is None and groups:
                    gl = list(groups)
                    rows = conn.execute(f"SELECT * FROM jobs WHERE name = ? AND grp IN ({','.join('?' * len(gl))})",
                                        (text, *gl)).fetchall()
                    if len(rows) > 1:
                        raise StoreError(f'"{text}" names jobs in several groups: use group/name or the id')
                    row = rows[0] if rows else None
        if row is None:
            raise NotFound(f"no job {text!r}")
        return job_dict(row)

    def list_jobs(self, groups: Iterable[str] | None = None, *, include_prompt: bool = False) -> list[dict]:
        with self.read() as conn:
            if groups is None:
                rows = conn.execute("SELECT * FROM jobs ORDER BY grp, name").fetchall()
            else:
                gl = list(groups)
                if not gl:
                    return []
                rows = conn.execute(f"SELECT * FROM jobs WHERE grp IN ({','.join('?' * len(gl))}) ORDER BY grp, name",
                                    gl).fetchall()
        return [job_dict(r, include_prompt=include_prompt) for r in rows]

    def update_job(self, job_id: int, changes: dict, expected_revision: int | None = None,
                   by: dict | None = None) -> dict:
        """Apply `changes` (prompt, schedule, catchup, enabled, note, meta, name). Any real change bumps the
        revision and cancels the job's runs that haven't been sent; a run already sent keeps its revision.
        Pausing or resuming alone keeps the revision. Every real change adds a version history row."""
        now = self.now()
        with self.tx() as conn:
            row = self.job_row(job_id, conn)
            if row is None:
                raise NotFound(f"no job with id {job_id}")
            if expected_revision is not None and row["revision"] != expected_revision:
                raise Conflict(f'job {row["grp"]}/{row["name"]} is at revision {row["revision"]}, not '
                               f"{expected_revision}: read it again before changing it")
            sets: dict = {}
            sched_changed = False
            if changes.get("prompt") is not None and changes["prompt"] != row["prompt"]:
                sets["prompt"] = self._check_prompt(changes["prompt"])
            if changes.get("name") is not None:
                new = check_name(changes["name"])
                if new != row["name"]:
                    sets["name"] = new
            sched: Schedule | None = changes.get("schedule")
            if sched is not None:
                old = schedule_of(row)
                if (sched.kind, sched.cron, sched.tz, sched.at) != (old.kind, old.cron, old.tz, old.at):
                    sets.update(kind=sched.kind, cron=sched.cron, tz=sched.tz, at=iso(sched.at))
                    sched_changed = True
            if changes.get("catchup") is not None and changes["catchup"] != row["catchup"]:
                if changes["catchup"] not in CATCHUP:
                    raise StoreError(f"catchup must be one of {CATCHUP}")
                sets["catchup"] = changes["catchup"]
            if "note" in changes and changes["note"] != row["note"]:
                sets["note"] = changes["note"]
            if "meta" in changes and _json(changes["meta"]) != row["meta"]:
                sets["meta"] = _json(changes["meta"])
            enable = changes.get("enabled")
            if not sets and (enable is None or bool(enable) == bool(row["enabled"])):
                return job_dict(row)
            if sets:
                sets["revision"] = row["revision"] + 1
            if enable is not None and bool(enable) != bool(row["enabled"]):
                sets["enabled"] = 1 if enable else 0
            if sched_changed or sets.get("enabled") == 1:
                new_sched = sched if sched_changed else schedule_of(row)
                last = parse_iso(row["last_scheduled"])
                base = max(now, last) if last else now
                if new_sched.kind == "once":
                    sets["next_due"] = iso(new_sched.at)
                    sets["finished"] = 0 if (last is None or new_sched.at > last) else 1
                else:
                    sets["next_due"] = iso(next_after(new_sched, base))
                    sets["finished"] = 0
            sets["updated_at"] = iso(now)
            try:
                conn.execute(f"UPDATE jobs SET {', '.join(f'{k} = ?' for k in sets)} WHERE id = ?",
                             (*sets.values(), job_id))
            except sqlite3.IntegrityError:
                raise StoreError(f'a job named "{sets.get("name")}" already exists in group "{row["grp"]}"')
            if "revision" in sets or sets.get("enabled") == 0:
                why = f"job changed (now revision {sets['revision']})" if "revision" in sets else "job paused"
                conn.execute("UPDATE runs SET state = 'cancelled', last_error = ?, updated_at = ? "
                             "WHERE job_id = ? AND state = 'pending' AND (? OR kind != 'manual')",
                             (why, iso(now), job_id, 1 if "revision" in sets else 0))
                if "name" in sets:
                    conn.execute("UPDATE runs SET job_name = ? WHERE job_id = ? AND state = 'pending'",
                                 (sets["name"], job_id))
            if "revision" in sets:
                edited = set(sets) - {"revision", "enabled", "next_due", "finished", "updated_at"}
                action = "renamed" if edited == {"name"} and "enabled" not in sets else "updated"
            else:
                action = "resumed" if sets.get("enabled") == 1 else "paused"
            row = self.job_row(job_id, conn)
            self._record(conn, row, action, by, now)
        return job_dict(row)

    def remove_job(self, job_id: int, expected_revision: int | None = None, by: dict | None = None) -> dict:
        now = self.now()
        with self.tx() as conn:
            row = self.job_row(job_id, conn)
            if row is None:
                raise NotFound(f"no job with id {job_id}")
            if expected_revision is not None and row["revision"] != expected_revision:
                raise Conflict(f'job {row["grp"]}/{row["name"]} is at revision {row["revision"]}, not '
                               f"{expected_revision}")
            self._record(conn, row, "removed", by, now)
            conn.execute("DELETE FROM jobs WHERE id = ?", (job_id,))
            conn.execute("UPDATE runs SET state = 'cancelled', last_error = 'job removed', updated_at = ? "
                         "WHERE job_id = ? AND state = 'pending'", (iso(now), job_id))
        return job_dict(row)

    # -- version history ------------------------------------------------------------------------------------------

    def find_history(self, ref: str | int, groups: Iterable[str] | None = None,
                     default_group: str | None = None) -> dict:
        """The job whose history `ref` names: a live job (by id, "group/name" or bare name, as resolve), else a
        removed one by its id or its group/name, or a live one by a name it had before a rename. Returns
        {"id", "group", "name", "ref", "exists"}."""
        try:
            job = self.resolve(ref, groups=groups, default_group=default_group)
            return {"id": job["id"], "group": job["group"], "name": job["name"], "ref": job["ref"], "exists": True}
        except NotFound:
            pass
        text = str(ref).strip()
        with self.read() as conn:
            row = None
            if self._has_history(conn):
                newest = "SELECT * FROM job_revisions WHERE {} ORDER BY id DESC LIMIT 1"
                if text.isdigit():
                    row = conn.execute(newest.format("job_id = ?"), (int(text),)).fetchone()
                elif "/" in text:
                    g, n = text.split("/", 1)
                    row = conn.execute(newest.format("grp = ? AND name = ?"), (g.lower(), n)).fetchone()
                else:
                    if default_group:
                        row = conn.execute(newest.format("grp = ? AND name = ?"), (default_group, text)).fetchone()
                    if row is None and groups:
                        gl = list(groups)
                        ids = conn.execute(f"SELECT DISTINCT job_id FROM job_revisions WHERE name = ? AND grp IN "
                                           f"({','.join('?' * len(gl))})", (text, *gl)).fetchall()
                        if len(ids) > 1:
                            raise StoreError(f'"{text}" names jobs in several groups: use group/name or the id')
                        if ids:
                            row = conn.execute(newest.format("job_id = ?"), (ids[0]["job_id"],)).fetchone()
            if row is None:
                raise NotFound(f"no job {text!r}, and no history of one")
            live = self.job_row(row["job_id"], conn)
            last = live if live is not None else conn.execute(newest.format("job_id = ?"),
                                                              (row["job_id"],)).fetchone()
        return {"id": row["job_id"], "group": last["grp"], "name": last["name"],
                "ref": f"{last['grp']}/{last['name']}", "exists": live is not None}

    def job_revisions(self, job_id: int, *, limit: int = 20, include_prompts: bool = False) -> dict:
        """A job's version history, newest first: {"job", "revisions", "total"}. Each entry has the revision, the
        action, when, who changed it, the job's fields after the change and which of them changed since the entry
        before. Changes an older agent-cron made (it keeps no history) show as entries with "recorded": false.
        With include_prompts, each entry also has the full prompt and a unified diff against the one before."""
        limit = max(1, min(int(limit), 500))
        with self.read() as conn:
            rows = (conn.execute("SELECT * FROM job_revisions WHERE job_id = ? ORDER BY id", (job_id,)).fetchall()
                    if self._has_history(conn) else [])
            live = self.job_row(job_id, conn)
        if live is None and not rows:
            raise NotFound(f"no job with id {job_id}, and no history of one")

        entries: list[dict] = []
        prev = None  # the last row with the job's fields: a history row, or the live job

        def add_state(row, base: dict) -> None:
            nonlocal prev
            first = (prev["revision"] if prev is not None else 0) + 1
            if row["revision"] > first:
                entries.append(_gap(first, row["revision"] - 1))
            base.update(_state(row))
            base["changed"] = _changed(row, prev) if prev is not None else []
            base["compared_with"] = prev["revision"] if prev is not None else None
            base["_row"], base["_prev"] = row, prev
            entries.append(base)
            prev = row

        for r in rows:
            entry = {"revision": r["revision"], "action": r["action"], "recorded": True,
                     "changed_at": r["changed_at"], "changed_by": _by(r)}
            if r["action"] == "baseline":
                entry["history_note"] = "baseline: the job as it was when version history began"
            add_state(r, entry)

        # What an older agent-cron did after the last row: the job as it is now stands for its latest change
        older = {"recorded": False, "changed_by": None}
        as_now = "by an older agent-cron; recorded from the job as it is now"
        if live is not None:
            if prev is None or live["revision"] > prev["revision"]:
                created = prev is None and live["revision"] == 1
                add_state(live, {"revision": live["revision"], "action": "created" if created else "updated",
                                 **older, "changed_at": live["created_at"] if created else live["updated_at"],
                                 "history_note": f"{'added' if created else 'changed'} {as_now}"})
            elif bool(live["enabled"]) != bool(prev["enabled"]):
                add_state(live, {"revision": live["revision"], "action": "resumed" if live["enabled"] else "paused",
                                 **older, "changed_at": live["updated_at"],
                                 "history_note": f"paused or resumed {as_now}"})
        elif prev is not None and rows[-1]["action"] != "removed":
            entries.append({"revision": prev["revision"], "action": "removed", **older, "changed_at": None,
                            "history_note": "removed by an older agent-cron; not recorded"})

        total = len(entries)
        shown = entries[::-1][:limit]
        for e in shown:
            row, before = e.pop("_row", None), e.pop("_prev", None)
            if include_prompts and row is not None:
                e["prompt"] = row["prompt"]
                e["prompt_diff"] = (prompt_diff(before["prompt"], row["prompt"], before["revision"], row["revision"])
                                    if before is not None else None)
        last = live if live is not None else rows[-1]
        job = {"id": job_id, "group": last["grp"], "name": last["name"], "ref": f"{last['grp']}/{last['name']}",
               "exists": live is not None, "revision": live["revision"] if live is not None else None}
        return {"job": job, "revisions": shown, "total": total}

    def revision_counts(self) -> dict[int, int]:
        """How many version history rows each job has, by job id (empty before the store has the table)."""
        with self.read() as conn:
            if not self._has_history(conn):
                return {}
            rows = conn.execute("SELECT job_id, COUNT(*) AS n FROM job_revisions GROUP BY job_id").fetchall()
        return {r["job_id"]: r["n"] for r in rows}

    def due_jobs(self, group: str, now: datetime) -> list:
        with self.read() as conn:
            return conn.execute(
                "SELECT * FROM jobs WHERE grp = ? AND enabled = 1 AND finished = 0 AND next_due IS NOT NULL "
                "AND next_due <= ? ORDER BY next_due, id", (group, iso(now))).fetchall()

    def set_next_due(self, job_id: int, revision: int, expected_next_due: str | None, next_due: datetime | None,
                     finished: bool = False) -> bool:
        with self.tx() as conn:
            cur = conn.execute("UPDATE jobs SET next_due = ?, finished = ? WHERE id = ? AND revision = ? AND "
                               "next_due IS ?", (iso(next_due), 1 if finished else 0, job_id, revision,
                                                 expected_next_due))
            return cur.rowcount == 1

    # -- runs ----------------------------------------------------------------------------------------------------

    def claim(self, job_row, *, scheduled_for: datetime, kind: str, next_due: datetime | None, finished: bool,
              missed_from: datetime | None = None, missed_count: int | None = None,
              missed_capped: bool = False) -> int | None:
        """Claim one occurrence and move the job on, in one transaction. Returns the new run's id (state
        "pending", or "skipped" for kind "skipped"); None when the occurrence was already recorded or the job
        changed since `job_row` was read (nothing is claimed then, and a changed job is left alone)."""
        with self.tx() as conn:
            now = self.now()
            if now > scheduled_for + MAX_AGE:
                kind = "skipped"
            cur_row = self.job_row(job_row["id"], conn)
            if cur_row is None or cur_row["revision"] != job_row["revision"] or not cur_row["enabled"] \
                    or cur_row["next_due"] != job_row["next_due"] or cur_row["finished"]:
                return None
            last = parse_iso(cur_row["last_scheduled"])
            new_last = max(last, scheduled_for) if last else scheduled_for
            conn.execute("UPDATE jobs SET next_due = ?, finished = ?, last_scheduled = ? WHERE id = ?",
                         (iso(next_due), 1 if finished else 0, iso(new_last), cur_row["id"]))
            if kind != "skipped":
                conn.execute("UPDATE runs SET state = 'superseded', last_error = 'a newer occurrence replaced it', "
                             "updated_at = ? WHERE job_id = ? AND state = 'pending' AND kind IN "
                             "('scheduled', 'catchup')", (iso(now), cur_row["id"]))
            try:
                cur = conn.execute(
                    "INSERT INTO runs (job_id, grp, job_name, revision, kind, occurrence_key, scheduled_for,"
                    " missed_from, missed_count, missed_capped, state, created_at, updated_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (cur_row["id"], cur_row["grp"], cur_row["name"], cur_row["revision"], kind,
                     f"job:{cur_row['id']}@{iso(scheduled_for)}", iso(scheduled_for), iso(missed_from),
                     missed_count, 1 if missed_capped else 0, "skipped" if kind == "skipped" else "pending",
                     iso(now), iso(now)))
            except sqlite3.IntegrityError:
                return None  # this occurrence was recorded before (e.g. the clock stepped back): never again
            return cur.lastrowid

    def add_manual_run(self, job_id: int, *, idempotency_key: str | None = None, retry_of: int | None = None) -> dict:
        now = self.now()
        with self.tx() as conn:
            row = self.job_row(job_id, conn)
            if row is None:
                raise NotFound(f"no job with id {job_id}")
            key = f"job:{job_id}/manual:{idempotency_key}" if idempotency_key else None
            if key:
                existing = conn.execute("SELECT * FROM runs WHERE occurrence_key = ?", (key,)).fetchone()
                if existing is not None:
                    return run_dict(existing)
            if retry_of is not None:
                prev = conn.execute("SELECT * FROM runs WHERE id = ?", (retry_of,)).fetchone()
                if prev is None or prev["job_id"] != job_id:
                    raise NotFound(f"no run {retry_of} of this job")
            cur = conn.execute(
                "INSERT INTO runs (job_id, grp, job_name, revision, kind, occurrence_key, scheduled_for, state,"
                " retry_of, created_at, updated_at) VALUES (?, ?, ?, ?, 'manual', ?, ?, 'pending', ?, ?, ?)",
                (job_id, row["grp"], row["name"], row["revision"], key, iso(now), retry_of, iso(now), iso(now)))
            return run_dict(conn.execute("SELECT * FROM runs WHERE id = ?", (cur.lastrowid,)).fetchone())

    def run_row(self, run_id: int, conn: sqlite3.Connection | None = None):
        if conn is not None:
            return conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        with self.read() as c:
            return c.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()

    def get_run(self, run_id: int) -> dict:
        row = self.run_row(run_id)
        if row is None:
            raise NotFound(f"no run {run_id}")
        return run_dict(row)

    def expire_pending(self, run_id: int) -> None:
        with self.tx() as conn:
            now = self.now()
            conn.execute("UPDATE runs SET state = 'skipped', last_error = 'delivery window exceeded five minutes', "
                         "updated_at = ? WHERE id = ? AND state = 'pending' AND scheduled_for < ?",
                         (iso(now), run_id, iso(now - MAX_AGE)))

    def pending_runs(self, group: str) -> list:
        with self.read() as conn:
            return conn.execute("SELECT * FROM runs WHERE grp = ? AND state = 'pending' ORDER BY id",
                                (group,)).fetchall()

    def begin_dispatch(self, run_id: int, msg_id: str, owner: str) -> tuple[object, object] | None:
        """Re-check the run and its job, then persist "dispatching" with the message id. Returns (run, job) rows,
        or None when the run must not be sent (it is cancelled then, unless it was no longer pending)."""
        now = self.now()
        with self.tx() as conn:
            run = self.run_row(run_id, conn)
            if run is None or run["state"] != "pending":
                return None
            job = self.job_row(run["job_id"], conn)
            why = None
            if job is None:
                why = "job removed"
            elif job["revision"] != run["revision"]:
                why = f"job changed (now revision {job['revision']})"
            elif not job["enabled"] and run["kind"] != "manual":
                why = "job paused"
            elif job["grp"] != run["grp"]:
                why = "job moved to another group"
            if why:
                conn.execute("UPDATE runs SET state = 'cancelled', last_error = ?, updated_at = ? WHERE id = ?",
                             (why, iso(now), run_id))
                return None
            conn.execute("UPDATE runs SET state = 'dispatching', msg_id = ?, owner = ?, attempts = attempts + 1, "
                         "dispatch_started_at = ?, updated_at = ? WHERE id = ?",
                         (msg_id, owner, iso(now), iso(now), run_id))
            return self.run_row(run_id, conn), job

    def finish_dispatch(self, run_id: int, state: str, error: str | None = None) -> None:
        now = self.now()
        with self.tx() as conn:
            if state == "sent":
                conn.execute("UPDATE runs SET state = CASE WHEN state = 'dispatching' THEN 'sent' ELSE state END, "
                             "sent_at = ?, updated_at = ? WHERE id = ?", (iso(now), iso(now), run_id))
            elif state == "pending":  # nothing left the process: try again later
                conn.execute("UPDATE runs SET state = 'pending', msg_id = NULL, last_error = ?, updated_at = ? "
                             "WHERE id = ? AND state = 'dispatching'", (error, iso(now), run_id))
            else:
                conn.execute("UPDATE runs SET state = ?, last_error = ?, updated_at = ? WHERE id = ?",
                             (state, error, iso(now), run_id))

    def apply_status(self, msg_id: str, status: str, reason: str | None) -> dict | None:
        """A status frame from the session about one of our messages. "held" and "refused" (and "dropped" or
        "expired") replace the run's state; anything else is recorded beside it."""
        now = self.now()
        with self.tx() as conn:
            run = conn.execute("SELECT * FROM runs WHERE msg_id = ?", (msg_id,)).fetchone()
            if run is None:
                return None
            log = _unjson(run["delivery_log"]) or []
            log.append({"status": status, "reason": reason, "at": iso(now)})
            state = run["state"]
            if status in ("held", "refused", "dropped", "expired"):
                state = status
            elif status in ("delivered", "released", "approved", "accepted") and state == "held":
                state = "sent"
            conn.execute("UPDATE runs SET state = ?, delivery_status = ?, delivery_reason = ?, delivery_log = ?, "
                         "updated_at = ? WHERE id = ?",
                         (state, status, reason, _json(log), iso(now), run["id"]))
            return run_dict(conn.execute("SELECT * FROM runs WHERE id = ?", (run["id"],)).fetchone())

    def sweep_orphans(self, group: str) -> int:
        """Runs left "dispatching" by a process that died (its group lock was free to take): they may or may
        not have arrived, so they become "unknown" and are never replayed on their own."""
        now = self.now()
        with self.tx() as conn:
            cur = conn.execute("UPDATE runs SET state = 'unknown', last_error = ?, updated_at = ? "
                               "WHERE grp = ? AND state = 'dispatching'",
                               ("agent-cron stopped while delivering it; it may or may not have arrived "
                                "(run_now with retry_of to send it again)", iso(now), group))
            return cur.rowcount

    def report(self, run_id: int, status: str, result: str | None, groups: Iterable[str] | None = None) -> dict:
        if status not in REPORT_STATUSES:
            raise StoreError(f"status must be one of {REPORT_STATUSES}")
        now = self.now()
        with self.tx() as conn:
            run = self.run_row(run_id, conn)
            if run is None:
                raise NotFound(f"no run {run_id}")
            if groups is not None and run["grp"] not in set(groups):
                raise StoreError(f'run {run_id} belongs to group "{run["grp"]}", which this session hasn\'t bound')
            conn.execute("UPDATE runs SET report_status = ?, report_result = ?, reported_at = ?, updated_at = ? "
                         "WHERE id = ?", (status, (result or "")[:4000], iso(now), iso(now), run_id))
            return run_dict(self.run_row(run_id, conn))

    def history(self, *, job_id: int | None = None, groups: Iterable[str] | None = None,
                limit: int = 20) -> list[dict]:
        limit = max(1, min(int(limit), 500))
        where, args = [], []
        if job_id is not None:
            where.append("job_id = ?")
            args.append(job_id)
        if groups is not None:
            gl = list(groups)
            if not gl:
                return []
            where.append(f"grp IN ({','.join('?' * len(gl))})")
            args.extend(gl)
        sql = "SELECT * FROM runs" + (f" WHERE {' AND '.join(where)}" if where else "") + " ORDER BY id DESC LIMIT ?"
        with self.read() as conn:
            return [run_dict(r) for r in conn.execute(sql, (*args, limit)).fetchall()]

    def last_runs(self) -> dict[int, dict]:
        """The newest run of every job, by job id."""
        with self.read() as conn:
            rows = conn.execute("SELECT r.* FROM runs r JOIN (SELECT job_id, MAX(id) AS id FROM runs GROUP BY job_id)"
                                " m ON r.id = m.id").fetchall()
        return {r["job_id"]: run_dict(r) for r in rows}

    # -- instances and bindings ----------------------------------------------------------------------------------

    def register_instance(self, inst: dict) -> None:
        now = iso(self.now())
        with self.tx() as conn:
            conn.execute("INSERT OR REPLACE INTO instances (id, pid, session, private_group, transport, transport_ok,"
                         " version, bound, owner_of, started_at, heartbeat_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                         (inst["id"], inst["pid"], inst.get("session"), inst.get("private_group"),
                          inst.get("transport"), 1 if inst.get("transport_ok") else 0, inst.get("version"),
                          _json(inst.get("bound", [])), _json([]), now, now))
            # Rows of instances gone for a day are only clutter
            cutoff = iso(self.now() - timedelta(days=1))
            conn.execute("DELETE FROM instances WHERE heartbeat_at < ? OR (ended_at IS NOT NULL AND ended_at < ?)",
                         (cutoff, cutoff))

    def heartbeat(self, inst_id: str, *, bound: list[str], owner_of: list[str]) -> None:
        with self.tx() as conn:
            conn.execute("UPDATE instances SET heartbeat_at = ?, bound = ?, owner_of = ? WHERE id = ?",
                         (iso(self.now()), _json(sorted(bound)), _json(sorted(owner_of)), inst_id))

    def end_instance(self, inst_id: str) -> None:
        with self.tx() as conn:
            conn.execute("UPDATE instances SET ended_at = ?, owner_of = ? WHERE id = ?",
                         (iso(self.now()), _json([]), inst_id))

    def instances(self) -> list[dict]:
        with self.read() as conn:
            rows = conn.execute("SELECT * FROM instances ORDER BY started_at").fetchall()
        return [{
            "id": r["id"], "pid": r["pid"], "session": r["session"], "private_group": r["private_group"],
            "transport": r["transport"], "transport_ok": bool(r["transport_ok"]), "version": r["version"],
            "bound": _unjson(r["bound"]) or [], "owner_of": _unjson(r["owner_of"]) or [],
            "started_at": r["started_at"], "heartbeat_at": r["heartbeat_at"], "ended_at": r["ended_at"],
        } for r in rows]

    def add_binding(self, session: str, group: str) -> None:
        with self.tx() as conn:
            self.ensure_group(group, False, conn)
            conn.execute("INSERT OR IGNORE INTO bindings (session, grp, created_at) VALUES (?, ?, ?)",
                         (session, group, iso(self.now())))

    def remove_binding(self, session: str, group: str) -> None:
        with self.tx() as conn:
            conn.execute("DELETE FROM bindings WHERE session = ? AND grp = ?", (session, group))

    def bindings(self, session: str) -> list[str]:
        with self.read() as conn:
            rows = conn.execute("SELECT grp FROM bindings WHERE session = ? ORDER BY created_at", (session,)).fetchall()
        return [r["grp"] for r in rows]


__all__ = ["Store", "StoreError", "NotFound", "Conflict", "ScheduleError", "job_dict", "run_dict", "schedule_of",
           "prompt_diff", "REPORT_STATUSES", "CATCHUP", "MAX_PROMPT_BYTES", "SCHEMA_VERSION", "COMPAT_VERSION",
           "ACTIONS"]
