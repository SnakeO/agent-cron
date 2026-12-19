"""The scheduler that runs inside each agent-cron MCP server.

Each participating agent session has a scheduler that:
- binds groups: its session's private group, any named in AGENT_CRON_GROUP (or CLAUDE_CRON_GROUP), and any bound
  with bind_group;
- for each bound group, tries an exclusive, non-blocking OS lock. The holder is the group's one firer and delivers
  into its own parent session; the others stand by and take over when the holder exits (the OS frees the lock even
  on a crash);
- on every tick (and right when the next job falls due), claims due occurrences and delivers them.

Delivery, per run:
1. claim the occurrence and move the job on, in one transaction (state "pending");
2. re-check revision, enabled and ownership, then persist "dispatching" with the message id;
3. write to the session and record "sent", or put it back to "pending" when nothing left the process. A failure
   while writing, or a process that dies between 2 and 3, leaves "unknown": never replayed on its own.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime

from . import __version__, paths
from .clock import MAX_AGE, Clock, DeliveryWindow, Expired, parse_iso
from .locks import FileLock
from .schedule import check_group, count_between, latest_at_or_before, next_after
from .store import Store, StoreError, schedule_of
from .transport import CodexTransport, MaybeSent, NotSent, StatusFrame, Transport

log = logging.getLogger(__name__)

GROUP_ENV = "AGENT_CRON_GROUP"
LEGACY_GROUP_ENV = "CLAUDE_CRON_GROUP"
SESSION_ENV = "CLAUDE_CODE_SESSION_ID"
AGY_SESSION_ENV = "AGY_CONVERSATION_ID"
DEFAULT_TICK = 15.0
DEFAULT_GRACE = MAX_AGE.total_seconds()
DEFAULT_RETRY = 30.0  # seconds before retrying a delivery that never left this process
FALLBACK_GROUP = "default"

Hook = Callable[[str], None]


@dataclass
class Identity:
    instance_id: str
    pid: int
    session: str | None
    private_group: str
    env_groups: list[str] = field(default_factory=list)
    version: str = __version__


def identity_from_env(env: Mapping[str, str] | None = None, *, transport: Transport | None = None) -> Identity:
    """Who this process serves. The private group follows Claude Code's session id ($CLAUDE_CODE_SESSION_ID) or
    Antigravity's conversation id ($AGY_CONVERSATION_ID or transport.session_id); without one, sessions share the
    named group "default"."""
    env = os.environ if env is None else env
    session = (
        (env.get(SESSION_ENV) or "").strip()
        or (env.get(AGY_SESSION_ENV) or "").strip()
        or ((transport.session_id or "").strip() if transport is not None else "")
        or None
    )
    if isinstance(transport, CodexTransport):
        session = transport.session_id
        private = f"codex-{session}"
    elif session:
        private = "session-" + (re.sub(r"[^a-z0-9]", "", session.lower())[:12] or "x")
    else:
        private = FALLBACK_GROUP
    raw_groups = env.get(GROUP_ENV)
    if not raw_groups:
        raw_groups = env.get(LEGACY_GROUP_ENV) or ""
    groups = []
    for part in raw_groups.split(","):
        if part.strip():
            groups.append(check_group(part))
    pid = os.getpid()
    return Identity(instance_id=f"{pid}-{uuid.uuid4().hex}", pid=pid, session=session,
                    private_group=private, env_groups=groups)


def fmt_local(dt: datetime, zone) -> str:
    return dt.astimezone(zone).strftime("%Y-%m-%d %H:%M %Z").strip()


def render(job, run) -> str:
    """The message the session reads: a header line, any catch-up note, the prompt verbatim, and how to report."""
    zone = schedule_of(job).zone
    when = parse_iso(run["scheduled_for"])
    ref = f"{run['grp']}/{run['job_name']}"
    if run["kind"] == "manual":
        head = f"[agent-cron {ref} run {run['id']}, manual, requested {fmt_local(when, zone)}]"
    else:
        head = f"[agent-cron {ref} run {run['id']}, scheduled {fmt_local(when, zone)}]"
    lines = [head]
    if run["kind"] == "scheduled" and run["missed_from"]:
        n = run["missed_count"] or 0
        more = "+" if run["missed_capped"] else ""
        lines.append(f"({n}{more} earlier scheduled run{'s' if n != 1 else ''} since "
                     f"{fmt_local(parse_iso(run['missed_from']), zone)} {'were' if n != 1 else 'was'} missed.)")
    if run["kind"] == "catchup" and run["missed_from"]:
        start = parse_iso(run["missed_from"])
        n = run["missed_count"] or 1
        more = "+" if run["missed_capped"] else ""
        if n <= 1:
            lines.append(f"(Late: due {fmt_local(when, zone)}, delivered now because no session could take it then.)")
        else:
            lines.append(f"(Catch-up: {n}{more} scheduled runs were missed from {fmt_local(start, zone)} to "
                         f"{fmt_local(when, zone)}; this one run stands for the latest.)")
    if run["retry_of"]:
        lines.append(f"(A manual retry of run {run['retry_of']}.)")
    lines += ["", job["prompt"], "",
              f"(Optional, when finished: agent-cron's report tool with run_id={run['id']} and status ok, failed or "
              "skipped records the outcome.)"]
    return "\n".join(lines)


class Engine:
    def __init__(self, store: Store, transport: Transport, ident: Identity, clock: Clock | None = None, *,
                 tick: float = DEFAULT_TICK, grace: float = DEFAULT_GRACE, retry: float = DEFAULT_RETRY,
                 hook: Hook | None = None):
        self.store = store
        self.transport = transport
        self.ident = ident
        self.clock = clock or store.clock
        self.tick_seconds = tick
        self.grace = min(DEFAULT_GRACE, grace)
        self.retry = retry
        self.hook = hook
        self.bound: dict[str, str] = {}  # group -> how it was bound: private, env, tool
        self.default_group = ident.private_group
        self.owned: dict[str, FileLock] = {}
        self._mu = threading.RLock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._retry_at: dict[int, float] = {}
        self._tried: set[int] = set()  # runs already attempted in the current tick
        self.started = False

    # -- lifecycle -----------------------------------------------------------------------------------------------

    def start(self, *, thread: bool = True) -> None:
        with self._mu:
            self.store.register_instance({
                "id": self.ident.instance_id, "pid": self.ident.pid, "session": self.ident.session,
                "private_group": self.ident.private_group, "transport": self.transport.kind,
                "transport_ok": self.transport.available, "version": self.ident.version,
            })
            self._bind(self.ident.private_group, "private", persist=False)
            for g in self.ident.env_groups:
                self._bind(g, "env", persist=False)
            if self.ident.env_groups:
                self.default_group = self.ident.env_groups[0]
            if self.ident.session:
                for g in self.store.bindings(self.ident.session):
                    if g not in self.bound:
                        self._bind(g, "tool", persist=False)
            self.started = True
        self.transport.start_listener(self._on_status)
        if thread:
            self._thread = threading.Thread(target=self._loop, name="agent-cron-engine", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(10)
        with self._mu:
            for lock in self.owned.values():
                lock.release()
            self.owned.clear()
            try:
                self.store.end_instance(self.ident.instance_id)
            except Exception:
                log.exception("could not mark this instance ended")
        self.transport.close()

    def abandon(self) -> None:
        """Drop the locks without touching the store, as the OS does when a process dies (tests)."""
        for lock in self.owned.values():
            lock.release()
        self.owned.clear()

    def wake(self) -> None:
        self._wake.set()

    # -- groups --------------------------------------------------------------------------------------------------

    def _bind(self, group: str, source: str, *, persist: bool) -> None:
        group = check_group(group)
        self.store.ensure_group(group, source == "private")
        if group not in self.bound:
            self.bound[group] = source
        if persist and self.ident.session:
            self.store.add_binding(self.ident.session, group)

    def bind(self, group: str, *, make_default: bool = True) -> dict:
        group = check_group(group)
        with self._mu:
            self._bind(group, "tool", persist=True)
            if make_default:
                self.default_group = group
        self.wake()
        return self.groups_info()

    def unbind(self, group: str) -> dict:
        group = check_group(group)
        if group == self.ident.private_group:
            raise StoreError("a session can't unbind its own private group")
        with self._mu:  # waits for any delivery in flight
            if group not in self.bound:
                raise StoreError(f'this session hasn\'t bound group "{group}"')
            self.bound.pop(group)
            if self.ident.session:
                self.store.remove_binding(self.ident.session, group)
            lock = self.owned.pop(group, None)
            if lock is not None:
                lock.release()
            if self.default_group == group:
                named = [g for g, src in self.bound.items() if src != "private"]
                self.default_group = named[-1] if named else self.ident.private_group
            self._heartbeat()
        return self.groups_info()

    def groups_info(self) -> dict:
        return {"default_group": self.default_group, "private_group": self.ident.private_group,
                "bound": dict(sorted(self.bound.items())), "owned": sorted(self.owned)}

    def _acquire(self) -> None:
        for g in [g for g in self.owned if g not in self.bound]:
            self.owned.pop(g).release()
        if not self.transport.available:
            return  # can't deliver, so don't stand in the way of a session that can
        for g in sorted(self.bound):
            if g in self.owned:
                continue
            lock = FileLock(paths.lock_path(self.store.base, g))
            if lock.try_acquire():
                self.owned[g] = lock
                n = self.store.sweep_orphans(g)
                log.info("now firing group %s%s", g, f" ({n} interrupted runs marked unknown)" if n else "")

    def _heartbeat(self) -> None:
        try:
            self.store.heartbeat(self.ident.instance_id, bound=list(self.bound), owner_of=list(self.owned))
        except Exception:
            log.exception("heartbeat failed")

    # -- the loop ------------------------------------------------------------------------------------------------

    def tick(self) -> None:
        with self._mu:
            self._tried.clear()
            self._acquire()
            for g in sorted(self.owned):
                self._fire_due(g)
                self._dispatch_pending(g)
            self._heartbeat()

    def _sleep_for(self) -> float:
        groups = list(self.owned)
        if not groups:
            return self.tick_seconds
        with self.store.read() as conn:
            row = conn.execute(
                f"SELECT MIN(next_due) AS d FROM jobs WHERE enabled = 1 AND finished = 0 AND grp IN "
                f"({','.join('?' * len(groups))})", groups).fetchone()
        due = parse_iso(row["d"]) if row and row["d"] else None
        if due is None:
            return self.tick_seconds
        until = (due - self.clock.now()).total_seconds() + 0.05
        return max(0.05, min(self.tick_seconds, until))

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.tick()
                wait = self._sleep_for()
            except Exception:
                log.exception("tick failed")
                wait = self.tick_seconds
            self._wake.wait(wait)
            self._wake.clear()

    def _call_hook(self, point: str) -> None:
        if self.hook is not None:
            self.hook(point)

    # -- firing --------------------------------------------------------------------------------------------------

    def _fire_due(self, group: str) -> None:
        now = self.clock.now()
        for job in self.store.due_jobs(group, now):
            # A previous delivery may have blocked or the machine may have slept.
            now = self.clock.now()
            sched = schedule_of(job)
            due = parse_iso(job["next_due"])
            late = (now - due).total_seconds() > self.grace
            late_kind = "catchup" if job["catchup"] == "once" else "skipped"
            if sched.kind == "once":
                kind = "scheduled" if not late else ("skipped" if now > due + MAX_AGE else late_kind)
                run_id = self.store.claim(job, scheduled_for=due, kind=kind, next_due=None, finished=True,
                                          missed_from=due if late else None, missed_count=1 if late else None)
            else:
                latest = latest_at_or_before(sched, now)
                nxt = next_after(sched, now)
                if latest is None or latest < due:  # the stored time isn't an occurrence (zone rules changed): realign
                    last = parse_iso(job["last_scheduled"])
                    self.store.set_next_due(job["id"], job["revision"], job["next_due"],
                                            next_after(sched, max(now, last) if last else now))
                    continue
                if (now - latest).total_seconds() <= self.grace:
                    # The latest occurrence is on time: send it. Any earlier ones still owed were missed; they're
                    # noted on this run (sending this one stands for them under either catch-up rule).
                    kind = "scheduled"
                    earlier = None
                    if latest > due:
                        n, capped = count_between(sched, due, latest)
                        earlier = (n - 1, capped)
                    run_id = self.store.claim(job, scheduled_for=latest, kind=kind, next_due=nxt, finished=False,
                                              missed_from=due if earlier else None,
                                              missed_count=earlier[0] if earlier else None,
                                              missed_capped=bool(earlier and earlier[1]))
                else:
                    count, capped = count_between(sched, due, latest)
                    kind = "skipped" if now > latest + MAX_AGE else late_kind
                    run_id = self.store.claim(job, scheduled_for=latest, kind=kind, next_due=nxt, finished=False,
                                              missed_from=due, missed_count=count, missed_capped=capped)
            if run_id is None:
                continue
            log.info("claimed %s/%s run %s (%s)", group, job["name"], run_id, kind)
            self._call_hook("claimed")
            if kind != "skipped":
                self.dispatch(run_id)

    def _dispatch_pending(self, group: str) -> None:
        mono = time.monotonic()
        for run in self.store.pending_runs(group):
            if self.clock.now() > parse_iso(run["scheduled_for"]) + MAX_AGE:
                self.store.expire_pending(run["id"])
                self._retry_at.pop(run["id"], None)
                continue
            if run["id"] in self._tried or self._retry_at.get(run["id"], 0) > mono:
                continue
            self.dispatch(run["id"])

    def dispatch(self, run_id: int) -> str | None:
        """Deliver one pending run into this process's session. Returns the run's state afterwards, or None
        when it wasn't sent (cancelled, or not pending any more)."""
        with self._mu:
            run = self.store.run_row(run_id)
            if run is None or run["state"] != "pending":
                return None
            if run["grp"] not in self.owned or run["grp"] not in self.bound:
                return "pending"  # the group's owner (another session) sends it
            window = DeliveryWindow(self.clock, parse_iso(run["scheduled_for"]))
            if self.clock.now() > window.deadline:
                self.store.expire_pending(run_id)
                self._retry_at.pop(run_id, None)
                return "skipped"
            self._tried.add(run_id)
            msg_id = str(uuid.uuid4())
            began = self.store.begin_dispatch(run_id, msg_id, self.ident.instance_id)
            if began is None:
                return None
            run, job = began
            self._call_hook("dispatching")
            try:
                body = render(job, run)
                window.check()
                statuses = self.transport.send(body, msg_id, self.hook, window=window)
            except (NotSent, Expired) as e:
                if isinstance(e, Expired) or self.clock.now() > window.deadline:
                    self.store.finish_dispatch(run_id, "skipped", "delivery window exceeded five minutes")
                    self._retry_at.pop(run_id, None)
                    return "skipped"
                self.store.finish_dispatch(run_id, "pending", str(e))
                self._retry_at[run_id] = time.monotonic() + self.retry
                log.warning("run %s not sent, will retry: %s", run_id, e)
                return "pending"
            except MaybeSent as e:
                self.store.finish_dispatch(run_id, "unknown", str(e))
                log.warning("run %s may or may not have arrived: %s", run_id, e)
                return "unknown"
            self._call_hook("sent")
            self.store.finish_dispatch(run_id, "sent")
            self._retry_at.pop(run_id, None)
            for st in statuses:
                self.store.apply_status(st.orig_msg_id or msg_id, st.status, st.reason)
            return self.store.run_row(run_id)["state"]

    def _on_status(self, st: StatusFrame) -> None:
        if st.orig_msg_id:
            try:
                self.store.apply_status(st.orig_msg_id, st.status, st.reason)
            except Exception:
                log.exception("could not record a status frame")

    def run_now(self, job_id: int, *, retry_of: int | None = None, idempotency_key: str | None = None) -> dict:
        """A manual run, apart from the schedule (which it leaves alone). Sent at once when this session fires
        the job's group; otherwise left pending for the session that does."""
        run = self.store.add_manual_run(job_id, idempotency_key=idempotency_key, retry_of=retry_of)
        with self._mu:
            self._acquire()
            if run["state"] == "pending" and run["group"] in self.owned:
                self.dispatch(run["id"])
        self.wake()
        return self.store.get_run(run["id"])

    # -- views ---------------------------------------------------------------------------------------------------

    def describe(self) -> dict:
        return {"instance": self.ident.instance_id, "pid": self.ident.pid, "session": self.ident.session,
                **self.groups_info(), "delivery": self.transport.describe(), "tick_seconds": self.tick_seconds}

    def actor(self) -> dict:
        """Who changes a job through this server, as the job's version history records it."""
        return {"via": "mcp", "instance": self.ident.instance_id, "session": self.ident.session,
                "transport": self.transport.kind}


__all__ = ["Engine", "Identity", "identity_from_env", "render"]
