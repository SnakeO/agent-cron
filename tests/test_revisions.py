"""Version history: rows written with each change, the migration from a store older releases made, the gaps those
releases leave, and the CLI."""

import sqlite3
import threading

import pytest

from agent_cron import paths, schedule, status
from agent_cron.store import MIGRATIONS, OLDER, Conflict, NotFound, Store, StoreError
from conftest import make_engine, utc
from test_cli import cli, js

BY = {"via": "mcp", "instance": "inst-a", "session": "s1", "transport": "fake"}


def add(store, name="daily", group="team", prompt="Check the build.\nThen report.", expr="0 9 * * *", **kw):
    return store.add_job(group, name, prompt, schedule.make(cron=expr, tz="UTC"), **kw)


def hist(store, job_id, **kw):
    return store.job_revisions(job_id, limit=500, **kw)["revisions"]


def actions(store, job_id):
    return [(e["revision"], e["action"]) for e in hist(store, job_id)]


def rows(home):
    with sqlite3.connect(paths.db_path(home)) as conn:
        return conn.execute("SELECT job_id, revision, action FROM job_revisions ORDER BY id").fetchall()


def meta(home):
    with sqlite3.connect(paths.db_path(home)) as conn:
        return dict(conn.execute("SELECT key, value FROM meta").fetchall())


def old_code(home, sql, args=()):
    """A write the way agent-cron 0.2.0 and claude-cron 0.1.0 make it: the jobs table only, no history."""
    with sqlite3.connect(paths.db_path(home)) as conn:
        conn.execute(sql, args)


def make_v1_store(home, jobs):
    """A store exactly as the releases before version history leave it (schema_version 1, no layout_version)."""
    paths.ensure_home(home)
    conn = sqlite3.connect(paths.db_path(home))
    conn.execute("PRAGMA journal_mode = WAL")
    for stmt in MIGRATIONS[1].split(";"):
        if stmt.strip():
            conn.execute(stmt)
    conn.execute("INSERT INTO meta (key, value) VALUES ('schema_version', '1')")
    for grp, name, prompt, revision, enabled in jobs:
        conn.execute("INSERT OR IGNORE INTO groups (name, private, created_at) VALUES (?, 0, ?)",
                     (grp, "2026-12-01T00:00:00.000000Z"))
        conn.execute("INSERT INTO jobs (grp, name, prompt, kind, cron, tz, enabled, catchup, revision, next_due,"
                     " created_at, updated_at) VALUES (?, ?, ?, 'cron', '0 9 * * *', 'UTC', ?, 'once', ?,"
                     " '2026-12-11T09:00:00.000000Z', '2026-12-01T00:00:00.000000Z', '2026-12-05T00:00:00.000000Z')",
                     (grp, name, prompt, enabled, revision))
    conn.commit()
    conn.close()


# -- rows written with each change -----------------------------------------------------------------------------


def test_every_change_is_recorded_with_who_and_what_changed(store, clock):
    job = add(store, by=BY)
    clock.advance(minutes=5)
    store.update_job(job["id"], {"prompt": "Check the build.\nThen report to the team.",
                                 "schedule": schedule.make(cron="0 10 * * *", tz="UTC")}, by=BY)
    clock.advance(minutes=5)
    store.update_job(job["id"], {"name": "morning"}, by=BY)
    paused = store.update_job(job["id"], {"enabled": False}, by=BY)
    assert paused["revision"] == 3  # pausing keeps the revision
    store.update_job(job["id"], {"enabled": True}, by=BY)
    store.update_job(job["id"], {"note": "for the team", "meta": {"project": "ops"}}, by=BY)
    clock.advance(minutes=5)
    store.remove_job(job["id"], by=BY)

    out = store.job_revisions(job["id"])
    assert out["job"] == {"id": job["id"], "group": "team", "name": "morning", "ref": "team/morning",
                          "exists": False, "revision": None}
    assert out["total"] == 7
    got = [(e["revision"], e["action"], e["changed"]) for e in out["revisions"]]
    assert got == [(4, "removed", []), (4, "updated", ["note", "meta"]), (3, "resumed", ["enabled"]),
                   (3, "paused", ["enabled"]), (3, "renamed", ["name"]), (2, "updated", ["prompt", "cron"]),
                   (1, "created", [])]
    assert all(e["recorded"] and e["changed_by"] == BY for e in out["revisions"])
    newest, created = out["revisions"][0], out["revisions"][-1]
    assert newest["changed_at"] == "2026-12-10T08:15:00.000000Z" and newest["ref"] == "team/morning"
    assert created["changed_at"] == "2026-12-10T08:00:00.000000Z" and created["compared_with"] is None
    assert created["schedule"] == "cron 0 9 * * * (UTC)" and created["enabled"] is True
    assert out["revisions"][3]["enabled"] is False and out["revisions"][1]["meta"] == {"project": "ops"}
    assert "prompt" not in newest  # full prompts only on request


def test_rename_with_another_change_is_an_update_and_old_names_still_find_the_job(store):
    job = add(store)
    store.update_job(job["id"], {"name": "nightly", "prompt": "New words."})
    store.update_job(job["id"], {"name": "weekly"})
    assert actions(store, job["id"]) == [(3, "renamed"), (2, "updated"), (1, "created")]
    for ref in (str(job["id"]), "team/daily", "team/nightly", "team/weekly"):
        found = store.find_history(ref)
        assert found["id"] == job["id"] and found["ref"] == "team/weekly" and found["exists"] is True


def test_no_change_and_a_revision_conflict_write_nothing(home, store):
    job = add(store)
    store.update_job(job["id"], {"prompt": "Check the build.\nThen report."})  # the same words
    store.update_job(job["id"], {"enabled": True})  # already on
    with pytest.raises(Conflict):
        store.update_job(job["id"], {"prompt": "nope"}, expected_revision=5)
    with pytest.raises(Conflict):
        store.remove_job(job["id"], expected_revision=9)
    with pytest.raises(StoreError, match="already exists"):
        add(store, name="other")
        store.update_job(job["id"], {"name": "other"})  # a failed rename rolls its row back too
    sched = schedule.make(cron="0 9 * * *", tz="UTC")
    _, action = store.upsert_job("team", "daily", "Check the build.\nThen report.", sched, catchup="once")
    assert action == "unchanged"
    assert [r for r in rows(home) if r[0] == job["id"]] == [(job["id"], 1, "created")]
    _, action = store.upsert_job("team", "daily", "Changed.", sched, by=BY)
    assert action == "updated" and actions(store, job["id"])[0] == (2, "updated")


def test_the_scheduler_moving_a_job_on_writes_no_history(store, clock):
    job = add(store)
    eng = make_engine(store, groups=["team"])
    try:
        clock.set(utc(2026, 12, 10, 9, 0, 5))
        eng.tick()
        assert len(eng.transport.sent) == 1
    finally:
        eng.abandon()
    assert actions(store, job["id"]) == [(1, "created")]
    run = store.history(job_id=job["id"])[0]
    assert run["revision"] == 1  # each run's revision points into the history


def test_prompts_and_unified_diffs_on_request(store):
    job = add(store)
    store.update_job(job["id"], {"prompt": "Check the build.\nThen report to the team."})
    store.update_job(job["id"], {"enabled": False})
    paused, updated, created = hist(store, job["id"], include_prompts=True)
    assert created["prompt"] == "Check the build.\nThen report." and created["prompt_diff"] is None
    assert updated["prompt_diff"] == ("--- revision 1\n+++ revision 2\n@@ -1,2 +1,2 @@\n Check the build.\n"
                                      "-Then report.\n+Then report to the team.")
    assert paused["prompt"] == "Check the build.\nThen report to the team." and paused["prompt_diff"] is None
    assert all("prompt" not in e and "prompt_diff" not in e for e in hist(store, job["id"]))


def test_limit_keeps_the_newest_and_total_counts_all(store):
    job = add(store)
    for i in range(5):
        store.update_job(job["id"], {"prompt": f"version {i + 2}"})
    out = store.job_revisions(job["id"], limit=2)
    assert out["total"] == 6 and [e["revision"] for e in out["revisions"]] == [6, 5]


def test_unknown_jobs_and_status_counts(store):
    with pytest.raises(NotFound):
        store.find_history("team/never")
    with pytest.raises(NotFound):
        store.job_revisions(999)
    job = add(store)
    store.update_job(job["id"], {"prompt": "v2"})
    (j,) = status.build(store)["jobs"]
    assert j["revisions_recorded"] == 2
    assert status.build(store)["store"]["schema_version"] == 2


def test_a_bare_name_finds_a_removed_job_in_the_default_or_a_bound_group(store):
    job = add(store, group="ops")
    store.remove_job(job["id"])
    assert store.find_history("daily", groups=["ops"])["id"] == job["id"]
    assert store.find_history("daily", default_group="ops")["exists"] is False
    with pytest.raises(NotFound):
        store.find_history("daily", groups=["team"])
    again = add(store, group="ops")  # the same name used again: group/name finds the live one, the id the old one
    assert store.find_history("ops/daily")["id"] == again["id"]
    assert store.find_history(str(job["id"]))["exists"] is False


# -- the migration from a store older releases made ------------------------------------------------------------


def test_a_v1_store_gets_baselines_and_stays_open_to_older_releases(home, clock):
    make_v1_store(home, [("team", "daily", "Old words.", 3, 0), ("team", "fresh", "Never changed.", 1, 1)])
    store = Store(home, clock)
    m = meta(home)
    # Older releases refuse a store whose schema_version is above 1, so it stays 1; the layout moves on
    assert m["schema_version"] == "1" and m["layout_version"] == "2"
    assert store.schema_version() == 2
    daily = store.find_history("team/daily")["id"]
    fresh = store.find_history("team/fresh")["id"]
    base, gap = hist(store, daily, include_prompts=True)
    assert (base["revision"], base["action"], base["recorded"]) == (3, "baseline", True)
    assert base["history_note"].startswith("baseline:") and base["enabled"] is False and base["prompt"] == "Old words."
    assert base["changed_at"] == "2026-12-05T00:00:00.000000Z" and base["changed_by"] is None
    assert gap == {"revision": 2, "revisions": [1, 2], "action": "unrecorded", "recorded": False,
                   "changed_at": None, "changed_by": None, "history_note": OLDER}
    assert actions(store, fresh) == [(1, "baseline")]

    Store(home, clock)  # another process on the new code: nothing left to do
    with sqlite3.connect(paths.db_path(home)) as conn:  # the version bump lost: the statements run again
        conn.execute("DELETE FROM meta WHERE key = 'layout_version'")
    Store(home, clock)
    assert rows(home) == [(daily, 3, "baseline"), (fresh, 1, "baseline")]
    assert meta(home)["layout_version"] == "2"


def test_migrations_racing_each_other_leave_one_baseline_per_job(home, clock):
    make_v1_store(home, [("team", f"job{i}", "p", 1, 1) for i in range(5)])
    errors = []

    def open_store():
        try:
            Store(home, clock)
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=open_store) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert sorted(r[0] for r in rows(home)) == [1, 2, 3, 4, 5]


def test_store_versions_this_code_can_and_cannot_open(home, clock):
    Store(home, clock)
    with sqlite3.connect(paths.db_path(home)) as conn:  # a later release that only added tables
        conn.execute("UPDATE meta SET value = '3' WHERE key = 'layout_version'")
    assert Store(home, clock).schema_version() == 3
    with sqlite3.connect(paths.db_path(home)) as conn:  # a later release older ones can't read
        conn.execute("UPDATE meta SET value = '2' WHERE key = 'schema_version'")
    with pytest.raises(StoreError, match="upgrade agent-cron"):
        Store(home, clock)


# -- gaps left by older releases -------------------------------------------------------------------------------


def test_changes_an_older_release_made_show_as_gaps(home, store):
    job = add(store, by=BY)
    old_code(home, "UPDATE jobs SET prompt = 'Older words.', revision = revision + 1 WHERE id = ?", (job["id"],))
    old_code(home, "UPDATE jobs SET prompt = 'Older words, again.', revision = revision + 1, "
                   "updated_at = '2026-12-10T08:30:00.000000Z' WHERE id = ?", (job["id"],))
    now, gap, created = hist(store, job["id"], include_prompts=True)
    assert (now["revision"], now["action"], now["recorded"], now["changed_by"]) == (3, "updated", False, None)
    assert now["history_note"] == "changed by an older agent-cron; recorded from the job as it is now"
    assert now["prompt"] == "Older words, again." and now["compared_with"] == 1 and now["changed"] == ["prompt"]
    assert now["changed_at"] == "2026-12-10T08:30:00.000000Z"
    assert now["prompt_diff"].endswith("-Then report.\n+Older words, again.")
    assert (gap["revisions"], gap["history_note"]) == ([2, 2], OLDER) and created["action"] == "created"

    store.update_job(job["id"], {"prompt": "Newer words."}, by=BY)  # the new code records again
    assert [(e["revision"], e["action"], e["recorded"]) for e in hist(store, job["id"])] == [
        (4, "updated", True), (3, "unrecorded", False), (1, "created", True)]
    assert hist(store, job["id"])[1]["revisions"] == [2, 3]

    old_code(home, "UPDATE jobs SET enabled = 0 WHERE id = ?", (job["id"],))  # an older release pausing it
    top = hist(store, job["id"])[0]
    assert (top["revision"], top["action"], top["recorded"], top["changed"]) == (4, "paused", False, ["enabled"])

    old_code(home, "DELETE FROM jobs WHERE id = ?", (job["id"],))  # and removing it
    found = store.find_history("team/daily")
    assert found["id"] == job["id"] and found["exists"] is False
    top = hist(store, job["id"])[0]
    assert (top["revision"], top["action"], top["recorded"]) == (4, "removed", False)
    assert top["history_note"] == "removed by an older agent-cron; not recorded"


def test_a_job_an_older_release_added_after_the_migration(home, store):
    add(store, name="seed")
    old_code(home, "INSERT INTO jobs (grp, name, prompt, kind, cron, tz, enabled, catchup, revision, created_at,"
                   " updated_at) VALUES ('team', 'legacy', 'From old code.', 'cron', '0 9 * * *', 'UTC', 1, 'once',"
                   " 1, '2026-12-10T07:00:00.000000Z', '2026-12-10T07:00:00.000000Z')")
    found = store.find_history("team/legacy")
    (only,) = hist(store, found["id"], include_prompts=True)
    assert (only["action"], only["recorded"], only["changed_at"]) == ("created", False, "2026-12-10T07:00:00.000000Z")
    assert only["history_note"].startswith("added by an older agent-cron") and only["prompt"] == "From old code."
    assert status.build(store)["jobs"][0]["revisions_recorded"] == 0  # "legacy" sorts first and has no rows
    old_code(home, "UPDATE jobs SET prompt = 'x', revision = 3 WHERE id = ?", (found["id"],))
    assert [(e["revision"], e["action"]) for e in hist(store, found["id"])] == [(3, "updated"), (2, "unrecorded")]
    assert hist(store, found["id"])[1]["revisions"] == [1, 2]


# -- the command line ------------------------------------------------------------------------------------------


def test_cli_revisions(tmp_path):
    home = tmp_path / "home"
    base = ["add", "--group", "g", "--name", "n", "--cron", "0 9 * * *", "--tz", "UTC", "--upsert", "--prompt"]
    cli(home, *base, "First words.\nSecond line.", env_extra={"CLAUDE_CODE_SESSION_ID": "abc-123"})
    cli(home, *base, "First words.\nSecond line, changed.")
    cli(home, "pause", "g/n")
    cli(home, "resume", "g/n")

    out = js(home, "revisions", "g/n", "--json")
    assert out["job"]["ref"] == "g/n" and out["job"]["revision"] == 2 and out["total"] == 4
    assert [(e["revision"], e["action"]) for e in out["revisions"]] == [
        (2, "resumed"), (2, "paused"), (2, "updated"), (1, "created")]
    assert out["revisions"][-1]["changed_by"] == {"via": "cli", "instance": None, "session": "abc-123",
                                                  "transport": None}
    assert all("prompt" not in e for e in out["revisions"])
    assert js(home, "status", "--json")["jobs"][0]["revisions_recorded"] == 4

    text = cli(home, "revisions", "g/n", "--prompts").stdout
    assert text.startswith("[1] g/n  now revision 2  (4 entries, newest first)")
    assert "rev 2    updated" in text and "changed: prompt" in text
    assert "-Second line.\n" in text.replace("           ", "") and "| First words." in text

    cli(home, "remove", "g/n")
    gone = js(home, "revisions", "1", "--json", "--limit", "1")
    assert gone["job"]["exists"] is False and gone["revisions"][0]["action"] == "removed" and gone["total"] == 5
    assert "removed" in cli(home, "revisions", "g/n").stdout.splitlines()[0]

    missing = cli(home, "revisions", "g/never", check=False)
    assert missing.returncode == 1 and "no job" in missing.stderr
    nothing = cli(tmp_path / "no-store", "revisions", "g/n", check=False)
    assert nothing.returncode == 1 and not (tmp_path / "no-store").exists()


def test_cli_reads_a_store_no_newer_release_has_opened(tmp_path):
    home = tmp_path / "home"
    make_v1_store(home, [("team", "daily", "Old words.", 2, 1)])
    out = js(home, "revisions", "team/daily", "--json", "--prompts")  # read-only: no migration, no table
    assert [(e["revision"], e["action"], e["recorded"]) for e in out["revisions"]] == [
        (2, "updated", False), (1, "unrecorded", False)]
    assert out["revisions"][0]["prompt"] == "Old words."
    assert "layout_version" not in meta(home)
    assert js(home, "status", "--json")["jobs"][0]["revisions_recorded"] == 0
