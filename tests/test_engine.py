import threading
import time
from datetime import timedelta

import pytest

from agent_cron import schedule, status
from agent_cron.store import Store, StoreError
from agent_cron.transport import StatusFrame
from conftest import FakeTransport, SimulatedCrash, crash_at, make_engine, utc


def add(store, name="daily", expr="0 9 * * *", group="team", prompt="Check the build.\nThen report.", **kw):
    return store.add_job(group, name, prompt, schedule.make(cron=expr, tz=kw.pop("tz", "UTC")), **kw)


def runs(store, **kw):
    return store.history(limit=500, **kw)


@pytest.fixture
def eng(store):
    e = make_engine(store, groups=["team"])
    yield e
    e.abandon()


def test_fires_on_time_once_with_header_and_verbatim_prompt(store, clock, eng):
    job = add(store)
    clock.set(utc(2026, 12, 10, 8, 59, 50))
    eng.tick()
    assert eng.transport.sent == []
    clock.set(utc(2026, 12, 10, 9, 0, 5))
    eng.tick()
    eng.tick()
    assert len(eng.transport.sent) == 1
    body = eng.transport.sent[0][1]
    assert body.startswith("[agent-cron team/daily run 1, scheduled 2026-12-10 09:00 UTC]\n")
    assert "\nCheck the build.\nThen report.\n" in body
    j = store.get_job(job["id"])
    assert j["next_due"] == "2026-12-11T09:00:00.000000Z"
    (r,) = runs(store)
    assert (r["kind"], r["state"], r["outcome"]) == ("scheduled", "sent", "sent")


def test_long_downtime_skips_even_with_catchup_once(store, clock, eng):
    add(store, catchup="once")
    clock.set(utc(2027, 4, 9, 12, 0))  # four months later
    eng.tick()
    eng.tick()
    assert eng.transport.sent == []
    (r,) = runs(store)
    assert r["state"] == "skipped" and r["scheduled_for"] == "2027-04-09T09:00:00.000000Z"
    assert r["missed"]["count"] == 121 and not r["missed"]["capped"]
    assert store.get_job(r["job_id"])["next_due"] == "2027-04-10T09:00:00.000000Z"


def test_skip_records_the_gap_and_sends_nothing(store, clock, eng):
    add(store, name="hourly", expr="41 * * * *")  # faster than daily: skip by default
    assert store.list_jobs()[0]["catchup"] == "skip"
    clock.set(utc(2026, 12, 13, 8, 0))
    eng.tick()
    assert eng.transport.sent == []
    (r,) = runs(store)
    assert r["state"] == "skipped" and r["missed"]["count"] == 72
    assert r["missed"]["from"] == "2026-12-10T08:41:00.000000Z"
    assert store.list_jobs()[0]["next_due"] == "2026-12-13T08:41:00.000000Z"


def test_a_little_late_still_counts_as_on_time(store, clock, eng):
    add(store, name="hourly", expr="41 * * * *")
    clock.set(utc(2026, 12, 10, 8, 44))  # 3 minutes late, within the grace
    eng.tick()
    assert len(eng.transport.sent) == 1 and runs(store)[0]["kind"] == "scheduled"


def test_one_shot_fires_once_and_finishes(store, clock, eng):
    job = store.add_job("team", "remind", "Say hi.", schedule.make(at="2026-12-10T09:30:00Z"))
    clock.set(utc(2026, 12, 10, 9, 30, 1))
    eng.tick()
    clock.advance(hours=5)
    eng.tick()
    assert len(eng.transport.sent) == 1
    j = store.get_job(job["id"])
    assert j["finished"] and j["next_due"] is None


def test_expired_one_shots_finish_without_delivery(store, clock, eng):
    store.add_job("team", "late-once", "A", schedule.make(at="2026-12-10T09:00:00Z"))
    store.add_job("team", "late-skip", "B", schedule.make(at="2026-12-10T09:00:00Z"), catchup="skip")
    clock.set(utc(2026, 12, 11, 9, 0))
    eng.tick()
    assert eng.transport.sent == []
    states = {r["job"]: r["state"] for r in runs(store)}
    assert states == {"late-once": "skipped", "late-skip": "skipped"}
    assert all(j["finished"] for j in store.list_jobs())


@pytest.mark.parametrize("over", [0, 1])
def test_hard_deadline_even_with_long_grace(store, clock, over):
    eng = make_engine(store, groups=["team"], grace=3600)
    add(store, catchup="once")
    clock.set(utc(2026, 12, 10, 9, 5, 0, over))
    eng.tick()
    assert len(eng.transport.sent) == 1 - over
    assert runs(store)[0]["state"] == ("skipped" if over else "sent")
    eng.abandon()


def test_expired_backlog_ignores_retry_delay_and_keeps_fresh_manual(store, clock, eng):
    job = add(store)
    eng.transport.mode = "notsent"
    eng.retry = 3600
    clock.set(utc(2026, 12, 10, 9, 4))
    eng.tick()
    eng.run_now(job["id"])
    clock.advance(seconds=61)
    eng.tick()
    assert [r["state"] for r in runs(store)] == ["pending", "skipped"]
    clock.advance(minutes=4)
    eng.transport.mode = "ok"
    store.add_manual_run(job["id"])
    eng.tick()
    assert [r["state"] for r in runs(store)] == ["sent", "skipped", "skipped"]
    assert len(eng.transport.sent) == 1


@pytest.mark.parametrize("point", ["claimed", "dispatching", "connected"])
def test_sleep_before_write_discards_prompt(store, clock, eng, point):
    add(store)
    clock.set(utc(2026, 12, 10, 9, 5))
    eng.hook = lambda event: clock.advance(seconds=1) if event == point else None
    eng.tick()
    assert eng.transport.sent == []
    assert runs(store)[0]["state"] == "skipped"


def test_backward_clock_step_never_repeats_an_occurrence(store, clock, eng):
    job = add(store)
    clock.set(utc(2026, 12, 10, 9, 0, 2))
    eng.tick()
    clock.set(utc(2026, 12, 10, 8, 30))  # the clock steps back
    eng.tick()
    store.update_job(job["id"], {"prompt": "new words"})  # an edit recomputes from the last occurrence, not now
    assert store.get_job(job["id"])["next_due"] == "2026-12-11T09:00:00.000000Z"
    clock.set(utc(2026, 12, 10, 9, 0, 30))
    eng.tick()
    assert len(eng.transport.sent) == 1
    # Even a direct second claim of the same occurrence is refused
    row = store.find_job_row("team", "daily")
    assert store.claim(row, scheduled_for=utc(2026, 12, 10, 9, 0), kind="scheduled",
                       next_due=row and schedule.next_after(schedule.make(cron="0 9 * * *", tz="UTC"),
                                                            utc(2026, 12, 11, 9, 0)), finished=False) is None


def test_edit_cancels_unsent_work_and_sent_runs_keep_their_revision(store, clock, eng):
    job = add(store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    eng.tick()
    assert runs(store)[0]["revision"] == 1
    eng.transport.mode = "notsent"
    clock.set(utc(2026, 12, 11, 9, 0, 1))
    eng.tick()
    pending = runs(store)[0]
    assert pending["state"] == "pending" and pending["attempts"] == 1
    updated = store.update_job(job["id"], {"prompt": "changed"}, expected_revision=1)
    assert updated["revision"] == 2
    with pytest.raises(StoreError, match="revision 2"):
        store.update_job(job["id"], {"prompt": "again"}, expected_revision=1)
    eng.transport.mode = "ok"
    eng.tick()
    assert len(eng.transport.sent) == 1
    by_id = {r["id"]: r for r in runs(store)}
    assert by_id[pending["id"]]["state"] == "cancelled"
    assert by_id[1]["revision"] == 1 and by_id[1]["state"] == "sent"


def test_unchanged_update_keeps_the_revision(store):
    job = add(store)
    same = store.update_job(job["id"], {"prompt": job_prompt(store, job)})
    assert same["revision"] == 1


def job_prompt(store, job):
    return store.get_job(job["id"], include_prompt=True)["prompt"]


def test_pause_and_resume_continue_from_the_next_future_time(store, clock, eng):
    job = add(store)
    store.update_job(job["id"], {"enabled": False})
    clock.set(utc(2026, 12, 14, 10, 0))
    eng.tick()
    resumed = store.update_job(job["id"], {"enabled": True})
    assert resumed["next_due"] == "2026-12-15T09:00:00.000000Z"
    assert resumed["revision"] == 1
    eng.tick()
    assert eng.transport.sent == [] and runs(store) == []


def test_run_now_leaves_the_schedule_alone(store, clock, eng):
    job = add(store)
    before = store.get_job(job["id"])["next_due"]
    run = eng.run_now(job["id"])
    assert run["state"] == "sent" and run["kind"] == "manual"
    assert "manual, requested 2026-12-10 08:00 UTC" in eng.transport.sent[0][1]
    assert store.get_job(job["id"])["next_due"] == before
    again = eng.run_now(job["id"], idempotency_key="k1")
    same = eng.run_now(job["id"], idempotency_key="k1")
    assert again["id"] == same["id"] and len(eng.transport.sent) == 2


def test_schedules_older_than_30_days_keep_firing(store, clock, eng):
    add(store)
    for day in range(45):
        clock.set(utc(2026, 12, 10, 9, 0, 1) + timedelta(days=day))
        eng.tick()
    assert len(eng.transport.sent) == 45


@pytest.mark.parametrize("minute", [0, 10])
def test_dst_in_the_engine(store, clock, eng, minute):
    clock.set(utc(2026, 3, 7, 0, 0))
    store.add_job("team", "spring", "s", schedule.make(cron="30 2 * * *", tz="America/Chicago"))
    # :00/:20/:40 visits ten minutes late; :10/:30/:50 hits both valid occurrences exactly.
    t = utc(2026, 3, 7, 0, minute)
    while t < utc(2026, 3, 10, 6, 0):
        clock.set(t)
        eng.tick()
        t += timedelta(minutes=20)
    sent = [b.splitlines()[0] for _, b in eng.transport.sent]
    if minute == 0:
        assert sent == []
        assert [r["state"] for r in runs(store)] == ["skipped", "skipped"]
        return
    assert sent == ["[agent-cron team/spring run 1, scheduled 2026-03-07 02:30 CST]",
                    "[agent-cron team/spring run 2, scheduled 2026-03-09 02:30 CDT]"]


def test_held_and_refused_are_never_resent(store, clock):
    eng = make_engine(store, FakeTransport(statuses=[StatusFrame("held", "waiting for approval")]), groups=["team"])
    add(store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    eng.tick()
    eng.tick()
    (r,) = runs(store)
    assert r["state"] == "held" and r["delivery"]["status"] == "held"
    assert eng.transport.calls == 1
    eng.abandon()


def test_report_is_separate_from_sent(store, clock, eng):
    add(store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    eng.tick()
    run = runs(store)[0]
    assert run["outcome"] == "sent" and run["report"] is None
    with pytest.raises(StoreError):
        store.report(run["id"], "done", "")
    with pytest.raises(StoreError, match="hasn't bound"):
        store.report(run["id"], "ok", "", groups=["other"])
    store.report(run["id"], "ok", "build green", groups=["team"])
    snap = status.build(store)
    assert snap["jobs"][0]["last_run"]["outcome"] == "ok"
    assert snap["runs"][0]["report"]["result"] == "build green"


def test_not_sent_goes_back_to_pending_and_retries(store, clock):
    t = FakeTransport(mode="notsent")
    eng = make_engine(store, t, groups=["team"])
    add(store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    eng.tick()
    assert runs(store)[0]["state"] == "pending"
    t.mode = "ok"
    eng.tick()
    (r,) = runs(store)
    assert r["state"] == "sent" and r["attempts"] == 2 and len(t.sent) == 1
    eng.abandon()


def test_a_newer_occurrence_supersedes_an_unsent_one(store, clock):
    t = FakeTransport(mode="notsent")
    eng = make_engine(store, t, groups=["team"])
    add(store, name="hourly", expr="0 * * * *")
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    eng.tick()
    clock.set(utc(2026, 12, 10, 10, 0, 1))
    t.mode = "ok"
    eng.tick()
    states = sorted((r["scheduled_for"][11:16], r["state"]) for r in runs(store))
    assert states == [("09:00", "superseded"), ("10:00", "sent")]
    eng.abandon()


def test_maybe_sent_is_unknown_and_never_replayed(store, clock):
    t = FakeTransport(mode="maybesent")
    eng = make_engine(store, t, groups=["team"])
    add(store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    eng.tick()
    t.mode = "ok"
    eng.tick()
    (r,) = runs(store)
    assert r["state"] == "unknown" and t.sent == []
    retry = eng.run_now(r["job_id"], retry_of=r["id"])
    assert retry["state"] == "sent" and retry["retry_of"] == r["id"]
    assert "(A manual retry of run 1.)" in t.sent[0][1]
    eng.abandon()


@pytest.mark.parametrize("point,expected_state,delivered", [
    ("claimed", "sent", 1),        # nothing was written: the next owner sends it, once
    ("dispatching", "unknown", 0),  # "dispatching" persisted, then the process died
    ("mid_write", "unknown", 0),    # died halfway through the write
    ("written", "unknown", 1),      # the bytes went out, but "sent" was never recorded: not replayed
])
def test_crash_points(home, clock, point, expected_state, delivered):
    store = Store(home, clock)
    first = make_engine(store, name="a", groups=["team"], hook=crash_at(point))
    add(store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    with pytest.raises(SimulatedCrash):
        first.tick()
    first.abandon()  # the OS frees the lock of a dead process
    second = make_engine(Store(home, clock), name="b", session="s2", groups=["team"])
    second.tick()
    second.tick()
    (r,) = runs(store)
    assert r["state"] == expected_state
    assert len(first.transport.sent) + len(second.transport.sent) == delivered
    assert second.transport.calls == (1 if point == "claimed" else 0)
    second.abandon()


def test_one_firer_per_group_in_process(home, clock):
    a = make_engine(Store(home, clock), name="a", session="s1", groups=["team"])
    b = make_engine(Store(home, clock), name="b", session="s2", groups=["team"])
    add(a.store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    a.tick()
    b.tick()
    assert "team" in a.owned and "team" not in b.owned
    assert len(a.transport.sent) == 1 and b.transport.sent == []
    a.stop()
    clock.set(utc(2026, 12, 11, 9, 0, 1))
    b.tick()
    assert "team" in b.owned and len(b.transport.sent) == 1
    b.abandon()


def test_unbinding_mid_run_waits_and_hands_over_without_a_duplicate(home, clock):
    gate, entered = threading.Event(), threading.Event()

    class Slow(FakeTransport):
        def send(self, body, msg_id, hook=None, *, window=None):
            entered.set()
            gate.wait(5)
            return super().send(body, msg_id, hook, window=window)

    a = make_engine(Store(home, clock), Slow(), name="a", session="s1", groups=["team"])
    b = make_engine(Store(home, clock), name="b", session="s2", groups=["team"])
    add(a.store)
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    ticker = threading.Thread(target=a.tick)
    ticker.start()
    assert entered.wait(5)
    unbound = threading.Thread(target=a.unbind, args=("team",))
    unbound.start()
    time.sleep(0.2)
    assert unbound.is_alive()  # waiting for the delivery in flight
    gate.set()
    ticker.join(5)
    unbound.join(5)
    assert "team" not in a.bound and "team" not in a.owned
    b.tick()
    assert "team" in b.owned
    assert len(a.transport.sent) == 1 and b.transport.sent == []
    assert [r["state"] for r in runs(a.store)] == ["sent"]
    b.abandon()


def test_without_delivery_nothing_is_claimed_until_a_session_can_take_it(home, clock):
    from agent_cron.transport import NullTransport
    blind = make_engine(Store(home, clock), NullTransport("no socket"), name="a", groups=["team"])
    add(blind.store, catchup="once")
    clock.set(utc(2026, 12, 12, 12, 0))
    blind.tick()
    assert blind.owned == {} and runs(blind.store) == []
    seeing = make_engine(Store(home, clock), name="b", session="s2", groups=["team"])
    seeing.tick()
    (r,) = runs(seeing.store)
    assert r["state"] == "skipped" and r["missed"]["count"] == 3
    assert seeing.transport.sent == []
    seeing.abandon()


def test_private_group_and_bindings_persist_per_session(home, clock):
    store = Store(home, clock)
    a = make_engine(store, name="a", session="sess1")
    assert a.default_group == "session-sess1" and "session-sess1" in a.bound
    a.bind("Shared")
    assert a.default_group == "shared"
    with pytest.raises(StoreError):
        a.unbind("session-sess1")
    a.stop()
    again = make_engine(Store(home, clock), name="a2", session="sess1")
    assert "shared" in again.bound
    other = make_engine(Store(home, clock), name="b", session="sess2")
    assert "shared" not in other.bound
    again.unbind("shared")
    assert again.default_group == "session-sess1"
    again.abandon()
    other.abandon()


def test_prompt_size_and_empty_prompts_are_refused(store):
    from agent_cron.store import MAX_PROMPT_BYTES
    with pytest.raises(StoreError, match="limit"):
        add(store, prompt="é" * (MAX_PROMPT_BYTES // 2 + 1))
    with pytest.raises(StoreError, match="empty"):
        add(store, prompt="   \n")
    big = add(store, name="big", prompt="x" * (MAX_PROMPT_BYTES - 10))
    assert big["prompt_chars"] == MAX_PROMPT_BYTES - 10


def test_a_short_hiccup_on_a_fast_job_sends_the_latest_on_time(store, clock, eng):
    add(store, name="minutely", expr="* * * * *")  # skip by default
    clock.set(utc(2026, 12, 10, 8, 1, 1))
    eng.tick()
    clock.set(utc(2026, 12, 10, 8, 3, 30))  # the next tick came 2.5 minutes late
    eng.tick()
    assert len(eng.transport.sent) == 2
    r = runs(store)[0]
    assert (r["kind"], r["scheduled_for"][11:16]) == ("scheduled", "08:03")
    assert r["missed"] == {"from": "2026-12-10T08:02:00.000000Z", "count": 1, "capped": False}
    assert "(1 earlier scheduled run since 2026-12-10 08:02 UTC was missed.)" in eng.transport.sent[1][1]
