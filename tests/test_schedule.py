from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from claude_cron import schedule
from claude_cron.clock import UTC
from claude_cron.schedule import ScheduleError, count_between, default_catchup, latest_at_or_before, next_after

CHI = ZoneInfo("America/Chicago")


def local(*args):
    return datetime(*args, tzinfo=CHI).astimezone(UTC)


def cron(expr, tz="America/Chicago"):
    return schedule.make(cron=expr, tz=tz)


def test_next_and_latest_are_strict_and_inclusive():
    s = cron("0 9 * * *")
    nine = local(2026, 12, 10, 9, 0)
    assert next_after(s, nine) == local(2026, 12, 11, 9, 0)
    assert next_after(s, nine - timedelta(seconds=1)) == nine
    assert latest_at_or_before(s, nine) == nine
    assert latest_at_or_before(s, nine - timedelta(microseconds=1)) == local(2026, 12, 9, 9, 0)


def test_spring_forward_skips_the_missing_local_time():
    # 2026-03-08 02:00 -> 03:00 in Chicago: 02:30 doesn't exist that day
    s = cron("30 2 * * *")
    assert next_after(s, local(2026, 3, 7, 3, 0)) == local(2026, 3, 9, 2, 30)
    hourly = cron("0 * * * *")
    one_am = local(2026, 3, 8, 1, 0)
    assert next_after(hourly, one_am) == local(2026, 3, 8, 3, 0)
    assert next_after(hourly, one_am) - one_am == timedelta(hours=1)


def test_fall_back_fires_a_repeated_local_time_once():
    # 2026-11-01 02:00 CDT -> 01:00 CST: 01:30 happens twice; only the first counts
    s = cron("30 1 * * *")
    first = next_after(s, local(2026, 10, 31, 12, 0))
    assert first == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)  # 01:30 CDT
    assert next_after(s, first) == datetime(2026, 11, 2, 7, 30, tzinfo=UTC)  # not 01:30 CST the same day
    hourly = cron("0 * * * *")
    start, end = datetime(2026, 11, 1, 5, 0, tzinfo=UTC), datetime(2026, 11, 1, 9, 0, tzinfo=UTC)
    # 00:00 CDT, 01:00 CDT, (01:00 CST skipped), 02:00 CST, 03:00 CST
    assert count_between(hourly, start, end) == (4, False)
    # In the second pass of the repeated hour, the latest occurrence is still the first 01:00
    assert latest_at_or_before(hourly, datetime(2026, 11, 1, 7, 30, tzinfo=UTC)) == datetime(2026, 11, 1, 6, 0,
                                                                                              tzinfo=UTC)


def test_leap_day_schedule():
    s = cron("0 9 29 2 *")
    assert next_after(s, local(2026, 3, 1, 0, 0)) == local(2028, 2, 29, 9, 0)


def test_long_downtime_count_is_capped():
    s = cron("*/5 * * * *", "UTC")
    start = datetime(2026, 1, 1, tzinfo=UTC)
    n, capped = count_between(s, start, start + timedelta(days=90))
    assert capped and n == schedule.COUNT_CAP
    assert count_between(s, start, start + timedelta(minutes=14)) == (3, False)


def test_default_catchup():
    now = local(2026, 12, 10, 8, 0)
    assert default_catchup(cron("0 9 * * *"), now) == "once"
    assert default_catchup(cron("0 9 * * 1"), now) == "once"
    assert default_catchup(cron("41 * * * *"), now) == "skip"
    assert default_catchup(cron("*/10 * * * *"), now) == "skip"
    # A daily job across a DST change (a 23-hour gap) is still daily
    assert default_catchup(cron("0 9 * * *"), local(2026, 3, 5, 0, 0)) == "once"
    assert default_catchup(schedule.make(at="2026-12-24T09:00-06:00"), now) == "once"


def test_make_rejects_bad_input():
    with pytest.raises(ScheduleError):
        schedule.make(cron="0 9 * * *", tz="Mars/Olympus")
    with pytest.raises(ScheduleError):
        schedule.make(cron="* * * * * *", tz="UTC")
    with pytest.raises(ScheduleError):
        schedule.make(cron="@reboot", tz="UTC")
    with pytest.raises(ScheduleError):
        schedule.make(cron="0 9 30 2 *", tz="UTC")  # never fires
    with pytest.raises(ScheduleError):
        schedule.make(at="2026-12-24T09:00", tz="UTC")  # no offset
    with pytest.raises(ScheduleError):
        schedule.make(tz="UTC")
    assert schedule.make(cron="@hourly", tz="UTC").cron == "@hourly"


def test_one_shot():
    s = schedule.make(at="2026-12-24T09:00:00-06:00")
    assert s.at == datetime(2026, 12, 24, 15, 0, tzinfo=UTC)
    assert next_after(s, s.at - timedelta(seconds=1)) == s.at
    assert next_after(s, s.at) is None
    assert latest_at_or_before(s, s.at) == s.at


def test_group_names():
    assert schedule.check_group("Ops") == "ops"
    for bad in ("", "a b", "../x", "-x", "x" * 65):
        with pytest.raises(ScheduleError):
            schedule.check_group(bad)


def test_local_tz_name_is_a_real_zone():
    ZoneInfo(schedule.local_tz_name())
