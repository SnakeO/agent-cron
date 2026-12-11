"""When jobs are due: five-field cron in an IANA time zone, or a one-shot instant.

Cron expressions are matched against local wall-clock time in the job's zone, then turned into UTC:
- a local time that doesn't exist (the hour skipped when clocks spring forward) is skipped;
- a local time that happens twice (the hour repeated when clocks fall back) fires once, the first time.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter
from croniter import CroniterError

from .clock import UTC, parse_iso

ALIASES = {"@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly"}
# Enough to walk past any DST fold without looping forever on an expression that never matches.
MAX_STEPS = 10_000
# A schedule whose occurrences are at least this far apart counts as "daily or slower" (a DST day has 23 hours).
DAILY = timedelta(hours=23)
COUNT_CAP = 5_000


class ScheduleError(ValueError):
    pass


@dataclass(frozen=True)
class Schedule:
    kind: str  # "cron" or "once"
    tz: str
    cron: str | None = None
    at: datetime | None = None  # UTC, one-shots only

    @property
    def zone(self) -> ZoneInfo:
        return zone(self.tz)

    def describe(self) -> str:
        if self.kind == "once":
            return f"once at {self.at.astimezone(self.zone).isoformat(timespec='minutes')}"
        return f"cron {self.cron} ({self.tz})"


def zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError) as e:
        raise ScheduleError(f"unknown time zone {name!r} (use an IANA name such as America/Chicago or UTC)") from e


def local_tz_name() -> str:
    """This machine's IANA zone name, best effort; "UTC" when it can't be told."""
    tz = os.environ.get("TZ", "").lstrip(":")
    if tz:
        try:
            ZoneInfo(tz)
            return tz
        except (ZoneInfoNotFoundError, ValueError, OSError):
            pass
    if os.name == "posix":
        try:
            target = os.path.realpath("/etc/localtime")
            if "zoneinfo/" in target:
                name = target.split("zoneinfo/", 1)[1]
                ZoneInfo(name)
                return name
        except (OSError, ZoneInfoNotFoundError, ValueError):
            pass
        try:
            name = Path("/etc/timezone").read_text().strip()
            if name:
                ZoneInfo(name)
                return name
        except (OSError, ZoneInfoNotFoundError, ValueError):
            pass
    return "UTC"


def check_cron(expr: str) -> str:
    expr = " ".join((expr or "").split())
    if not expr:
        raise ScheduleError("empty cron expression")
    if expr.startswith("@"):
        if expr.lower() not in ALIASES:
            raise ScheduleError(f"unsupported cron alias {expr!r} (use one of {', '.join(sorted(ALIASES))})")
        return expr.lower()
    if len(expr.split(" ")) != 5:
        raise ScheduleError(f"cron needs exactly five fields (minute hour day month weekday): {expr!r}")
    try:
        croniter(expr, datetime(2026, 1, 1))
    except (CroniterError, ValueError, KeyError) as e:
        raise ScheduleError(f"bad cron expression {expr!r}: {e}") from e
    return expr


def parse_at(text: str) -> datetime:
    """A one-shot instant: ISO 8601 with a UTC offset (2026-12-24T09:00:00-06:00 or ...Z)."""
    try:
        return parse_iso(text.strip())
    except (ValueError, AttributeError) as e:
        raise ScheduleError(f"one-shot time must be ISO 8601 with an offset, e.g. 2026-12-24T09:00-06:00: {text!r}") from e


def make(*, cron: str | None = None, at: str | datetime | None = None, tz: str | None = None) -> Schedule:
    if (cron is None) == (at is None):
        raise ScheduleError("give exactly one of cron or at")
    tz = tz or local_tz_name()
    zone(tz)
    if cron is not None:
        sched = Schedule(kind="cron", tz=tz, cron=check_cron(cron))
        if next_after(sched, datetime(2000, 1, 1, tzinfo=UTC)) is None:
            raise ScheduleError(f"cron expression {cron!r} never fires")
        return sched
    when = at if isinstance(at, datetime) else parse_at(at)
    if when.tzinfo is None:
        raise ScheduleError("one-shot time needs a UTC offset")
    return Schedule(kind="once", tz=tz, at=when.astimezone(UTC))


def to_utc(local: datetime, tz: ZoneInfo) -> datetime | None:
    """A naive local wall time in `tz` as UTC; None if that local time doesn't exist. A repeated local time maps
    to its first instant (fold=0)."""
    u = local.replace(tzinfo=tz, fold=0).astimezone(UTC)
    if u.astimezone(tz).replace(tzinfo=None) != local:
        return None
    return u


def _local(t: datetime, tz: ZoneInfo) -> datetime:
    return t.astimezone(tz).replace(tzinfo=None)


def next_after(s: Schedule, t: datetime) -> datetime | None:
    """The first occurrence strictly after `t` (UTC), or None."""
    if s.kind == "once":
        return s.at if s.at > t else None
    tz = s.zone
    try:
        it = croniter(s.cron, _local(t, tz))
        for _ in range(MAX_STEPS):
            u = to_utc(it.get_next(datetime), tz)
            if u is not None and u > t:
                return u
    except CroniterError:
        return None
    return None


def latest_at_or_before(s: Schedule, t: datetime) -> datetime | None:
    """The last occurrence at or before `t` (UTC), or None."""
    if s.kind == "once":
        return s.at if s.at <= t else None
    tz = s.zone
    try:
        it = croniter(s.cron, _local(t, tz) + timedelta(microseconds=1))
        for _ in range(MAX_STEPS):
            u = to_utc(it.get_prev(datetime), tz)
            if u is not None and u <= t:
                return u
    except CroniterError:
        return None
    return None


def count_between(s: Schedule, start: datetime, end: datetime, cap: int = COUNT_CAP) -> tuple[int, bool]:
    """How many occurrences fall in [start, end]; (count, capped)."""
    if end < start:
        return 0, False
    if s.kind == "once":
        return (1 if start <= s.at <= end else 0), False
    n = 0
    cur = start - timedelta(microseconds=1)
    while True:
        nxt = next_after(s, cur)
        if nxt is None or nxt > end:
            return n, False
        n += 1
        if n >= cap:
            return n, True
        cur = nxt


def default_catchup(s: Schedule, now: datetime) -> str:
    """"once" for daily or slower schedules and one-shots, "skip" for anything faster."""
    if s.kind == "once":
        return "once"
    times = []
    cur = now
    for _ in range(40):
        cur = next_after(s, cur)
        if cur is None:
            break
        times.append(cur)
    gaps = [b - a for a, b in zip(times, times[1:])]
    if not gaps:
        return "once"
    return "once" if min(gaps) >= DAILY else "skip"


_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def check_name(name: str, what: str = "name") -> str:
    name = (name or "").strip()
    if not _NAME.match(name):
        raise ScheduleError(f"{what} must be 1 to 64 letters, digits, '.', '_' or '-', starting with a letter or "
                            f"digit: {name!r}")
    return name


def check_group(name: str) -> str:
    """Group names are case-insensitive (they name lock files, and Windows file names are)."""
    return check_name(name, "group").lower()
