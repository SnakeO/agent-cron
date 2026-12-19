"""Time sources. Everything that schedules takes a Clock, so tests can move time freely."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc
MAX_AGE = timedelta(minutes=5)


class Clock:
    def now(self) -> datetime:
        """The current time, timezone-aware, in UTC."""
        raise NotImplementedError

    def wait(self, seconds: float, event: threading.Event | None = None) -> bool:
        """Sleep up to `seconds` of real time; returns True if `event` was set meanwhile."""
        if event is None:
            time.sleep(max(0.0, seconds))
            return False
        return event.wait(max(0.0, seconds))


class Expired(Exception):
    """The delivery deadline passed before any bytes were written."""


class DeliveryWindow:
    def __init__(self, clock: Clock, scheduled_for: datetime):
        self.clock = clock
        self.deadline = scheduled_for + MAX_AGE

    def check(self) -> None:
        if self.clock.now() > self.deadline:
            raise Expired("delivery window exceeded five minutes")


class SystemClock(Clock):
    def now(self) -> datetime:
        return datetime.now(UTC)


class FakeClock(Clock):
    """A clock that only moves when told to (in-process tests)."""

    def __init__(self, start: datetime):
        self._now = start.astimezone(UTC)
        self._lock = threading.Lock()

    def now(self) -> datetime:
        with self._lock:
            return self._now

    def set(self, when: datetime) -> None:
        with self._lock:
            self._now = when.astimezone(UTC)

    def advance(self, seconds: float = 0, **kw) -> datetime:
        with self._lock:
            self._now = self._now + timedelta(seconds=seconds, **kw)
            return self._now


class FileClock(Clock):
    """Reads the time (epoch seconds) from a file on every call, so tests can steer other processes' clocks.
    While the file is being replaced (Windows refuses to open it for a moment) it keeps the last time it read."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._last: datetime | None = None

    def now(self) -> datetime:
        for _ in range(20):
            try:
                self._last = datetime.fromtimestamp(float(self.path.read_text().strip()), UTC)
                return self._last
            except (OSError, ValueError):
                time.sleep(0.005)
        return self._last or datetime.now(UTC)


def iso(dt: datetime | None) -> str | None:
    """Fixed-width UTC text that sorts in time order: 2026-12-10T14:41:00.000000Z."""
    if dt is None:
        return None
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_iso(text: str | None) -> datetime | None:
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        raise ValueError(f"time without a UTC offset: {text!r}")
    return dt.astimezone(UTC)
