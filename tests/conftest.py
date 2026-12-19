from __future__ import annotations

import os
import shutil
import socket
import tempfile
from datetime import datetime

import pytest

from agent_cron.clock import UTC, FakeClock
from agent_cron.engine import Engine, Identity
from agent_cron.store import Store
from agent_cron.transport import MaybeSent, NotSent, Transport

HAS_UNIX = hasattr(socket, "AF_UNIX") and os.name != "nt"
needs_unix = pytest.mark.skipif(not HAS_UNIX, reason="needs Unix domain sockets")


class SimulatedCrash(BaseException):
    """Stands for the process dying at a given point (BaseException, so nothing on the way catches it)."""


def crash_at(point: str):
    def hook(p: str) -> None:
        if p == point:
            raise SimulatedCrash(point)
    return hook


class FakeTransport(Transport):
    """In-memory delivery: records every body sent; `mode` picks a failure."""

    kind = "fake"

    def __init__(self, mode: str = "ok", statuses=None):
        self.available = True
        self.mode = mode
        self.statuses = list(statuses or [])
        self.sent: list[tuple[str, str]] = []
        self.calls = 0

    def send(self, body, msg_id, hook=None, *, window=None):
        self.calls += 1
        if self.mode == "notsent":
            raise NotSent("the session's socket isn't there")
        if hook:
            hook("connected")
        if window:
            window.check()
        if self.mode == "maybesent":
            raise MaybeSent("connection reset while writing")
        if hook:
            hook("mid_write")
        self.sent.append((msg_id, body))
        if hook:
            hook("written")
        return list(self.statuses)


def utc(*args) -> datetime:
    return datetime(*args, tzinfo=UTC)


@pytest.fixture
def clock():
    return FakeClock(utc(2026, 12, 10, 8, 0, 0))


@pytest.fixture
def home(tmp_path):
    return tmp_path / "home"


@pytest.fixture
def store(home, clock):
    return Store(home, clock)


def make_engine(store, transport=None, *, name="a", session="s1", groups=(), grace=300.0, hook=None, start=True):
    ident = Identity(instance_id=f"inst-{name}", pid=os.getpid(), session=session,
                     private_group=f"session-{session}", env_groups=list(groups))
    eng = Engine(store, transport or FakeTransport(), ident, store.clock, tick=0.05, grace=grace, retry=0.0, hook=hook)
    if start:
        eng.start(thread=False)
    return eng


@pytest.fixture
def short_dir():
    """A short directory for Unix sockets (macOS caps socket paths near 104 bytes)."""
    base = "/tmp" if os.path.isdir("/tmp") else None
    d = tempfile.mkdtemp(prefix="ccr-", dir=base)
    yield d
    shutil.rmtree(d, ignore_errors=True)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """Tests never see the real session's endpoint (or any agent-cron / claude-cron setting from outside)."""
    for name in list(os.environ):
        if name.startswith(("CLAUDE_CODE_", "CLAUDE_CRON_", "AGENT_CRON_", "AGY_")) or name == "AGENTAPI_BIN":
            monkeypatch.delenv(name, raising=False)
