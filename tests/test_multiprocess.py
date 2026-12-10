"""Group coordination across real processes: one firer per group, independent groups, failover after a kill."""

import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import pytest

from claude_cron import schedule
from claude_cron.clock import UTC, FileClock
from claude_cron.locks import FileLock
from claude_cron.store import Store

HERE = Path(__file__).parent
HELPER = HERE / "proc_engine.py"


def set_clock(path: Path, when: datetime) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(str(when.timestamp()))
    for _ in range(200):  # Windows refuses the replace while another process has the file open
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            time.sleep(0.01)
    os.replace(tmp, path)


def at(h, m, s=0):
    return datetime(2026, 12, 10, h, m, s, tzinfo=UTC)


class Procs:
    def __init__(self, tmp: Path):
        self.home = tmp / "home"
        self.clock = tmp / "clock.txt"
        self.out = tmp / "out.jsonl"
        self.procs: dict[str, subprocess.Popen] = {}
        self.pids: dict[str, int] = {}  # the engines' own pids (not a Windows venv launcher's)
        set_clock(self.clock, at(8, 59, 30))
        self.store = Store(self.home, FileClock(self.clock))

    def spawn(self, name: str, groups: str) -> subprocess.Popen:
        env = {**os.environ, "PYTHONPATH": str(HERE)}
        p = subprocess.Popen([sys.executable, str(HELPER), str(self.home), groups, str(self.clock), str(self.out), name],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        word, pid = p.stdout.readline().split()
        assert word == "ready"
        self.procs[name] = p
        self.pids[name] = int(pid)
        return p

    def kill(self, name: str) -> None:
        """Kill the engine itself, no cleanup (TerminateProcess on Windows)."""
        os.kill(self.pids[name], getattr(signal, "SIGKILL", signal.SIGTERM))
        self.procs[name].wait(10)

    def lines(self) -> list[dict]:
        if not self.out.exists():
            return []
        return [json.loads(x) for x in self.out.read_text().splitlines() if x.strip()]

    def wait_lines(self, n: int, timeout: float = 10.0) -> list[dict]:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            got = self.lines()
            if len(got) >= n:
                time.sleep(0.4)  # long enough for any duplicate to show up
                return self.lines()
            time.sleep(0.05)
        return self.lines()

    def owners(self, group: str) -> list[str]:
        return [i["id"] for i in self.store.instances() if group in i["owner_of"] and not i["ended_at"]]

    def close(self):
        for p in self.procs.values():
            if p.poll() is None:
                try:
                    p.stdin.close()
                    p.wait(5)
                except Exception:
                    p.kill()
                    p.wait(5)


@pytest.fixture
def procs(tmp_path):
    p = Procs(tmp_path)
    yield p
    p.close()


def every_minute(store, group, name="tick"):
    store.add_job(group, name, f"prompt for {name}", schedule.make(cron="* * * * *", tz="UTC"))


def test_lock_is_exclusive_across_processes(tmp_path):
    path = tmp_path / "x.lock"
    code = ("import os, sys; from claude_cron.locks import FileLock; l = FileLock(sys.argv[1]); "
            "print('locked' if l.try_acquire() else 'busy', os.getpid(), flush=True); sys.stdin.read()")
    child = subprocess.Popen([sys.executable, "-c", code, str(path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             text=True)
    try:
        word, pid = child.stdout.readline().split()
        assert word == "locked"
        mine = FileLock(path)
        assert not mine.try_acquire()
        os.kill(int(pid), getattr(signal, "SIGKILL", signal.SIGTERM))  # the OS frees it, even on a crash
        child.wait(10)
        end = time.monotonic() + 5
        while not mine.try_acquire() and time.monotonic() < end:
            time.sleep(0.05)
        assert mine.held
        other = FileLock(path)
        assert not other.try_acquire()  # a second open in the same process can't take it either
        mine.release()
        assert other.try_acquire()
        other.release()
    finally:
        if child.poll() is None:
            child.kill()


def test_simultaneous_subscribers_fire_each_occurrence_once(procs):
    every_minute(procs.store, "shared")
    for name in ("a", "b", "c"):
        procs.spawn(name, "shared")
    time.sleep(0.5)
    owners = procs.owners("shared")
    assert len(owners) == 1
    for i, minute in enumerate((0, 1, 2), start=1):
        set_clock(procs.clock, at(9, minute, 1))
        got = procs.wait_lines(i)
        assert len(got) == i, got
    heads = [x["head"] for x in procs.lines()]
    assert len(set(heads)) == 3
    assert len({x["pid"] for x in procs.lines()}) == 1
    runs = procs.store.history(limit=20)
    assert sorted(r["state"] for r in runs) == ["sent"] * 3


def test_independent_groups_fire_separately(procs):
    every_minute(procs.store, "g1", "one")
    every_minute(procs.store, "g2", "two")
    procs.spawn("a", "g1")
    procs.spawn("b", "g2")
    set_clock(procs.clock, at(9, 0, 1))
    got = procs.wait_lines(2)
    by_pid = {x["pid"]: x["head"] for x in got}
    assert len(got) == 2
    assert "g1/one" in by_pid[procs.pids["a"]] and "g2/two" in by_pid[procs.pids["b"]]


def test_failover_after_the_owner_is_killed(procs):
    every_minute(procs.store, "shared")
    procs.spawn("a", "shared")
    procs.spawn("b", "shared")
    set_clock(procs.clock, at(9, 0, 1))
    first = procs.wait_lines(1)
    assert len(first) == 1
    victim, survivor = ("a", "b") if first[0]["pid"] == procs.pids["a"] else ("b", "a")
    assert first[0]["pid"] == procs.pids[victim]
    procs.kill(victim)
    set_clock(procs.clock, at(9, 1, 1))
    got = procs.wait_lines(2)
    assert len(got) == 2, got
    assert got[1]["pid"] == procs.pids[survivor]
    assert len({x["head"] for x in got}) == 2
