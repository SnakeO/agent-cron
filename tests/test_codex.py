import json
import os
import subprocess
import sys
from datetime import datetime

import anyio
import pytest

from agent_cron.transport import CodexTransport, MaybeSent, NotSent
from test_mcp_stdio import run_session, set_clock

FIRST = "019aaaaa-abcd-7000-8000-000000000001"
SECOND = "019aaaaa-abcd-7000-8000-000000000002"


def test_queue_failure_semantics(monkeypatch):
    def unsupported(*args, **kwargs):
        return subprocess.CompletedProcess(args, 1)

    monkeypatch.setattr(subprocess, "run", unsupported)
    transport = CodexTransport(sys.executable, FIRST)
    assert not transport.available
    with pytest.raises(NotSent, match="does not support"):
        transport.send("hello", "1")

    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: subprocess.CompletedProcess(a, 0))
    transport = CodexTransport(sys.executable, FIRST)
    monkeypatch.setattr(subprocess, "run", unsupported)
    with pytest.raises(MaybeSent, match="exited 1"):
        transport.send("hello", "2")

    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired("codex", 30)

    monkeypatch.setattr(subprocess, "run", timeout)
    with pytest.raises(MaybeSent, match="timed out"):
        transport.send("hello", "3")


@pytest.mark.skipif(os.name != "posix", reason="fake Codex CLI uses a shebang")
def test_codex_threads_over_stdio(tmp_path):
    calls = tmp_path / "calls"
    cli = tmp_path / "codex"
    cli.write_text(f"#!{sys.executable}\nimport json, sys\n"
                   "if sys.argv[1:] != ['queue', '--help']:\n"
                   f"    with open({str(calls)!r}, 'a') as f: print(json.dumps(sys.argv[1:]), file=f)\n")
    cli.chmod(0o755)
    clock = tmp_path / "clock"
    set_clock(clock, datetime.fromisoformat("2026-12-10T08:59:58+00:00"))
    env = {"AGENT_CRON_HOME": str(tmp_path / "home"), "AGENT_CRON_HOST": "codex", "CODEX_CLI_PATH": str(cli),
           "AGENT_CRON_TEST_CLOCK_FILE": str(clock), "AGENT_CRON_TICK": "0.1"}

    async def body(session, _client):
        async def call(tool, meta, **kwargs):
            result = await session.call_tool(tool, kwargs, meta=meta)
            assert not result.is_error, result.content
            return json.loads(result.content[0].text)

        for meta in ({}, {"threadId": "not-a-uuid"}):
            assert (await session.call_tool("status", {}, meta=meta)).is_error
        a = {"threadId": FIRST}
        b = {"x-codex-turn-metadata": {"thread_id": SECOND}}
        for meta, tid in [(a, FIRST), (b, SECOND)]:
            me = (await call("status", meta))["this_session"]
            assert me["private_group"] == f"codex-{tid}"
            assert me["session"] == tid
            assert me["delivery"]["available"]
            assert me["delivery"]["transport"] == "codex-queue"

        await call("add", a, name="ping", prompt="First thread.\nSecond line.", cron="0 9 * * *", timezone="UTC")
        assert (await call("list", b))["jobs"] == []
        await call("add", b, name="ping", prompt="Second thread.", cron="0 10 * * *", timezone="UTC")
        assert (await call("run_now", b, job="ping"))["state"] == "sent"
        set_clock(clock, datetime.fromisoformat("2026-12-10T09:00:01+00:00"))
        with anyio.fail_after(10):
            while len(calls.read_text().splitlines()) < 2:
                await anyio.sleep(0.05)
        manual, scheduled = [json.loads(line) for line in calls.read_text().splitlines()]
        assert manual[:4] == ["queue", "--thread", SECOND, "--message"]
        assert "Second thread." in manual[4]
        assert scheduled[:4] == ["queue", "--thread", FIRST, "--message"]
        assert "scheduled 2026-12-10 09:00 UTC" in scheduled[4]
        assert "First thread.\nSecond line." in scheduled[4]
        set_clock(clock, datetime.fromisoformat("2026-12-10T10:05:01+00:00"))
        with anyio.fail_after(10):
            while True:
                history = (await call("history", b, job="ping"))["runs"]
                if history[0]["kind"] != "manual":
                    break
                await anyio.sleep(0.05)
        assert history[0]["state"] == "skipped"
        assert len(calls.read_text().splitlines()) == 2

    run_session(env, body)
