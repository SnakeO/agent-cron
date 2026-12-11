"""Antigravity (agy) transport, discovery, store-path migration, and end-to-end MCP delivery."""

from __future__ import annotations

import json
import os
import stat
import sys
import time
from datetime import datetime
from pathlib import Path

import anyio
import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from agent_cron import paths, transport
from agent_cron.engine import identity_from_env
from agent_cron.transport import (
    AGY_MAX_CHARS,
    AgyTransport,
    MaybeSent,
    NotSent,
    NullTransport,
    UnixTransport,
    fallback_agy_conversation,
    from_env,
    parse_lsof_agy,
)
from conftest import HAS_UNIX

CONV_A = "63c27e92-fcd8-49e6-85d2-9fe1fdead633"
CONV_B = "11111111-2222-3333-4444-555555555555"
CONV_C = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

needs_posix = pytest.mark.skipif(os.name != "posix", reason="executable script helper requires POSIX")


def make_fake_agentapi(tmp_path: Path, out_file: Path, *, exit_code: int = 0, sleep_s: float = 0.0,
                       stderr_msg: str = "") -> Path:
    script = tmp_path / "fake-agentapi"
    body = f"""#!{sys.executable}
import json, sys, time
if {sleep_s!r}:
    time.sleep({sleep_s!r})
with open({str(out_file)!r}, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"argv": sys.argv[1:]}}) + "\\n")
if {stderr_msg!r}:
    sys.stderr.write({stderr_msg!r} + "\\n")
sys.exit({exit_code!r})
"""
    script.write_text(body, encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return script


def test_parse_lsof_agy_prefers_conversations_and_brain_over_presence():
    sample = "\n".join([
        "p17421",
        "fcwd",
        "n/Users/demo/project",
        "f12",
        f"n/Users/demo/.gemini/antigravity-cli/presence/{CONV_B}.lock",
        "f18",
        f"n/Users/demo/.gemini/antigravity-cli/conversations/{CONV_A}.db-shm",
        "f19",
        f"n/Users/demo/.gemini/antigravity-cli/brain/{CONV_A}/.system_generated",
    ])
    cwd, cid = parse_lsof_agy(sample)
    assert cwd == "/Users/demo/project"
    assert cid == CONV_A


def test_parse_lsof_agy_falls_back_to_presence_lock():
    sample = "\n".join([
        "p99",
        "fcwd",
        "n/tmp/work",
        "f7",
        f"n/Users/demo/.gemini/antigravity-cli/presence/{CONV_B}.lock",
    ])
    cwd, cid = parse_lsof_agy(sample)
    assert cwd == "/tmp/work"
    assert cid == CONV_B


def test_fallback_agy_conversation_uses_cwd_and_locks(tmp_path):
    data = tmp_path / "agy-data"
    (data / "cache").mkdir(parents=True)
    (data / "presence").mkdir(parents=True)
    (data / "cache" / "last_conversations.json").write_text(
        json.dumps({"/work/alpha": CONV_A, "/work/beta": CONV_B}),
        encoding="utf-8",
    )
    lock_a = data / "presence" / f"{CONV_A}.lock"
    lock_b = data / "presence" / f"{CONV_B}.lock"
    lock_a.write_text("", encoding="utf-8")
    lock_b.write_text("", encoding="utf-8")
    os.utime(lock_a, (1000, 1000))
    os.utime(lock_b, (2000, 2000))

    env = {"AGY_DATA_DIR": str(data)}
    assert fallback_agy_conversation("/work/alpha", env) == (CONV_A, "/work/alpha")
    assert fallback_agy_conversation("/work/other", env) == (CONV_B, "/work/other")
    assert fallback_agy_conversation(None, env) == (CONV_B, "/work/beta")


@needs_posix
def test_agy_transport_send_and_errors(tmp_path):
    out = tmp_path / "calls.jsonl"
    fake = make_fake_agentapi(tmp_path, out)
    t = AgyTransport(fake, CONV_A, pinned=True)
    assert t.available is True
    assert t.kind == "agy-agentapi"
    assert t.session_id == CONV_A
    assert t.describe()["conversation_id"] == CONV_A

    assert t.send("[agent-cron team/a run 1]\n\nHello agy.", "msg-1") == []
    records = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines()]
    assert records == [{"argv": ["send-message", "--title=agent-cron", CONV_A, "[agent-cron team/a run 1]\n\nHello agy."]}]

    # Too large -> NotSent before running agentapi
    with pytest.raises(NotSent, match="too large"):
        t.send("x" * (AGY_MAX_CHARS + 1), "msg-2")
    assert len(out.read_text(encoding="utf-8").splitlines()) == 1

    # Missing binary -> NotSent
    missing = AgyTransport(tmp_path / "does-not-exist", CONV_A, pinned=True)
    assert missing.available is False
    with pytest.raises(NotSent, match="not found"):
        missing.send("hi", "msg-3")

    # Non-zero exit -> MaybeSent (never auto-replayed)
    fail_dir = tmp_path / "fail"
    fail_dir.mkdir()
    bad = make_fake_agentapi(fail_dir, tmp_path / "fail.jsonl", exit_code=1, stderr_msg="boom")
    t_fail = AgyTransport(bad, CONV_A, pinned=True)
    with pytest.raises(MaybeSent, match="exited 1: boom"):
        t_fail.send("hi", "msg-4")

    # Timeout -> MaybeSent
    slow_dir = tmp_path / "slow"
    slow_dir.mkdir()
    slow = make_fake_agentapi(slow_dir, tmp_path / "slow.jsonl", sleep_s=2.0)
    t_slow = AgyTransport(slow, CONV_A, pinned=True, send_timeout=0.1)
    with pytest.raises(MaybeSent, match="timed out"):
        t_slow.send("hi", "msg-5")


@needs_posix
def test_agy_transport_follows_live_conversation_changes(tmp_path, monkeypatch):
    out = tmp_path / "calls.jsonl"
    fake = make_fake_agentapi(tmp_path, out)
    current = {"conv": CONV_A}

    def fake_inspect(pid):
        assert pid == 4242
        return 1, "agy", "/tmp/proj", current["conv"]

    monkeypatch.setattr(transport, "inspect_pid_agy", fake_inspect)
    t = AgyTransport(fake, CONV_A, pinned=False, agy_pid=4242)
    t.send("first", "m1")
    current["conv"] = CONV_C
    t.send("second", "m2")

    records = [json.loads(line)["argv"] for line in out.read_text(encoding="utf-8").splitlines()]
    assert [r[2] for r in records] == [CONV_A, CONV_C]
    assert t.conversation_id == CONV_C and t.session_id == CONV_C


@needs_posix
def test_from_env_precedence_between_claude_and_agy(tmp_path, monkeypatch):
    fake = make_fake_agentapi(tmp_path, tmp_path / "out.jsonl")
    monkeypatch.setattr(transport, "find_agy_ancestor", lambda: (7777, "/tmp/proj", CONV_B))

    # Explicit empty env disables host probing by default
    assert isinstance(from_env({}), NullTransport)

    # Claude socket wins when both Claude socket and AGY vars are present
    if HAS_UNIX:
        t = from_env({
            "CLAUDE_CODE_MESSAGING_SOCKET": "/tmp/claude.sock",
            "AGY_CONVERSATION_ID": CONV_A,
            "AGENTAPI_BIN": str(fake),
        })
        assert isinstance(t, UnixTransport)

    # Explicit AGENT_CRON_HOST=agy overrides Claude socket
    t = from_env({
        "AGENT_CRON_HOST": "agy",
        "CLAUDE_CODE_MESSAGING_SOCKET": "/tmp/claude.sock",
        "AGY_CONVERSATION_ID": CONV_A,
        "AGENTAPI_BIN": str(fake),
    })
    assert isinstance(t, AgyTransport) and t.available and t.conversation_id == CONV_A

    # CLAUDE_CODE_SESSION_ID alone selects Claude (NullTransport without socket), never falls through to agy
    t = from_env({"CLAUDE_CODE_SESSION_ID": "abc", "AGENTAPI_BIN": str(fake)}, probe_host=True)
    assert isinstance(t, NullTransport) and "Claude Code" in t.reason

    # Probing finds the agy ancestor when no Claude vars are set
    t = from_env({"AGENTAPI_BIN": str(fake)}, probe_host=True)
    assert isinstance(t, AgyTransport) and t.available and t.conversation_id == CONV_B and t.agy_pid == 7777


@needs_posix
def test_identity_uses_agy_session_id(tmp_path):
    fake = make_fake_agentapi(tmp_path, tmp_path / "out.jsonl")
    t = AgyTransport(fake, CONV_A, pinned=True)
    ident = identity_from_env({}, transport=t)
    assert ident.session == CONV_A
    assert ident.private_group == "session-63c27e92fcd8"


def test_paths_home_precedence_and_legacy_store_fallback(tmp_path, monkeypatch):
    data_root = tmp_path / "data"
    monkeypatch.setattr(paths.platformdirs, "user_data_dir", lambda app, **kw: str(data_root / app))

    # Fresh install defaults to agent-cron
    assert paths.home({}) == data_root / "agent-cron"

    # Existing legacy claude-cron store is reused automatically until agent-cron/cron.db exists
    legacy_db = data_root / "claude-cron" / "cron.db"
    legacy_db.parent.mkdir(parents=True)
    legacy_db.write_text("", encoding="utf-8")
    assert paths.home({}) == data_root / "claude-cron"

    # Explicit CLAUDE_CRON_HOME and AGENT_CRON_HOME override auto-detection, with AGENT_CRON_HOME winning
    assert paths.home({"CLAUDE_CRON_HOME": str(tmp_path / "c")}) == tmp_path / "c"
    assert paths.home({
        "CLAUDE_CRON_HOME": str(tmp_path / "c"),
        "AGENT_CRON_HOME": str(tmp_path / "a"),
    }) == tmp_path / "a"

    # Once agent-cron/cron.db exists, it takes precedence over legacy
    new_db = data_root / "agent-cron" / "cron.db"
    new_db.parent.mkdir(parents=True)
    new_db.write_text("", encoding="utf-8")
    assert paths.home({}) == data_root / "agent-cron"


@needs_posix
def test_agy_engine_and_mcp_stdio_end_to_end(tmp_path):
    out = tmp_path / "agy-delivered.jsonl"
    fake = make_fake_agentapi(tmp_path, out)
    clock_file = tmp_path / "clock.txt"
    clock_file.write_text(str(datetime.fromisoformat("2026-12-10T08:59:58+00:00").timestamp()), encoding="utf-8")

    env = {
        "AGENT_CRON_HOME": str(tmp_path / "home"),
        "AGENT_CRON_TICK": "0.1",
        "AGENT_CRON_TEST_CLOCK_FILE": str(clock_file),
        "AGY_CONVERSATION_ID": CONV_A,
        "AGENTAPI_BIN": str(fake),
    }

    async def main():
        params = StdioServerParameters(command=sys.executable, args=["-m", "agent_cron", "mcp"], env=env)
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()

                async def call(tool, **args):
                    res = await s.call_tool(tool, args)
                    text = "".join(c.text for c in res.content if getattr(c, "text", None))
                    assert not res.is_error, text
                    return json.loads(text)

                st = await call("status")
                me = st["this_session"]
                assert me["private_group"] == "session-63c27e92fcd8"
                assert me["delivery"]["transport"] == "agy-agentapi"
                assert me["delivery"]["available"] is True
                assert me["delivery"]["conversation_id"] == CONV_A

                await call("add", name="ping", prompt="Run the check.", cron="0 9 * * *", timezone="UTC")
                run = await call("run_now", job="ping")
                assert run["state"] == "sent"

                clock_file.write_text(
                    str(datetime.fromisoformat("2026-12-10T09:00:01+00:00").timestamp()), encoding="utf-8"
                )
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    if out.exists() and len(out.read_text(encoding="utf-8").splitlines()) >= 2:
                        break
                    await anyio.sleep(0.05)

    anyio.run(main)
    delivered = [json.loads(line)["argv"] for line in out.read_text(encoding="utf-8").splitlines()]
    assert len(delivered) == 2
    assert delivered[0][:3] == ["send-message", "--title=agent-cron", CONV_A]
    assert delivered[0][3].startswith("[agent-cron session-63c27e92fcd8/ping run 1, manual,")
    assert delivered[1][:3] == ["send-message", "--title=agent-cron", CONV_A]
    assert delivered[1][3].startswith("[agent-cron session-63c27e92fcd8/ping run 2, scheduled 2026-12-10 09:00 UTC]")
