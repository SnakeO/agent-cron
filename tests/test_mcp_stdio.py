"""The MCP server over real stdio: tools, errors, delivery to a fake session, and a scheduled fire."""

import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import anyio
import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from agent_cron import schedule
from agent_cron.store import Store
from conftest import HAS_UNIX

TOOLS = {"add", "update", "remove", "pause", "resume", "run_now", "list", "status", "bind_group", "unbind_group",
         "report", "history", "revisions"}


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


class Client:
    def __init__(self, session: ClientSession):
        self.s = session

    async def call(self, _tool, **args):
        res = await self.s.call_tool(_tool, args)
        text = "".join(c.text for c in res.content if getattr(c, "text", None))
        if res.is_error:
            raise ToolFailed(text)
        return json.loads(text)


class ToolFailed(Exception):
    pass


def run_session(env: dict, body):
    params = StdioServerParameters(command=sys.executable, args=["-m", "agent_cron", "mcp"], env=env)

    async def main():
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return await body(s, Client(s))

    return anyio.run(main)


@pytest.fixture
def env(tmp_path):
    clock = tmp_path / "clock.txt"
    set_clock(clock, datetime.fromisoformat("2026-12-10T08:59:58+00:00"))
    return {"AGENT_CRON_HOME": str(tmp_path / "home"), "AGENT_CRON_TICK": "0.1",
            "CLAUDE_CODE_SESSION_ID": "0f0e0d0c-aaaa-bbbb-cccc-1234567890ab",
            "AGENT_CRON_TEST_CLOCK_FILE": str(clock)}


def test_tools_end_to_end(env, tmp_path, short_dir):
    peer = None
    if HAS_UNIX:
        from fakepeer import FakePeer
        peer = FakePeer(short_dir)
        env = {**env, "CLAUDE_CODE_MESSAGING_SOCKET": peer.path, "CLAUDE_CODE_MESSAGING_TOKEN": "tok"}

    async def body(s, c):
        names = {t.name for t in (await s.list_tools()).tools}
        assert names == TOOLS

        st = await c.call("status")
        me = st["this_session"]
        assert me["private_group"] == "session-0f0e0d0caaaa"
        assert me["delivery"]["available"] is HAS_UNIX
        if not HAS_UNIX:
            assert me["delivery"]["reason"]

        mine = await c.call("add", name="daily", prompt="Morning check.\nAll of it.", cron="0 9 * * *",
                            timezone="UTC")
        assert mine["group"] == "session-0f0e0d0caaaa" and mine["revision"] == 1

        with pytest.raises(ToolFailed, match="hasn't bound"):
            await c.call("add", name="x", prompt="p", cron="0 9 * * *", group="team")
        bound = await c.call("bind_group", name="team")
        assert bound["default_group"] == "team"
        team = await c.call("add", name="weekly", prompt="Weekly sum-up.", cron="0 10 * * 1", timezone="UTC")
        assert team["group"] == "team" and team["catchup"] == "once"
        with pytest.raises(ToolFailed, match="five fields"):
            await c.call("add", name="bad", prompt="p", cron="* * *")

        listed = await c.call("list")
        assert {j["ref"] for j in listed["jobs"]} == {"session-0f0e0d0caaaa/daily", "team/weekly"}
        assert all("prompt" not in j for j in listed["jobs"])
        full = await c.call("list", include_prompts=True)
        assert {j["prompt"] for j in full["jobs"]} == {"Morning check.\nAll of it.", "Weekly sum-up."}

        with pytest.raises(ToolFailed, match="revision"):
            await c.call("update", job="team/weekly", expected_revision=7, prompt="nope")
        upd = await c.call("update", job="weekly", expected_revision=1, prompt="Weekly sum-up, v2.")
        assert upd["revision"] == 2

        run = await c.call("run_now", job="weekly")
        assert run["kind"] == "manual"
        if HAS_UNIX:
            assert run["state"] == "sent"
            assert peer.wait(1)
            assert peer.bodies()[0].startswith("[agent-cron team/weekly run ")
            assert "Weekly sum-up, v2." in peer.bodies()[0]
            assert peer.tokens == ["tok"]
        else:
            assert run["state"] == "pending" and "waiting" in run["note"]

        rep = await c.call("report", run_id=run["id"], status="ok", result="done and checked")
        assert rep["outcome"] == "ok"
        hist = await c.call("history", job="team/weekly")
        assert hist["runs"][0]["report"]["status"] == "ok"

        paused = await c.call("pause", job="daily")
        assert paused["enabled"] is False
        resumed = await c.call("resume", job="daily")
        assert resumed["enabled"] is True

        if HAS_UNIX:
            # The server's own engine fires a scheduled job once the (test) clock reaches it
            set_clock(Path(env["AGENT_CRON_TEST_CLOCK_FILE"]), datetime.fromisoformat("2026-12-10T09:00:01+00:00"))
            assert await anyio.to_thread.run_sync(peer.wait, 2, 5.0)
            assert peer.bodies()[1].startswith("[agent-cron session-0f0e0d0caaaa/daily run ")
            assert peer.bodies()[1].split("\n\n", 1)[1].startswith("Morning check.\nAll of it.\n")

        await c.call("unbind_group", name="team")
        listed = await c.call("list")
        assert [j["ref"] for j in listed["jobs"]] == ["session-0f0e0d0caaaa/daily"]
        with pytest.raises(ToolFailed, match="hasn't bound"):
            await c.call("update", job="team/weekly", prompt="not mine now")
        everything = await c.call("list", group="*", include_prompts=True)
        other = [j for j in everything["jobs"] if j["group"] == "team"]
        assert other and "prompt" not in other[0]  # prompts only for bound groups

        removed = await c.call("remove", job="daily")
        assert removed["removed"]["name"] == "daily"
        st = await c.call("status", runs=5)
        assert st["schema"] == "agent-cron.status/1"
        return True

    try:
        assert run_session(env, body)
    finally:
        if peer:
            peer.close()


def test_bindings_survive_a_restart_of_the_server(env):
    async def first(s, c):
        await c.call("bind_group", name="ops")
        return True

    async def second(s, c):
        st = await c.call("status")
        return st["this_session"]

    run_session(env, first)
    me = run_session(env, second)
    assert "ops" in me["bound"] and me["bound"]["ops"] == "tool"


def test_env_group_is_bound_and_default(env):
    async def body(s, c):
        job = await c.call("add", name="j", prompt="p", cron="0 9 * * *", timezone="UTC")
        return job, (await c.call("status"))["this_session"]

    job, me = run_session({**env, "AGENT_CRON_GROUP": "Ops,extra"}, body)
    assert job["group"] == "ops" and me["bound"]["ops"] == me["bound"]["extra"] == "env" and me["default_group"] == "ops"


def test_legacy_claude_cron_group_env_still_works(env):
    async def body(s, c):
        return (await c.call("status"))["this_session"]

    me = run_session({**env, "CLAUDE_CRON_GROUP": "legacy"}, body)
    assert me["bound"]["legacy"] == "env" and me["default_group"] == "legacy"


def test_revisions_tool_and_who_may_see_prompts(env):
    # A job in a group this session never binds, changed from outside it
    other = Store(Path(env["AGENT_CRON_HOME"]))
    theirs = other.add_job("other", "secret", "Other words.", schedule.make(cron="0 9 * * *", tz="UTC"))
    other.update_job(theirs["id"], {"prompt": "Other words, v2."})

    async def body(s, c):
        await c.call("bind_group", name="team")
        await c.call("add", name="weekly", prompt="Line one.\nLine two.", cron="0 10 * * 1", timezone="UTC")
        await c.call("update", job="weekly", expected_revision=1, prompt="Line one.\nLine two, changed.",
                     cron="0 11 * * 1")
        with pytest.raises(ToolFailed, match="revision"):
            await c.call("update", job="weekly", expected_revision=1, prompt="stale")
        await c.call("pause", job="weekly")
        mine = await c.call("revisions", job="weekly", include_prompts=True)
        short = await c.call("revisions", job="team/weekly", limit=1)
        hidden = await c.call("revisions", job="other/secret", include_prompts=True)
        await c.call("remove", job="weekly")
        gone = await c.call("revisions", job="team/weekly")
        by_id = await c.call("revisions", job=str(mine["job"]["id"]))
        with pytest.raises(ToolFailed, match="no job"):
            await c.call("revisions", job="team/never")
        st = await c.call("status")
        return mine, short, hidden, gone, by_id, st

    mine, short, hidden, gone, by_id, st = run_session(env, body)

    assert [(e["revision"], e["action"]) for e in mine["revisions"]] == [(2, "paused"), (2, "updated"), (1, "created")]
    paused, updated, created = mine["revisions"]
    assert updated["changed"] == ["prompt", "cron"] and updated["compared_with"] == 1
    assert updated["schedule"] == "cron 0 11 * * 1 (UTC)" and paused["enabled"] is False
    assert updated["prompt"] == "Line one.\nLine two, changed."
    assert "-Line two.\n+Line two, changed." in updated["prompt_diff"]
    by = created["changed_by"]
    assert by["via"] == "mcp" and by["session"] == env["CLAUDE_CODE_SESSION_ID"] and by["instance"]
    assert "transport" in by and "prompts_hidden" not in mine
    assert short["total"] == 3 and len(short["revisions"]) == 1 and "prompt" not in short["revisions"][0]

    # Another group's history: every entry and what changed, but no prompt text (as list shows it)
    assert [e["action"] for e in hidden["revisions"]] == ["updated", "created"]
    assert hidden["revisions"][0]["changed"] == ["prompt"] and hidden["revisions"][0]["changed_by"] is None
    assert all("prompt" not in e and "prompt_diff" not in e for e in hidden["revisions"])
    assert 'bind_group("other")' in hidden["prompts_hidden"]

    # A removed job keeps its history, by group/name or by id
    assert gone["job"]["exists"] is False and gone["revisions"][0]["action"] == "removed"
    assert by_id["revisions"] == gone["revisions"]
    counts = {j["ref"]: j["revisions_recorded"] for j in st["jobs"]}
    assert counts == {"other/secret": 2}
