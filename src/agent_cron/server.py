"""`agent-cron mcp`: the stdio MCP server for scheduled prompts."""

from __future__ import annotations

import logging
import os
import signal
import sys
from collections.abc import Mapping
from contextlib import ExitStack
from contextvars import ContextVar
from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from . import __version__, paths, schedule, status
from .clock import Clock, FileClock, SystemClock
from .engine import DEFAULT_GRACE, DEFAULT_RETRY, DEFAULT_TICK, Engine, identity_from_env
from .schedule import ScheduleError
from .store import Store, StoreError
from .transport import CodexTransport, HOST_ENV, Transport, from_env

log = logging.getLogger("agent_cron")

INSTRUCTIONS = """\
agent-cron runs scheduled prompts into this session (Claude Code, Codex or Antigravity). A due job arrives as a message
from "agent-cron" that starts with a header like "[agent-cron team/daily-report run 42, scheduled 2026-12-10 09:00 CST]",
followed by the job's prompt: do what it asks. When you finish, you may record the outcome with
report(run_id, status, result).

Jobs live in groups. This session has a private group of its own; named groups (bind_group, or AGENT_CRON_GROUP in
the environment) are shared across Claude Code, Codex and Antigravity sessions, and exactly one session at a time fires each
group. Only groups this session has bound can be changed from here; status shows every group. Every change to a job
is kept: revisions(job) shows what it said at each revision, who changed it and when.

Schedules are five-field cron in an IANA time zone (this machine's by default), or a one-shot ISO 8601 time with an
offset. Unsent prompts expire five minutes after the scheduled time or manual request, even with catch-up "once".
Expired runs are recorded as skipped. Only the latest occurrence can be delivered after downtime.
"""


def _env_get(env: Mapping[str, str], *names: str) -> str | None:
    for name in names:
        val = env.get(name)
        if val is not None and val != "":
            return val
    return None


def _env_float(env: Mapping[str, str], *names: str, default: float) -> float:
    raw = _env_get(env, *names)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def make_engine(env: Mapping[str, str] | None = None, *, transport: Transport | None = None) -> Engine:
    explicit = env is not None
    effective = os.environ if env is None else env
    clock_file = _env_get(effective, "AGENT_CRON_TEST_CLOCK_FILE", "CLAUDE_CRON_TEST_CLOCK_FILE")
    clock: Clock = FileClock(clock_file) if clock_file else SystemClock()
    store = Store(base=paths.home(effective), clock=clock)
    if transport is None:
        transport = from_env(effective if explicit else None)
    ident = identity_from_env(effective, transport=transport)
    return Engine(store, transport, ident, clock,
                  tick=_env_float(effective, "AGENT_CRON_TICK", "CLAUDE_CRON_TICK", default=DEFAULT_TICK),
                  grace=_env_float(effective, "AGENT_CRON_GRACE", "CLAUDE_CRON_GRACE", default=DEFAULT_GRACE),
                  retry=_env_float(effective, "AGENT_CRON_RETRY", "CLAUDE_CRON_RETRY", default=DEFAULT_RETRY))


def build_server(current: ContextVar[Engine]) -> MCPServer:
    server = MCPServer("agent-cron", instructions=INSTRUCTIONS, version=__version__)

    def fail(e: Exception):
        raise ToolError(str(e)) from e

    def bound() -> list[str]:
        return sorted(current.get().bound)

    def need_bound(group: str) -> str:
        group = schedule.check_group(group)
        if group not in current.get().bound:
            raise ToolError(f'this session hasn\'t bound group "{group}"; bind_group("{group}") first')
        return group

    def mine(ref: str) -> dict:
        engine = current.get()
        try:
            job = engine.store.resolve(ref, groups=bound(), default_group=engine.default_group)
        except (StoreError, ScheduleError) as e:
            fail(e)
        need_bound(job["group"])
        return job

    @server.tool()
    def add(name: str, prompt: str, cron: str | None = None, at: str | None = None, timezone: str | None = None,
            group: str | None = None, catchup: Literal["once", "skip"] | None = None, enabled: bool = True,
            note: str | None = None, meta: dict[str, Any] | None = None) -> dict:
        """Add a scheduled prompt. Give `cron` (five fields, e.g. "41 * * * *") or `at` (one-shot ISO 8601 with an
        offset, e.g. "2026-12-24T09:00-06:00"). `timezone` is an IANA name (default: this machine's). `group`
        defaults to this session's default group. The prompt is stored and sent verbatim."""
        engine = current.get()
        try:
            g = need_bound(group) if group else engine.default_group
            sched = schedule.make(cron=cron, at=at, tz=timezone)
            job = engine.store.add_job(g, name, prompt, sched, catchup=catchup, enabled=enabled, note=note, meta=meta,
                                       by=engine.actor())
        except (StoreError, ScheduleError) as e:
            fail(e)
        engine.wake()
        return job

    @server.tool()
    def update(job: str, expected_revision: int | None = None, prompt: str | None = None, cron: str | None = None,
               at: str | None = None, timezone: str | None = None, catchup: Literal["once", "skip"] | None = None,
               name: str | None = None, note: str | None = None, meta: dict[str, Any] | None = None,
               enabled: bool | None = None) -> dict:
        """Change a job (id, "group/name", or name). Pass `expected_revision` (from list) so a change made in the
        meantime is refused instead of overwritten. Any change bumps the revision and cancels unsent runs."""
        engine = current.get()
        cur = mine(job)
        changes: dict = {}
        try:
            if cron is not None or at is not None or timezone is not None:
                if cron is not None and at is not None:
                    raise ScheduleError("give cron or at, not both")
                tz = timezone or cur["timezone"]
                if cron is not None:
                    changes["schedule"] = schedule.make(cron=cron, tz=tz)
                elif at is not None:
                    changes["schedule"] = schedule.make(at=at, tz=tz)
                elif cur["kind"] == "cron":
                    changes["schedule"] = schedule.make(cron=cur["cron"], tz=tz)
                else:
                    changes["schedule"] = schedule.make(at=cur["at"], tz=tz)
            for key, value in (("prompt", prompt), ("catchup", catchup), ("name", name), ("enabled", enabled)):
                if value is not None:
                    changes[key] = value
            if note is not None:
                changes["note"] = note
            if meta is not None:
                changes["meta"] = meta
            out = engine.store.update_job(cur["id"], changes, expected_revision=expected_revision, by=engine.actor())
        except (StoreError, ScheduleError) as e:
            fail(e)
        engine.wake()
        return out

    @server.tool()
    def remove(job: str, expected_revision: int | None = None) -> dict:
        """Delete a job. Its unsent runs are cancelled; its run history and version history stay."""
        engine = current.get()
        cur = mine(job)
        try:
            return {"removed": engine.store.remove_job(cur["id"], expected_revision=expected_revision,
                                                       by=engine.actor())}
        except StoreError as e:
            fail(e)

    @server.tool()
    def pause(job: str) -> dict:
        """Stop a job firing until resume. Unsent scheduled runs are cancelled."""
        engine = current.get()
        cur = mine(job)
        try:
            return engine.store.update_job(cur["id"], {"enabled": False}, by=engine.actor())
        except StoreError as e:
            fail(e)

    @server.tool()
    def resume(job: str) -> dict:
        """Start a paused job again from its next future time (what was missed while paused isn't sent)."""
        engine = current.get()
        cur = mine(job)
        try:
            out = engine.store.update_job(cur["id"], {"enabled": True}, by=engine.actor())
        except StoreError as e:
            fail(e)
        engine.wake()
        return out

    @server.tool()
    def run_now(job: str, retry_of: int | None = None, idempotency_key: str | None = None) -> dict:
        """Send a job's prompt now, as a manual run that leaves the schedule alone. `retry_of` names a run to
        send again (for one marked "unknown"); `idempotency_key` makes a repeated call return the first run."""
        engine = current.get()
        cur = mine(job)
        try:
            run = engine.run_now(cur["id"], retry_of=retry_of, idempotency_key=idempotency_key)
        except StoreError as e:
            fail(e)
        if run["state"] == "pending":
            run["note"] = ("waiting: " + (engine.transport.reason or "another session fires this group and will "
                                          "send it on its next tick"))
        return run

    @server.tool(name="list")
    def list_jobs(group: str | None = None, include_prompts: bool = False) -> dict:
        """Jobs in this session's bound groups (or one `group`; "*" for every group). Full prompts only on
        request, and only for bound groups."""
        engine = current.get()
        try:
            if group == "*":
                groups = None
            elif group:
                groups = [schedule.check_group(group)]
            else:
                groups = bound()
            jobs = engine.store.list_jobs(groups, include_prompt=include_prompts)
        except (StoreError, ScheduleError) as e:
            fail(e)
        if include_prompts:
            for j in jobs:
                if j["group"] not in engine.bound:
                    j.pop("prompt", None)
        last = engine.store.last_runs()
        for j in jobs:
            j["last_run"] = last.get(j["id"])
        return {"jobs": jobs, **engine.groups_info()}

    @server.tool(name="status")
    def status_tool(runs: int = 10) -> dict:
        """Delivery health, this session's groups, every group's owner and subscribers, next due times and
        recent runs."""
        engine = current.get()
        snap = status.build(engine.store, runs=max(0, min(runs, 200)))
        snap["this_session"] = engine.describe()
        return snap

    @server.tool()
    def bind_group(name: str, make_default: bool = True) -> dict:
        """Subscribe this session to a named group: it can then manage the group's jobs, and fires them while no
        other session holds the group. Remembered for this session id across restarts."""
        try:
            return current.get().bind(name, make_default=make_default)
        except (StoreError, ScheduleError) as e:
            fail(e)

    @server.tool()
    def unbind_group(name: str) -> dict:
        """Stop serving a named group (another subscriber takes over firing it)."""
        try:
            return current.get().unbind(name)
        except (StoreError, ScheduleError) as e:
            fail(e)

    @server.tool()
    def report(run_id: int, status: Literal["ok", "failed", "skipped"], result: str = "") -> dict:
        """Record how a delivered run went (optional). Dashboards show this instead of "sent"."""
        try:
            return current.get().store.report(run_id, status, result, groups=bound())
        except StoreError as e:
            fail(e)

    @server.tool()
    def history(job: str | None = None, group: str | None = None, limit: int = 20) -> dict:
        """Recent runs, newest first: one job's, one group's, or those of this session's bound groups. Each run
        has the job revision it fired under; revisions(job) shows what the job said at that revision."""
        engine = current.get()
        try:
            if job:
                cur = engine.store.resolve(job, groups=bound(), default_group=engine.default_group)
                runs = engine.store.history(job_id=cur["id"], limit=limit)
            elif group:
                runs = engine.store.history(groups=[schedule.check_group(group)], limit=limit)
            else:
                runs = engine.store.history(groups=bound(), limit=limit)
        except (StoreError, ScheduleError) as e:
            fail(e)
        return {"runs": runs}

    @server.tool()
    def revisions(job: str, limit: int = 20, include_prompts: bool = False) -> dict:
        """A job's version history, newest first: every add, update, rename, pause, resume and remove, each with
        its revision, when, who changed it (via, instance, session), the schedule fields and the fields that
        changed since the entry before. Use it to see what a job said when a run fired (history gives each run's
        revision) or what another session changed. `job` is an id, "group/name" or a bare name, as elsewhere;
        removed jobs keep their history, so look one up by its id or group/name (an old name finds a renamed job).
        include_prompts adds each revision's full prompt and a unified diff against the one before, for groups this
        session has bound (others show the same entries without prompt text, as list does). Entries with
        "recorded": false are changes an older agent-cron made without keeping history."""
        engine = current.get()
        try:
            found = engine.store.find_history(job, groups=bound(), default_group=engine.default_group)
            show = include_prompts and found["group"] in engine.bound
            out = engine.store.job_revisions(found["id"], limit=limit, include_prompts=show)
        except (StoreError, ScheduleError) as e:
            fail(e)
        if include_prompts and not show:
            out["prompts_hidden"] = (f'prompts are shown only for groups this session has bound: '
                                     f'bind_group("{found["group"]}") to see them')
        return out

    return server


def _exit_on_term() -> None:
    """Treat SIGTERM like the end of stdin, so the lock, the status socket and the instance row are cleaned up."""
    try:
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    except (ValueError, OSError, AttributeError):
        pass


def _route_codex_calls(server: MCPServer, current: ContextVar[Engine], cleanup: ExitStack) -> None:
    """Bind each tool call to its thread. Its scheduler stays active between calls until stdio closes."""
    engines: dict[str, Engine] = {}

    async def route_thread(ctx, call_next):
        if ctx.method != "tools/call":
            return await call_next(ctx)
        meta = (ctx.params or {}).get("_meta") or {}
        turn = meta.get("x-codex-turn-metadata") or {}
        thread_id = meta.get("threadId") or (turn.get("thread_id") if isinstance(turn, dict) else None)
        if not isinstance(thread_id, str):
            return {"isError": True, "content": [{"type": "text", "text": "Missing Codex thread ID in tool metadata"}]}
        thread_id = thread_id.lower()
        if thread_id not in engines:
            try:
                transport = CodexTransport(os.environ.get("CODEX_CLI_PATH") or "codex", thread_id)
            except ValueError as e:
                return {"isError": True, "content": [{"type": "text", "text": str(e)}]}
            engine = make_engine(transport=transport)
            engine.start()
            cleanup.callback(engine.stop)
            engines[thread_id] = engine
        token = current.set(engines[thread_id])
        try:
            return await call_next(ctx)
        finally:
            current.reset(token)

    server.middleware.append(route_thread)


def main() -> None:
    level = (_env_get(os.environ, "AGENT_CRON_LOG_LEVEL", "CLAUDE_CRON_LOG_LEVEL") or "WARNING").upper()
    logging.basicConfig(stream=sys.stderr, level=level, format="agent-cron %(levelname)s %(message)s")
    _exit_on_term()
    current = ContextVar[Engine]("agent_cron_engine")
    server = build_server(current)
    with ExitStack() as cleanup:
        if os.environ.get(HOST_ENV, "").strip().lower() == "codex":
            _route_codex_calls(server, current, cleanup)
        else:
            engine = make_engine()
            engine.start()
            cleanup.callback(engine.stop)
            current.set(engine)
            if not engine.transport.available:
                log.warning("delivery unavailable: %s", engine.transport.reason)
        server.run("stdio")
