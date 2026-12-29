"""The `agent-cron` command (also installed as `claude-cron`).

    agent-cron mcp                          the stdio MCP server (started by Claude Code, Codex or Antigravity)
    agent-cron status [--json] [--prompts]  read-only snapshot (schema "agent-cron.status/1")
    agent-cron list [--group G] [--json]
    agent-cron history [JOB] [--group G] [--limit N] [--json]
    agent-cron revisions JOB [--prompts] [--limit N] [--json]   a job's version history, newest first
    agent-cron add --group G --name N (--cron EXPR | --at TIME) [--prompt TEXT | --prompt-file F | --prompt-stdin]
                   [--tz ZONE] [--catchup once|skip] [--note TEXT] [--meta JSON] [--disabled] [--upsert] [--json]
    agent-cron remove|pause|resume JOB      (JOB: id or group/name)
    agent-cron home                         where the store lives
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from . import __version__, paths, schedule, status
from .clock import SystemClock
from .engine import AGY_SESSION_ENV, SESSION_ENV
from .schedule import ScheduleError
from .store import NotFound, Store, StoreError


def _print_json(obj) -> None:
    sys.stdout.write(json.dumps(obj, indent=2, ensure_ascii=False) + "\n")


def _text_status(snap: dict) -> str:
    out = [f"agent-cron {snap['version']}  store: {snap['store']['path']}"]
    d = snap["delivery"]
    out.append(f"delivery: {'available' if d['available'] else 'unavailable'} "
               f"({d['live_instances']} live server{'s' if d['live_instances'] != 1 else ''})"
               + (f" - {d['reason']}" if d.get("reason") else ""))
    for g in snap["groups"]:
        owner = f"owner pid {g['owner']['pid']}" if g["owner"] else "no owner"
        out.append(f"group {g['name']}: {g['enabled_jobs']}/{g['jobs']} jobs active, {g['subscribers']} "
                   f"subscriber(s), {owner}, next {g['next_due'] or '-'}")
    for j in snap["jobs"]:
        last = j.get("last_run")
        lo = f"{last['outcome']} (run {last['id']})" if last else "never run"
        state = "on" if j["enabled"] and not j["finished"] else ("done" if j["finished"] else "paused")
        out.append(f"  [{j['id']}] {j['ref']}  {j['schedule']}  {state}  next {j['next_due_local'] or '-'}  last {lo}")
    return "\n".join(out)


def cmd_status(a) -> int:
    store = _ro_store_or_none()
    if store is None:
        snap = status.empty(paths.home(), SystemClock().now())
    else:
        snap = status.build(store, include_prompts=a.prompts, runs=a.runs)
    if a.json:
        _print_json(snap)
    else:
        print(_text_status(snap))
    return 0


def _ro_store_or_none() -> Store | None:
    if not paths.db_path(paths.home()).exists():
        return None
    return Store(readonly=True)


def cmd_list(a) -> int:
    store = _ro_store_or_none()
    jobs = [] if store is None else store.list_jobs([schedule.check_group(a.group)] if a.group else None,
                                                    include_prompt=a.prompts)
    if a.json:
        _print_json({"jobs": jobs})
    else:
        for j in jobs:
            print(f"[{j['id']}] {j['ref']}  {j['schedule']}  rev {j['revision']}  "
                  f"{'on' if j['enabled'] else 'paused'}  next {j['next_due_local'] or '-'}")
    return 0


def cmd_history(a) -> int:
    store = _ro_store_or_none()
    runs: list = []
    if store is not None:
        if a.job:
            job = store.resolve(a.job)
            runs = store.history(job_id=job["id"], limit=a.limit)
        else:
            runs = store.history(groups=[schedule.check_group(a.group)] if a.group else None, limit=a.limit)
    if a.json:
        _print_json({"runs": runs})
    else:
        for r in runs:
            print(f"run {r['id']}  {r['group']}/{r['job']}  {r['kind']}  {r['scheduled_for']}  {r['outcome']}")
    return 0


def _actor() -> dict:
    """Who changes a job from the command line, as its version history records it: the calling agent session,
    when there is one in the environment."""
    session = (os.environ.get(SESSION_ENV) or os.environ.get(AGY_SESSION_ENV) or "").strip() or None
    return {"via": "cli", "instance": None, "session": session, "transport": None}


def _when(text: str | None) -> str:
    return f"{text[:10]} {text[11:16]} UTC" if text else "time not recorded"


def _who(by: dict | None) -> str:
    if not by:
        return ""
    parts = [by.get("via") or "?"]
    if by.get("session"):
        parts.append(f"session {by['session']}")
    if by.get("transport"):
        parts.append(f"({by['transport']})")
    return "  by " + " ".join(parts)


def _text_revisions(out: dict) -> str:
    job = out["job"]
    state = f"now revision {job['revision']}" if job["exists"] else "removed"
    lines = [f"[{job['id']}] {job['ref']}  {state}  ({out['total']} entr{'y' if out['total'] == 1 else 'ies'}, "
             f"newest first)"]
    for e in out["revisions"]:
        if e["action"] == "unrecorded":
            first, last = e["revisions"]
            span = f"rev {first}" if first == last else f"rev {first}-{last}"
            lines.append(f"  {span:<9}{e['history_note']}")
            continue
        head = f"  rev {e['revision']:<5}{e['action']:<9}{_when(e['changed_at'])}{_who(e['changed_by'])}"
        if e.get("changed"):
            head += f"  changed: {', '.join(e['changed'])}"
        lines.append(head)
        if "schedule" in e:
            lines.append(f"           {e['schedule']}  {'on' if e['enabled'] else 'paused'}  catchup {e['catchup']}")
        if e.get("history_note"):
            lines.append(f"           {e['history_note']}")
        if e.get("prompt_diff"):
            lines += ["           " + ln for ln in e["prompt_diff"].splitlines()]
        elif "prompt" in e and e.get("compared_with") is None:
            lines += ["           | " + ln for ln in e["prompt"].splitlines()]
    return "\n".join(lines)


def cmd_revisions(a) -> int:
    store = _ro_store_or_none()
    if store is None:
        raise NotFound(f"no job {a.job!r}: there is no agent-cron store yet")
    found = store.find_history(a.job)
    out = store.job_revisions(found["id"], limit=a.limit, include_prompts=a.prompts)
    if a.json:
        _print_json(out)
    else:
        print(_text_revisions(out))
    return 0


def _read_prompt(a) -> str:
    given = [x for x in (a.prompt is not None, a.prompt_file is not None, a.prompt_stdin) if x]
    if len(given) != 1:
        raise StoreError("give exactly one of --prompt, --prompt-file or --prompt-stdin")
    if a.prompt is not None:
        return a.prompt
    if a.prompt_file is not None:
        return Path(a.prompt_file).read_text(encoding="utf-8")
    return sys.stdin.read()


def cmd_add(a) -> int:
    sched = schedule.make(cron=a.cron, at=a.at, tz=a.tz)
    meta = json.loads(a.meta) if a.meta else None
    if meta is not None and not isinstance(meta, dict):
        raise StoreError("--meta must be a JSON object")
    prompt = _read_prompt(a)
    store = Store()
    if a.upsert:
        job, action = store.upsert_job(a.group, a.name, prompt, sched, catchup=a.catchup,
                                       enabled=False if a.disabled else None, note=a.note, meta=meta, by=_actor())
    else:
        job = store.add_job(a.group, a.name, prompt, sched, catchup=a.catchup, enabled=not a.disabled,
                            note=a.note, meta=meta, by=_actor())
        action = "created"
    if a.json:
        _print_json({"action": action, "job": job})
    else:
        print(f"{action}: [{job['id']}] {job['ref']} rev {job['revision']}, next {job['next_due_local'] or '-'}")
    return 0


def _job_cmd(a, fn) -> int:
    store = Store()
    job = store.resolve(a.job)
    out = fn(store, job)
    print(json.dumps(out, ensure_ascii=False) if a.json else f"{a.cmd}: [{out['id']}] {out['ref']}")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="agent-cron",
                                description="Scheduled prompts for Claude Code, Codex and Antigravity (agy) sessions.")
    p.add_argument("--version", action="version", version=f"agent-cron {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("mcp", help="run the stdio MCP server (Claude Code, Codex or Antigravity starts this)")
    s = sub.add_parser("install-omp", help="install the OMP receiver and macOS login service")
    s.add_argument("--check", action="store_true", help="check installation and launchd state without changes")
    sub.add_parser("home", help="print where the store lives")
    sub.add_parser("version", help="print the version")

    s = sub.add_parser("status", help="read-only snapshot of every group, job and recent run")
    s.add_argument("--json", action="store_true", help='versioned JSON (schema "agent-cron.status/1")')
    s.add_argument("--prompts", action="store_true", help="include full prompt bodies")
    s.add_argument("--runs", type=int, default=20, help="how many recent runs (default 20)")

    s = sub.add_parser("list", help="list jobs")
    s.add_argument("--group")
    s.add_argument("--prompts", action="store_true")
    s.add_argument("--json", action="store_true")

    s = sub.add_parser("history", help="recent runs")
    s.add_argument("job", nargs="?")
    s.add_argument("--group")
    s.add_argument("--limit", type=int, default=20)
    s.add_argument("--json", action="store_true")

    s = sub.add_parser("revisions", help="a job's version history, newest first (removed jobs too)")
    s.add_argument("job", help="id or group/name (a removed job's too)")
    s.add_argument("--prompts", action="store_true",
                   help="each revision's full prompt and a diff against the one before")
    s.add_argument("--limit", type=int, default=20)
    s.add_argument("--json", action="store_true")

    s = sub.add_parser("add", help="add a job (or update it with --upsert)")
    s.add_argument("--group", required=True)
    s.add_argument("--name", required=True)
    s.add_argument("--cron")
    s.add_argument("--at", help="one-shot ISO 8601 time with an offset")
    s.add_argument("--tz", help="IANA time zone (default: this machine's)")
    s.add_argument("--prompt")
    s.add_argument("--prompt-file")
    s.add_argument("--prompt-stdin", action="store_true")
    s.add_argument("--catchup", choices=["once", "skip"])
    s.add_argument("--note")
    s.add_argument("--meta", help="a JSON object kept with the job")
    s.add_argument("--disabled", action="store_true")
    s.add_argument("--upsert", action="store_true", help="update the job with this group and name if it exists")
    s.add_argument("--json", action="store_true")

    for name in ("remove", "pause", "resume"):
        s = sub.add_parser(name, help=f"{name} a job")
        s.add_argument("job", help="id or group/name")
        s.add_argument("--json", action="store_true")

    a = p.parse_args(argv)
    try:
        if a.cmd == "mcp":
            from .server import main as serve
            serve()
            return 0
        if a.cmd == "install-omp":
            from .omp import install
            install(check=a.check)
            return 0
        if a.cmd == "home":
            print(paths.home())
            return 0
        if a.cmd == "version":
            print(__version__)
            return 0
        if a.cmd == "status":
            return cmd_status(a)
        if a.cmd == "list":
            return cmd_list(a)
        if a.cmd == "history":
            return cmd_history(a)
        if a.cmd == "revisions":
            return cmd_revisions(a)
        if a.cmd == "add":
            return cmd_add(a)
        if a.cmd == "remove":
            return _job_cmd(a, lambda st, j: st.remove_job(j["id"], by=_actor()))
        if a.cmd == "pause":
            return _job_cmd(a, lambda st, j: st.update_job(j["id"], {"enabled": False}, by=_actor()))
        if a.cmd == "resume":
            return _job_cmd(a, lambda st, j: st.update_job(j["id"], {"enabled": True}, by=_actor()))
    except (StoreError, ScheduleError, ValueError, OSError) as e:
        print(f"agent-cron: {e}", file=sys.stderr)
        return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
