"""The status snapshot: one versioned JSON document for dashboards (`agent-cron status --json`) and the status tool.

Schema "agent-cron.status/1" (fields are only ever added within a schema version):

    schema, version, generated_at, home
    store:      {path, exists, schema_version}
    delivery:   {available, live_instances, reason}  whether any running session can take prompts now
    groups:     [{name, private, jobs, enabled_jobs, subscribers, owner, next_due}]
    instances:  [{id, pid, session, private_group, transport, transport_ok, version, bound, owner_of,
                  started_at, heartbeat_at, alive}]
    jobs:       [{id, group, name, ref, kind, cron, at, timezone, schedule, enabled, finished, catchup, revision,
                  next_due, next_due_local, last_scheduled, note, meta, prompt_chars, created_at, updated_at,
                  last_run, revisions_recorded, prompt (only when asked for)}]
                revisions_recorded: how many version history entries the job has (`agent-cron revisions JOB`)
    runs:       the newest runs, newest first: [{id, job_id, group, job, kind, revision, scheduled_for, missed,
                  state, msg_id, attempts, error, delivery, retry_of, created_at, sent_at, report, outcome}]

A run's `outcome` is the session's report ("ok", "failed", "skipped") when it sent one, else the delivery state.
"sent" means the prompt reached the session, never that the work was done.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from . import __version__, paths
from .clock import iso, parse_iso
from .store import NotFound, Store

SCHEMA = "agent-cron.status/1"
ALIVE_SECONDS = 90.0


def _alive(inst: dict, now: datetime, alive_seconds: float) -> bool:
    if inst.get("ended_at"):
        return False
    beat = parse_iso(inst.get("heartbeat_at"))
    return beat is not None and now - beat <= timedelta(seconds=alive_seconds)


def empty(home: Path, now: datetime) -> dict:
    return {
        "schema": SCHEMA, "version": __version__, "generated_at": iso(now), "home": str(home),
        "store": {"path": str(paths.db_path(home)), "exists": False, "schema_version": None},
        "delivery": {"available": False, "live_instances": 0,
                     "reason": "no agent-cron store yet: no session has started the server"},
        "groups": [], "instances": [], "jobs": [], "runs": [],
    }


def build(store: Store, *, include_prompts: bool = False, runs: int = 20, alive_seconds: float = ALIVE_SECONDS,
          prompt_groups: set[str] | None = None) -> dict:
    """The whole picture. `prompt_groups` limits which jobs' prompts are included when `include_prompts`."""
    now = store.now()
    try:
        jobs = store.list_jobs(include_prompt=include_prompts)
        last = store.last_runs()
        counts = store.revision_counts()
        instances = store.instances()
        known_groups = store.groups()
        recent = store.history(limit=runs) if runs > 0 else []
        schema_version = store.schema_version()
    except NotFound:
        return empty(store.base, now)

    live = []
    for inst in instances:
        inst["alive"] = _alive(inst, now, alive_seconds)
        if inst["alive"]:
            live.append(inst)
    for job in jobs:
        job["last_run"] = last.get(job["id"])
        job["revisions_recorded"] = counts.get(job["id"], 0)
        if include_prompts and prompt_groups is not None and job["group"] not in prompt_groups:
            job.pop("prompt", None)

    names = {g["name"]: g for g in known_groups}
    for job in jobs:
        names.setdefault(job["group"], {"name": job["group"], "private": job["group"].startswith("session-")})
    for inst in live:
        for g in inst["bound"]:
            names.setdefault(g, {"name": g, "private": g.startswith("session-")})
    groups = []
    for name in sorted(names):
        mine = [j for j in jobs if j["group"] == name]
        owner = next((i for i in live if name in i["owner_of"]), None)
        dues = sorted(j["next_due"] for j in mine if j["enabled"] and not j["finished"] and j["next_due"])
        groups.append({
            "name": name,
            "private": bool(names[name].get("private")),
            "jobs": len(mine),
            "enabled_jobs": sum(1 for j in mine if j["enabled"] and not j["finished"]),
            "subscribers": sum(1 for i in live if name in i["bound"]),
            "owner": {"instance": owner["id"], "pid": owner["pid"], "session": owner["session"]} if owner else None,
            "next_due": dues[0] if dues else None,
        })

    deliverable = [i for i in live if i["transport_ok"]]
    if deliverable:
        reason = None
    elif live:
        reason = "the running agent-cron servers have no messaging endpoint from Claude Code, Codex or Antigravity"
    else:
        reason = "no Claude Code, Codex or Antigravity session is running agent-cron right now; due jobs wait (catch-up rules apply)"
    return {
        "schema": SCHEMA,
        "version": __version__,
        "generated_at": iso(now),
        "home": str(store.base),
        "store": {"path": str(store.path), "exists": True, "schema_version": schema_version},
        "delivery": {"available": bool(deliverable), "live_instances": len(live), "reason": reason},
        "groups": groups,
        "instances": [i for i in instances if i["alive"] or not i.get("ended_at")],
        "jobs": jobs,
        "runs": recent,
    }
