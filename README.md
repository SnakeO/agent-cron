# claude-cron

[![claude-cron: a cron job firing, its prompt landing in a Claude Code session, no expiry](docs/media/claude-cron.gif)](docs/media/claude-cron.mp4)

[Watch the 45 second overview](docs/media/claude-cron.mp4) (MP4, 1080p)

Scheduled prompts for Claude Code sessions. claude-cron is an MCP server for Claude Code: you give it a cron
expression (or a one-shot time) and a prompt, and at that time the prompt arrives in your session as a message, the
way a teammate's message would.

- **No approval hold.** Claude Code delivers a peer message straight into a session only when the sender is a
  process that session started itself. Every session starts its own claude-cron server, and each server only ever
  writes to its own parent, so its prompts arrive without an approval prompt. (A cron daemon or a LaunchAgent
  writing to the same socket would be held for approval.)
- **No expiry.** Jobs live in a SQLite store on disk until you remove them. A schedule set up months ago keeps
  firing.
- **Survives restarts.** Close the session, reboot, come back: the jobs are still there, and anything missed while
  nothing was running is handled by a clear catch-up rule instead of a flood or a silent gap.
- **Groups.** Jobs belong to a group. Each session has a private group, and sessions can share named groups;
  exactly one session fires each group at a time, and another takes over when it exits.

macOS and Linux are supported. Windows is best effort (see [Limitations](#limitations)).

## Install

```bash
claude mcp add claude-cron --scope user -- uvx --from git+https://github.com/SnakeO/claude-cron claude-cron mcp
```

Then start a new Claude Code session (a running session doesn't load servers added after it started). `/mcp`
should list `claude-cron` as connected.

For the command line (status for dashboards, adding jobs from scripts), also install the CLI on your PATH:

```bash
uv tool install git+https://github.com/SnakeO/claude-cron
claude-cron status
```

Both use the same store.

### Uninstall

```bash
claude mcp remove claude-cron --scope user
uv tool uninstall claude-cron          # if you installed the CLI
claude-cron home                       # prints the store folder; delete it to remove every job and its history
```

The store lives in `~/Library/Application Support/claude-cron` on macOS, `$XDG_DATA_HOME/claude-cron`
(`~/.local/share/claude-cron`) on Linux and `%LOCALAPPDATA%\claude-cron` on Windows. `CLAUDE_CRON_HOME` overrides it.

## How it works

```
Claude Code session A ──starts──▶ claude-cron (A) ─┐
Claude Code session B ──starts──▶ claude-cron (B) ─┼──▶ one SQLite store (jobs, runs, groups)
                                                   │    one lock file per group
claude-cron (A) holds group "team"'s lock ─────────┘
   at 09:00 it writes "[claude-cron team/standup run 7, ...]" + the prompt into session A only
```

Each server binds groups, then tries an exclusive, non-blocking OS file lock for each one (`flock` on macOS and
Linux, `msvcrt.locking` on Windows). The holder is that group's one firer; the others stand by. The OS releases the
lock when the holder exits or crashes, and a standby takes over within a tick (15 seconds).

A delivered prompt looks like this:

```
[claude-cron team/standup run 7, scheduled 2026-12-10 09:00 CST]

<your prompt, verbatim>

(Optional, when finished: claude-cron's report tool with run_id=7 and status ok, failed or skipped records the outcome.)
```

Prompts arrive even while the session is busy (mid-turn), the same way peer messages do.

## Groups

- **Private (default).** Each session gets a group of its own, named after Claude Code's session id
  (`session-0f0e0d0caaaa`). Jobs you add without naming a group go there and only that session fires them. A
  session that comes back with the same session id gets the same group back. If Claude Code doesn't pass a
  session id to its MCP servers, sessions share the named group `default` instead (`status` shows which:
  `this_session.session`).
- **Named groups.** `bind_group("team")` subscribes a session to a shared group (and makes it the default for new
  jobs). Bindings are remembered per session id. You can also bind groups for every session started from a given
  environment with `CLAUDE_CRON_GROUP=team` (comma-separated for several; the first is the default).
- A session can add, change, pause, run or remove only jobs in groups it has bound. Reading (`status`, `list` with
  `group="*"`, `history`) works across groups, but full prompts are shown only for bound groups.
- Groups keep sessions from stepping on each other. They are not a security boundary: every session runs as the
  same OS user and can bind any group.

## Schedules and catch-up

- **Cron:** five fields (`minute hour day month weekday`) or `@hourly`, `@daily`, `@weekly`, `@monthly`,
  `@yearly`, in an IANA time zone stored with the job (this machine's by default; pass `timezone` to choose).
- **One-shot:** `at` as ISO 8601 with an offset, e.g. `2026-12-24T09:00-06:00`. It fires once and is marked finished.
- **Daylight saving:** a local time that doesn't exist (the hour skipped in spring) is skipped; a local time that
  happens twice (the hour repeated in autumn) fires once, the first time.
- **On time** means delivered within 5 minutes of the scheduled time (`CLAUDE_CRON_GRACE`). Anything later
  (machine asleep, no session running) is **missed**, and the job's catch-up rule decides:
  - `once`: one prompt for the latest missed occurrence, with a note saying how many were missed and since when;
  - `skip`: nothing is sent; one `skipped` run records the gap; the job waits for its next time.
  - Default: `once` for daily or slower schedules and one-shots, `skip` for anything faster.
- **Long downtime:** months offline still means at most one catch-up per job, never one per missed minute.
- **Clock changes:** due times are stored in UTC and checked on wake and every tick. Each occurrence is recorded
  once, so a clock that steps backwards never repeats one.
- **Edits** bump the job's revision and cancel its runs that weren't sent yet; a run already sent keeps the revision
  it was sent with. Pass `expected_revision` to `update` so a change made in the meantime is refused, not overwritten.
- **Pause / resume:** resume continues from the next future time; what was missed while paused isn't sent.
- **`run_now`** sends a manual run right away and leaves the schedule alone.

## Delivery and outcomes

Each run goes `pending` (claimed) → `dispatching` (about to write) → `sent`. A run is `sent` once the message has
been written to the session; that means it reached the session, **not** that the work is done. If the session
reports back with `report(run_id, status, result)`, the run's `outcome` becomes `ok`, `failed` or `skipped`.

| state | meaning |
|---|---|
| `pending` | claimed, nothing written yet (retried until it can be sent, or replaced by a newer occurrence) |
| `dispatching` | being written right now |
| `sent` | written to the session |
| `held` / `refused` | the session answered with that status; never sent again |
| `unknown` | claude-cron failed or died while writing; it may or may not have arrived. Never replayed on its own: `run_now(job, retry_of=run_id)` sends it again on purpose |
| `skipped` | a missed occurrence under the `skip` rule |
| `cancelled` | dropped before sending (the job was edited, paused or removed) |
| `superseded` | a newer occurrence replaced it before it could be sent |

Only failures known to happen before any byte left (the session's socket missing, connection refused) are retried.

## Tools

| tool | what it does |
|---|---|
| `add(name, prompt, cron \| at, timezone?, group?, catchup?, enabled?, note?, meta?)` | add a job |
| `update(job, expected_revision?, prompt?, cron?, at?, timezone?, catchup?, name?, note?, meta?, enabled?)` | change a job |
| `remove(job, expected_revision?)` | delete a job (its history stays) |
| `pause(job)` / `resume(job)` | stop and restart a job |
| `run_now(job, retry_of?, idempotency_key?)` | send it now, apart from the schedule |
| `list(group?, include_prompts?)` | jobs in the bound groups (`group="*"` for all) |
| `status(runs?)` | delivery health, this session's groups, every group's owner and subscribers, next due, recent runs |
| `bind_group(name, make_default?)` / `unbind_group(name)` | subscribe to or leave a named group |
| `report(run_id, status, result?)` | record a run's outcome: `ok`, `failed` or `skipped` |
| `history(job?, group?, limit?)` | recent runs, newest first |

`job` is an id, `group/name`, or a bare name (looked up in the default group, then the other bound groups).

## Command line

```
claude-cron mcp                          the MCP server (what Claude Code runs)
claude-cron status [--json] [--prompts] [--runs N]
claude-cron list [--group G] [--json] [--prompts]
claude-cron history [JOB] [--group G] [--limit N] [--json]
claude-cron add --group G --name N (--cron EXPR | --at TIME) (--prompt TEXT | --prompt-file F | --prompt-stdin)
                [--tz ZONE] [--catchup once|skip] [--note TEXT] [--meta JSON] [--disabled] [--upsert] [--json]
claude-cron pause|resume|remove JOB
claude-cron home
```

`add --upsert` makes the job with that group and name exactly what you pass: run it again with the same values and
nothing changes (`"action": "unchanged"`), change a value and the job is updated (its revision goes up). The CLI
writes to the store directly; the session that fires the group picks changes up on its next tick.

`status`, `list` and `history` only read. `status` on a machine with no store prints an empty snapshot and creates
nothing.

## Status JSON

`claude-cron status --json` prints one document with a schema name. Fields are only added within a schema version;
anything else gets a new version. Prompt bodies are left out unless you pass `--prompts`.

```jsonc
{
  "schema": "claude-cron.status/1",
  "version": "0.1.0",
  "generated_at": "2026-12-10T15:00:00.000000Z",   // all times are UTC, fixed width
  "home": "...",
  "store": {"path": "...", "exists": true, "schema_version": 1},
  "delivery": {"available": true, "live_instances": 2, "reason": null},  // can any running session take prompts now?
  "groups": [{
    "name": "team", "private": false, "jobs": 3, "enabled_jobs": 2, "subscribers": 2,
    "owner": {"instance": "4242-19b0...", "pid": 4242, "session": "0f0e0d0c-..."},  // null when nobody fires it
    "next_due": "2026-12-10T15:41:00.000000Z"
  }],
  "instances": [{
    "id": "...", "pid": 4242, "session": "...", "private_group": "session-0f0e0d0caaaa",
    "transport": "unix-socket", "transport_ok": true, "version": "0.1.0",
    "bound": ["session-0f0e0d0caaaa", "team"], "owner_of": ["team"],
    "started_at": "...", "heartbeat_at": "...", "alive": true
  }],
  "jobs": [{
    "id": 7, "group": "team", "name": "standup", "ref": "team/standup", "kind": "cron",
    "cron": "0 9 * * 1-5", "at": null, "timezone": "America/Chicago", "schedule": "cron 0 9 * * 1-5 (America/Chicago)",
    "enabled": true, "finished": false, "catchup": "once", "revision": 2,
    "next_due": "...", "next_due_local": "2026-12-11T09:00:00-06:00", "last_scheduled": "...",
    "note": null, "meta": {"any": "json"}, "prompt_chars": 812, "created_at": "...", "updated_at": "...",
    "last_run": { /* a run, as below, or null */ }
    // "prompt": "..." only with --prompts
  }],
  "runs": [{
    "id": 31, "job_id": 7, "group": "team", "job": "standup", "kind": "scheduled",  // scheduled, catchup, manual, skipped
    "revision": 2, "scheduled_for": "...",
    "missed": {"from": "...", "count": 3, "capped": false},                          // catch-up and skipped runs
    "state": "sent", "msg_id": "...", "attempts": 1, "error": null,
    "delivery": {"status": "held", "reason": "..."},                                  // a status frame from the session, if any
    "retry_of": null, "created_at": "...", "sent_at": "...",
    "report": {"status": "ok", "result": "...", "at": "..."},                         // or null
    "outcome": "ok"                                                                   // report status, else state
  }]
}
```

## Configuration

| variable | default | |
|---|---|---|
| `CLAUDE_CRON_HOME` | per OS, above | where the store and lock files live |
| `CLAUDE_CRON_GROUP` | none | named groups to bind at start, comma-separated (the first is the default) |
| `CLAUDE_CRON_TICK` | `15` | seconds between checks (a job falling due wakes it sooner) |
| `CLAUDE_CRON_GRACE` | `300` | seconds late that still count as on time |
| `CLAUDE_CRON_LOG_LEVEL` | `WARNING` | log level (logs go to stderr, which Claude Code keeps in its MCP logs) |

## Limitations

- **Delivery needs a running session.** Prompts are delivered only while some Claude Code session that has bound
  the job's group is running claude-cron. With none running, due jobs wait and the catch-up rule applies when one
  starts.
- **Groups are not security.** They keep sessions from stepping on each other; anything running as your user can
  read the store and bind any group.
- **Claude Code's peer protocol is internal.** claude-cron writes to the messaging endpoint Claude Code gives its
  child processes (`CLAUDE_CODE_MESSAGING_SOCKET`, with `CLAUDE_CODE_MESSAGING_TOKEN`). That protocol is not a
  public API and a Claude Code release could change it. claude-cron never claims a permission mode to get past an
  approval hold.
- **Mid-turn delivery.** A prompt arrives as soon as it is due, even while the session is working on something else.
- **Private groups follow the session id.** Jobs in the private group of a session that's gone keep their schedule
  but fire only when that session is resumed. Use a named group for anything that should outlive one session.
- **Windows (best effort).** Delivery writes to the session's named pipe with the token, but status frames
  (`held`, `refused`) aren't read back on Windows, so those runs show as `sent`. Without a messaging endpoint
  (`status` says why), jobs stay pending under the catch-up rules. This machine's time zone can't be read on
  Windows, so pass `timezone` explicitly there (UTC otherwise). The end-to-end delivery path is not yet verified on
  Windows; the tests run there.

## Verify

After installing, in a new Claude Code session:

1. **It loaded.** `/mcp` lists `claude-cron` as connected. Ask Claude to call claude-cron's `status` tool:
   `this_session.delivery.available` is `true` and `transport` is `unix-socket` (macOS, Linux).
   `this_session.session` is the session id (null means Claude Code passed none, and the private group is the
   shared `default`).
2. **Delivery without a hold.** Ask Claude to add a job named `verify` with cron `0 0 1 1 *` and the prompt
   `claude-cron verify: reply with the word OK.`, then call `run_now("verify")`. A message from `claude-cron`
   starting `[claude-cron session-.../verify run 1, manual, ...]` appears in the conversation, with no approval
   prompt, and Claude answers OK. `history("verify")` shows the run as `sent`.
3. **On schedule.** Ask Claude to add a one-shot: `add(name="verify-at", prompt="claude-cron one-shot arrived",
   at="<two minutes from now, with your UTC offset>")`. It arrives within seconds of that time.
4. **Mid-turn.** Add a one-shot a minute out, then give Claude a long task. The prompt arrives during the task.
5. **Report.** Ask Claude to call `report(run_id=1, status="ok", result="verified")`. `claude-cron status --json`
   (with the CLI installed) shows that run's `outcome` as `ok`.
6. **After a reconnect and a restart.** Run `/mcp`, reconnect claude-cron, then call `status`: the jobs and any
   `bind_group` bindings are still there. Quit and `claude --continue`, call `status` again: jobs in named groups
   are back either way; the private group is the same one if `this_session.session` didn't change.
7. **Two sessions, one group.** In a second session in another folder, both sessions call `bind_group("verify")`;
   add an every-minute job there. Only one session receives each minute's prompt (`status` shows the owner). Quit
   that session: within a tick the other takes over and receives the next one.
8. **Clean up.** `remove("verify")`, `remove("verify-at")`, remove the every-minute job, and `unbind_group("verify")`.

## Development

```bash
uv sync
uv run pytest
```

The tests use an injectable clock, real child processes for the lock and failover cases, a fake session socket
for delivery, and real stdio MCP calls.

## License

MIT
