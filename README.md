# agent-cron

https://github.com/user-attachments/assets/ee41f751-cd67-45cf-b347-e1bc5cda621e

Scheduled prompts for **Claude Code**, **Codex**, **Antigravity (`agy`)** and **Oh My Pi (OMP)** sessions (formerly `claude-cron`). `agent-cron` is an
MCP server: you give it a cron expression (or a one-shot time) and a prompt, and at that time the prompt arrives in your
session as a message.

- **Works in Claude Code, Codex, Antigravity (`agy`) and OMP.** Each session can start an `agent-cron` MCP server and deliver
  straight into its parent session:
  - In **Claude Code**, `agent-cron` writes to the session's local peer socket (or named pipe on Windows). Because the
    session started the server itself, prompts arrive without an approval hold. (A cron daemon or LaunchAgent writing to
    the same socket would be held for approval.)
  - In **Codex**, the server reads the thread UUID from MCP tool calls and uses `codex queue` to send each due prompt
    to that thread as a new user message.
  - In **Antigravity (`agy`)**, `agent-cron` discovers the parent `agy` process's active `conversationId` and delivers
    reactively via `~/.gemini/antigravity-cli/bin/agentapi send-message --title=agent-cron <conversationId> <body>`.
  - In **OMP** on macOS, a login service keeps scheduling for open conversations even when OMP stops idle MCP servers.
- **Schedules persist, prompts expire.** Jobs live on disk until removed. Unsent prompts expire after five minutes.
- **Survives restarts.** Close the session, reboot, come back: the jobs are still there, and anything missed while
  nothing was running is handled by a clear catch-up rule instead of a flood or a silent gap.
- **Shared groups across agents.** Jobs belong to a group. Each session has a private group, and Claude Code, Codex and
  Antigravity sessions can share named groups: exactly one session fires each group at a time, and another takes over
  within a tick when it exits.

macOS and Linux are supported. Windows is best effort (see [Limitations](#limitations)).

## Install

### CLI

```bash
uv tool install git+https://github.com/SnakeO/agent-cron
agent-cron status
```

Installing the CLI puts both `agent-cron` and a backward-compatible `claude-cron` alias on your PATH.

### Claude Code

```bash
claude mcp add agent-cron --scope user -- uvx --from git+https://github.com/SnakeO/agent-cron agent-cron mcp
```

Or, if you installed the CLI above:

```bash
claude mcp add agent-cron --scope user -- agent-cron mcp
```

Then start a new Claude Code session (a running session doesn't load servers added after it started). `/mcp` should list
`agent-cron` as connected.

### Codex

Use a local Codex CLI with `codex queue --help` available. With the CLI installed above, register the server:

```bash
codex mcp add agent-cron --env AGENT_CRON_HOST=codex -- agent-cron mcp
```

Open or resume a thread and ask Codex to call agent-cron's `status`. The first tool call activates scheduling for
that thread. Check that `this_session.delivery.transport` is `codex-queue`, `available` is true, and
`this_session.session` is the thread UUID. After restarting the MCP server, call a tool again to reactivate the
thread's saved jobs and group bindings. A `sent` run means Codex accepted the prompt into its queue. A busy thread
can process it after its current turn.

If the server needs a particular Codex executable, add `--env CODEX_CLI_PATH=/absolute/path/to/codex` when
registering. If you use a custom `CODEX_HOME`, also pass that directory to the server so the queue uses the same
thread store. Remove the registration with `codex mcp remove agent-cron`.

### Antigravity (`agy`)

With the CLI installed (`~/.local/bin/agent-cron`), add `agent-cron` to `~/.gemini/config/mcp_config.json` (or your
plugin's `mcp_config.json`):

```json
{
  "mcpServers": {
    "agent-cron": {
      "command": "agent-cron",
      "args": ["mcp"]
    }
  }
}
```

Or without installing the CLI first:

```json
{
  "mcpServers": {
    "agent-cron": {
      "command": "uvx",
      "args": ["--from", "git+https://github.com/SnakeO/agent-cron", "agent-cron", "mcp"]
    }
  }
}
```

Start a new `agy` session and call `status`: `this_session.delivery.transport` should be `"agy-agentapi"` with
`available: true` and your active `conversation_id`.

### Oh My Pi (OMP) on macOS

Install the CLI in a persistent environment (not a temporary `uvx` environment), then run:

```sh
agent-cron install-omp
agent-cron install-omp --check
agent-cron status
```

This adds the receiver in `~/.omp/agent/extensions`, the OMP worker and its `mcp.json` entry, and a per-user
LaunchAgent. Other MCP servers are preserved. Conflicting files are not overwritten. If you already have the
same receiver and worker from virtual-me, the installer recognizes that installation and reuses its service.

On first installation open a fresh interactive OMP session to load the receiver. Bind the desired groups there.
The `omp-launchd` standby follows open sessions and their saved bindings. The same group lock lets only one
worker fire a group. Keep the Mac awake and the receiving conversation open. If the conversation closes,
the service stays running but cannot deliver to it. Busy sessions still have the five-minute deadline.
The service does not open terminals, unlock the screen or deliver to unrelated conversations.

To remove the service, run `launchctl bootout gui/$(id -u)/local.vme.omp-agent-cron` and remove
`~/Library/LaunchAgents/local.vme.omp-agent-cron.plist`. To remove OMP support entirely, also remove the
`agent-cron` entry from `~/.omp/agent/mcp.json`, `~/.omp/agent/agent-cron.py` and
`~/.omp/agent/extensions/agent-cron.js` before uninstalling the CLI.

### Upgrading from `claude-cron`

Existing `claude-cron` setups keep working without breaking:

- The package installs both `agent-cron` and `claude-cron` executables.
- All `CLAUDE_CRON_*` environment variables still work as fallbacks behind `AGENT_CRON_*`.
- If a legacy `claude-cron/cron.db` store already exists and no `agent-cron/cron.db` exists yet, `agent-cron` uses that
  existing store and lock directory automatically so live Claude Code and Antigravity sessions share the exact same jobs
  and group locks.

### Uninstall

```bash
claude mcp remove agent-cron --scope user    # Claude Code
uv tool uninstall agent-cron                 # if you installed the CLI
agent-cron home                              # prints the store folder; delete it to remove every job and its history
```

Remove the `"agent-cron"` entry from `~/.gemini/config/mcp_config.json` if configured for Antigravity.

The store lives in `~/Library/Application Support/agent-cron` on macOS, `$XDG_DATA_HOME/agent-cron`
(`~/.local/share/agent-cron`) on Linux and `%LOCALAPPDATA%\agent-cron` on Windows (falling back to the legacy
`claude-cron` folder when a `cron.db` already exists there). `AGENT_CRON_HOME` (or `CLAUDE_CRON_HOME`) overrides it.

## How it works

```
Claude Code session A ──starts──▶ agent-cron (A) ─┐
Antigravity session B ──starts──▶ agent-cron (B) ─┼──▶ one SQLite store (jobs, runs, groups)
                                                  │    one lock file per group
agent-cron (A) holds group "team"'s lock ─────────┘
   at 09:00 it delivers "[agent-cron team/standup run 7, ...]" + the prompt into session A only
   if session A exits, agent-cron (B) acquires the lock within 15s and delivers the next run into session B
```

Each server binds groups, then tries an exclusive, non-blocking OS file lock for each one (`flock` on macOS and Linux,
`msvcrt.locking` on Windows). The holder is that group's one firer; the others stand by. The OS releases the lock when
the holder exits or crashes, and a standby takes over within a tick (15 seconds).

A delivered prompt looks like this:

```
[agent-cron team/standup run 7, scheduled 2026-12-10 09:00 CST]

<your prompt, verbatim>

(Optional, when finished: agent-cron's report tool with run_id=7 and status ok, failed or skipped records the outcome.)
```

Claude Code and Antigravity accept prompts mid-turn. Codex processes queued messages in a subsequent turn.

## Groups

- **Private (default).** Each session gets a group of its own, named after its Claude Code session ID, Antigravity conversation ID
  (`session-0f0e0d0caaaa`), or Codex thread UUID (`codex-<uuid>`). Jobs added without a group go there.
  Only that session fires them. A session that comes back with the same id gets the same group back. Without a session or conversation id,
  sessions share the named group `default` instead (`status` shows which: `this_session.session`).
- **Named groups.** `bind_group("team")` subscribes a session to a shared group (and makes it the default for new jobs).
  Bindings are remembered per session/conversation id. You can also bind groups for every session started from a given
  environment with `AGENT_CRON_GROUP=team` (comma-separated for several; the first is the default).
- A session can add, change, pause, run or remove only jobs in groups it has bound. Reading (`status`, `list` with
  `group="*"`, `history`) works across groups, but full prompts are shown only for bound groups.
- Groups keep sessions from stepping on each other. They are not a security boundary: every session runs as the same OS
  user and can bind any group.

## Schedules and catch-up

- **Cron:** five fields (`minute hour day month weekday`) or `@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`, in
  an IANA time zone stored with the job (this machine's by default; pass `timezone` to choose).
- **One-shot:** `at` as ISO 8601 with an offset, e.g. `2026-12-24T09:00-06:00`. It fires once and is marked finished.
- **Daylight saving:** a local time that doesn't exist (the hour skipped in spring) is skipped; a local time that happens
  twice (the hour repeated in autumn) fires once, the first time.
- **Five-minute limit:** only the latest occurrence can be delivered, up to and including 300 seconds after its
  scheduled time. Older occurrences are skipped, even for `once` and one-shots. Retries, restarts and ownership
  changes never reset the deadline. Manual runs use their request time.
- **Shorter grace:** if `AGENT_CRON_GRACE` is below 300 seconds, `skip` drops late occurrences at that earlier
  cutoff; `once` can still send the latest one within five minutes. Larger settings cannot extend the limit.
- **Host queues:** the deadline applies until handoff. A prompt already accepted by a host, including `codex queue`,
  cannot be recalled by agent-cron and may be processed later.
- **Clock changes:** due times are stored in UTC and checked on wake and every tick. Each occurrence is recorded once,
  so a clock that steps backwards never repeats one.
- **Edits** bump the job's revision and cancel its runs that weren't sent yet; a run already sent keeps the revision it
  was sent with. Pass `expected_revision` to `update` so a change made in the meantime is refused, not overwritten.
  Every revision is kept (see [Version history](#version-history)).
- **Pause / resume:** resume continues from the next future time; what was missed while paused isn't sent.
- **`run_now`** sends a manual run right away and leaves the schedule alone.

## Delivery and outcomes

Each run goes `pending` (claimed) -> `dispatching` (about to write) -> `sent`. A run is `sent` once the message has been
written to the session; that means it reached the session, **not** that the work is done. If the session reports back
with `report(run_id, status, result)`, the run's `outcome` becomes `ok`, `failed` or `skipped`.

| state | meaning |
|---|---|
| `pending` | claimed, nothing written yet (retried until sent, superseded or expired) |
| `dispatching` | being written right now |
| `sent` | written to the session |
| `held` / `refused` | the session answered with that status; never sent again |
| `unknown` | agent-cron failed or died while writing; it may or may not have arrived. Never replayed on its own: `run_now(job, retry_of=run_id)` sends it again on purpose |
| `skipped` | missed or expired before delivery |
| `cancelled` | dropped before sending (the job was edited, paused or removed) |
| `superseded` | a newer occurrence replaced it before it could be sent |

Only failures known to happen before any byte left (missing socket, connection refused, missing `agentapi` binary, no
conversation id) are retried.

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
| `history(job?, group?, limit?)` | recent runs, newest first (each with the revision it fired under) |
| `revisions(job, limit?, include_prompts?)` | a job's version history, newest first (removed jobs too) |

`job` is an id, `group/name`, or a bare name (looked up in the default group, then the other bound groups).

## Version history

Every change to a job is kept: a full copy of its prompt and schedule fields after the change, when it happened and
who made it (the MCP server's instance id and session id, or `cli` and the calling session when there is one). `add`,
`update` (renames too), `pause`, `resume` and `remove` each add an entry. Pausing and resuming keep the revision
number, as before. A run's `revision` in `history` points at the entry it fired under.

- **`revisions(job, limit=20, include_prompts=false)`**, newest first. Each entry has `revision`, `action`
  (`created`, `updated`, `renamed`, `paused`, `resumed`, `removed`, or `baseline`), `changed_at`, `changed_by`, the
  schedule fields, and `changed`: the fields that differ from the entry before. With `include_prompts`, each entry
  also has `prompt` and `prompt_diff`, a unified diff against the entry before. Prompt text follows the rule `list`
  uses: only for groups this session has bound (others get the same entries without it, and a `prompts_hidden` note).
- **Removed jobs keep their history.** Look one up by its id or its last `group/name`; a name a job had before a
  rename finds it too.
- **`agent-cron revisions JOB [--prompts] [--limit N] [--json]`** prints the same from the command line (with
  `--prompts`, for every group, like `status --prompts`):

```
[1] team/standup  now revision 2  (3 entries, newest first)
  rev 2    paused   2026-12-12 15:27 UTC  by cli session 0f0e0d0c-...  changed: enabled
           cron 30 9 * * 1-5 (America/Chicago)  paused  catchup once
  rev 2    updated  2026-12-12 15:20 UTC  by mcp session 0f0e0d0c-... (unix-socket)  changed: prompt, cron
           cron 30 9 * * 1-5 (America/Chicago)  on  catchup once
           --- revision 1
           +++ revision 2
           @@ -1,2 +1,2 @@
            Post the standup.
           -List blockers.
           +List blockers first.
  rev 1    created  2026-12-12 15:02 UTC  by mcp session 0f0e0d0c-... (unix-socket)
           cron 0 9 * * 1-5 (America/Chicago)  on  catchup once
           | Post the standup.
           | List blockers.
```

**Stores made by older releases.** The first server or CLI write on this version adds the history table and records
one `baseline` entry per existing job: the job as it was then, since older text was never kept. Older releases can
keep running on the same store: the store's `schema_version` stays 1, which is what they check, and the new layout is
recorded apart from it (status reports it as `schema_version` 2). Changes they make aren't recorded, so the history
shows them as entries with `"recorded": false` and a `history_note`, such as "changed by an older agent-cron; text
not recorded" for revisions whose text is gone.

## Command line

```
agent-cron mcp                          the MCP server (started by Claude Code, Codex or Antigravity)
agent-cron install-omp [--check]          install or verify the macOS OMP login service
agent-cron status [--json] [--prompts] [--runs N]
agent-cron list [--group G] [--json] [--prompts]
agent-cron history [JOB] [--group G] [--limit N] [--json]
agent-cron revisions JOB [--prompts] [--limit N] [--json]
agent-cron add --group G --name N (--cron EXPR | --at TIME) (--prompt TEXT | --prompt-file F | --prompt-stdin)
               [--tz ZONE] [--catchup once|skip] [--note TEXT] [--meta JSON] [--disabled] [--upsert] [--json]
agent-cron pause|resume|remove JOB
agent-cron home
```

`add --upsert` makes the job with that group and name exactly what you pass: run it again with the same values and
nothing changes (`"action": "unchanged"`), change a value and the job is updated (its revision goes up). The CLI writes
to the store directly; the session that fires the group picks changes up on its next tick.

`status`, `list`, `history` and `revisions` only read. `status` on a machine with no store prints an empty snapshot and creates
nothing.

## Status JSON

`agent-cron status --json` prints one document with a schema name. Fields are only added within a schema version;
anything else gets a new version. Prompt bodies are left out unless you pass `--prompts`.

```jsonc
{
  "schema": "agent-cron.status/1",
  "version": "0.2.0",
  "generated_at": "2026-12-10T15:00:00.000000Z",   // all times are UTC, fixed width
  "home": "...",
  "store": {"path": "...", "exists": true, "schema_version": 2},
  "delivery": {"available": true, "live_instances": 2, "reason": null},  // can any running session take prompts now?
  "groups": [{
    "name": "team", "private": false, "jobs": 3, "enabled_jobs": 2, "subscribers": 2,
    "owner": {"instance": "4242-19b0...", "pid": 4242, "session": "0f0e0d0c-..."},  // null when nobody fires it
    "next_due": "2026-12-10T15:41:00.000000Z"
  }],
  "instances": [{
    "id": "...", "pid": 4242, "session": "...", "private_group": "session-0f0e0d0caaaa",
    "transport": "unix-socket", "transport_ok": true, "version": "0.2.0",  // "unix-socket", "named-pipe", "codex-queue", or "agy-agentapi"
    "bound": ["session-0f0e0d0caaaa", "team"], "owner_of": ["team"],
    "started_at": "...", "heartbeat_at": "...", "alive": true
  }],
  "jobs": [{
    "id": 7, "group": "team", "name": "standup", "ref": "team/standup", "kind": "cron",
    "cron": "0 9 * * 1-5", "at": null, "timezone": "America/Chicago", "schedule": "cron 0 9 * * 1-5 (America/Chicago)",
    "enabled": true, "finished": false, "catchup": "once", "revision": 2,
    "next_due": "...", "next_due_local": "2026-12-11T09:00:00-06:00", "last_scheduled": "...",
    "note": null, "meta": {"any": "json"}, "prompt_chars": 812, "created_at": "...", "updated_at": "...",
    "last_run": { /* a run, as below, or null */ },
    "revisions_recorded": 3                                                         // version history entries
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
| `AGENT_CRON_HOME` | per OS, above | where the store and lock files live (fallback: `CLAUDE_CRON_HOME`) |
| `AGENT_CRON_GROUP` | none | named groups to bind at start, comma-separated; first is default (fallback: `CLAUDE_CRON_GROUP`) |
| `AGENT_CRON_HOST` | auto | select `claude`, `agy`, or `codex`; set `codex` in the Codex MCP registration |
| `AGENT_CRON_TICK` | `15` | seconds between checks; a job falling due wakes it sooner (fallback: `CLAUDE_CRON_TICK`) |
| `AGENT_CRON_GRACE` | `300` | seconds late that still count as on time, capped at 300 (fallback: `CLAUDE_CRON_GRACE`) |
| `AGENT_CRON_RETRY` | `30` | seconds before retrying a `NotSent` delivery (fallback: `CLAUDE_CRON_RETRY`) |
| `AGENT_CRON_LOG_LEVEL` | `WARNING` | log level written to stderr (fallback: `CLAUDE_CRON_LOG_LEVEL`) |
| `AGY_CONVERSATION_ID` | auto | pin delivery to a specific Antigravity conversation UUID instead of following the parent `agy` process |
| `AGY_DATA_DIR` | `~/.gemini/antigravity-cli` | Antigravity data directory (`bin/agentapi`, `cache/`, `presence/`) |
| `AGENTAPI_BIN` | `$AGY_DATA_DIR/bin/agentapi` | path to Antigravity's `agentapi` binary |

## Limitations

- **Delivery needs a running session.** Prompts are delivered only while a Claude Code, Codex or Antigravity session that
  has bound the job's group is running `agent-cron`. With none running, due jobs wait and the catch-up rule applies when
  one starts.
- **Groups are not security.** They keep sessions from stepping on each other; anything running as your user can read
  the store and bind any group.
- **Host delivery APIs are internal.**
  - In Claude Code, `agent-cron` writes to the local endpoint Claude Code gives its child processes
    (`CLAUDE_CODE_MESSAGING_SOCKET`, with `CLAUDE_CODE_MESSAGING_TOKEN`). It never claims a permission mode to bypass an
    approval hold.
  - In Antigravity, `agent-cron` locates the parent `agy` process's open conversation files (`lsof` on macOS,
    `/proc/<pid>/fd` on Linux, or `cache/last_conversations.json` and `presence/*.lock`) and runs `agentapi
    send-message`. Either host could change its internal delivery mechanism in a future release.
- **Mid-turn delivery.** Claude Code and Antigravity can receive prompts mid-turn. Codex queues them for a subsequent turn.
- **Private groups follow the session/conversation id.** Jobs in a private group keep their schedule but fire only when
  that session or conversation is active again. Use a named group for anything that should outlive one session.
- **Windows (best effort).** Claude Code delivery writes to the session's named pipe with the token, but status frames
  (`held`, `refused`) aren't read back on Windows, so those runs show as `sent`. Antigravity ancestor process inspection
  is POSIX-only; on Windows set `AGY_CONVERSATION_ID` (and `AGENTAPI_BIN` if needed). This machine's time zone can't be
  read on Windows, so pass `timezone` explicitly there (UTC otherwise).

## Verify

### In Claude Code

1. **It loaded.** `/mcp` lists `agent-cron` as connected. Call `status`: `this_session.delivery.available` is `true` and
   `transport` is `unix-socket` (macOS, Linux).
2. **Delivery without a hold.** Add a job named `verify` with cron `0 0 1 1 *` and the prompt
   `agent-cron verify: reply with the word OK.`, then call `run_now("verify")`. A message from `agent-cron` starting
   `[agent-cron session-.../verify run 1, manual, ...]` appears with no approval prompt, and Claude answers OK.
3. **On schedule.** Add a one-shot two minutes out (`add(name="verify-at", ...)`). It arrives within seconds of that
   time.
4. **Report.** Call `report(run_id=1, status="ok", result="verified")`. `agent-cron status --json` shows that run's
   `outcome` as `ok`.
5. **Cross-agent failover.** Bind `verify` in both a Claude Code session and an Antigravity session, and add an
   every-minute job there. Only one session receives each minute's prompt (`status` shows the owner). Quit that session:
   within a tick the other session takes over and receives the next one.
6. **Clean up.** `remove("verify")`, `remove("verify-at")`, remove the every-minute job, and `unbind_group("verify")`.

### In Antigravity (`agy`)

1. **It loaded.** Start a new `agy` session and call `status`: `this_session.delivery.available` is `true`, `transport`
   is `agy-agentapi`, and `conversation_id` matches your active conversation.
2. **Immediate and scheduled delivery.** Add a job `verify` and call `run_now("verify")`, then schedule a one-shot a
   minute out. Both prompts arrive reactively via `agentapi send-message` with the `[agent-cron ...]` header.
3. **Clean up.** `remove("verify")` and any test one-shots.

## Development

```bash
uv sync
uv run pytest
```

The tests use an injectable clock, real child processes for the lock and failover cases, a fake Claude Code session
socket, a fake `agentapi` executable for Antigravity, and real stdio MCP calls.

## License

MIT
