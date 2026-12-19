"""Delivering a prompt into the coding-agent session that started this process.

Three host transports are supported:

1. **Claude Code** (`UnixTransport` on macOS/Linux, `PipeTransport` on Windows):
   Claude Code sessions accept peer messages on a local endpoint exposed to their child processes via
   $CLAUDE_CODE_MESSAGING_SOCKET and $CLAUDE_CODE_MESSAGING_TOKEN. Because every session starts its own
   agent-cron MCP server, messages arrive straight into the parent conversation with no approval hold.

2. **Antigravity (`agy`)** (`AgyTransport`):
   Antigravity CLI exposes a local `agentapi` binary (`~/.gemini/antigravity-cli/bin/agentapi`) that delivers
   messages reactively into a live conversation via `agentapi send-message --title=agent-cron <conversationId> <body>`.
   The parent `agy` session's `conversationId` is discovered from `$AGY_CONVERSATION_ID`, open conversation files
   on the ancestor `agy` process (`lsof` on macOS, `/proc/<pid>/fd` on Linux), or Antigravity's
   `cache/last_conversations.json` and `presence/*.lock` files.

3. **Codex** queues the prompt for the thread identified by the MCP request metadata.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

from .clock import DeliveryWindow

log = logging.getLogger(__name__)

SOCKET_ENV = "CLAUDE_CODE_MESSAGING_SOCKET"
TOKEN_ENV = "CLAUDE_CODE_MESSAGING_TOKEN"
CLAUDE_SESSION_ENV = "CLAUDE_CODE_SESSION_ID"
HOST_ENV = "AGENT_CRON_HOST"
AGY_CONV_ENV = "AGY_CONVERSATION_ID"
AGY_DATA_ENV = "AGY_DATA_DIR"
AGY_PROJECT_ENV = "AGY_PROJECT_DIR"
AGENTAPI_ENV = "AGENTAPI_BIN"

NAME = "agent-cron"
WRAPPER_TAG = "cross-session-message"
MAX_FRAME_BYTES = 1024 * 1024  # Claude Code rejects messages over 1 MiB
AGY_MAX_CHARS = 100_000  # Antigravity push cap
HALF_CLOSE_DELAY = 0.15  # Claude Code's own client half-closes this long after writing
SEND_TIMEOUT = 5.0
AGY_SEND_TIMEOUT = 30.0
READ_TIMEOUT = 2.0

_ADDRESS_UNSAFE = re.compile(r"[^A-Za-z0-9:_/.\-]")
_NAME_UNSAFE = re.compile(r'["<>\r\n]')
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
_AGY_CONV_FILE_RE = re.compile(
    r"/(?:conversations|brain|presence)/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
    r"(?:\.db(?:-(?:shm|wal))?|\.lock|(?:/|$))",
    re.I,
)

Hook = Callable[[str], None]


class NotSent(Exception):
    """Delivery failed before any byte left this process: safe to retry."""


class MaybeSent(Exception):
    """Delivery failed after bytes may have left: never retried automatically."""


@dataclass(frozen=True)
class StatusFrame:
    """What the session said about a message: "held", "refused", ... Any status means the session hasn't read it yet."""

    status: str
    reason: str | None = None
    orig_msg_id: str | None = None


# --- wire format (Claude Code) ----------------------------------------------------------------------------------------


def address(path: str) -> str:
    """`uds:` plus the endpoint path, any byte outside [A-Za-z0-9:_/.-] percent-encoded (upper-case hex of UTF-8)."""
    return "uds:" + _ADDRESS_UNSAFE.sub(lambda m: "".join(f"%{b:02X}" for b in m.group().encode("utf-8")), path)


def wrap(from_addr: str, from_name: str, body: str) -> str:
    name = _NAME_UNSAFE.sub("", from_name)
    return f'<{WRAPPER_TAG} from="{from_addr}" from-name="{name}">\n{body}\n</{WRAPPER_TAG}>'


def encode_message(from_addr: str, from_name: str, body: str, msg_id: str) -> bytes:
    frame = {
        "msgV": 1,
        "msg_id": msg_id,
        "type": "user",
        "message": {"role": "user", "content": wrap(from_addr, from_name, body)},
        "priority": "next",
        "from": from_addr,
    }
    try:
        line = json.dumps(frame, separators=(",", ":"), ensure_ascii=False)
        data = line.encode("utf-8")
    except UnicodeEncodeError:  # a lone surrogate: escape everything instead
        data = json.dumps(frame, separators=(",", ":")).encode("ascii")
    return data + b"\n"


def encode_auth(token: str) -> bytes:
    return json.dumps({"type": "auth", "token": token}, separators=(",", ":")).encode("utf-8") + b"\n"


def parse_status(line: bytes | str) -> StatusFrame | None:
    """A `peer_message_status` control frame, else None (auth lines and messages are ignored, never logged)."""
    try:
        frame = json.loads(line)
    except (ValueError, TypeError):
        return None
    if not isinstance(frame, dict):
        return None
    if frame.get("type") == "control" and frame.get("action") == "peer_message_status" \
            and isinstance(frame.get("status"), str):
        reason = frame.get("reason")
        orig = frame.get("orig_msg_id")
        return StatusFrame(frame["status"], reason if isinstance(reason, str) else None,
                           orig if isinstance(orig, str) else None)
    return None


def _statuses(data: bytes) -> list[StatusFrame]:
    out = []
    for line in data.split(b"\n"):
        if line.strip():
            st = parse_status(line)
            if st is not None:
                out.append(st)
    return out


# --- Antigravity (agy) discovery helpers ------------------------------------------------------------------------------


def agy_data_dir(env: Mapping[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    raw = env.get(AGY_DATA_ENV)
    if raw:
        return Path(raw).expanduser()
    return Path.home() / ".gemini" / "antigravity-cli"


def default_agentapi_bin(env: Mapping[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    raw = env.get(AGENTAPI_ENV)
    if raw:
        return Path(raw).expanduser()
    return agy_data_dir(env) / "bin" / "agentapi"


def _is_uuid(value: str | None) -> bool:
    return bool(value and _UUID_RE.match(value.strip()))


def _is_agy_comm(comm: str | None) -> bool:
    if not comm:
        return False
    base = os.path.basename(comm.strip()).lower()
    return base in ("agy", "antigravity", "antigravity-cli") or base.startswith(("agy-", "antigravity-"))


def parse_lsof_agy(output: str) -> tuple[str | None, str | None]:
    """Extract (cwd, conversation_id) from `lsof -a -p <pid> -Fn` output."""
    cwd: str | None = None
    conv_db: str | None = None
    conv_other: str | None = None
    lines = output.splitlines()
    for i, line in enumerate(lines):
        if line == "fcwd" and i + 1 < len(lines) and lines[i + 1].startswith("n"):
            cwd = lines[i + 1][1:]
        if line.startswith("n"):
            path = line[1:]
            m = _AGY_CONV_FILE_RE.search(path)
            if m:
                cid = m.group(1)
                if "/conversations/" in path or "/brain/" in path:
                    conv_db = cid
                elif conv_other is None:
                    conv_other = cid
    return cwd, conv_db or conv_other


def inspect_pid_agy(pid: int) -> tuple[int | None, str | None, str | None, str | None]:
    """Return (ppid, comm, cwd, conversation_id) for `pid` on POSIX, or (None, None, None, None)."""
    if pid <= 1 or os.name != "posix":
        return None, None, None, None
    if sys.platform.startswith("linux"):
        ppid = None
        comm = None
        cwd = None
        conv_db = None
        conv_other = None
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
            rparen = stat.rfind(")")
            if rparen != -1:
                comm = stat[stat.find("(") + 1:rparen]
                fields = stat[rparen + 2:].split()
                if len(fields) >= 2:
                    ppid = int(fields[1])
        except (OSError, ValueError):
            pass
        try:
            cwd = os.readlink(f"/proc/{pid}/cwd")
        except OSError:
            pass
        try:
            for fd in os.listdir(f"/proc/{pid}/fd"):
                try:
                    target = os.readlink(f"/proc/{pid}/fd/{fd}")
                except OSError:
                    continue
                m = _AGY_CONV_FILE_RE.search(target)
                if m:
                    cid = m.group(1)
                    if "/conversations/" in target or "/brain/" in target:
                        conv_db = cid
                    elif conv_other is None:
                        conv_other = cid
        except OSError:
            pass
        return ppid, comm, cwd, conv_db or conv_other

    # macOS / BSD
    ppid = None
    comm = None
    try:
        r = subprocess.run(["ps", "-o", "ppid=,comm=", "-p", str(pid)], capture_output=True, text=True, timeout=2)
        if r.returncode == 0 and r.stdout.strip():
            parts = r.stdout.strip().split(None, 1)
            ppid = int(parts[0])
            comm = parts[1].strip() if len(parts) > 1 else None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None, None, None, None
    cwd = None
    conv = None
    if _is_agy_comm(comm):
        try:
            lsof = subprocess.run(["lsof", "-a", "-p", str(pid), "-Fn"], capture_output=True, text=True, timeout=3)
            if lsof.returncode == 0 and lsof.stdout:
                cwd, conv = parse_lsof_agy(lsof.stdout)
        except (OSError, subprocess.SubprocessError):
            pass
    return ppid, comm, cwd, conv


def find_agy_ancestor(start_pid: int | None = None, *, max_depth: int = 6) -> tuple[int, str | None, str | None] | None:
    """Walk parent processes from `start_pid` (default: os.getppid()) to find an enclosing `agy` process."""
    if os.name != "posix":
        return None
    pid = os.getppid() if start_pid is None else start_pid
    seen: set[int] = set()
    for _ in range(max_depth):
        if pid is None or pid <= 1 or pid in seen:
            return None
        seen.add(pid)
        ppid, comm, cwd, conv = inspect_pid_agy(pid)
        if _is_agy_comm(comm):
            return pid, cwd, conv
        pid = ppid
    return None


def fallback_agy_conversation(preferred_cwd: str | None = None,
                              env: Mapping[str, str] | None = None) -> tuple[str | None, str | None]:
    """Fall back to Antigravity's `cache/last_conversations.json` and `presence/*.lock`."""
    data_dir = agy_data_dir(env)
    last_conv_file = data_dir / "cache" / "last_conversations.json"
    presence_dir = data_dir / "presence"

    last_convs: dict[str, str] = {}
    try:
        parsed = json.loads(last_conv_file.read_text(encoding="utf-8"))
        if isinstance(parsed, dict):
            last_convs = {str(k): str(v) for k, v in parsed.items() if isinstance(v, str)}
    except (OSError, ValueError):
        pass

    active_locks: list[tuple[float, str]] = []
    try:
        for entry in presence_dir.iterdir():
            if entry.name.endswith(".lock"):
                cid = entry.name[:-5]
                if _is_uuid(cid):
                    try:
                        active_locks.append((entry.stat().st_mtime, cid))
                    except OSError:
                        pass
    except OSError:
        pass
    active_locks.sort(reverse=True)
    active_ids = {cid for _, cid in active_locks}

    if preferred_cwd and preferred_cwd in last_convs:
        cid = last_convs[preferred_cwd]
        if _is_uuid(cid) and (not active_ids or cid in active_ids):
            return cid, preferred_cwd

    if active_locks:
        top_id = active_locks[0][1]
        matched_cwd = next((k for k, v in last_convs.items() if v == top_id), None)
        return top_id, preferred_cwd or matched_cwd

    if preferred_cwd and preferred_cwd in last_convs and _is_uuid(last_convs[preferred_cwd]):
        return last_convs[preferred_cwd], preferred_cwd

    return None, preferred_cwd


# --- transports -------------------------------------------------------------------------------------------------------


class Transport:
    kind = "none"
    available = False
    reason = ""
    from_addr = "uds:"
    listening = False
    session_id: str | None = None

    def send(self, body: str, msg_id: str, hook: Hook | None = None, *,
             window: DeliveryWindow | None = None) -> list[StatusFrame]:
        raise NotSent(self.reason or "delivery unavailable")

    def start_listener(self, on_status: Callable[[StatusFrame], None]) -> None:
        pass

    def close(self) -> None:
        pass

    def describe(self) -> dict:
        return {"available": self.available, "transport": self.kind, "reason": self.reason or None,
                "status_frames": self.listening}

    def _frame(self, body: str, msg_id: str, token: str | None) -> bytes:
        data = encode_message(self.from_addr, NAME, body, msg_id)
        if len(data) > MAX_FRAME_BYTES:
            raise NotSent(f"message too large ({len(data)} bytes; Claude Code takes up to {MAX_FRAME_BYTES})")
        return (encode_auth(token) if token else b"") + data


class NullTransport(Transport):
    def __init__(self, reason: str):
        self.reason = reason


class UnixTransport(Transport):
    """macOS and Linux: the Claude Code session's Unix socket."""

    kind = "unix-socket"

    def __init__(self, target: str, token: str | None = None, *, listen_path: str | None = None,
                 send_timeout: float = SEND_TIMEOUT):
        self.target = target
        self.token = token or None
        self.available = True
        self.send_timeout = send_timeout
        # Claude Code only answers sockets in its own socket folder, so status frames come to one beside the target
        self.listen_path = listen_path or os.path.join(os.path.dirname(target), f"{os.getpid()}.sock")
        self.from_addr = address(self.listen_path)
        self._server: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def send(self, body: str, msg_id: str, hook: Hook | None = None, *,
             window: DeliveryWindow | None = None) -> list[StatusFrame]:
        data = self._frame(body, msg_id, self.token)
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            s.settimeout(self.send_timeout)
            try:
                s.connect(self.target)
            except OSError as e:
                raise NotSent(f"could not connect to the session ({e.__class__.__name__}: {e.strerror or e})") from e
            if hook:
                hook("connected")
            if window:
                window.check()
            try:
                if hook:
                    half = len(data) // 2
                    s.sendall(data[:half])
                    hook("mid_write")
                    s.sendall(data[half:])
                else:
                    s.sendall(data)
            except OSError as e:
                raise MaybeSent(f"connection failed while writing ({e.__class__.__name__}: {e})") from e
            if hook:
                hook("written")
            # The message is out. Whatever happens from here doesn't change that.
            time.sleep(HALF_CLOSE_DELAY)
            reply = b""
            try:
                s.shutdown(socket.SHUT_WR)
                deadline = time.monotonic() + READ_TIMEOUT
                while len(reply) < MAX_FRAME_BYTES:
                    left = deadline - time.monotonic()
                    if left <= 0:
                        break
                    s.settimeout(left)
                    chunk = s.recv(65536)
                    if not chunk:
                        break
                    reply += chunk
            except OSError:
                pass
            return _statuses(reply)
        finally:
            s.close()

    def start_listener(self, on_status: Callable[[StatusFrame], None]) -> None:
        path = self.listen_path
        try:
            if os.path.lexists(path):
                probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                probe.settimeout(0.25)
                try:
                    probe.connect(path)
                    probe.close()
                    log.warning("someone already listens on %s; status frames won't be seen", path)
                    return
                except OSError:
                    probe.close()
                    os.unlink(path)  # our pid's name, so it's stale
            srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            srv.bind(path)
            os.chmod(path, 0o600)
            srv.listen(16)
            srv.settimeout(0.5)
        except OSError as e:
            log.warning("can't listen on %s for status frames: %s", path, e)
            return
        self._server = srv
        self.listening = True
        self._thread = threading.Thread(target=self._accept_loop, args=(srv, on_status), name="agent-cron-status",
                                        daemon=True)
        self._thread.start()

    def _accept_loop(self, srv: socket.socket, on_status: Callable[[StatusFrame], None]) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self._read_conn, args=(conn, on_status), daemon=True).start()

    @staticmethod
    def _read_conn(conn: socket.socket, on_status: Callable[[StatusFrame], None]) -> None:
        buf = b""
        with conn:
            conn.settimeout(30)
            while len(buf) <= 2 * MAX_FRAME_BYTES:
                try:
                    chunk = conn.recv(65536)
                except OSError:
                    break
                if not chunk:
                    break
                buf += chunk
        for st in _statuses(buf):
            try:
                on_status(st)
            except Exception:
                log.exception("status callback failed")

    def close(self) -> None:
        self._stop.set()
        srv, self._server = self._server, None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass
            try:
                os.unlink(self.listen_path)
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(2)
        self.listening = False


class PipeTransport(Transport):
    """Windows: the Claude Code session's named pipe. Every connection opens with the auth line. Status frames aren't
    read back on Windows (that needs a pipe server of our own), so a held or refused message there shows as sent."""

    kind = "named-pipe"

    def __init__(self, target: str, token: str | None = None):
        self.target = target
        self.token = token or None
        self.available = bool(self.token)
        self.reason = "" if self.token else f"{TOKEN_ENV} is not set (Windows pipes require it)"
        self.from_addr = address(rf"\\.\pipe\LOCAL\cc-msg-agent-cron-{os.getpid()}")

    def send(self, body: str, msg_id: str, hook: Hook | None = None, *,
             window: DeliveryWindow | None = None) -> list[StatusFrame]:
        if not self.available:
            raise NotSent(self.reason)
        data = self._frame(body, msg_id, self.token)
        try:
            pipe = open(self.target, "r+b", buffering=0)  # noqa: SIM115
        except OSError as e:
            raise NotSent(f"could not open the session's pipe ({e.__class__.__name__}: {e})") from e
        try:
            if hook:
                hook("connected")
            if window:
                window.check()
            try:
                if hook:
                    half = len(data) // 2
                    pipe.write(data[:half])
                    hook("mid_write")
                    pipe.write(data[half:])
                else:
                    pipe.write(data)
            except OSError as e:
                raise MaybeSent(f"pipe failed while writing ({e.__class__.__name__}: {e})") from e
            if hook:
                hook("written")
            time.sleep(HALF_CLOSE_DELAY)
            return []
        finally:
            try:
                pipe.close()
            except OSError:
                pass


class AgyTransport(Transport):
    """Antigravity (`agy`): delivers prompts via `agentapi send-message --title=agent-cron <conversationId> <body>`."""

    kind = "agy-agentapi"

    def __init__(self, agentapi_bin: str | Path, conversation_id: str | None = None, *,
                 pinned: bool = False, agy_pid: int | None = None, project_dir: str | None = None,
                 env: Mapping[str, str] | None = None, send_timeout: float = AGY_SEND_TIMEOUT):
        self.agentapi_bin = Path(agentapi_bin)
        self.pinned_conversation_id = conversation_id if pinned and _is_uuid(conversation_id) else None
        self.conversation_id = conversation_id if _is_uuid(conversation_id) else None
        self.session_id = self.conversation_id
        self.agy_pid = agy_pid
        self.project_dir = project_dir
        self._env = dict(env) if env is not None else None
        self.send_timeout = send_timeout
        self.from_addr = f"agy:{self.conversation_id or 'unknown'}"

        bin_ok = self.agentapi_bin.is_file() and os.access(self.agentapi_bin, os.X_OK)
        if not bin_ok:
            self.available = False
            self.reason = f"agentapi binary not found or not executable at {self.agentapi_bin}"
        elif not self.conversation_id and self.agy_pid is None:
            self.available = False
            self.reason = "could not discover an active Antigravity conversation id"
        else:
            self.available = True
            self.reason = ""

    def resolve_conversation(self) -> str | None:
        if self.pinned_conversation_id:
            return self.pinned_conversation_id
        if self.agy_pid is not None:
            _, _, cwd, conv = inspect_pid_agy(self.agy_pid)
            if cwd and not self.project_dir:
                self.project_dir = cwd
            if _is_uuid(conv):
                self.conversation_id = conv
                self.session_id = conv
                return conv
        if self.conversation_id:
            return self.conversation_id
        conv, cwd = fallback_agy_conversation(self.project_dir, self._env)
        if cwd and not self.project_dir:
            self.project_dir = cwd
        if _is_uuid(conv):
            self.conversation_id = conv
            self.session_id = conv
        return self.conversation_id

    def describe(self) -> dict:
        d = super().describe()
        if self.conversation_id:
            d["conversation_id"] = self.conversation_id
        return d

    def send(self, body: str, msg_id: str, hook: Hook | None = None, *,
             window: DeliveryWindow | None = None) -> list[StatusFrame]:
        if len(body) > AGY_MAX_CHARS:
            raise NotSent(f"message too large ({len(body)} chars; Antigravity takes up to {AGY_MAX_CHARS})")
        if not (self.agentapi_bin.is_file() and os.access(self.agentapi_bin, os.X_OK)):
            raise NotSent(f"agentapi binary not found or not executable at {self.agentapi_bin}")
        conv_id = self.resolve_conversation()
        if not conv_id:
            raise NotSent("no active Antigravity conversation id discovered")
        if hook:
            hook("connected")
        cmd = [str(self.agentapi_bin), "send-message", f"--title={NAME}", conv_id, body]
        if window:
            window.check()
        try:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        except OSError as e:
            raise NotSent(f"could not launch agentapi ({e.__class__.__name__}: {e.strerror or e})") from e
        try:
            if hook:
                hook("mid_write")
            out, err = proc.communicate(timeout=self.send_timeout)
        except subprocess.TimeoutExpired as e:
            proc.kill()
            proc.communicate()
            raise MaybeSent(f"agentapi send-message timed out after {self.send_timeout:.0f}s") from e
        except OSError as e:
            raise MaybeSent(f"agentapi send-message failed ({e.__class__.__name__}: {e})") from e
        if proc.returncode != 0:
            detail = (err or out or "").strip().splitlines()
            tail = detail[-1] if detail else f"exit {proc.returncode}"
            raise MaybeSent(f"agentapi send-message exited {proc.returncode}: {tail}")
        if hook:
            hook("written")
        return []


class CodexTransport(Transport):
    """Queue a prompt as the next user message of one local Codex thread."""

    kind = "codex-queue"

    def __init__(self, binary: str, thread_id: str):
        if not _UUID_RE.fullmatch(thread_id):
            raise ValueError("invalid Codex thread UUID")
        self.session_id = thread_id.lower()
        self.binary = shutil.which(binary)
        if not self.binary:
            self.reason = f"Codex executable unavailable: {binary}"
            return
        try:
            probe = subprocess.run([self.binary, "queue", "--help"], timeout=5,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except (OSError, subprocess.TimeoutExpired) as e:
            self.reason = f"could not check codex queue: {type(e).__name__}"
            return
        self.available = probe.returncode == 0
        if not self.available:
            self.reason = "this Codex CLI does not support codex queue"

    def send(self, body: str, msg_id: str, hook: Hook | None = None, *,
             window: DeliveryWindow | None = None) -> list[StatusFrame]:
        if not self.available:
            raise NotSent(self.reason)
        if window:
            window.check()
        try:
            proc = subprocess.run([self.binary, "queue", "--thread", self.session_id, "--message", body],
                                  stdin=subprocess.DEVNULL, capture_output=True, timeout=30)
        except (OSError, ValueError) as e:
            raise NotSent(f"could not launch codex queue: {e}") from e
        except subprocess.TimeoutExpired as e:
            raise MaybeSent("codex queue timed out") from e
        if proc.returncode:
            raise MaybeSent(f"codex queue exited {proc.returncode}")
        return []


def is_pipe_path(path: str) -> bool:
    p = path.replace("/", "\\").lower()
    return p.startswith("\\\\.\\pipe\\") or p.startswith("\\\\?\\pipe\\")


def _agy_from_env(env: Mapping[str, str], *, agy_info: tuple[int, str | None, str | None] | None = None) -> Transport:
    agentapi_bin = default_agentapi_bin(env)
    env_conv = (env.get(AGY_CONV_ENV) or "").strip()
    if env_conv and _is_uuid(env_conv):
        return AgyTransport(agentapi_bin, env_conv, pinned=True, project_dir=env.get(AGY_PROJECT_ENV), env=env)
    agy_pid = agy_info[0] if agy_info else None
    cwd = env.get(AGY_PROJECT_ENV) or (agy_info[1] if agy_info else None)
    conv = agy_info[2] if agy_info else None
    if not _is_uuid(conv):
        fb_conv, fb_cwd = fallback_agy_conversation(cwd, env)
        conv = fb_conv
        cwd = cwd or fb_cwd
    return AgyTransport(agentapi_bin, conv, pinned=False, agy_pid=agy_pid, project_dir=cwd, env=env)


def from_env(env: Mapping[str, str] | None = None, *, probe_host: bool | None = None) -> Transport:
    """The transport to the session that started this process, or a NullTransport saying why there is none.

    Auto-detects Claude Code (`CLAUDE_CODE_MESSAGING_SOCKET`) first, then Antigravity (`AGY_CONVERSATION_ID`,
    `AGENT_CRON_HOST=agy`, or an enclosing `agy` ancestor process when `probe_host` is enabled).
    """
    explicit = env is not None
    env = os.environ if env is None else env
    if probe_host is None:
        probe_host = not explicit

    host = (env.get(HOST_ENV) or "").strip().lower()
    target = env.get(SOCKET_ENV) or ""
    token = env.get(TOKEN_ENV) or None

    if host == "agy":
        agy_info = find_agy_ancestor() if probe_host else None
        return _agy_from_env(env, agy_info=agy_info)

    if target:
        if is_pipe_path(target):
            if os.name != "nt":
                return NullTransport(f"{SOCKET_ENV} names a Windows pipe on {os.name}")
            return PipeTransport(target, token)
        if not hasattr(socket, "AF_UNIX"):
            return NullTransport(f"{SOCKET_ENV} names a Unix socket and this Python has no AF_UNIX")
        return UnixTransport(target, token)

    if host == "claude" or env.get(CLAUDE_SESSION_ENV):
        return NullTransport(f"{SOCKET_ENV} is not set: this Claude Code session exposed no messaging socket")

    if env.get(AGY_CONV_ENV) or env.get(AGENTAPI_ENV) or env.get(AGY_DATA_ENV):
        agy_info = find_agy_ancestor() if probe_host else None
        return _agy_from_env(env, agy_info=agy_info)

    if probe_host:
        agy_info = find_agy_ancestor()
        if agy_info is not None:
            return _agy_from_env(env, agy_info=agy_info)

    return NullTransport(
        f"{SOCKET_ENV} is not set and no Antigravity (agy) parent session was detected"
    )
