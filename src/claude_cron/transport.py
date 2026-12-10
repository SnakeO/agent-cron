"""Delivering a prompt into the Claude Code session that started this process.

Claude Code sessions accept peer messages on a local endpoint and tell the processes they start where it is:
$CLAUDE_CODE_MESSAGING_SOCKET (a Unix socket on macOS and Linux, a named pipe on Windows) and
$CLAUDE_CODE_MESSAGING_TOKEN. A message from a process the session started itself, such as one of its MCP servers,
is delivered straight into the conversation; anything else is held for the user's approval. That is why claude-cron
runs as an MCP server: each session starts its own copy, and each copy only ever writes to its own parent.

Wire format (Claude Code's peer protocol, not a public API; it can change between releases): one connection per
message, an optional auth line, then one JSON line:

    {"type":"auth","token":"<CLAUDE_CODE_MESSAGING_TOKEN>"}
    {"msgV":1,"msg_id":"<uuid>","type":"user","message":{"role":"user","content":"<cross-session-message
     from=\"uds:/path\" from-name=\"claude-cron\">\\n<body>\\n</cross-session-message>"},"priority":"next",
     "from":"uds:/path"}

The session may answer with a status frame ({"type":"control","action":"peer_message_status","status":"held",...})
on the same connection or on the sender's own socket. We never put `from-mode` in a frame: the approval hold exists
so the user decides what reaches their session from outside it.
"""

from __future__ import annotations

import json
import logging
import os
import re
import socket
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass

log = logging.getLogger(__name__)

SOCKET_ENV = "CLAUDE_CODE_MESSAGING_SOCKET"
TOKEN_ENV = "CLAUDE_CODE_MESSAGING_TOKEN"
NAME = "claude-cron"
WRAPPER_TAG = "cross-session-message"
MAX_FRAME_BYTES = 1024 * 1024  # Claude Code rejects messages over 1 MiB
HALF_CLOSE_DELAY = 0.15  # Claude Code's own client half-closes this long after writing
SEND_TIMEOUT = 5.0
READ_TIMEOUT = 2.0

_ADDRESS_UNSAFE = re.compile(r"[^A-Za-z0-9:_/.\-]")
_NAME_UNSAFE = re.compile(r'["<>\r\n]')

Hook = Callable[[str], None]


class NotSent(Exception):
    """Delivery failed before any byte left this process: safe to retry."""


class MaybeSent(Exception):
    """Delivery failed after bytes may have left: never retried automatically."""


@dataclass(frozen=True)
class StatusFrame:
    """What the session said about a message: "held", "refused", ... Any status means Claude hasn't read it (yet)."""

    status: str
    reason: str | None = None
    orig_msg_id: str | None = None


# --- wire format ------------------------------------------------------------------------------------------------------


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


# --- transports -------------------------------------------------------------------------------------------------------


class Transport:
    kind = "none"
    available = False
    reason = ""
    from_addr = "uds:"
    listening = False

    def send(self, body: str, msg_id: str, hook: Hook | None = None) -> list[StatusFrame]:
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
    """macOS and Linux: the session's Unix socket."""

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

    def send(self, body: str, msg_id: str, hook: Hook | None = None) -> list[StatusFrame]:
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
        self._thread = threading.Thread(target=self._accept_loop, args=(srv, on_status), name="claude-cron-status",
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
    """Windows: the session's named pipe. Every connection opens with the auth line. Status frames aren't read
    back on Windows (that needs a pipe server of our own), so a held or refused message there shows as sent."""

    kind = "named-pipe"

    def __init__(self, target: str, token: str | None = None):
        self.target = target
        self.token = token or None
        self.available = bool(self.token)
        self.reason = "" if self.token else f"{TOKEN_ENV} is not set (Windows pipes require it)"
        self.from_addr = address(rf"\\.\pipe\LOCAL\cc-msg-claude-cron-{os.getpid()}")

    def send(self, body: str, msg_id: str, hook: Hook | None = None) -> list[StatusFrame]:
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


def is_pipe_path(path: str) -> bool:
    p = path.replace("/", "\\").lower()
    return p.startswith("\\\\.\\pipe\\") or p.startswith("\\\\?\\pipe\\")


def from_env(env: Mapping[str, str] | None = None) -> Transport:
    """The transport to the session that started this process, or a NullTransport saying why there is none."""
    env = os.environ if env is None else env
    target = env.get(SOCKET_ENV) or ""
    token = env.get(TOKEN_ENV) or None
    if not target:
        return NullTransport(f"{SOCKET_ENV} is not set: this process wasn't started by a Claude Code session")
    if is_pipe_path(target):
        if os.name != "nt":
            return NullTransport(f"{SOCKET_ENV} names a Windows pipe on {os.name}")
        return PipeTransport(target, token)
    if not hasattr(socket, "AF_UNIX"):
        return NullTransport(f"{SOCKET_ENV} names a Unix socket and this Python has no AF_UNIX")
    return UnixTransport(target, token)
