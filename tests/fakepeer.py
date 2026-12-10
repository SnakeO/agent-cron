"""A stand-in for a Claude Code session's messaging socket, for tests."""

from __future__ import annotations

import json
import os
import socket
import struct
import threading
import time
from urllib.parse import unquote


class FakePeer:
    """Accepts one connection per message, records auth tokens and user frames, and can answer with a status.

    status: None, or a status string ("held", "refused") to send back
    via: "conn" (on the same connection) or "listener" (to the sender's own socket, after `delay`)
    behavior: "ok", "close-early" (accept and close without reading), "reset" (read, then reset the connection)
    """

    def __init__(self, directory: str, *, status: str | None = None, via: str = "conn", delay: float = 0.0,
                 behavior: str = "ok"):
        self.path = os.path.join(directory, "peer.sock")
        self.status, self.via, self.delay, self.behavior = status, via, delay, behavior
        self.frames: list[dict] = []
        self.tokens: list[str] = []
        self.raw: list[bytes] = []
        self.event = threading.Event()
        self._srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._srv.bind(self.path)
        self._srv.listen(16)
        self._srv.settimeout(0.2)
        self._stop = False
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def close(self):
        self._stop = True
        self._thread.join(2)
        self._srv.close()
        try:
            os.unlink(self.path)
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def bodies(self) -> list[str]:
        out = []
        for f in self.frames:
            content = f["message"]["content"]
            head, rest = content.split("\n", 1)
            out.append(rest.rsplit("\n</cross-session-message>", 1)[0])
        return out

    def wait(self, n: int = 1, timeout: float = 5.0) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if len(self.frames) >= n:
                return True
            time.sleep(0.02)
        return False

    def _loop(self):
        while not self._stop:
            try:
                conn, _ = self._srv.accept()
            except (socket.timeout, OSError):
                continue
            self._handle(conn)

    def _handle(self, conn: socket.socket):
        if self.behavior == "close-early":
            conn.close()
            self.raw.append(b"")
            return
        conn.settimeout(5)
        data = b""
        try:
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                data += chunk
        except OSError:
            pass
        self.raw.append(data)
        msg_id, sender = None, None
        for line in data.split(b"\n")[:-1]:  # only complete lines count
            frame = json.loads(line)
            if frame.get("type") == "auth":
                self.tokens.append(frame["token"])
            elif frame.get("type") == "user":
                self.frames.append(frame)
                msg_id, sender = frame["msg_id"], frame["from"]
        if self.behavior == "reset":
            conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            conn.close()
            return
        if self.status and msg_id:
            reply = json.dumps({"msgV": 1, "type": "control", "action": "peer_message_status", "status": self.status,
                                "reason": f"test says {self.status}", "orig_msg_id": msg_id, "msg_id": "m-x",
                                "from": "uds:" + self.path}).encode() + b"\n"
            if self.via == "conn":
                try:
                    conn.sendall(reply)
                except OSError:
                    pass
            else:
                threading.Thread(target=self._send_later, args=(sender, reply), daemon=True).start()
        conn.close()
        self.event.set()

    def _send_later(self, sender: str, reply: bytes):
        time.sleep(self.delay)
        path = unquote(sender[len("uds:"):])
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.connect(path)
            s.sendall(reply)
