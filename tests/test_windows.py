"""Windows only: the named-pipe transport writes the auth line, then the message, on one connection."""

import json
import os
import threading

import pytest

from claude_cron.transport import PipeTransport, from_env

pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows named pipes")


def test_pipe_transport_writes_auth_then_frame():
    from multiprocessing.connection import Listener

    name = rf"\\.\pipe\claude-cron-test-{os.getpid()}"
    got: list[bytes] = []
    listener = Listener(name, family="AF_PIPE")

    def serve():
        conn = listener.accept()
        data = b""
        while True:
            try:
                data += conn.recv_bytes()
            except (EOFError, OSError):
                break
        got.append(data)
        conn.close()

    th = threading.Thread(target=serve, daemon=True)
    th.start()
    t = from_env({"CLAUDE_CODE_MESSAGING_SOCKET": name, "CLAUDE_CODE_MESSAGING_TOKEN": "tok"})
    assert isinstance(t, PipeTransport) and t.available
    assert t.send("hello\nworld", "m-1") == []
    th.join(5)
    listener.close()
    lines = got[0].split(b"\n")
    assert json.loads(lines[0]) == {"type": "auth", "token": "tok"}
    frame = json.loads(lines[1])
    assert frame["msg_id"] == "m-1" and "hello\nworld" in frame["message"]["content"]


def test_pipe_without_token_is_unavailable():
    t = from_env({"CLAUDE_CODE_MESSAGING_SOCKET": r"\\.\pipe\LOCAL\cc-msg-0"})
    assert not t.available and "TOKEN" in t.reason
