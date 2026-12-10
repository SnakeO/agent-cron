import json
import os
import socket
import time

import pytest

from claude_cron import schedule, transport
from claude_cron.store import Store
from claude_cron.transport import MAX_FRAME_BYTES, MaybeSent, NotSent, UnixTransport
from conftest import SimulatedCrash, crash_at, make_engine, needs_unix, utc

pytestmark = needs_unix


def fakepeer(*a, **kw):
    from fakepeer import FakePeer
    return FakePeer(*a, **kw)


def ux(peer_path, d, token="tok-123", **kw):
    return UnixTransport(peer_path, token, listen_path=os.path.join(d, "me.sock"), **kw)


def test_frame_shape_auth_and_exact_body(short_dir):
    body = "[claude-cron team/x run 1, scheduled now]\n\nLine one\n  indented \"quoted\" <tag> & stuff\nnaïve café 🎉\n"
    with fakepeer(short_dir) as peer:
        t = ux(peer.path, short_dir)
        assert t.send(body, "m-1") == []
        assert peer.wait()
        raw = peer.raw[0]
        first, second = raw.split(b"\n")[:2]
        assert json.loads(first) == {"type": "auth", "token": "tok-123"}
        frame = json.loads(second)
        assert (frame["msgV"], frame["type"], frame["priority"], frame["msg_id"]) == (1, "user", "next", "m-1")
        assert frame["from"] == "uds:" + os.path.join(short_dir, "me.sock")
        content = frame["message"]["content"]
        assert content.startswith(f'<cross-session-message from="{frame["from"]}" from-name="claude-cron">\n')
        assert peer.bodies() == [body]
        assert b"from-mode" not in raw
        assert "🎉".encode() in raw  # UTF-8 as is, not escaped


def test_no_token_means_no_auth_line(short_dir):
    with fakepeer(short_dir) as peer:
        ux(peer.path, short_dir, token=None).send("hi", "m-2")
        assert peer.wait() and peer.tokens == []


def test_address_encoding():
    assert transport.address("/tmp/cc socks/1.sock") == "uds:/tmp/cc%20socks/1.sock"
    assert transport.address("/tmp/é") == "uds:/tmp/%C3%A9"


def test_too_large_is_not_sent(short_dir):
    with fakepeer(short_dir) as peer:
        with pytest.raises(NotSent, match="too large"):
            ux(peer.path, short_dir).send("x" * (MAX_FRAME_BYTES + 10), "m-3")
        time.sleep(0.1)
        assert peer.raw == []


def test_missing_parent_and_stale_socket_are_not_sent(short_dir):
    with pytest.raises(NotSent):
        ux(os.path.join(short_dir, "gone.sock"), short_dir).send("hi", "m-4")
    stale = os.path.join(short_dir, "stale.sock")
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(stale)
    s.close()  # the file stays, nobody listens
    with pytest.raises(NotSent):
        ux(stale, short_dir).send("hi", "m-5")


def test_peer_resetting_after_reading_still_counts_as_sent(short_dir):
    with fakepeer(short_dir, behavior="reset") as peer:
        assert ux(peer.path, short_dir).send("hi", "m-6") == []
        assert peer.wait()


def test_peer_closing_before_reading_a_large_message_is_maybe_sent(short_dir):
    with fakepeer(short_dir, behavior="close-early") as peer:
        with pytest.raises((MaybeSent,)):
            ux(peer.path, short_dir).send("y" * 900_000, "m-7")


def test_status_on_the_same_connection(short_dir):
    with fakepeer(short_dir, status="held", via="conn") as peer:
        (st,) = ux(peer.path, short_dir).send("hi", "m-8")
        assert (st.status, st.orig_msg_id) == ("held", "m-8")


# --- through the engine ------------------------------------------------------------------------------------------


def engine_with_peer(home, clock, peer, d, **kw):
    t = ux(peer.path, d)
    eng = make_engine(Store(home, clock), t, groups=["team"], **kw)
    eng.store.add_job("team", "daily", "Do the thing.\nTwice.", schedule.make(cron="0 9 * * *", tz="UTC"))
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    return eng


def wait_state(store, want, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        rows = store.history(limit=5)
        if rows and rows[0]["state"] == want:
            return rows[0]
        time.sleep(0.05)
    return store.history(limit=5)[0]


def test_engine_delivers_and_a_held_message_is_never_resent(home, clock, short_dir):
    with fakepeer(short_dir, status="held", via="conn") as peer:
        eng = engine_with_peer(home, clock, peer, short_dir)
        eng.tick()
        eng.tick()
        assert peer.wait()
        r = wait_state(eng.store, "held")
        assert r["state"] == "held" and r["delivery"]["reason"] == "test says held"
        time.sleep(0.2)
        assert len(peer.frames) == 1
        assert peer.bodies()[0].startswith("[claude-cron team/daily run 1, scheduled 2026-12-10 09:00 UTC]")
        eng.stop()


def test_a_late_status_frame_arrives_on_our_own_socket(home, clock, short_dir):
    with fakepeer(short_dir, status="refused", via="listener", delay=0.3) as peer:
        eng = engine_with_peer(home, clock, peer, short_dir)
        eng.tick()
        assert eng.store.history(limit=1)[0]["state"] == "sent"
        r = wait_state(eng.store, "refused")
        assert r["state"] == "refused"
        eng.stop()
        assert not os.path.exists(os.path.join(short_dir, "me.sock"))


def test_missing_parent_leaves_the_run_pending(home, clock, short_dir):
    t = ux(os.path.join(short_dir, "nobody.sock"), short_dir)
    eng = make_engine(Store(home, clock), t, groups=["team"])
    eng.store.add_job("team", "daily", "x", schedule.make(cron="0 9 * * *", tz="UTC"))
    clock.set(utc(2026, 12, 10, 9, 0, 1))
    eng.tick()
    r = eng.store.history(limit=1)[0]
    assert r["state"] == "pending" and "could not connect" in r["error"]
    eng.stop()


def test_crash_during_a_real_write_becomes_unknown(home, clock, short_dir):
    with fakepeer(short_dir) as peer:
        eng = engine_with_peer(home, clock, peer, short_dir, hook=crash_at("mid_write"))
        with pytest.raises(SimulatedCrash):
            eng.tick()
        eng.abandon()
        eng.transport.close()
        time.sleep(0.2)
        assert peer.frames == []  # half a frame never makes a message
        again = make_engine(Store(home, clock), ux(peer.path, short_dir), name="b", session="s2", groups=["team"])
        again.tick()
        assert again.store.history(limit=1)[0]["state"] == "unknown"
        assert peer.frames == []
        again.stop()


def test_from_env():
    assert isinstance(transport.from_env({}), transport.NullTransport)
    assert not transport.from_env({}).available
    t = transport.from_env({"CLAUDE_CODE_MESSAGING_SOCKET": "/tmp/x.sock", "CLAUDE_CODE_MESSAGING_TOKEN": "t"})
    assert isinstance(t, UnixTransport) and t.available and t.token == "t"
    p = transport.from_env({"CLAUDE_CODE_MESSAGING_SOCKET": r"\\.\pipe\LOCAL\cc-msg-abc"})
    assert isinstance(p, transport.NullTransport) and "pipe" in p.reason
