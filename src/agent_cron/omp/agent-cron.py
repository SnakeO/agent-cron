"""OMP cron transport: interactive MCP commands or a launchd standby for live OMP sessions."""
import json
import os
import queue
import select
import signal
import socket
import stat
import sys
import threading
from contextvars import ContextVar
from pathlib import Path

from agent_cron import server
from agent_cron.clock import Expired
from agent_cron.transport import MaybeSent, NotSent, Transport


class OmpTransport(Transport):
    kind = 'omp-socket'
    available = True

    def __init__(self, endpoint=None):
        owner = endpoint.name.split('.')[0] if endpoint else os.environ.get('PI_TERMINAL_OWNER_PID', '')
        if not owner.isdecimal():
            raise OSError('Open agent-cron from an interactive omp terminal.')
        self.replies = queue.Queue()
        self.conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self.conn.settimeout(3)
            self.conn.connect(str(endpoint or Path(__file__).parent / 'cron' / f'{owner}.v2.sock'))
            # Darwin SOL_LOCAL / LOCAL_PEERPID: don't send prompts to a stale or substituted socket.
            if endpoint and sys.platform == 'darwin' and self.conn.getsockopt(0, 2) != int(owner):
                raise OSError('OMP receiver PID mismatch')
            with self.conn.makefile('r', encoding='utf-8') as reader:
                self.session_id = reader.readline(256).strip()
            if not self.session_id:
                raise OSError('The omp session closed during connection.')
            if not endpoint:
                self.conn.settimeout(None)
        except (OSError, UnicodeError):
            self.conn.close()
            raise

    def send(self, body, msg_id, hook=None, *, window):
        data = (json.dumps({'prompt': body, 'deadline': window.deadline.timestamp() * 1000}) + '\n').encode()
        window.check()
        try:
            self.conn.sendall(data)
        except BrokenPipeError as exc:
            raise NotSent('The omp session closed.') from exc
        except OSError as exc:
            raise MaybeSent(str(exc)) from exc
        # Engine serializes dispatches, so only one receipt can be outstanding.
        try:
            reply = self.receive()
        except queue.Empty as exc:
            self.conn.shutdown(socket.SHUT_RDWR)
            raise MaybeSent('No receipt from omp.') from exc
        if reply == b'B':
            raise NotSent('omp is busy')
        if reply == b'X':
            raise Expired('Expired before omp could start a turn')
        if reply != b'A':
            raise MaybeSent('omp disconnected before acknowledging delivery')
        return []

    def receive(self):
        return self.replies.get(timeout=3)

    def close(self):
        self.conn.close()


class StandbyTransport(OmpTransport):
    kind = 'omp-launchd'

    def receive(self):
        # The service is single-threaded; only a dispatch can expect a byte.
        try:
            return self.conn.recv(1)
        except OSError as exc:
            self.conn.close()
            raise MaybeSent('No receipt from omp.') from exc


class Standby:
    """One engine per connected terminal. Never invent a destination or change a saved binding."""

    def __init__(self, directory):
        self.directory = directory
        self.engines = {}

    def close(self):
        for engine in self.engines.values():
            engine.stop()
        self.engines.clear()

    def reconcile(self):
        for path, engine in list(self.engines.items()):
            conn = engine.transport.conn
            # A readable idle socket is EOF or a late receipt, never a new request.
            stale = conn.fileno() < 0 or select.select([conn], [], [], 0)[0]
            if not stale:
                private = engine.ident.private_group
                groups = set(engine.store.bindings(engine.ident.session)) | {private}
                stale = groups != engine.bound.keys()
            if stale:
                self.engines.pop(path).stop()

        for path in self.directory.glob('*.v2.sock'):
            owner = path.name.removesuffix('.v2.sock')
            if path in self.engines or not owner.isdecimal() or not 0 < int(owner) < 2**31:
                continue
            try:
                info = path.lstat()
                if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                    continue
                os.kill(int(owner), 0)
                transport = StandbyTransport(path)
            except (OSError, UnicodeError):
                continue  # A closed terminal can leave a socket until its next start.
            # Don't inherit group or session overrides from launchd. The socket handshake
            # identifies the session; upstream loads its own private and saved groups.
            env = {'CLAUDE_CODE_SESSION_ID': transport.session_id}
            if 'AGENT_CRON_HOME' in os.environ:
                env['AGENT_CRON_HOME'] = os.environ['AGENT_CRON_HOME']
            engine = server.make_engine(env, transport=transport)
            engine.start(thread=False)
            self.engines[path] = engine

    def tick(self):
        self.reconcile()
        for engine in self.engines.values():
            # Upstream takes the same exclusive group locks as the MCP process.
            engine.tick()


def serve():
    stopping = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopping.set())
    standby = Standby(Path(__file__).parent / 'cron')
    try:
        while not stopping.is_set():
            standby.tick()
            # Use upstream's due-time calculation, but notice an idle MCP exit
            # or a newly opened terminal within ten seconds.
            wait = min((engine._sleep_for() for engine in standby.engines.values()), default=10)
            stopping.wait(min(10, wait))
    finally:
        standby.close()


current = ContextVar('omp_engine')
mcp = server.build_server(current)
active = None
lock = threading.Lock()


def stop_on_disconnect(engine):
    global active
    try:
        while reply := engine.transport.conn.recv(1):
            engine.transport.replies.put(reply)
    except OSError:
        pass  # socket closed on shutdown
    engine.transport.replies.put(b'')
    with lock:
        if active is engine:
            active = None
            engine.stop()


async def route(ctx, call_next):
    global active
    if ctx.method != 'tools/call':
        return await call_next(ctx)
    with lock:
        if active is None:
            try:
                transport = OmpTransport()
            except OSError as exc:
                return {'isError': True, 'content': [{'type': 'text', 'text': f'omp receiver unavailable: {exc}'}]}
            env = {**os.environ, 'CLAUDE_CODE_SESSION_ID': transport.session_id}
            active = server.make_engine(env, transport=transport)
            active.start()
            threading.Thread(target=stop_on_disconnect, args=(active,), daemon=True).start()
        token = current.set(active)
    try:
        return await call_next(ctx)
    finally:
        current.reset(token)


if __name__ == '__main__':
    if sys.argv[1:] == ['--service']:
        serve()
    else:
        mcp.middleware.append(route)
        server._exit_on_term()
        try:
            mcp.run('stdio')
        finally:
            with lock:
                if active:
                    active.stop()
                    active = None
