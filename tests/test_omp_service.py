"""Exercise the OMP worker with an isolated store and a local Unix socket."""
import json
import os
import plistlib
import runpy
import socket
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from agent_cron import schedule, server
from agent_cron.clock import FakeClock
from agent_cron.omp import LABEL, installation
from agent_cron.store import Store
from agent_cron.transport import Transport

Standby = runpy.run_path(str(Path(__file__).parents[1] / 'src/agent_cron/omp/agent-cron.py'))['Standby']


def test_omp_install_preserves_other_servers_and_is_idempotent(tmp_path):
    config = tmp_path / '.omp/agent/mcp.json'
    config.parent.mkdir(parents=True)
    config.write_text('{"mcpServers":{"other":{"command":"other"}}}')
    planned = installation(tmp_path, '/test/python')
    for path, data in planned.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    servers = json.loads(config.read_text())['mcpServers']
    assert servers['other'] == {'command': 'other'}
    assert servers['agent-cron']['command'] == '/test/python'
    plist = plistlib.loads((tmp_path / 'Library/LaunchAgents' / f'{LABEL}.plist').read_bytes())
    assert plist['RunAtLoad'] and plist['KeepAlive']
    assert plist['ProgramArguments'] == ['/test/python', '-I', str(config.parent / 'agent-cron.py'), '--service']
    assert installation(tmp_path, '/test/python') == {}
    receiver = config.parent / 'extensions/agent-cron.js'
    receiver.write_text('custom receiver')
    with pytest.raises(ValueError, match='Existing file differs'):
        installation(tmp_path, '/test/python')
    assert receiver.read_text() == 'custom receiver'


@unittest.skipUnless(os.name == 'posix' and hasattr(socket, 'AF_UNIX'), 'requires Unix sockets')
class ServiceTest(unittest.TestCase):
    peer: socket.socket

    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir='/tmp')
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.enterContext(patch.dict(os.environ, AGENT_CRON_HOME=str(self.root)))
        self.clock = FakeClock(datetime.now(timezone.utc))
        self.store = Store(self.root, clock=self.clock)
        self.store.add_binding('original-session', 'work')
        self.service = Standby(self.root)
        self.addCleanup(self.service.close)
        self.address = self.root / f'{os.getpid()}.v2.sock'
        self.listener = self.enterContext(socket.socket(socket.AF_UNIX))
        self.listener.bind(str(self.address))
        self.address.chmod(0o600)
        self.listener.listen()
        self.listener.settimeout(3)
        self.receipts = []

    def attach(self, session='original-session', receipt=b'A'):
        ready = threading.Event()

        def receive():
            with self.listener.accept()[0] as conn:
                self.peer = conn
                conn.sendall((session + '\n').encode())
                ready.set()
                with conn.makefile('rb') as reader:
                    for line in reader:
                        self.receipts.append(json.loads(line)['prompt'])
                        conn.sendall(receipt)

        thread = threading.Thread(target=receive, daemon=True)
        thread.start()
        self.service.reconcile()
        self.assertTrue(ready.wait(3))
        engine = self.service.engines[self.address]
        engine.clock = engine.store.clock = self.clock
        return engine

    def schedule(self):
        due = self.clock.now() + timedelta(hours=7)
        self.store.add_job('work', 'one', 'check fixture', schedule.make(at=due, tz='UTC'))
        self.clock.set(due)

    def test_only_one_delivery_after_mcp_stops(self):
        transport = Transport()
        transport.available = True
        owner = server.make_engine({'CLAUDE_CODE_SESSION_ID': 'original-session', 'AGENT_CRON_HOME': str(self.root)},
                                   transport=transport)
        owner.start(thread=False)
        try:
            owner.tick()
            standby = self.attach()
            self.service.tick()
            self.assertIn('work', owner.owned)
            self.assertNotIn('work', standby.owned)
        finally:
            owner.stop()
        self.schedule()
        self.service.tick()
        self.service.tick()
        self.assertIn('work', standby.owned)
        self.assertEqual(len(self.receipts), 1)
        self.assertIn('check fixture', self.receipts[0])
        self.assertEqual(self.store.history()[0]['state'], 'sent')

    def test_session_switch_cannot_redirect_work(self):
        self.attach()
        self.service.tick()
        self.peer.shutdown(socket.SHUT_RDWR)
        replacement = self.attach('different-session')
        self.schedule()
        self.service.tick()
        self.assertNotIn('work', replacement.owned)
        self.assertFalse(self.receipts)
        self.assertFalse(self.store.history())

    def test_busy_receiver_does_not_count_as_delivery(self):
        self.attach(receipt=b'B')
        self.schedule()
        self.service.tick()
        self.assertEqual(self.store.history()[0]['state'], 'pending')
        self.clock.advance(seconds=301)
        self.service.tick()
        self.assertEqual(self.store.history()[0]['state'], 'skipped')
        self.assertEqual(len(self.receipts), 1)

    def test_unbinding_stops_delivery_even_if_the_terminal_stays_open(self):
        self.attach()
        self.service.tick()
        self.store.remove_binding('original-session', 'work')
        replacement = self.attach()
        self.schedule()
        self.service.tick()
        self.assertNotIn('work', replacement.owned)
        self.assertFalse(self.store.history())

    def test_no_receiver_does_not_claim_jobs(self):
        self.listener.close()
        self.schedule()
        self.service.tick()
        self.assertFalse(self.service.engines)
        self.assertFalse(self.store.history())


if __name__ == '__main__':
    unittest.main()
