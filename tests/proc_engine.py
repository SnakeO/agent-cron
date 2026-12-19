"""An agent-cron engine in its own process, for multi-process tests.

    python proc_engine.py HOME GROUPS CLOCK_FILE OUT_FILE NAME

Delivers by appending one JSON line per message to OUT_FILE, reads the time from CLOCK_FILE, prints "ready" once
started (with its pid), and runs until its stdin closes (or it is killed).
"""

import json
import os
import sys

from agent_cron.clock import FileClock
from agent_cron.engine import Engine, Identity
from agent_cron.store import Store
from agent_cron.transport import Transport


class FileTransport(Transport):
    kind = "file"

    def __init__(self, out):
        self.out = out
        self.available = True

    def send(self, body, msg_id, hook=None, *, window=None):
        line = json.dumps({"pid": os.getpid(), "msg_id": msg_id, "head": body.splitlines()[0]}) + "\n"
        fd = os.open(self.out, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            if window:
                window.check()
            os.write(fd, line.encode())
        finally:
            os.close(fd)
        return []


def main():
    home, groups, clock_file, out, name = sys.argv[1:6]
    store = Store(home, FileClock(clock_file))
    ident = Identity(instance_id=f"proc-{name}", pid=os.getpid(), session=f"sess-{name}",
                     private_group=f"session-{name}", env_groups=[g for g in groups.split(",") if g])
    eng = Engine(store, FileTransport(out), ident, store.clock, tick=0.05, grace=300, retry=0.1)
    eng.start(thread=True)
    print(f"ready {os.getpid()}", flush=True)  # on Windows a venv's python.exe is a launcher with its own pid
    sys.stdin.read()
    eng.stop()


if __name__ == "__main__":
    main()
