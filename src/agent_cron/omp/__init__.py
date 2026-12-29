"""Install the OMP receiver and login service for the current macOS user."""
from __future__ import annotations

import json
import os
import plistlib
import subprocess
import sys
import tempfile
from pathlib import Path

LABEL = 'local.vme.omp-agent-cron'  # Reuse the original integration's label, never start two services.


def installation(home: Path, python: str) -> dict[Path, bytes]:
    agent = home / '.omp/agent'
    source = Path(__file__).parent
    script = agent / 'agent-cron.py'
    receiver = agent / 'extensions/agent-cron.js'
    config = agent / 'mcp.json'
    plist = home / 'Library/LaunchAgents' / f'{LABEL}.plist'
    for path in (script, receiver, config, plist):
        if path.is_symlink():
            raise ValueError(f'Not replacing a symlink: {path}')
    settings = json.loads(config.read_text(encoding='utf-8')) if config.exists() else {}
    if not isinstance(settings, dict) or not isinstance(settings.setdefault('mcpServers', {}), dict):
        raise ValueError(f'Expected a JSON object with an mcpServers mapping in {config}')
    servers = settings['mcpServers']
    spec = {'type': 'stdio', 'command': python, 'args': ['-I', '${HOME}/.omp/agent/agent-cron.py'],
            'env': {'PI_TERMINAL_OWNER_PID': '${PI_TERMINAL_OWNER_PID}'}}
    files = {script: (source / script.name).read_bytes(), receiver: (source / receiver.name).read_bytes()}
    if servers.get('agent-cron') != spec:
        if 'agent-cron' in servers:
            raise ValueError(f'Conflicting agent-cron server in {config}; resolve it before installing')
        servers['agent-cron'] = spec
        files[config] = (json.dumps(settings, indent=2) + '\n').encode()
    files[plist] = plistlib.dumps({
        'Label': LABEL, 'ProgramArguments': [python, '-I', str(script), '--service'],
        'RunAtLoad': True, 'KeepAlive': True, 'ThrottleInterval': 10,
        'StandardErrorPath': str(home / 'Library/Logs' / f'{LABEL}.log'),
    })
    for path in list(files):
        if not path.exists():
            continue
        if path.read_bytes() == files[path]:
            del files[path]
        elif path != config:
            raise ValueError(f'Existing file differs: {path}; move it aside before installing')
    return files


def install(*, check: bool) -> None:
    if sys.platform != 'darwin':
        raise ValueError('The OMP login service requires macOS')
    home = Path.home()
    files = installation(home, sys.executable)
    domain = f'gui/{os.getuid()}'
    target = f'{domain}/{LABEL}'
    plist = home / 'Library/LaunchAgents' / f'{LABEL}.plist'
    state = subprocess.run(['launchctl', 'print', target], capture_output=True, text=True)
    if check and files:
        raise ValueError('Missing OMP configuration: ' + ', '.join(map(str, files)))
    if not state.returncode and not plist.exists():
        raise ValueError(f'Another service is already loaded as {target}')
    if not check:
        for path, data in files.items():
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
                staged = Path(tmp) / path.name
                staged.write_bytes(data)
                staged.chmod(0o600)
                staged.replace(path)
        if state.returncode:
            result = subprocess.run(['launchctl', 'bootstrap', domain, str(plist)], capture_output=True, text=True)
            if result.returncode:
                raise ValueError(f'launchctl bootstrap failed: {result.stderr.strip()}')
            state = subprocess.run(['launchctl', 'print', target], capture_output=True, text=True)
    if state.returncode or 'state = running' not in state.stdout:
        raise ValueError(f'Not running: {target}. Check launchctl print {target}')
    print(f'Running: {target}. Use agent-cron status to verify session delivery.')
