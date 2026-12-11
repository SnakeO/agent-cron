"""Where agent-cron keeps its store and lock files.

macOS: ~/Library/Application Support/agent-cron, Linux: $XDG_DATA_HOME/agent-cron (~/.local/share/agent-cron),
Windows: %LOCALAPPDATA%\\agent-cron. AGENT_CRON_HOME (or legacy CLAUDE_CRON_HOME) overrides all of them.

If no agent-cron database exists yet but a legacy claude-cron database does, home() falls back to that folder so
existing schedules and live Claude Code / Antigravity sessions share one store and lock directory seamlessly.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path

import platformdirs

APP = "agent-cron"
LEGACY_APP = "claude-cron"
HOME_ENV = "AGENT_CRON_HOME"
LEGACY_HOME_ENV = "CLAUDE_CRON_HOME"
DB_NAME = "cron.db"


def home(env: Mapping[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    override = env.get(HOME_ENV) or env.get(LEGACY_HOME_ENV)
    if override:
        return Path(override).expanduser()
    primary = Path(platformdirs.user_data_dir(APP, appauthor=False, roaming=False))
    if db_path(primary).exists():
        return primary
    legacy = Path(platformdirs.user_data_dir(LEGACY_APP, appauthor=False, roaming=False))
    if db_path(legacy).exists():
        return legacy
    return primary


def ensure_home(path: Path) -> Path:
    """Create the store directory (mode 700 on POSIX) and its locks folder."""
    path.mkdir(parents=True, exist_ok=True)
    (path / "locks").mkdir(exist_ok=True)
    if os.name == "posix":
        os.chmod(path, 0o700)
        os.chmod(path / "locks", 0o700)
    return path


def db_path(base: Path) -> Path:
    return base / DB_NAME


def lock_path(base: Path, group: str) -> Path:
    return base / "locks" / f"group-{group}.lock"
