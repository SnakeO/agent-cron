"""Where claude-cron keeps its store and lock files.

macOS: ~/Library/Application Support/claude-cron, Linux: $XDG_DATA_HOME/claude-cron (~/.local/share/claude-cron),
Windows: %LOCALAPPDATA%\\claude-cron. CLAUDE_CRON_HOME overrides all of them.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path

import platformdirs

APP = "claude-cron"
HOME_ENV = "CLAUDE_CRON_HOME"
DB_NAME = "cron.db"


def home(env: Mapping[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    override = env.get(HOME_ENV)
    if override:
        return Path(override).expanduser()
    return Path(platformdirs.user_data_dir(APP, appauthor=False, roaming=False))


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
