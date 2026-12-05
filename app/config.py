"""Configuration for the conveyor emergency-stop video preservation service.

All knobs are environment variables so the same image runs in Docker Compose
and in local tests without code changes.
"""
from __future__ import annotations

import os
from pathlib import Path


def _resolve_data_dir() -> Path:
    explicit = os.getenv("DATA_DIR")
    if explicit:
        return Path(explicit)
    # Inside the container the Compose file mounts a volume at /data.
    if Path("/data").is_dir():
        return Path("/data")
    # Local development: keep data next to the repository.
    return Path.cwd() / "data"


DATA_DIR: Path = _resolve_data_dir()
RING_DIR: Path = DATA_DIR / "ring"
PRESERVE_DIR: Path = DATA_DIR / "preserve"
TMP_DIR: Path = DATA_DIR / "tmp"
DB_PATH: Path = DATA_DIR / "state.db"

# Circular recording area: keep the newest N numbered segments.
RING_KEEP_SEGMENTS: int = int(os.getenv("RING_KEEP_SEGMENTS", "12"))

# Preservation quota, counted in DISTINCT segment sequence numbers across all
# accepted orders (overlapping windows share segments).
PRESERVE_QUOTA_SEGMENTS: int = int(os.getenv("PRESERVE_QUOTA_SEGMENTS", "30"))

# A preservation order anchored at k covers [k-HALF, k+HALF].
WINDOW_HALF: int = int(os.getenv("WINDOW_HALF", "2"))

# HTTP listen settings (used by `uvicorn` invocations / run_local.sh).
APP_HOST: str = os.getenv("APP_HOST", "0.0.0.0")
APP_PORT: int = int(os.getenv("APP_PORT", "8000"))


def ensure_dirs() -> None:
    """Create the on-disk layout. Safe to call repeatedly."""
    for directory in (DATA_DIR, RING_DIR, PRESERVE_DIR, TMP_DIR):
        directory.mkdir(parents=True, exist_ok=True)
