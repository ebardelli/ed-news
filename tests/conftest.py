import sys
from pathlib import Path

# Ensure the repository root is on sys.path so tests can import the local package
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


import pytest


@pytest.fixture(autouse=True)
def _isolate_db_path(tmp_path, monkeypatch):
    """Point the configured DB at a per-test path so tests never read or write
    the developer's real ednews.db. Tests that need a DB create their own."""
    from ednews import build, config

    db_path = tmp_path / "ednews.db"
    monkeypatch.setattr(config, "DB_PATH", db_path)
    monkeypatch.setattr(build, "DB_FILE", db_path)
