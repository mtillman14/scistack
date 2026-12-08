"""Pytest configuration for sciduck tests."""

import sys
from pathlib import Path

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

# The append-only guard fixtures (see sciduckdb/testing.py for how to use them).
from sciduckdb.testing import append_only_guard, append_only_guard_from_env  # noqa: E402,F401
