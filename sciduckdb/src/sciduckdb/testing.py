"""Pytest fixtures for the append-only guard (``sciduckdb.append_only``).

Until plan WP A11 wires the guard into ``DuckConnection`` for good, tests
switch it on with these fixtures. Make them available to a test package with
ONE line in its ``conftest.py``::

    from sciduckdb.testing import append_only_guard, append_only_guard_from_env  # noqa: F401

Then either

- run one test file (or module) under the guard: put
  ``pytestmark = pytest.mark.usefixtures("append_only_guard")`` in it, or ask
  for ``append_only_guard`` as a test argument; or
- run any existing test files under the guard without editing them::

      SCISTACK_APPEND_ONLY_GUARD=1 python -m pytest scidb/tests/test_x.py

  (``append_only_guard_from_env`` is autouse and does nothing unless that
  variable is ``1``).

While the guard is on, every statement any ``DuckConnection`` runs (existing
connections included) is checked, and a forbidden one raises
``AppendOnlyViolation`` and logs ERROR. A11 deletes this module.
"""

import os

import pytest

from sciduckdb.append_only import guard_enabled

ENV_VAR = "SCISTACK_APPEND_ONLY_GUARD"


@pytest.fixture
def append_only_guard():
    """Check every DuckConnection statement against the append-only rule."""
    with guard_enabled():
        yield


@pytest.fixture(autouse=True)
def append_only_guard_from_env():
    """``append_only_guard`` for every test when ``SCISTACK_APPEND_ONLY_GUARD=1``."""
    if os.environ.get(ENV_VAR) == "1":
        with guard_enabled():
            yield
    else:
        yield
