"""get_db_revision: the extension's .duckdb watcher asks the commit log (G2).

The watcher used to skip a file change that landed within 1 s of the
server's own push (OWN_WRITE_WINDOW_MS), and that guess misfired both ways
(GitHub #23). The server now reports the newest revision another process
wrote; the extension (ownWrites.ts) refreshes only when it moved.
"""

import os
import subprocess
import sys
import textwrap

import pytest

from sciduckdb import set_writer_kind, writer_kind


@pytest.fixture(autouse=True)
def _gui_writer():
    before = set_writer_kind("gui")  # what server.main() does
    yield
    set_writer_kind(before)


def _foreign_write(path: str) -> None:
    code = textwrap.dedent(
        f"""
        from sciduckdb import DuckConnection
        duck = DuckConnection({path!r})
        # _variable_groups is an append-only log since B1: write its __log table.
        duck.execute("INSERT INTO _variable_groups__log (group_name, variable_name) VALUES ('ext', 'RawSignal')")
        duck.close()
        """
    )
    subprocess.run([sys.executable, "-c", code], check=True, env=os.environ.copy())


def test_gui_write_alone_does_not_move_the_foreign_revision(populated_db):
    from scistack_gui.server import METHODS

    before = METHODS["get_db_revision"]({})
    populated_db.add_to_var_group("g", ["RawSignal"])
    after = METHODS["get_db_revision"]({})
    assert writer_kind() == "gui"
    assert after["revision"] > (before["revision"] or 0)
    assert after["writer"] == "gui"
    assert after["foreign_revision"] == before["foreign_revision"]


def test_gui_write_then_external_write_moves_the_foreign_revision(populated_db):
    from scistack_gui.server import METHODS

    before = METHODS["get_db_revision"]({})
    populated_db.add_to_var_group("g", ["RawSignal"])  # the GUI writes
    path = populated_db._duck.db_path
    populated_db.close()
    _foreign_write(path)  # a script writes
    populated_db.reopen()
    populated_db.add_to_var_group("g2", ["RawSignal"])  # the GUI writes again

    after = METHODS["get_db_revision"]({})
    assert after["writer"] == "gui"  # the newest row is the GUI's ...
    assert after["foreign_revision"] > (before["foreign_revision"] or 0)  # ... yet a refresh is due
    assert after["foreign_writer"] == "script"
    assert after["foreign_pid"] != os.getpid()
    assert after["foreign_revision"] < after["revision"]
