"""A first open waits out another process's brief hold on the file.

Regression (scistack-debug.log 2026-12-08, run fozibydo): MATLAB's
``configure_database`` opened ``afl.duckdb`` at 11:29:14.620 while the GUI
held it for a request burst (11:29:14.139-14.917). Windows refused with "The
process cannot access the file because it is being used by another
process", and the run died. The GUI would have let go 0.3 s later.

The holder here is a real second process: within one process DuckDB shares
one instance per file, so no conflict could be produced in-process.
"""

import logging
import subprocess
import sys
import textwrap
import time

import duckdb
import pytest

from sciduckdb import DuckConnection, connect_file, lock_conflict

POSIX_ERROR = (
    'IO Error: Could not set lock on file "/data/afl.duckdb": Conflicting lock '
    "is held in /usr/bin/python3.11 (PID 73412). See also "
    "https://duckdb.org/docs/connect/concurrency"
)
WINDOWS_ERROR_WITH_HOLDER = (
    'IO Error: Cannot open file "C:\\data\\afl.duckdb": The process cannot '
    "access the file because it is being used by another process.\n\n"
    "File is already open in \n"
    "C:\\Program Files\\MATLAB\\R2023b\\bin\\win64\\MATLAB.exe (PID 53772)"
)
# Verbatim from MATLAB's Command Window, 2026-12-08: no holder, no PID.
WINDOWS_ERROR_BARE = (
    'IO Error: Cannot open file "C:\\Users\\mtillman\\Datasets\\AbilityForLife'
    '\\afl.duckdb": The process cannot access the file because it is being '
    "used by another process."
)


# --- recognising a lock conflict -------------------------------------------


def test_the_posix_wording_names_the_holder():
    conflict = lock_conflict(duckdb.IOException(POSIX_ERROR))
    assert conflict is not None
    assert conflict.pid == 73412
    assert conflict.holder == "/usr/bin/python3.11"


def test_the_windows_wording_names_the_holder():
    conflict = lock_conflict(duckdb.IOException(WINDOWS_ERROR_WITH_HOLDER))
    assert conflict is not None
    assert conflict.pid == 53772
    assert "MATLAB.exe" in conflict.holder


def test_the_bare_windows_wording_is_still_a_conflict():
    """The message MATLAB actually got carries neither holder nor PID."""
    conflict = lock_conflict(duckdb.IOException(WINDOWS_ERROR_BARE))
    assert conflict is not None
    assert conflict.pid is None and conflict.holder is None
    assert conflict.describe() == "another process"


def test_a_genuine_io_error_is_not_a_conflict():
    """Retrying it would only delay the real error."""
    assert lock_conflict(duckdb.IOException("IO Error: No such file")) is None


# --- waiting it out ---------------------------------------------------------


def _hold(path, seconds: float) -> subprocess.Popen:
    """Hold *path* read-write in another process for *seconds*.

    Returns once the holder has the file open, so the caller's first attempt
    is guaranteed to conflict.
    """
    code = textwrap.dedent(
        f"""
        import sys, time, duckdb
        con = duckdb.connect({str(path)!r})
        print("held", flush=True)
        time.sleep({seconds})
        con.close()
        """
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", code], stdout=subprocess.PIPE, text=True
    )
    assert proc.stdout.readline().strip() == "held"
    return proc


@pytest.fixture
def db_file(tmp_path):
    path = tmp_path / "shared.duckdb"
    connect_file(path).close()
    return path


def test_no_wait_means_one_attempt(db_file):
    """The default: the GUI's lock probe and its reopen loop rely on it."""
    holder = _hold(db_file, 30)
    try:
        start = time.monotonic()
        with pytest.raises(duckdb.IOException) as excinfo:
            connect_file(db_file)
        assert time.monotonic() - start < 1.0
        assert lock_conflict(excinfo.value) is not None
    finally:
        holder.kill()
        holder.wait()


def test_a_brief_hold_is_waited_out(db_file, caplog):
    """The 2026-12-08 race: the holder lets go well inside the wait."""
    holder = _hold(db_file, 1.5)
    try:
        with caplog.at_level(logging.INFO, logger="sciduck"):
            con = connect_file(db_file, lock_wait_s=10.0)
        con.close()
    finally:
        holder.wait()
    messages = [r.getMessage() for r in caplog.records]
    assert any("DuckDB open attempt 1" in m and "retrying" in m for m in messages), (
        "each lost attempt must be logged with who held the file"
    )
    assert any("succeeded on attempt" in m for m in messages)


def test_a_long_hold_gives_up_with_the_original_error(db_file, caplog):
    holder = _hold(db_file, 30)
    try:
        start = time.monotonic()
        with caplog.at_level(logging.INFO, logger="sciduck"):
            with pytest.raises(duckdb.IOException) as excinfo:
                connect_file(db_file, lock_wait_s=0.8)
        assert time.monotonic() - start < 3.0
        assert lock_conflict(excinfo.value) is not None
    finally:
        holder.kill()
        holder.wait()
    assert any("DuckDB open gave up" in r.getMessage() for r in caplog.records)


def test_a_first_open_waits_and_logs_acquired_only_once_granted(db_file, caplog):
    """DuckConnection's first open is MATLAB's configure_database. Its
    ACQUIRED line used to be logged BEFORE the open, so the log claimed a
    lock MATLAB was then refused."""
    holder = _hold(db_file, 1.5)
    try:
        with caplog.at_level(logging.DEBUG, logger="sciduck"):
            dc = DuckConnection(db_file)
        dc.close()
    finally:
        holder.wait()
    messages = [r.getMessage() for r in caplog.records]
    acquired = next(i for i, m in enumerate(messages) if "lock ACQUIRED" in m)
    retried = next(i for i, m in enumerate(messages) if "open attempt 1" in m)
    assert retried < acquired


def test_a_refused_open_logs_failed_not_acquired(db_file, caplog):
    holder = _hold(db_file, 30)
    try:
        with caplog.at_level(logging.DEBUG, logger="sciduck"):
            with pytest.raises(duckdb.IOException):
                DuckConnection(db_file, lock_wait_s=0.0)
    finally:
        holder.kill()
        holder.wait()
    messages = [r.getMessage() for r in caplog.records]
    assert not any("lock ACQUIRED" in m for m in messages)
    assert any("DuckDB open FAILED" in m for m in messages)
