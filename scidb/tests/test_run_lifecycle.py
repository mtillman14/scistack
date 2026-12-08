"""Run "started" and "ended" rows (G3; scidb.provenance.run_lifecycle).

Every Python ``for_each`` writes a started row before its loop and an ended
row (finished / failed / cancelled) at the end, never updating the first
(plan D1). A run started and never ended reads as running while its process
is alive and as crashed once it is gone.
"""

import os
import subprocess
import sys
import textwrap

import duckdb
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.model.exceptions import NotFoundError
from scidb.provenance.run_lifecycle import (
    CANCELLED,
    CRASHED,
    FAILED,
    FINISHED,
    RUNNING,
    end_status,
    pid_alive,
    run_state,
    run_states,
)
from scidb.provenance.run_report import run_report
from scidb.provenance.run_summary import recording_suppressed, run_summaries
from scifor.project import schema_order

SCHEMA = ["subject"]


class LcRaw(BaseVariable):
    pass


class LcOut(BaseVariable):
    pass


def lc_double(signal):
    return signal * 2


def lc_fragile(signal):
    if signal > 5:
        raise ValueError("too big")
    return signal


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    yield
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "lc.duckdb", SCHEMA)
    LcRaw.save(1.0, subject="S01")
    LcRaw.save(9.0, subject="S02")
    yield database
    database.close()


def _events(duck):
    return duck.fetchall(
        "SELECT run_id, event, status, function_name, pid FROM _run_event ORDER BY written_at, event DESC"
    )


def _run(fn, **kwargs):
    return for_each(fn, {"signal": LcRaw}, [LcOut], subject=["S01", "S02"], **kwargs)


def test_a_run_writes_started_then_ended_under_one_id(db):
    _run(lc_double)
    (summary,) = run_summaries(db._duck, "lc_double")
    (run_row,) = db._duck.fetchall("SELECT run_id FROM _run")
    assert run_row[0] == summary.run_id
    assert _events(db._duck) == [
        (summary.run_id, "started", None, "lc_double", os.getpid()),
        (summary.run_id, "ended", FINISHED, "lc_double", os.getpid()),
    ]
    state = run_state(db._duck, summary.run_id)
    assert state.state == FINISHED and not state.unfinished


def test_a_run_that_saves_nothing_still_starts_and_ends(db):
    _run(lc_double)
    _run(lc_double, skip_computed=True)
    newest, _first = run_summaries(db._duck, "lc_double")
    assert run_state(db._duck, newest.run_id).state == FINISHED
    assert len(_events(db._duck)) == 4


def test_a_run_stopped_at_an_error_ended_failed(db):
    with pytest.raises(ValueError):
        _run(lc_fragile, on_error="stop")
    (state,) = run_states(db._duck)
    assert state.state == FAILED
    # The summary and the ended row name the same run.
    (summary,) = run_summaries(db._duck, "lc_fragile")
    assert summary.run_id == state.run_id


def test_a_failing_combination_still_finished(db):
    """How the run ended, not what it computed: the verdict says that."""
    _run(lc_fragile)
    (state,) = run_states(db._duck)
    assert state.state == FINISHED
    (summary,) = run_summaries(db._duck, "lc_fragile")
    assert summary.verdict == "partial"


def test_end_status_rule():
    assert end_status(cancelled=True, stopped=False, error=None) == CANCELLED
    assert end_status(cancelled=False, stopped=False, error=KeyboardInterrupt()) == CANCELLED
    assert end_status(cancelled=False, stopped=True, error=None) == FAILED
    assert end_status(cancelled=False, stopped=False, error=RuntimeError()) == FAILED
    assert end_status(cancelled=False, stopped=False, error=None) == FINISHED


def test_try_mode_writes_no_lifecycle_rows(db):
    with recording_suppressed():
        _run(lc_double)
    assert _events(db._duck) == []


def test_a_run_is_visible_while_it_runs_from_a_second_connection(db):
    """The started row is committed before the loop: another connection,
    which sees only committed rows, reads the run as running."""
    path = db._duck.db_path
    seen = []

    def lc_watching(signal):
        other = duckdb.connect(str(path))
        try:
            seen.extend(run_states(_Duck(other)))
        finally:
            other.close()
        return signal

    for_each(lc_watching, {"signal": LcRaw}, [LcOut], subject=["S01"])
    assert [s.state for s in seen] == [RUNNING]
    assert seen[0].function_name == "lc_watching" and seen[0].pid == os.getpid()
    # And afterwards it has ended.
    assert run_state(db._duck, seen[0].run_id).state == FINISHED


class _Duck:
    """The one method run_states needs, over a plain DuckDB connection."""

    def __init__(self, con):
        self._con = con

    def fetchall(self, sql, params=None):
        return self._con.execute(sql, params or []).fetchall()


def test_a_killed_run_reads_as_crashed(tmp_path):
    """A script killed mid-run (os._exit: no finally runs) leaves a started
    row and no ended row; its process is gone, so the run reads as crashed,
    in the run states and in the run report."""
    path = tmp_path / "crash.duckdb"
    code = textwrap.dedent(
        f"""
        import os
        from scidb import BaseVariable, configure_database, for_each

        class LcRaw(BaseVariable):
            pass

        class LcOut(BaseVariable):
            pass

        def lc_dies(signal):
            os._exit(3)

        configure_database({str(path)!r}, ["subject"])
        LcRaw.save(1.0, subject="S01")
        print(os.getpid(), flush=True)
        for_each(lc_dies, {{"signal": LcRaw}}, [LcOut], subject=["S01"])
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True,
        cwd=tmp_path, env=os.environ.copy(), timeout=120,
    )
    assert proc.returncode == 3, proc.stderr
    child_pid = int(proc.stdout.split()[0])
    assert not pid_alive(child_pid)

    database = configure_database(path, ["subject"])
    try:
        (state,) = run_states(database._duck)
        assert state.state == CRASHED, state
        assert state.pid == child_pid and state.function_name == "lc_dies"
        assert run_states(database._duck, unfinished_only=True) == [state]
        assert "crashed" in state.status_line()
        with pytest.raises(NotFoundError, match="crashed or was killed"):
            run_report(database, state.run_id)
    finally:
        database.close()


def test_pid_alive_knows_this_process_and_refuses_invalid_ids():
    assert pid_alive(os.getpid()) is True
    assert pid_alive(0) is False
    assert pid_alive(-1) is False


def test_end_alone_ends_a_started_run_once_without_a_summary(db):
    """RunRecorder.end: the ended row for a started run that records no
    summary (the MATLAB bridge when its loop never reached its summary)."""
    from scidb.provenance.run_summary import RunRecorder

    rec = RunRecorder("lc_ext", language="matlab")
    run_id = rec.start(db)
    assert run_state(db._duck, run_id).state == RUNNING
    rec.end(KeyboardInterrupt())
    rec.end(None)  # once only: the first ending stands
    assert run_state(db._duck, run_id).state == CANCELLED
    assert run_summaries(db._duck, "lc_ext") == []
