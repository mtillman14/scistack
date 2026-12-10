"""
"Test glue": the consumer's for_each with a probe in place of the consumer
(``scidb.run.try_step.GlueProbe``), and the one rule for how a MATLAB run
applies Python glue (``scidb.run.glue.matlab_run_glue_whole_table``).

Why: Python glue feeding a MATLAB function runs inside MATLAB's embedded
Python, where no Python debugger is attached, so a breakpoint in the glue
never stopped. The glue test runs the same glue on the same input in the
caller's process instead. See docs/claude/free-code-glue-nodes.md,
"Testing glue on its own".

Covers:
- the probe reports each location's glued value and writes nothing;
- as a MATLAB run applies it, the glue sees the whole table, once;
- as a Python run applies it (the default), the glue sees each location's slice;
- a glue that raises is reported as a failure, not a crash;
- MATLAB glue is left as it is by as_in_matlab_run.
"""

import pandas as pd
import pytest

import scifor as _scifor
from scidb import GlueSpec, configure_database, for_each
from scidb.provenance.run_summary import recording_suppressed
from scidb.run.glue import as_in_matlab_run, matlab_run_glue_whole_table
from scidb.run.try_step import GlueProbe
from scifor import LoopHooks
from test_glue import SCHEMA, RawEMG, _seed_dataframe_variable


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "test_glue_probe.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


def _record_count(db) -> int:
    return db._duck.fetchall("SELECT COUNT(*) FROM _record")[0][0]


def _run_probe(db, glue, seen):
    """The glue test as the GUI runs it: the probe, no outputs, save off,
    skip_computed off, nothing recorded."""
    probe = GlueProbe(glue)
    failures: list = []

    def progress(info):
        probe.note_progress(info)
        if info.get("event") == "summary":
            failures.extend(info.get("failures") or [])

    with recording_suppressed():
        for_each(
            probe.fn,
            inputs={"emg": RawEMG},
            outputs=[],
            db=db,
            save=False,
            skip_computed=False,
            as_table=True,
            glue=glue,
            subject=[],
            session=[],
            hooks=LoopHooks(progress_fn=progress),
        )
    return probe.describe("glue_peek -> analyze", failures=failures)


def _peek(seen):
    def glue_peek(emg):
        seen.append(len(emg))
        return emg.assign(doubled=emg["signal"] * 2)

    return glue_peek


class TestMatlabRunRule:
    def test_python_glue_is_whole_table_in_a_matlab_run(self):
        spec = GlueSpec(name="g", fn=_peek([]))
        assert spec.whole_table is False  # a Python run's default
        (out,) = as_in_matlab_run({"emg": [spec]})["emg"]
        assert out.whole_table is matlab_run_glue_whole_table() is True
        assert out.body_hash == spec.body_hash

    def test_matlab_glue_is_left_as_it_is(self):
        spec = GlueSpec(name="g", language="matlab", source_text="function y = g(x)\ny = x;\nend")
        (out,) = as_in_matlab_run({"emg": [spec]})["emg"]
        assert out is spec


class TestGlueProbe:
    def test_reports_each_location_and_writes_nothing(self, db):
        _seed_dataframe_variable(db)
        before = _record_count(db)
        seen: list = []

        res = _run_probe(db, {"emg": [GlueSpec(name="glue_peek", fn=_peek(seen))]}, seen)

        assert res.total_rows == 2
        assert [r["location"] for r in res.rows] == [
            {"subject": "1", "session": "A"},
            {"subject": "2", "session": "A"},
        ]
        assert set(res.rows[0]["outputs"]) == {"emg"}
        assert res.failures == [] and res.notes == []
        assert _record_count(db) == before

    def test_as_a_matlab_run_the_glue_sees_the_whole_table_once(self, db):
        _seed_dataframe_variable(db)
        seen: list = []
        glue = as_in_matlab_run({"emg": [GlueSpec(name="glue_peek", fn=_peek(seen))]})

        res = _run_probe(db, glue, seen)

        assert seen == [4]  # both locations' rows, in one call
        assert res.total_rows == 2

    def test_as_a_python_run_the_glue_sees_each_location(self, db):
        _seed_dataframe_variable(db)
        seen: list = []

        _run_probe(db, {"emg": [GlueSpec(name="glue_peek", fn=_peek(seen))]}, seen)

        assert seen == [2, 2]

    def test_a_raising_glue_is_a_failure_not_a_crash(self, db):
        _seed_dataframe_variable(db)

        def glue_boom(emg):
            raise ValueError("bad column")

        res = _run_probe(db, {"emg": [GlueSpec(name="glue_boom", fn=glue_boom)]}, [])

        assert res.total_rows == 0
        assert res.failures, "the glue's error was not reported"
        assert "consumer was never reached" in res.notes[0]

    def test_no_glue_says_so(self, db):
        _seed_dataframe_variable(db)
        res = _run_probe(db, {}, [])
        assert "No glue feeds this function" in res.notes[0]
