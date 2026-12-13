"""``for_each_prepare`` must carry glue chains across the bridge.

A glue node executes in the language of the run, so on the MATLAB path the
bodies run in ``+scidb/for_each.m`` — a ``.m`` function cannot execute inside
Python's prepare step. What prepare owns is the **identity** half: it hashes
each glue's source text, writes the virtual glue records the consumer binds
to, and reports back which nodes MATLAB must apply to which params.

This file covers the Python half only. The runtime half (MATLAB actually
applying the bodies and enforcing the row contract) needs a real MATLAB run by
the user — the standing gap, same as ``+scidb/Parameter.m``.

Runs entirely in Python without MATLAB, same pattern as
test_bridge_mapping_inputs.py.
"""

import sys
from pathlib import Path

_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(_root / "src"))
sys.path.insert(0, str(_root / "canonical-hash" / "src"))
sys.path.insert(0, str(_root / "sciduckdb" / "src"))
sys.path.insert(0, str(_root / "scimatlab" / "src"))

import pytest
from scidb.store.database import configure_database
from scidb.provenance.graph import GLUE_TYPE
from scimatlab.bridge.wire import _reconstruct_glue_chains
from scimatlab.bridge import (
    for_each_prepare,
    register_matlab_variable,
)

SCHEMA = ["subject", "trial"]

GLUE_SRC = "function out = glue_drop_baseline(emg)\n    out = removevars(emg, 'baseline');\nend\n"
GLUE_SRC_EDITED = (
    "function out = glue_drop_baseline(emg)\n"
    "    out = removevars(emg, 'baseline');\n"
    "    out.signal = out.signal + 1;\n"
    "end\n"
)


def _var_spec(type_name):
    return {"kind": "var_type", "type_name": type_name}


def _chain(source_text=GLUE_SRC, name="glue_drop_baseline"):
    return {
        "emg": [
            {
                "name": name,
                "source_text": source_text,
            }
        ]
    }


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "bridge_glue.duckdb", SCHEMA)
    yield db
    db.close()


def _seed(db, type_name):
    Raw = register_matlab_variable(type_name)
    for subject in (1, 2):
        db.save_variable(Raw, float(subject), subject=subject, trial=1)
    return Raw


class TestReconstruction:
    def test_structs_become_matlab_glue_specs(self):
        chains = _reconstruct_glue_chains(_chain())
        (spec,) = chains["emg"]
        assert spec.name == "glue_drop_baseline"
        assert spec.language == "matlab"
        assert spec.fn is None  # MATLAB runs the body, not Python

    def test_hash_is_derived_from_the_source_text(self):
        a = _reconstruct_glue_chains(_chain())["emg"][0]
        b = _reconstruct_glue_chains(_chain(GLUE_SRC_EDITED))["emg"][0]
        assert a.hash != b.hash

    def test_none_and_empty_are_no_glue(self):
        assert _reconstruct_glue_chains(None) == {}
        assert _reconstruct_glue_chains({}) == {}


class TestPreparePassesChainsBack:
    def test_per_iteration_chains_are_reported_to_matlab(self, db):
        _seed(db, "RawEmg_G1")
        register_matlab_variable("Filtered_G1")

        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": _var_spec("RawEmg_G1")},
            ["Filtered_G1"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=_chain(),
        )

        # The only list of what the MATLAB loop runs per iteration: MATLAB
        # installs exactly these, so no chain runs twice or not at all.
        assert prep["iteration_glue"] == {"emg": "matlab"}

    def test_no_glue_reports_an_empty_mapping(self, db):
        _seed(db, "RawEmg_G2")
        register_matlab_variable("Filtered_G2")

        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": _var_spec("RawEmg_G2")},
            ["Filtered_G2"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
        )

        assert prep["iteration_glue"] == {}

    def test_the_bodies_are_not_applied_python_side(self, db):
        # The MATLAB source text is not executable here; if prepare tried to
        # run it, this call would raise rather than return a prepared state.
        _seed(db, "RawEmg_G3")
        register_matlab_variable("Filtered_G3")

        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": _var_spec("RawEmg_G3")},
            ["Filtered_G3"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=_chain(),
        )

        assert prep["full_combos"], "prepare produced no combos"


class TestIdentityIsStillPythons:
    def test_virtual_glue_records_route_the_consumers_bindings(self, db):
        _seed(db, "RawEmg_G4")
        register_matlab_variable("Filtered_G4")

        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": _var_spec("RawEmg_G4")},
            ["Filtered_G4"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=_chain(),
        )

        # The selections MATLAB will apply already name the VIRTUAL rids —
        # that is what makes an edited MATLAB glue invalidate the consumer,
        # exactly as on the Python path.
        rid_values = {
            rid
            for sel in prep["row_selection"]
            for rids in sel.values()
            for rid in rids
        }
        real_rids = {
            r[0]
            for r in db._duck.fetchall(
                "SELECT record_id FROM _record WHERE type = ?", ["RawEmg_G4"]
            )
        }
        assert rid_values, "no rid discriminators in the combos"
        assert not (rid_values & real_rids), (
            "MATLAB combos still bind the raw records — an edited glue would "
            "not invalidate anything"
        )

    def test_editing_a_matlab_glue_moves_the_bindings(self, db):
        _seed(db, "RawEmg_G5")
        register_matlab_variable("Filtered_G5")

        def _rids(glue):
            prep = for_each_prepare(
                "analyze",
                "hash1",
                {"emg": _var_spec("RawEmg_G5")},
                ["Filtered_G5"],
                {},
                db=db,
                schema_keys=["subject", "trial"],
                glue=glue,
            )
            return {
                rid
                for sel in prep["row_selection"]
                for rids in sel.values()
                for rid in rids
            }

        assert _rids(_chain()) != _rids(_chain(GLUE_SRC_EDITED))

    def test_glue_type_is_the_shared_sentinel(self):
        # The MATLAB path must not invent its own record type.
        assert GLUE_TYPE == "__glue__"


# ---------------------------------------------------------------------------
# Extra inputs (constants) on Python glue in a MATLAB run, 2026-12-08
# ---------------------------------------------------------------------------
PY_GLUE_SRC = (
    "def glue_shift(emg, offset):\n"
    "    out = emg.copy()\n"
    "    out[out.columns[-1]] = out[out.columns[-1]] + offset\n"
    "    return out\n"
)


def _py_chain(path, extras, pipe_param="emg"):
    entry = {
        "name": "glue_shift",
        "language": "python",
        "source_text": "",
        "source_file": str(path),
        # The opt-in: this body reads the table, so it runs once, in prepare.
        "whole_table": True,
    }
    if extras is not None:
        entry["extra_inputs"] = extras
        entry["pipe_param"] = pipe_param
    return {"emg": [entry]}


class TestPythonGlueExtrasCrossTheBridge:
    """+scidb/for_each.m forwards a Python glue's 'pipe_param' and
    'extra_inputs' (built by the GUI's _format_glue_struct); the bridge must
    put them on the GlueSpec, or the glue fails as unbound in prepare."""

    def test_the_spec_carries_the_extras_and_the_piped_argument(self, tmp_path):
        path = tmp_path / "glue_shift.py"
        path.write_text(PY_GLUE_SRC)
        (spec,) = _reconstruct_glue_chains(_py_chain(path, {"offset": 10.0}))["emg"]
        assert spec.language == "python"
        assert spec.pipe_param == "emg"
        assert spec.extra_inputs == {"offset": 10.0}

    def test_the_extras_are_part_of_the_hash(self, tmp_path):
        path = tmp_path / "glue_shift.py"
        path.write_text(PY_GLUE_SRC)
        a = _reconstruct_glue_chains(_py_chain(path, {"offset": 10.0}))["emg"][0]
        b = _reconstruct_glue_chains(_py_chain(path, {"offset": 20.0}))["emg"][0]
        assert a.body_hash == b.body_hash
        assert a.hash != b.hash

    def test_no_extras_is_the_old_spec(self, tmp_path):
        path = tmp_path / "glue_shift.py"
        path.write_text(PY_GLUE_SRC)
        (spec,) = _reconstruct_glue_chains(_py_chain(path, None))["emg"]
        assert spec.extra_inputs == {}
        assert spec.pipe_param is None
        assert spec.hash == spec.body_hash

    def test_prepare_applies_the_glue_with_its_extra(self, db, tmp_path):
        path = tmp_path / "glue_shift.py"
        path.write_text(PY_GLUE_SRC)
        _seed(db, "RawEmg_G9")
        register_matlab_variable("Filtered_G9")

        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": _var_spec("RawEmg_G9")},
            ["Filtered_G9"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=_py_chain(path, {"offset": 10.0}),
        )
        assert prep["full_combos"], "prepare produced no combos"

    def test_prepare_refuses_a_python_glue_whose_extra_never_arrived(
        self, db, tmp_path
    ):
        """The guard for a MATLAB struct that lost its extras: refused before
        the run, naming the argument, not a TypeError inside the loop."""
        from scidb import GlueUnboundParameterError

        path = tmp_path / "glue_shift.py"
        path.write_text(PY_GLUE_SRC)
        _seed(db, "RawEmg_G10")
        register_matlab_variable("Filtered_G10")

        with pytest.raises(GlueUnboundParameterError, match="'offset'"):
            for_each_prepare(
                "analyze",
                "hash1",
                {"emg": _var_spec("RawEmg_G10")},
                ["Filtered_G10"],
                {},
                db=db,
                schema_keys=["subject", "trial"],
                glue=_py_chain(path, None),
            )

    def test_matlab_glue_with_extras_is_refused(self, db):
        from scidb import GlueExtraInputError

        _seed(db, "RawEmg_G11")
        register_matlab_variable("Filtered_G11")
        chain = _chain()
        chain["emg"][0]["extra_inputs"] = {"k": 1}

        with pytest.raises(GlueExtraInputError, match="Python glue only"):
            for_each_prepare(
                "analyze",
                "hash1",
                {"emg": _var_spec("RawEmg_G11")},
                ["Filtered_G11"],
                {},
                db=db,
                schema_keys=["subject", "trial"],
                glue=chain,
            )


TO_SAMPLES_SRC = (
    "def glue_to_samples(seconds, fs):\n"
    "    return seconds * fs\n"
)


def _to_samples_chain(path, **mode):
    entry = {
        "name": "glue_to_samples",
        "language": "python",
        "source_text": "",
        "source_file": str(path),
        "extra_inputs": {"fs": 2000.0},
        "pipe_param": "seconds",
        **mode,
    }
    return {"emg": [entry]}


class TestPerIterationPythonGlueInAMatlabRun:
    """Python glue on a variable input runs once per iteration in a MATLAB run
    too: prepare leaves the loaded table alone and names the chain in
    ``iteration_glue``; the MATLAB loop calls ``apply_iteration_glue`` with
    each iteration's value.

    Found on afl.duckdb (2026-12-11): until 2026-12-12 a MATLAB run handed
    Python glue the whole loaded table, once. A seconds-to-samples glue read
    ``df["seconds"].iloc[0]``, converted the first trial only, and the other
    trials were segmented with seconds used as sample indices.
    """

    def _prepare(self, db, tmp_path, suffix, **mode):
        from scimatlab.bridge.entry import for_each_describe_loaded_input

        path = tmp_path / "glue_to_samples.py"
        path.write_text(TO_SAMPLES_SRC)
        _seed(db, f"Seconds_{suffix}")
        register_matlab_variable(f"Samples_{suffix}")
        prep = for_each_prepare(
            "split_trials",
            "hash1",
            {"emg": _var_spec(f"Seconds_{suffix}")},
            [f"Samples_{suffix}"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=_to_samples_chain(path, **mode),
        )
        loaded = for_each_describe_loaded_input(prep["loaded_inputs"]["emg"])
        return prep, loaded

    def test_omitted_flag_takes_glue_spec_default(self, tmp_path):
        from scidb import GlueSpec

        path = tmp_path / "glue_to_samples.py"
        path.write_text(TO_SAMPLES_SRC)
        (spec,) = _reconstruct_glue_chains(_to_samples_chain(path))["emg"]
        assert spec.whole_table is GlueSpec.__dataclass_fields__["whole_table"].default
        assert spec.whole_table is False

    def test_prepare_leaves_the_table_alone_and_names_the_chain(self, db, tmp_path):
        prep, loaded = self._prepare(db, tmp_path, "P1")

        assert prep["iteration_glue"] == {"emg": "python"}
        # Not converted here: the loop does it, one iteration at a time.
        values = sorted(float(v) for v in loaded["data"]["Seconds_P1"])
        assert values == [1.0, 2.0]

    def test_every_iteration_is_converted_not_only_the_first(self, db, tmp_path, caplog):
        import logging

        from scimatlab.bridge import apply_iteration_glue, for_each_save

        prep, _ = self._prepare(db, tmp_path, "P2")

        # What +scidb/for_each.m does in its loop: one call per iteration,
        # with the value the function is about to receive.
        glued = [apply_iteration_glue(prep["handle"], "emg", v) for v in (1.0, 2.0)]
        assert glued == [2000.0, 4000.0]

        with caplog.at_level(logging.INFO):
            for_each_save(prep["handle"], [], save=False)
        assert any(
            "'emg': glue_to_samples ran per iteration: 2 call(s)" in r.getMessage()
            for r in caplog.records
        ), [r.getMessage() for r in caplog.records if "[glue]" in r.getMessage()]

    def test_a_dict_value_is_glued_as_the_function_gets_it(self, db, tmp_path):
        # The gait-events shape: one trial's struct, as to_python hands it over.
        import numpy as np

        from scimatlab.bridge import apply_iteration_glue, for_each_save

        path = tmp_path / "glue_events.py"
        path.write_text(
            "def glue_events(events, fs):\n"
            "    events['gaitEvents']['leftHeelStrikes'] = (\n"
            "        events['gaitEvents']['leftHeelStrikes'] * fs\n"
            "    )\n"
            "    return events\n"
        )
        _seed(db, "Seconds_P3")
        register_matlab_variable("Samples_P3")
        prep = for_each_prepare(
            "split_trials",
            "hash1",
            {"emg": _var_spec("Seconds_P3")},
            ["Samples_P3"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue={"emg": [{
                "name": "glue_events", "language": "python", "source_text": "",
                "source_file": str(path), "extra_inputs": {"fs": 2000.0},
                "pipe_param": "events",
            }]},
        )
        try:
            trials = [
                {"gaitEvents": {"leftHeelStrikes": np.array([1.959, 2.775])}},
                {"gaitEvents": {"leftHeelStrikes": np.array([3.617, 4.442])}},
            ]
            out = [apply_iteration_glue(prep["handle"], "emg", t) for t in trials]
            assert np.allclose(out[0]["gaitEvents"]["leftHeelStrikes"], [3918.0, 5550.0])
            assert np.allclose(out[1]["gaitEvents"]["leftHeelStrikes"], [7234.0, 8884.0])
        finally:
            for_each_save(prep["handle"], [], save=False)

    def test_whole_table_is_still_an_opt_in(self, db, tmp_path):
        # A body that reads across rows says so; prepare applies it once.
        path = tmp_path / "glue_cols.py"
        path.write_text("def glue_cols(emg):\n    return emg\n")
        _seed(db, "Seconds_P4")
        register_matlab_variable("Samples_P4")
        prep = for_each_prepare(
            "split_trials",
            "hash1",
            {"emg": _var_spec("Seconds_P4")},
            ["Samples_P4"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue={"emg": [{
                "name": "glue_cols", "language": "python", "source_text": "",
                "source_file": str(path), "whole_table": True,
            }]},
        )
        assert prep["iteration_glue"] == {}

    def test_a_param_with_no_python_glue_is_an_error_not_a_no_op(self, db, tmp_path):
        from scimatlab.bridge import apply_iteration_glue, for_each_save

        prep, _ = self._prepare(db, tmp_path, "P5")
        try:
            with pytest.raises(KeyError, match="no Python per-iteration glue on 'other'"):
                apply_iteration_glue(prep["handle"], "other", 1.0)
        finally:
            for_each_save(prep["handle"], [], save=False)

    def test_matlab_glue_is_the_matlab_loops(self, db):
        """A MATLAB chain is named for the loop too, and has no Python runner."""
        _seed(db, "RawEmg_G13")
        register_matlab_variable("Filtered_G13")
        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": _var_spec("RawEmg_G13")},
            ["Filtered_G13"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=_chain(),
        )
        assert prep["iteration_glue"] == {"emg": "matlab"}


class TestColumnSelectionBeforePythonGlueInAMatlabRun:
    """A whole-table Python glue (the opt-in) is applied in prepare. The
    input's column selection is applied first, and MATLAB is told to deliver
    every column the glue returned (``columns=[]``), so the glue sees what a
    per-iteration glue sees (docs/claude/free-code-glue-nodes.md §4c)."""

    def test_the_glue_sees_only_the_selection_and_matlab_gets_its_output(
        self, db, tmp_path
    ):
        import pandas as pd

        Raw = register_matlab_variable("RawEmg_G20")
        register_matlab_variable("Filtered_G20")
        for subject in (1, 2):
            db.save_variable(
                Raw,
                pd.DataFrame({"signal": [1.0, 2.0], "baseline": [0.5, 0.5]}),
                subject=subject,
                trial=1,
            )
        path = tmp_path / "glue_cols.py"
        path.write_text(
            "SEEN = []\n"
            "def glue_cols(emg):\n"
            "    SEEN.append(list(emg.columns))\n"
            "    return emg.rename(columns={'signal': 'sig'})\n"
        )
        chain = {"emg": [{
            "name": "glue_cols", "language": "python", "source_text": "",
            "source_file": str(path), "whole_table": True,
        }]}

        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": {"kind": "column_selection", "type_name": "RawEmg_G20",
                     "columns": ["signal"], "iterate": False}},
            ["Filtered_G20"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=chain,
        )

        from scimatlab.bridge.entry import for_each_describe_loaded_input

        desc = for_each_describe_loaded_input(prep["loaded_inputs"]["emg"])
        assert desc["kind"] == "column_selection"
        assert desc["columns"] == []  # every column the glue returned
        inner = desc["inner"]["data"]
        assert "baseline" not in inner.columns and "sig" in inner.columns


class TestColumnSelectionWithMatlabGlue:
    """MATLAB glue runs per iteration, in the MATLAB loop, on the value the
    function is about to receive. So prepare leaves the input's column
    selection alone: the loop applies it per combo, then the glue, as it
    would without glue (before 2026-12-12 prepare restricted the table and
    sent ``columns=[]`` for a body that ran on the whole table). The MATLAB
    half is tests/matlab/scidb/TestGlueColumnSelection.m."""

    def test_the_selection_reaches_matlab_untouched(self, db):
        import pandas as pd
        from scimatlab.bridge.entry import for_each_describe_loaded_input

        Raw = register_matlab_variable("RawEmg_G21")
        register_matlab_variable("Filtered_G21")
        for subject in (1, 2):
            db.save_variable(
                Raw,
                pd.DataFrame({"signal": [1.0, 2.0], "baseline": [0.5, 0.5]}),
                subject=subject,
                trial=1,
            )

        prep = for_each_prepare(
            "analyze",
            "hash1",
            {"emg": {"kind": "column_selection", "type_name": "RawEmg_G21",
                     "columns": ["signal"], "iterate": False}},
            ["Filtered_G21"],
            {},
            db=db,
            schema_keys=["subject", "trial"],
            glue=_chain(),
        )

        desc = for_each_describe_loaded_input(prep["loaded_inputs"]["emg"])
        assert desc["kind"] == "column_selection"
        assert list(desc["columns"]) == ["signal"]
        # The loop runs the chain, once per iteration.
        assert prep["iteration_glue"] == {"emg": "matlab"}
