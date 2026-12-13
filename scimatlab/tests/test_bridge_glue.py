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
        # What +scidb/for_each.m sends for Python glue: a MATLAB loop cannot
        # run it per iteration.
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


class TestPerIterationGlueInAMatlabRun:
    """Per-iteration glue runs only in the Python loop's per-combo wrapper. A
    MATLAB run loops in +scifor/for_each.m, so Python glue there must be
    whole-table (what +scidb/for_each.m sends), and anything else is refused
    before the loop rather than silently dropped."""

    def test_omitted_flag_takes_glue_spec_default(self, tmp_path):
        from scidb import GlueSpec

        path = tmp_path / "glue_shift.py"
        path.write_text(PY_GLUE_SRC)
        chain = _py_chain(path, None)
        del chain["emg"][0]["whole_table"]
        (spec,) = _reconstruct_glue_chains(chain)["emg"]
        assert spec.whole_table is GlueSpec.__dataclass_fields__["whole_table"].default

    def test_per_iteration_python_glue_is_refused(self, db, tmp_path):
        from scidb import GluePerIterationUnreachableError

        path = tmp_path / "glue_shift.py"
        path.write_text(PY_GLUE_SRC)
        _seed(db, "RawEmg_G12")
        register_matlab_variable("Filtered_G12")
        chain = _py_chain(path, {"offset": 10.0})
        chain["emg"][0]["whole_table"] = False

        with pytest.raises(GluePerIterationUnreachableError, match="'emg': glue_shift"):
            for_each_prepare(
                "analyze",
                "hash1",
                {"emg": _var_spec("RawEmg_G12")},
                ["Filtered_G12"],
                {},
                db=db,
                schema_keys=["subject", "trial"],
                glue=chain,
            )

    def test_matlab_glue_is_not_refused(self, db):
        """MATLAB chains run in +scidb/for_each.m's loop, once per iteration."""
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
        assert prep["full_combos"], "prepare produced no combos"


class TestColumnSelectionBeforePythonGlueInAMatlabRun:
    """A MATLAB run applies Python glue to the whole table in prepare. Since
    2026-12-10 the input's column selection is applied first, and MATLAB is
    told to deliver every column the glue returned (``columns=[]``), so the
    glue sees what a per-iteration glue sees (docs/claude/free-code-glue-nodes.md §4c)."""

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
