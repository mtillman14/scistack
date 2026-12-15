"""
Tests for glue nodes — transient in-memory reshaping between a variable and
the function consuming it (``scidb.run.glue``, Stage 1).

Design: ``docs/claude/free-code-glue-nodes.md``.

Covers:
- the column space is free: add / drop / rename / retype round-trips
- the row set is not: row-count, index and collapse-to-scalar all refuse
- hidden ``__record_id`` / ``__branch_params`` survive a glue untouched
- schema-key columns are visible but protected (dropped or retyped -> refuse)
- chains apply in order; a 2-parameter glue binds by stated binding, not name
- non-table (scalar) values skip the row contract
- fusion through ``for_each``: both loaded-column naming modes, Merge inputs,
  and the per-schema-key opt-in
- glue on a CONSTANT-fed parameter (the Parameter case): applied in prepare,
  recorded as a ``__constant_glue__`` history hop with the RAW value in
  ``__constants`` (test_constant_glue_provenance.py), MATLAB constant glue
  arriving pre-glued, and the EachOf recursion that used to drop glue entirely
- the one language gate (check_glue_executable): only MATLAB glue in a
  Python run is refused
- glue on a PathInput-fed parameter: test_pathinput_glue.py
"""

import logging

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import (
    BaseVariable,
    GlueChainOrderError,
    GlueLanguageMismatchError,
    GlueRowsChangedError,
    GlueSchemaKeysAlteredError,
    GlueSpec,
    Merge,
    Parameter,
    configure_database,
    for_each,
)
from scifor import EachOf
from scidb.run.glue import (
    apply_glue_chain,
    bulk_chain,
    chain_hash,
    check_glue_executable,
    normalize_glue,
    per_combo_chain,
)

SCHEMA = ["subject", "session"]


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "test_glue.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


# --- Variable types --------------------------------------------------------


class RawEMG(BaseVariable):
    """DataFrame-stored: the glue sees the user's own column names."""


class Force(BaseVariable):
    """Scalar-stored: the glue sees one data column named after the class."""


class Aux(BaseVariable):
    pass


class Analyzed(BaseVariable):
    pass


# --- Glue bodies -----------------------------------------------------------


def glue_drop_baseline(emg):
    return emg.drop(columns=["baseline"])


def glue_rename_signal(emg):
    return emg.rename(columns={"signal": "sig"})


def glue_add_double(emg):
    out = emg.copy()
    out["double"] = out["signal"] * 2
    return out


def glue_retype_signal(emg):
    out = emg.copy()
    out["signal"] = out["signal"].astype(str)
    return out


def glue_drop_rows(emg):
    return emg.iloc[:1]


def glue_collapse(emg):
    return float(emg["signal"].sum())


def glue_reindex(emg):
    return emg.set_index("signal")


def glue_drop_subject(emg):
    return emg.drop(columns=["subject"])


def glue_retype_subject(emg):
    out = emg.copy()
    out["subject"] = out["subject"].astype(int)
    return out


def glue_scale(value):
    return value * 10


def glue_combine(emg, offsets):
    """A 2-parameter glue: the piped table plus one extra bound input."""
    out = emg.copy()
    out["shifted"] = out["signal"] + offsets
    return out


def sum_signal(emg):
    return float(np.sum(emg["signal"]))


def pass_force(force):
    return float(force)


def sum_numeric(merged):
    return float(np.sum(merged.select_dtypes("number").values))


def _frame(n=3, *, hidden=True, subject="1"):
    df = pd.DataFrame(
        {
            "subject": [subject] * n,
            "signal": [1.0 * i for i in range(n)],
            "baseline": [0.5] * n,
        }
    )
    if hidden:
        df["__record_id"] = [f"rid{i}" for i in range(n)]
        df["__branch_params"] = ["{}"] * n
    return df


def _spec(fn, **kw):
    return GlueSpec(name=fn.__name__, fn=fn, **kw)


# ===========================================================================
# The column space is free
# ===========================================================================
class TestColumnSpaceIsFree:
    def test_drop_column(self):
        out = apply_glue_chain(
            _frame(), [_spec(glue_drop_baseline)], param="emg", schema_keys=SCHEMA
        )
        assert "baseline" not in out.columns
        assert "signal" in out.columns

    def test_rename_column(self):
        out = apply_glue_chain(
            _frame(), [_spec(glue_rename_signal)], param="emg", schema_keys=SCHEMA
        )
        assert "sig" in out.columns and "signal" not in out.columns

    def test_add_column(self):
        out = apply_glue_chain(
            _frame(), [_spec(glue_add_double)], param="emg", schema_keys=SCHEMA
        )
        assert out["double"].tolist() == [0.0, 2.0, 4.0]

    def test_retype_column(self):
        out = apply_glue_chain(
            _frame(), [_spec(glue_retype_signal)], param="emg", schema_keys=SCHEMA
        )
        assert out["signal"].tolist() == ["0.0", "1.0", "2.0"]

    def test_chain_of_two_applies_in_order(self):
        out = apply_glue_chain(
            _frame(),
            [_spec(glue_drop_baseline), _spec(glue_rename_signal)],
            param="emg",
            schema_keys=SCHEMA,
        )
        assert "baseline" not in out.columns
        assert "sig" in out.columns

    def test_empty_chain_is_identity(self):
        df = _frame()
        assert apply_glue_chain(df, [], param="emg") is df


# ===========================================================================
# Hidden bookkeeping columns
# ===========================================================================
class TestHiddenColumns:
    def test_record_id_survives_and_is_invisible_to_glue(self):
        seen = {}

        def glue_peek(emg):
            seen["cols"] = list(emg.columns)
            return emg

        out = apply_glue_chain(
            _frame(), [_spec(glue_peek)], param="emg", schema_keys=SCHEMA
        )
        # The glue never saw the internal columns...
        assert "__record_id" not in seen["cols"]
        assert "__branch_params" not in seen["cols"]
        # ...but they came back attached to the right rows.
        assert out["__record_id"].tolist() == ["rid0", "rid1", "rid2"]
        assert out["__branch_params"].tolist() == ["{}"] * 3

    def test_record_id_survives_a_column_drop(self):
        out = apply_glue_chain(
            _frame(), [_spec(glue_drop_baseline)], param="emg", schema_keys=SCHEMA
        )
        assert out["__record_id"].tolist() == ["rid0", "rid1", "rid2"]

    def test_glue_authored_internal_column_loses_to_bookkeeping(self):
        def glue_fake_rid(emg):
            out = emg.copy()
            out["__record_id"] = "spoofed"
            return out

        out = apply_glue_chain(
            _frame(), [_spec(glue_fake_rid)], param="emg", schema_keys=SCHEMA
        )
        assert out["__record_id"].tolist() == ["rid0", "rid1", "rid2"]

    def test_frame_without_hidden_columns_is_fine(self):
        out = apply_glue_chain(
            _frame(hidden=False),
            [_spec(glue_drop_baseline)],
            param="emg",
            schema_keys=SCHEMA,
        )
        assert list(out.columns) == ["subject", "signal"]


# ===========================================================================
# The row set is not free
# ===========================================================================
class TestRowPreservationContract:
    def test_dropping_rows_raises(self):
        with pytest.raises(GlueRowsChangedError) as exc:
            apply_glue_chain(
                _frame(), [_spec(glue_drop_rows)], param="emg", schema_keys=SCHEMA
            )
        msg = str(exc.value)
        assert "glue_drop_rows" in msg and "emg" in msg
        assert "3 row(s) in, 1 row(s) out" in msg

    def test_collapsing_to_a_scalar_raises(self):
        with pytest.raises(GlueRowsChangedError):
            apply_glue_chain(
                _frame(), [_spec(glue_collapse)], param="emg", schema_keys=SCHEMA
            )

    def test_reindexing_raises(self):
        with pytest.raises(GlueRowsChangedError):
            apply_glue_chain(
                _frame(), [_spec(glue_reindex)], param="emg", schema_keys=SCHEMA
            )

    def test_scalar_input_skips_the_row_contract(self):
        assert apply_glue_chain(4.0, [_spec(glue_scale)], param="v") == 40.0

    def test_array_input_skips_the_row_contract(self):
        out = apply_glue_chain(
            np.array([1.0, 2.0]), [_spec(glue_scale)], param="v"
        )
        assert out.tolist() == [10.0, 20.0]


# ===========================================================================
# Schema keys: visible but protected
# ===========================================================================
class TestSchemaKeyProtection:
    def test_schema_keys_are_visible_to_glue(self):
        seen = {}

        def glue_peek(emg):
            seen["cols"] = list(emg.columns)
            return emg

        apply_glue_chain(
            _frame(), [_spec(glue_peek)], param="emg", schema_keys=SCHEMA
        )
        assert "subject" in seen["cols"]

    def test_dropping_a_schema_key_raises(self):
        with pytest.raises(GlueSchemaKeysAlteredError) as exc:
            apply_glue_chain(
                _frame(), [_spec(glue_drop_subject)], param="emg", schema_keys=SCHEMA
            )
        assert "subject" in str(exc.value)

    def test_retyping_a_schema_key_raises(self):
        # int/str is the dangerous one: Step 5 stringifies schema values, so a
        # retyped key makes every combo filter miss and the run "succeeds"
        # having produced nothing.
        with pytest.raises(GlueSchemaKeysAlteredError) as exc:
            apply_glue_chain(
                _frame(), [_spec(glue_retype_subject)], param="emg", schema_keys=SCHEMA
            )
        assert "subject" in str(exc.value)

    def test_a_key_absent_from_the_table_is_not_required(self):
        # "session" is a schema key of the dataset but not a column of this
        # table (aggregation drops keys below the lowest iterated level).
        out = apply_glue_chain(
            _frame(), [_spec(glue_drop_baseline)], param="emg", schema_keys=SCHEMA
        )
        assert "session" not in out.columns


# ===========================================================================
# Chains, hashes and bindings
# ===========================================================================
class TestChains:
    def test_normalize_accepts_a_bare_callable(self):
        chains = normalize_glue({"emg": glue_drop_baseline})
        assert [s.name for s in chains["emg"]] == ["glue_drop_baseline"]

    def test_normalize_accepts_a_list(self):
        chains = normalize_glue({"emg": [glue_drop_baseline, glue_rename_signal]})
        assert len(chains["emg"]) == 2

    def test_chain_hash_is_order_sensitive(self):
        a, b = _spec(glue_drop_baseline), _spec(glue_rename_signal)
        assert chain_hash([a, b]) != chain_hash([b, a])

    def test_chain_hash_is_content_derived_not_name_derived(self):
        same_name_a = GlueSpec(name="glue_x", fn=glue_drop_baseline)
        same_name_b = GlueSpec(name="glue_x", fn=glue_rename_signal)
        assert same_name_a.hash != same_name_b.hash

    def test_mixed_language_chain_refused(self):
        with pytest.raises(GlueLanguageMismatchError):
            normalize_glue(
                {
                    "emg": [
                        _spec(glue_drop_baseline),
                        GlueSpec(
                            name="glue_m", language="matlab", source_text="function y=f(x)\ny=x;\nend"
                        ),
                    ]
                }
            )

    def test_matlab_glue_refused_in_a_python_run(self):
        chains = normalize_glue(
            {
                "emg": GlueSpec(
                    name="glue_m", language="matlab", source_text="function y=f(x)\ny=x;\nend"
                )
            }
        )
        with pytest.raises(GlueLanguageMismatchError, match="cannot execute a .m file"):
            check_glue_executable(chains, "python")

    def test_every_other_language_and_run_pair_is_allowed(self):
        """Glue does not care which language its consumer runs in
        (docs/claude/free-code-glue-nodes.md §1, issue #21): Python glue runs
        in either run, MATLAB glue in a MATLAB run."""
        py_chain = normalize_glue({"emg": _spec(glue_drop_baseline)})
        m_chain = normalize_glue(
            {
                "emg": GlueSpec(
                    name="glue_m", language="matlab", source_text="function y=f(x)\ny=x;\nend"
                )
            }
        )
        check_glue_executable(py_chain, "python")
        check_glue_executable(py_chain, "matlab")
        check_glue_executable(m_chain, "matlab")

    def test_matlab_glue_cannot_be_whole_table(self):
        # A MATLAB body runs in the MATLAB loop, per iteration; nothing runs
        # one on the whole loaded table. Refused, so a stored hop's mode is
        # always the mode that ran.
        with pytest.raises(ValueError, match="MATLAB glue runs per iteration"):
            GlueSpec(
                name="glue_m", language="matlab", source_text="x", whole_table=True
            )
        assert not GlueSpec(name="glue_m", language="matlab", source_text="x").whole_table

    def test_whole_table_glue_after_per_iteration_glue_refused(self):
        with pytest.raises(GlueChainOrderError):
            normalize_glue(
                {
                    "emg": [
                        _spec(glue_rename_signal),
                        _spec(glue_drop_baseline, whole_table=True),
                    ]
                }
            )

    def test_bulk_and_per_combo_split(self):
        chain = [
            _spec(glue_drop_baseline, whole_table=True),
            _spec(glue_scale),
        ]
        assert [s.name for s in bulk_chain(chain)] == ["glue_drop_baseline"]
        assert [s.name for s in per_combo_chain(chain)] == ["glue_scale"]

    def test_two_parameter_glue_binds_by_stated_binding_not_by_name(self):
        # The extra input is bound to the glue's own parameter name, and the
        # piped table lands on the first parameter — the glue's parameter
        # names match nothing in the consuming call.
        spec = GlueSpec(
            name="glue_combine", fn=glue_combine, extra_inputs={"offsets": 100.0}
        )
        out = apply_glue_chain(
            _frame(), [spec], param="not_called_emg", schema_keys=SCHEMA
        )
        assert out["shifted"].tolist() == [100.0, 101.0, 102.0]

    def test_two_parameter_glue_explicit_pipe_param(self):
        def glue_swapped(offsets, emg):
            out = emg.copy()
            out["shifted"] = out["signal"] + offsets
            return out

        spec = GlueSpec(
            name="glue_swapped",
            fn=glue_swapped,
            pipe_param="emg",
            extra_inputs={"offsets": 1.0},
        )
        out = apply_glue_chain(_frame(), [spec], param="emg", schema_keys=SCHEMA)
        assert out["shifted"].tolist() == [1.0, 2.0, 3.0]


# ===========================================================================
# Fusion through for_each
# ===========================================================================
def _seed_dataframe_variable(db):
    for subj in ("1", "2"):
        RawEMG.save(
            pd.DataFrame({"signal": [1.0, 2.0], "baseline": [0.5, 0.5]}),
            db=db,
            subject=subj,
            session="A",
        )


def _seed_scalar_variable(db):
    for i, subj in enumerate(("1", "2"), start=1):
        Force.save(float(i), db=db, subject=subj, session="A")
        Aux.save(float(i * 10), db=db, subject=subj, session="A")


class TestFusionThroughForEach:
    def test_dataframe_variable_reaches_glue_under_its_own_column_names(self, db):
        _seed_dataframe_variable(db)
        seen = []

        def glue_peek(emg):
            seen.append(list(emg.columns))
            return emg

        for_each(
            sum_signal,
            inputs={"emg": RawEMG},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"emg": _spec(glue_peek)},
            subject=[],
            session=[],
        )

        assert seen, "glue was never applied"
        # The user's own DataFrame column names, plus schema keys. No column
        # is named after the variable class.
        assert "signal" in seen[0] and "baseline" in seen[0]
        assert "RawEMG" not in seen[0]
        assert "subject" in seen[0]

    def test_scalar_variable_reaches_glue_as_one_column_named_after_the_class(
        self, db
    ):
        _seed_scalar_variable(db)
        seen = []

        def glue_peek(force):
            seen.append(list(force.columns))
            return force

        for_each(
            pass_force,
            inputs={"force": Force},
            outputs=[Analyzed],
            db=db,
            glue={"force": _spec(glue_peek, whole_table=True)},
            subject=[],
            session=[],
        )

        assert seen, "glue was never applied"
        assert Force.view_name() in seen[0]

    def test_glue_changes_what_the_consuming_function_receives(self, db):
        _seed_dataframe_variable(db)
        received = []

        def analyze(emg):
            received.append(list(emg.columns))
            return float(np.sum(emg["signal"]))

        for_each(
            analyze,
            inputs={"emg": RawEMG},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"emg": _spec(glue_drop_baseline)},
            subject=[],
            session=[],
        )

        assert received, "consuming function was never called"
        assert all("baseline" not in cols for cols in received)

    def test_glue_output_is_never_saved(self, db):
        _seed_dataframe_variable(db)

        for_each(
            sum_signal,
            inputs={"emg": RawEMG},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"emg": _spec(glue_drop_baseline)},
            subject=[],
            session=[],
        )

        # Only the consumer's output landed; glue produced no variable.
        rows = db._duck.fetchall(
            "SELECT DISTINCT type FROM _record WHERE type IS NOT NULL"
        )
        types = {r[0] for r in rows}
        assert "Analyzed" in types
        assert not any(str(t).startswith("glue_") for t in types)

    def test_glue_on_a_merge_param(self, db):
        # A Merge has no single loaded table at the fusion point — it stays a
        # set of constituent frames until scifor joins them per combo — so its
        # chain is applied post-slice, on the merged frame.
        _seed_scalar_variable(db)
        seen = []

        def glue_peek(merged):
            seen.append(list(merged.columns))
            return merged

        for_each(
            sum_numeric,
            inputs={"merged": Merge(Force, Aux, name="merged")},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"merged": _spec(glue_peek)},
            subject=[],
            session=[],
        )

        assert seen, "glue was never applied to the Merge input"
        assert "Force" in seen[0] and "Aux" in seen[0]

    def test_glue_on_a_merge_param_warns_that_identity_is_untracked(self, db, caplog):
        # The known gap, asserted so it can't quietly become silent: a Merge's
        # constituents are loaded WITHOUT record ids, so there is no rid to
        # route through a virtual glue record. The glue still reshapes the
        # data; editing it will not invalidate downstream results. Anything
        # that makes this warning stop firing has either fixed the gap (update
        # this test) or hidden it (a regression).
        _seed_scalar_variable(db)

        with caplog.at_level(logging.WARNING, logger="scidb"):
            for_each(
                sum_numeric,
                inputs={"merged": Merge(Force, Aux, name="merged")},
                outputs=[Analyzed],
                db=db,
                as_table=True,
                glue={"merged": _spec(glue_scale)},
                subject=[],
                session=[],
            )

        assert any(
            "cannot be recorded in the provenance graph" in r.message
            for r in caplog.records
        ), "the Merge identity gap was not reported"

    def test_row_changing_glue_fails_the_run(self, db):
        _seed_dataframe_variable(db)
        with pytest.raises(GlueRowsChangedError):
            for_each(
                sum_signal,
                inputs={"emg": RawEMG},
                outputs=[Analyzed],
                db=db,
                as_table=True,
                glue={"emg": _spec(glue_drop_rows, whole_table=True)},
                subject=[],
                session=[],
            )

    def test_row_changing_per_iteration_glue_fails_every_iteration(
        self, db, caplog
    ):
        """Per iteration, the row contract is checked on each slice. A breach is
        that iteration's failure (reported like any function error), not an
        exception out of the run — and nothing is saved."""
        _seed_dataframe_variable(db)
        with caplog.at_level(logging.INFO):
            results = for_each(
                sum_signal,
                inputs={"emg": RawEMG},
                outputs=[Analyzed],
                db=db,
                as_table=True,
                glue={"emg": _spec(glue_drop_rows)},
                subject=[],
                session=[],
            )
        assert len(results) == 0
        assert any(
            "GlueRowsChangedError" in r.getMessage() for r in caplog.records
        ), "the row-set breach was not reported"

    def test_glue_runs_per_iteration_by_default(self, db):
        _seed_scalar_variable(db)
        seen = []

        def glue_double(force):
            seen.append(force)
            return force * 2

        results = for_each(
            pass_force,
            inputs={"force": Force},
            outputs=[Analyzed],
            db=db,
            glue={"force": _spec(glue_double)},
            subject=[],
            session=[],
        )

        # One call per combo, each with the already-sliced scalar — not the
        # whole two-row table.
        assert len(seen) == 2
        assert all(np.isscalar(v) or np.ndim(v) == 0 for v in seen)
        assert sorted(float(r) for r in results["Analyzed"]) == [2.0, 4.0]

    def test_the_log_says_where_each_glue_runs(self, db, caplog):
        # The trail for "my glue converted only the first trial"
        # (afl.duckdb, 2026-12-11): a body written for one slice was handed
        # the whole table, and nothing said so. One line per node names the
        # site, and the whole-table one gives the row count.
        _seed_scalar_variable(db)

        def glue_same(force):
            return force

        def run(**mode):
            caplog.clear()
            with caplog.at_level(logging.INFO):
                for_each(
                    pass_force,
                    inputs={"force": Force},
                    outputs=[Analyzed],
                    db=db,
                    glue={"force": _spec(glue_same, **mode)},
                    subject=[],
                    session=[],
                )
            return [r.getMessage() for r in caplog.records if "[glue]" in r.getMessage()]

        per_iteration = run()
        assert any(
            "'force': glue_same (python) runs per iteration" in m
            for m in per_iteration
        ), per_iteration
        # ... and what it cost: one call per combo.
        assert any(
            "'force': glue_same ran per iteration: 2 call(s)" in m
            for m in per_iteration
        ), per_iteration

        whole = run(whole_table=True)
        assert any(
            "'force': glue_same (python) runs once, on the whole loaded table "
            "(2 row(s)" in m
            for m in whole
        ), whole
        assert not any("ran per iteration" in m for m in whole), whole

    def test_glue_for_an_unknown_param_is_a_warning_not_a_crash(self, db):
        _seed_dataframe_variable(db)
        result = for_each(
            sum_signal,
            inputs={"emg": RawEMG},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"nope": _spec(glue_drop_baseline)},
            subject=[],
            session=[],
        )
        assert result is not None and not result.empty


# ===========================================================================
# Glue on a constant-fed parameter (the Parameter case)
# ===========================================================================
def scale_signal(emg, factor):
    return float(np.sum(emg["signal"]) * factor)


def glue_double_factor(factor):
    return factor * 2


def glue_pick_high(config):
    return config["high"]


class TestConstantGlue:
    """A ``Parameter``-fed parameter is glued in prepare, before the version
    keys are built, so the glued value's hash can enter identity: the RAW
    value stays in ``__constants`` and the consumer binds a virtual
    ``__constant_glue__`` record — see ``apply_constant_glue`` and
    test_constant_glue_provenance.py for the history side.
    """

    def test_a_single_valued_parameter_is_glued(self, db):
        _seed_dataframe_variable(db)
        results = for_each(
            scale_signal,
            inputs={"emg": RawEMG, "factor": Parameter(3)},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"factor": _spec(glue_double_factor)},
            subject=[],
            session=[],
        )
        # sum(signal) = 3.0 per subject, factor 3 doubled to 6 -> 18.0
        assert sorted(float(r) for r in results["Analyzed"]) == [18.0, 18.0]

    def test_a_dict_valued_parameter_is_restructured(self, db):
        _seed_dataframe_variable(db)
        results = for_each(
            scale_signal,
            inputs={
                "emg": RawEMG,
                "factor": Parameter({"low": 1, "high": 10}),
            },
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"factor": _spec(glue_pick_high)},
            subject=[],
            session=[],
        )
        assert sorted(float(r) for r in results["Analyzed"]) == [30.0, 30.0]

    def test_every_value_of_a_multi_valued_parameter_is_glued(self, db):
        """The fan-out and the glue compose without either knowing about the
        other: ``for_each``'s Step 1 expands the EachOf into one recursive
        call per value, and each call glues its own concrete value."""
        _seed_dataframe_variable(db)
        results = for_each(
            scale_signal,
            inputs={"emg": RawEMG, "factor": Parameter(1, 2)},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"factor": _spec(glue_double_factor)},
            subject=[],
            session=[],
        )
        # factors 1 and 2 doubled to 2 and 4; sum(signal) = 3.0 per subject.
        assert sorted(float(r) for r in results["Analyzed"]) == [6.0, 6.0, 12.0, 12.0]

    def test_editing_a_constant_glue_body_recomputes(self, db):
        """An edited body changes the chain hash inside the virtual glue
        record's id — a binding ``skip_computed`` compares — so the consumer
        recomputes. If identity held only the raw Parameter value, the edit
        would leave every downstream record green and stale (§2)."""

        def glue_triple_factor(factor):
            return factor * 3

        _seed_dataframe_variable(db)
        first = for_each(
            scale_signal,
            inputs={"emg": RawEMG, "factor": Parameter(3)},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            skip_computed=True,
            glue={"factor": GlueSpec(name="glue_f", fn=glue_double_factor)},
            subject=[],
            session=[],
        )
        assert sorted(float(r) for r in first["Analyzed"]) == [18.0, 18.0]

        # Same node NAME, edited body: 3 -> 9 instead of 3 -> 6.
        second = for_each(
            scale_signal,
            inputs={"emg": RawEMG, "factor": Parameter(3)},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            skip_computed=True,
            glue={"factor": GlueSpec(name="glue_f", fn=glue_triple_factor)},
            subject=[],
            session=[],
        )
        assert sorted(float(r) for r in second["Analyzed"]) == [27.0, 27.0], (
            "the edited constant glue did not recompute"
        )

    def test_matlab_glue_on_a_constant_is_refused_in_a_python_run(self, db):
        """A Python run cannot execute a .m body (check_glue_executable). In a
        MATLAB run the same chain runs — +scidb/for_each.m applies it before
        prepare (test_matlab_constant_glue_arrives_preglued)."""
        _seed_dataframe_variable(db)
        with pytest.raises(GlueLanguageMismatchError, match="cannot execute a .m file"):
            for_each(
                scale_signal,
                inputs={"emg": RawEMG, "factor": Parameter(3)},
                outputs=[Analyzed],
                db=db,
                as_table=True,
                glue={
                    "factor": GlueSpec(
                        name="glue_m",
                        language="matlab",
                        source_text="function y=f(x)\ny=x*2;\nend",
                    )
                },
                subject=[],
                session=[],
            )

    def test_a_multi_type_variable_input_is_not_treated_as_a_constant(self):
        """An ``EachOf`` of variable CLASSES is a multi-type input, not a
        Parameter. Its data is loaded, so its glue belongs at the fusion point
        — the constant predicates must not claim it."""
        from scidb.run.glue import is_constant_axis, is_constant_input

        # Plain values: constants.
        assert is_constant_input(7)
        assert is_constant_input({"low": 1})
        assert is_constant_input(None)

        # Variable classes and multi-type inputs: not constants, either way.
        assert not is_constant_input(RawEMG)
        assert not is_constant_input(EachOf(RawEMG, Force))
        assert not is_constant_axis(EachOf(RawEMG, Force))

        # An unexpanded Parameter is an axis, not a value — for_each's Step 1
        # normally expands it before prepare, but the MATLAB bridge does not.
        assert not is_constant_input(Parameter(3))
        assert is_constant_axis(Parameter(3))
        assert is_constant_axis(Parameter(1, 2))

    def test_an_unexpanded_parameter_axis_is_glued_per_alternative(self):
        """The MATLAB bridge calls prepare directly, with no Step 1 in front
        of it, so an unexpanded Parameter can arrive. Gluing the EachOf object
        would hand the user's code the axis instead of a value."""
        from scidb.run.glue import apply_constant_glue, split_chains

        inputs = {"factor": Parameter(1, 2)}
        chains = normalize_glue({"factor": _spec(glue_double_factor)})
        split = split_chains(inputs, chains)

        assert set(split.constant) == {"factor"}
        assert split.table == {} and split.pathinput == {}

        apply_constant_glue(inputs, split.constant)
        assert isinstance(inputs["factor"], EachOf)
        assert list(inputs["factor"].alternatives) == [2, 4]

    def test_matlab_constant_glue_arrives_preglued(self):
        """A MATLAB run applies MATLAB constant glue before prepare and hands
        the glued value over (``preglued``). Prepare then records exactly what
        a Python body would have: the RAW value, and the glued value's hash."""
        from scicanonicalhash import canonical_hash

        from scidb.run.glue import apply_constant_glue

        m_spec = GlueSpec(
            name="glue_m", language="matlab", source_text="function y=f(x)\ny=x*2;\nend"
        )
        inputs = {"factor": 3}
        applied = apply_constant_glue(
            inputs, {"factor": [m_spec]}, preglued={"factor": 6}
        )
        assert inputs["factor"] == 6, "the function must receive the glued value"
        assert applied["factor"].raw == 3, "identity must record the RAW value"
        assert applied["factor"].glued_hash == canonical_hash(6)
        assert applied["factor"].chain_hash == chain_hash([m_spec])

    def test_matlab_constant_glue_without_its_glued_value_is_refused(self):
        """A MATLAB body cannot run in prepare; if the glued value did not
        arrive, refusing beats silently recording the un-glued value."""
        from scidb.run.glue import apply_constant_glue

        m_spec = GlueSpec(
            name="glue_m", language="matlab", source_text="function y=f(x)\ny=x*2;\nend"
        )
        with pytest.raises(GlueLanguageMismatchError, match="no glued value"):
            apply_constant_glue({"factor": 3}, {"factor": [m_spec]})


class TestGlueSurvivesEachOfExpansion:
    def test_glue_is_not_dropped_by_an_eachof_input(self, db):
        """``for_each``'s Step 1 recursion used to omit ``glue=``, so every
        alternative of an EachOf input ran with the glue silently dropped —
        nothing reshaped, no virtual record, and a successful-looking run."""
        _seed_dataframe_variable(db)
        seen = []

        def glue_peek(emg):
            seen.append(len(emg))
            return emg

        for_each(
            scale_signal,
            inputs={"emg": RawEMG, "factor": Parameter(1, 2)},
            outputs=[Analyzed],
            db=db,
            as_table=True,
            glue={"emg": _spec(glue_peek)},
            subject=[],
            session=[],
        )
        # Two alternatives of `factor` -> two recursive calls, each of which
        # must have applied the chain once per iteration (2 combos each).
        assert len(seen) == 4


# ===========================================================================
# A column selection applies BEFORE the glue, in both modes (2026-12-10)
# ===========================================================================
class TestColumnSelectionBeforeGlue:
    """Before 2026-12-10 a whole-table glue saw every column and the selection
    was applied to its output, while a per-iteration glue saw only the
    selection. A MATLAB run always uses whole-table, so one glue got different
    input depending on its consumer's language. Now both modes select first,
    and the consumer receives what the glue returned
    (docs/claude/free-code-glue-nodes.md §4c)."""

    def _run(self, db, spec, glue_fn, *, whole_table, consumer=None):
        got = []

        def consume(emg):
            got.append(emg)
            return 0.0

        for_each(
            consumer or consume,
            inputs={"emg": spec},
            outputs=[Analyzed],
            db=db,
            save=False,
            skip_computed=False,
            glue={"emg": _spec(glue_fn, whole_table=whole_table)},
            subject=[],
            session=[],
        )
        return got

    @pytest.mark.parametrize("whole_table", [False, True])
    def test_the_glue_never_sees_an_unselected_column(self, db, whole_table):
        _seed_dataframe_variable(db)
        seen = []

        def glue_peek(emg):
            seen.append(list(emg.columns) if hasattr(emg, "columns") else "array")
            return emg

        got = self._run(db, RawEMG[["signal"]], glue_peek, whole_table=whole_table)

        assert seen and all(s == "array" or "baseline" not in s for s in seen), seen
        if whole_table:
            assert seen == [["subject", "session", "signal"]]
        assert all(np.ndim(v) == 1 for v in got)

    def test_a_whole_table_glue_may_rename_the_selected_column(self, db):
        _seed_dataframe_variable(db)

        def glue_rename(emg):
            return emg.rename(columns={"signal": "sig"})

        got = self._run(db, RawEMG[["signal"]], glue_rename, whole_table=True)

        assert len(got) == 2 and all(list(v) == [1.0, 2.0] for v in got)

    def test_a_column_the_whole_table_glue_adds_reaches_the_consumer(self, db):
        _seed_dataframe_variable(db)

        def glue_add(emg):
            return emg.assign(doubled=emg["signal"] * 2)

        got = self._run(db, RawEMG[["signal"]], glue_add, whole_table=True)

        assert all(list(v.columns) == ["signal", "doubled"] for v in got), got

    def test_excluded_columns_are_gone_before_the_glue(self, db):
        _seed_dataframe_variable(db)
        seen = []

        def glue_peek(emg):
            seen.append(list(emg.columns))
            return emg

        self._run(
            db,
            _scifor.ColumnSelection(RawEMG, [], excl_columns=["baseline"]),
            glue_peek,
            whole_table=True,
        )
        assert seen == [["subject", "session", "signal"]]

    def test_for_columns_iterates_over_the_glue_output(self, db):
        _seed_dataframe_variable(db)
        seen, called = [], []

        def glue_peek(emg):
            seen.append(list(emg.columns))
            return emg

        def per_column(emg):
            called.append(np.ndim(emg))
            return 0.0

        self._run(
            db,
            _scifor.ColumnSelection(RawEMG, ["signal"], iterate=True),
            glue_peek,
            whole_table=True,
            consumer=per_column,
        )
        assert seen == [["subject", "session", "signal"]]
        assert called == [1, 1]  # one column, two locations

    def test_per_iteration_glue_on_a_for_columns_input_runs_per_group(self, db):
        # The Python half of the MATLAB loop's rule (TestSciforInputTransforms
        # .test_a_for_columns_input_is_transformed_per_group): an iterate
        # input's glue gets each column group's value, as the function does.
        _seed_dataframe_variable(db)
        seen, got = [], []

        def glue_double(emg):
            seen.append(np.ndim(emg))
            return emg * 2

        def per_column(emg):
            got.append(float(np.sum(emg)))
            return 0.0

        def plain(emg):
            got.append(float(np.sum(emg)))
            return 0.0

        self._run(
            db,
            _scifor.ColumnSelection(RawEMG, ["signal"], iterate=True),
            glue_double,
            whole_table=False,
            consumer=per_column,
        )
        glued, got[:] = sorted(got), []
        assert seen == [1, 1]  # one column group, two locations: bare vectors

        for_each(
            plain,
            inputs={"emg": _scifor.ColumnSelection(RawEMG, ["signal"], iterate=True)},
            outputs=[Analyzed],
            db=db,
            save=False,
            skip_computed=False,
            subject=[],
            session=[],
        )
        assert glued == [2 * v for v in sorted(got)]

    def test_an_unchanged_rerun_still_skips(self, db):
        _seed_dataframe_variable(db)

        def glue_keep(emg):
            return emg

        def total(emg):
            return float(np.sum(emg))

        kwargs = dict(
            inputs={"emg": RawEMG[["signal"]]},
            outputs=[Analyzed],
            db=db,
            glue={"emg": _spec(glue_keep, whole_table=True)},
            subject=[],
            session=[],
        )
        for_each(total, **kwargs)
        n = db._duck.fetchall("SELECT COUNT(*) FROM _record WHERE type = 'Analyzed'")[0][0]
        for_each(total, **kwargs)
        assert db._duck.fetchall(
            "SELECT COUNT(*) FROM _record WHERE type = 'Analyzed'"
        )[0][0] == n == 2


def glue_read_seconds(events):
    return events["seconds"]


class TestGlueErrorsNameTheGlue:
    """run=c94d0f1b (2026-12-14): a per-iteration glue behind a one-column
    selection got the column's VALUE (a dict), read ``df['seconds']``, and
    every combination failed with a bare ``KeyError: 'seconds'`` that MATLAB
    labelled "SciStack internal error". The glue's error now carries a note
    naming the glue, and the run warns before the loop starts."""

    def test_the_error_keeps_its_type_and_names_the_glue(self):
        with pytest.raises(KeyError) as info:
            apply_glue_chain({"L": 1}, [_spec(glue_read_seconds)], param="gaitEvents")

        assert info.value.__notes__ == [
            "in glue 'glue_read_seconds' on input 'gaitEvents', given a dict with keys ['L']"
        ]

    def test_a_table_glue_error_says_which_columns_it_was_given(self):
        with pytest.raises(KeyError) as info:
            apply_glue_chain(_frame(hidden=True), [_spec(glue_read_seconds)], param="emg")

        (note,) = info.value.__notes__
        assert "a DataFrame with columns" in note
        assert "__record_id" not in note  # hidden columns stay hidden

    def test_the_failure_record_blames_the_glue_line_and_shows_the_note(self):
        from scifor.failures import failure_from_exception

        with pytest.raises(KeyError) as info:
            apply_glue_chain({"L": 1}, [_spec(glue_read_seconds)], param="gaitEvents")
        record = failure_from_exception(
            info.value, fn_name="split", metadata={}, stage="prepare_inputs"
        )

        assert record.blame == "user_code"
        assert record.user_frame is not None
        assert record.user_frame.function == "glue_read_seconds"
        assert "in glue 'glue_read_seconds' on input 'gaitEvents'" in record.message

    def test_a_glue_contract_error_gets_no_note(self):
        def glue_drop_rows(emg):
            return emg.iloc[:1]

        with pytest.raises(GlueRowsChangedError) as info:
            apply_glue_chain(_frame(), [_spec(glue_drop_rows)], param="emg")
        assert not getattr(info.value, "__notes__", None)


class TestSelectionBeforePerIterationGlueWarns:
    """A per-iteration glue receives what the consumer receives: ONE selected
    column arrives as its value, not a table. Said once per run, before the
    loop (run=c94d0f1b)."""

    def _warnings(self, db, caplog, spec, *, whole_table):
        def glue_keep(emg):
            return emg

        def consume(emg):
            return 0.0

        with caplog.at_level(logging.INFO, logger="scidb"):
            for_each(
                consume,
                inputs={"emg": spec},
                outputs=[Analyzed],
                db=db,
                save=False,
                skip_computed=False,
                glue={"emg": _spec(glue_keep, whole_table=whole_table)},
                subject=[],
                session=[],
            )
        return [
            r for r in caplog.records if "[glue] 'emg': per-iteration glue" in r.getMessage()
        ]

    def test_one_selected_column_warns_that_the_glue_gets_its_value(self, db, caplog):
        _seed_dataframe_variable(db)

        (record,) = self._warnings(db, caplog, RawEMG[["signal"]], whole_table=False)

        assert record.levelno == logging.WARNING
        msg = record.getMessage()
        assert "['glue_keep']" in msg
        assert "VALUE of the one selected column 'signal'" in msg
        assert "KeyError: 'signal'" in msg

    def test_several_selected_columns_are_only_info(self, db, caplog):
        _seed_dataframe_variable(db)

        (record,) = self._warnings(
            db, caplog, RawEMG[["signal", "baseline"]], whole_table=False
        )

        assert record.levelno == logging.INFO
        assert "['signal', 'baseline']" in record.getMessage()

    def test_a_whole_table_glue_is_not_warned_about(self, db, caplog):
        _seed_dataframe_variable(db)

        assert self._warnings(db, caplog, RawEMG[["signal"]], whole_table=True) == []
