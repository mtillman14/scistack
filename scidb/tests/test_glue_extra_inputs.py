"""
Constant extra inputs on glue nodes (``GlueSpec.extra_inputs``), 2026-12-08.

A glue may take more than one parameter: one is the *piped* input (the table,
constant or path flowing to the consumer), and the rest are **constants**: a
literal or a single-valued Parameter. Plan of record:
``.claude/plan-glue-extra-inputs.md``. Design:
``docs/claude/free-code-glue-nodes.md`` §4b.

These tests pin:

* the extra reaches the body by keyword, and the output reflects it;
* identity: a changed extra recomputes, an unchanged one skips, for a
  variable head, a Parameter head and a PathInput head;
* upgrade safety: a glue WITHOUT extras keeps its identity byte for byte;
* node state is green after a run (prediction agrees with the save);
* refusals, before anything runs: a multi-valued Parameter, a variable class,
  a PathInput, an unbound required parameter, an unknown parameter name, and
  MATLAB glue with extras;
* a multi-valued Parameter on the CONSUMER still fans out, with the glue and
  its extras in every branch.
"""

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import (
    BaseVariable,
    GlueExtraInputError,
    GlueSpec,
    GlueUnboundParameterError,
    Parameter,
    configure_database,
    for_each,
)
from scidb.run.glue import chain_hash, check_glue_executable
from scifor import PathInput

SCHEMA = ["subject", "session"]


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "test_glue_extra_inputs.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


class RawEMG(BaseVariable):
    pass


class Shifted(BaseVariable):
    pass


# --- Bodies ----------------------------------------------------------------

CALLS: list = []


def glue_shift(emg, offset):
    """Piped table first, the constant extra second."""
    out = emg.copy()
    out["signal"] = out["signal"] + offset
    return out


def glue_shift_twice(emg, offset, times=2):
    """An optional parameter needs no binding."""
    out = emg.copy()
    out["signal"] = out["signal"] + offset * times
    return out


def glue_scale_factor(factor, by):
    """A Parameter head with a constant extra."""
    return factor * by


def glue_cfg_with_offset(path, offset):
    """A PathInput head with a constant extra."""
    with open(path) as f:
        cfg = json.load(f)
    return cfg["factor"] + offset


def sum_signal(emg):
    CALLS.append("sum_signal")
    return float(np.sum(emg["signal"]))


def scale_signal(emg, factor):
    CALLS.append("scale_signal")
    return float(np.sum(emg["signal"]) * factor)


def use_cfg(cfg):
    CALLS.append("use_cfg")
    return float(cfg)


def _seed(db):
    for subj in ("1", "2"):
        RawEMG.save(
            pd.DataFrame({"signal": [1.0, 2.0]}), db=db, subject=subj, session="A"
        )


def _run_shift(db, offset, **kw):
    CALLS.clear()
    return for_each(
        sum_signal,
        inputs={"emg": RawEMG},
        outputs=[Shifted],
        db=db,
        as_table=True,
        skip_computed=True,
        glue={
            "emg": GlueSpec(
                name="glue_shift", fn=glue_shift, extra_inputs={"offset": offset}
            )
        },
        subject=[],
        session=[],
        **kw,
    )


def _values(results):
    return sorted(float(r) for r in results["Shifted"])


# ===========================================================================
# What the body receives
# ===========================================================================
class TestTheExtraReachesTheBody:
    def test_a_literal_extra(self, db):
        _seed(db)
        # signal [1, 2] + 10 each -> sum 23 per subject.
        assert _values(_run_shift(db, 10.0)) == [23.0, 23.0]

    def test_a_single_valued_parameter_is_its_value(self, db):
        _seed(db)
        assert _values(_run_shift(db, Parameter(10.0))) == [23.0, 23.0]

    def test_parameter_and_literal_hash_alike(self):
        a = GlueSpec(name="g", fn=glue_shift, extra_inputs={"offset": Parameter(3)})
        b = GlueSpec(name="g", fn=glue_shift, extra_inputs={"offset": 3})
        assert a.extra_inputs == {"offset": 3}
        assert a.hash == b.hash

    def test_an_optional_parameter_needs_no_binding(self, db):
        _seed(db)
        CALLS.clear()
        results = for_each(
            sum_signal,
            inputs={"emg": RawEMG},
            outputs=[Shifted],
            db=db,
            as_table=True,
            glue={
                "emg": GlueSpec(
                    name="glue_shift_twice",
                    fn=glue_shift_twice,
                    extra_inputs={"offset": 1.0},
                )
            },
            subject=[],
            session=[],
        )
        # signal [1, 2] + 2 each -> 7.
        assert _values(results) == [7.0, 7.0]


# ===========================================================================
# Identity
# ===========================================================================
class TestIdentity:
    def test_no_extras_keeps_the_body_hash(self):
        """Upgrade safety: glue without extras must keep its identity, or every
        existing glued result would go stale the day this shipped."""
        spec = GlueSpec(name="glue_shift", fn=glue_shift)
        assert spec.extras_hash == ""
        assert spec.hash == spec.body_hash

    def test_chain_hash_without_extras_is_the_pre_extras_recipe(self):
        """The chain hash recipe is unchanged for a glue with no extras."""
        import hashlib

        spec = GlueSpec(name="glue_shift", fn=glue_shift)
        expected = hashlib.sha256(
            f"glue_shift:{spec.body_hash}".encode("utf-8")
        ).hexdigest()[:16]
        assert chain_hash([spec]) == expected

    def test_an_extra_changes_the_hash_and_its_value_matters(self):
        bare = GlueSpec(name="g", fn=glue_shift)
        one = GlueSpec(name="g", fn=glue_shift, extra_inputs={"offset": 1})
        two = GlueSpec(name="g", fn=glue_shift, extra_inputs={"offset": 2})
        assert len({bare.hash, one.hash, two.hash}) == 3
        assert one.body_hash == two.body_hash == bare.body_hash

    def test_variable_head_unchanged_extra_skips(self, db):
        _seed(db)
        _run_shift(db, 10.0)
        assert CALLS, "the first run computed nothing"
        _run_shift(db, 10.0)
        assert CALLS == [], f"an unchanged re-run recomputed {len(CALLS)} call(s)"

    def test_variable_head_changed_extra_recomputes(self, db):
        _seed(db)
        _run_shift(db, 10.0)
        second = _run_shift(db, 20.0)
        assert CALLS, "the changed extra did not recompute"
        assert _values(second) == [43.0, 43.0]

    def test_parameter_head_changed_extra_recomputes(self, db):
        _seed(db)

        def run(by):
            CALLS.clear()
            return for_each(
                scale_signal,
                inputs={"emg": RawEMG, "factor": Parameter(3)},
                outputs=[Shifted],
                db=db,
                as_table=True,
                skip_computed=True,
                glue={
                    "factor": GlueSpec(
                        name="glue_scale_factor",
                        fn=glue_scale_factor,
                        extra_inputs={"by": by},
                    )
                },
                subject=[],
                session=[],
            )

        assert _values(run(2)) == [18.0, 18.0]  # sum 3 * (3*2)
        run(2)
        assert CALLS == [], "an unchanged re-run recomputed"
        assert _values(run(4)) == [36.0, 36.0]
        assert CALLS, "the changed extra did not recompute"

    def test_pathinput_head_changed_extra_recomputes(self, db, tmp_path):
        for subj, factor in (("1", 2), ("2", 3)):
            (Path(tmp_path) / f"sub{subj}.json").write_text(
                json.dumps({"factor": factor})
            )

        def run(offset):
            CALLS.clear()
            return for_each(
                use_cfg,
                inputs={
                    "cfg": PathInput(
                        "sub{subject}.json", root_folder=str(tmp_path), name="cfg"
                    )
                },
                outputs=[Shifted],
                db=db,
                skip_computed=True,
                glue={
                    "cfg": GlueSpec(
                        name="glue_cfg_with_offset",
                        fn=glue_cfg_with_offset,
                        extra_inputs={"offset": offset},
                    )
                },
                subject=["1", "2"],
                session=["A"],
            )

        assert _values(run(10)) == [12.0, 13.0]
        run(10)
        assert CALLS == [], "an unchanged re-run recomputed"
        assert _values(run(100)) == [102.0, 103.0]
        assert CALLS, "the changed extra did not recompute"

    def test_node_state_is_green_after_a_run(self, db):
        from scidb.provenance.state import check_node_state

        _seed(db)
        _run_shift(db, 10.0)
        result = check_node_state(sum_signal, [Shifted], db=db)
        assert result["state"] == "green", result


# ===========================================================================
# Refusals
# ===========================================================================
class TestRefusals:
    def test_a_multi_valued_parameter_extra(self):
        with pytest.raises(GlueExtraInputError, match="multi-valued Parameter"):
            GlueSpec(name="g", fn=glue_shift, extra_inputs={"offset": Parameter(1, 2)})

    def test_a_variable_class_extra(self):
        with pytest.raises(GlueExtraInputError, match="RawEMG"):
            GlueSpec(name="g", fn=glue_shift, extra_inputs={"offset": RawEMG})

    def test_a_pathinput_extra(self):
        with pytest.raises(GlueExtraInputError, match="PathInput"):
            GlueSpec(
                name="g",
                fn=glue_shift,
                extra_inputs={"offset": PathInput("x{subject}.json", name="x")},
            )

    def test_pipe_param_cannot_also_be_an_extra(self):
        with pytest.raises(GlueExtraInputError, match="both the piped input"):
            GlueSpec(
                name="g", fn=glue_shift, pipe_param="offset", extra_inputs={"offset": 1}
            )

    def test_an_unbound_required_parameter_is_refused_before_the_run(self, db):
        """Used to be a TypeError from inside the loop."""
        _seed(db)
        CALLS.clear()
        with pytest.raises(GlueUnboundParameterError, match="'offset'"):
            for_each(
                sum_signal,
                inputs={"emg": RawEMG},
                outputs=[Shifted],
                db=db,
                as_table=True,
                glue={"emg": GlueSpec(name="glue_shift", fn=glue_shift)},
                subject=[],
                session=[],
            )
        assert CALLS == [], "the consumer ran before the refusal"

    def test_an_extra_naming_no_parameter_is_refused(self, db):
        _seed(db)
        with pytest.raises(GlueUnboundParameterError, match="not a parameter"):
            for_each(
                sum_signal,
                inputs={"emg": RawEMG},
                outputs=[Shifted],
                db=db,
                as_table=True,
                glue={
                    "emg": GlueSpec(
                        name="glue_shift",
                        fn=glue_shift,
                        extra_inputs={"offset": 1, "ofset": 2},
                    )
                },
                subject=[],
                session=[],
            )

    def test_matlab_glue_with_extras_is_refused_in_any_run(self):
        spec = GlueSpec(
            name="glue_m",
            language="matlab",
            source_text="function out = glue_m(t, k)\nout = t;\nend",
            extra_inputs={"k": 1},
        )
        for run_language in ("python", "matlab"):
            with pytest.raises(GlueExtraInputError, match="Python glue only"):
                check_glue_executable({"emg": [spec]}, run_language)


# ===========================================================================
# Fan-out on the consumer
# ===========================================================================
class TestConsumerFanOut:
    def test_every_branch_of_a_multi_valued_consumer_parameter_gets_the_extra(
        self, db
    ):
        """The EachOf recursion in for_each has dropped ``glue=`` before; the
        extras ride inside the specs, so they must survive it too."""
        _seed(db)
        CALLS.clear()
        results = for_each(
            scale_signal,
            inputs={"emg": RawEMG, "factor": Parameter(1, 2)},
            outputs=[Shifted],
            db=db,
            as_table=True,
            glue={
                "emg": GlueSpec(
                    name="glue_shift", fn=glue_shift, extra_inputs={"offset": 10.0}
                )
            },
            subject=[],
            session=[],
        )
        # sum 23 per subject, times factor 1 and 2.
        assert _values(results) == [23.0, 23.0, 46.0, 46.0]


# ===========================================================================
# Call site: __glue_extras, forward == every backward reader (Stage 1b)
# ===========================================================================
def _backward_call_ids(db, fn_name):
    """The call id of ``fn_name`` from each of the three backward readers,
    which all go through ``query.call_site_cfg`` since 2026-12-08."""
    from scidb.provenance import query as pq

    via_variants = {
        v["call_id"] for v in pq.pipeline_variants(db._duck) if v["function_name"] == fn_name
    }
    via_configs = {
        pq.config_call_id(fn_name, cfg)
        for cfg in pq.function_variant_configs(db._duck, fn_name)
    }
    inv_ids = [
        r[0]
        for r in db._duck.fetchall(
            "SELECT invocation_id FROM _invocation WHERE function_name = ?", [fn_name]
        )
    ]
    via_trace = set(pq.invocation_call_ids_batch(db._duck, inv_ids).values())
    return via_variants, via_configs, via_trace


def _shift_config(offset):
    from scidb.run.foreach_config import ForEachConfig
    from scidb.run.glue import normalize_glue

    return ForEachConfig(
        sum_signal,
        {"emg": RawEMG},
        as_table=True,
        glue=normalize_glue(
            {
                "emg": GlueSpec(
                    name="glue_shift", fn=glue_shift, extra_inputs={"offset": offset}
                )
            }
        ),
    )


class TestCallSite:
    def test_extras_are_a_call_site_key_by_value(self):
        keys = _shift_config(10.0).call_site().call_site_keys()
        assert keys["__glue_extras"] == {"emg": {"glue_shift": {"offset": 10.0}}}
        assert _shift_config(10.0).to_call_id() != _shift_config(20.0).to_call_id()

    def test_glue_without_extras_has_no_extras_key(self):
        """Upgrade safety for call ids: unchanged unless a glue has extras."""
        from scidb.run.foreach_config import ForEachConfig
        from scidb.run.glue import normalize_glue

        cfg = ForEachConfig(
            sum_signal,
            {"emg": RawEMG},
            glue=normalize_glue({"emg": GlueSpec(name="g", fn=lambda emg: emg)}),
        )
        assert "__glue_extras" not in cfg.call_site().call_site_keys()

    def test_forward_equals_every_backward_reader(self, db):
        _seed(db)
        forward = _shift_config(10.0).to_call_id()
        _run_shift(db, 10.0)
        via_variants, via_configs, via_trace = _backward_call_ids(db, "sum_signal")
        assert forward in via_variants, (forward, via_variants)
        assert forward in via_configs, (forward, via_configs)
        assert via_trace == {forward}, (forward, via_trace)

    def test_a_changed_extra_is_a_sibling_variant_showing_its_value(self, db):
        from scidb.provenance import query as pq

        _seed(db)
        _run_shift(db, 10.0)
        _run_shift(db, 20.0)
        variants = [
            v for v in pq.pipeline_variants(db._duck) if v["function_name"] == "sum_signal"
        ]
        assert sorted(
            v["glue_extras"]["emg"]["glue_shift"]["offset"] for v in variants
        ) == [10.0, 20.0]
        assert len({v["call_id"] for v in variants}) == 2
        assert {v["call_id"] for v in variants} == {
            _shift_config(10.0).to_call_id(),
            _shift_config(20.0).to_call_id(),
        }

    def test_parameter_head_forward_equals_backward(self, db):
        from scidb.run.foreach_config import ForEachConfig
        from scidb.run.glue import normalize_glue

        _seed(db)
        glue = {
            "factor": GlueSpec(
                name="glue_scale_factor", fn=glue_scale_factor, extra_inputs={"by": 2}
            )
        }
        for_each(
            scale_signal,
            inputs={"emg": RawEMG, "factor": Parameter(3)},
            outputs=[Shifted],
            db=db,
            as_table=True,
            glue=glue,
            subject=[],
            session=[],
        )
        chains = normalize_glue(glue)
        inputs = {"emg": RawEMG, "factor": 3}
        forward = ForEachConfig(
            scale_signal, inputs, as_table=True, glue=chains
        ).to_call_id()
        via_variants, via_configs, via_trace = _backward_call_ids(db, "scale_signal")
        assert forward in via_variants, (forward, via_variants)
        assert forward in via_configs, (forward, via_configs)
        assert via_trace == {forward}, (forward, via_trace)


class TestTheHopRecordsItsExtras:
    def test_the_glue_source_is_the_variable_not_the_extra(self, db):
        """The extra is a constant edge on the glue invocation. The source
        readers take the GLUE_INPUT_PARAM edge only, or the lowest-rid
        tie-break could pick the constant as the thing being reshaped."""
        from scidb.provenance import query as pq
        from scidb.provenance.graph import GLUE_TYPE

        _seed(db)
        _run_shift(db, 10.0)
        vrids = [
            r[0]
            for r in db._duck.fetchall(
                "SELECT record_id FROM _record WHERE type = ?", [GLUE_TYPE]
            )
        ]
        assert vrids
        for vrid in vrids:
            assert pq.glue_source(db._duck, vrid)["variable_type"] == "RawEMG"
        batch = pq.glue_source_batch(db._duck, vrids)
        assert {b["variable_type"] for b in batch.values()} == {"RawEMG"}
        assert all(
            b["extras"] == {"glue_shift": {"offset": 10.0}} for b in batch.values()
        )

    def test_each_extra_is_one_constant_edge(self, db):
        from scidb.provenance.graph import glue_extra_param

        _seed(db)
        _run_shift(db, 10.0)
        rows = db._duck.fetchall(
            "SELECT DISTINCT ii.param_name, c.value_repr FROM _invocation_input ii "
            "JOIN _constant c ON c.record_id = ii.input_record_id "
            "WHERE ii.param_name LIKE 'extra:%'"
        )
        assert rows == [(glue_extra_param("glue_shift", "offset"), "10.0")]
