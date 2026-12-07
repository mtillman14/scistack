"""``distribute="<key>"``: the caller states where the pieces land.

``.claude/plan-structure-from-data.md`` stage 3; rules in
``docs/claude/branched-schema-keys.md`` ("Direction").

The case: one flat key list ``subject, task, speed, trial``. 10MWT names ``speed``;
6MWT does not. ``distribute=True`` from ``task`` picks the tree child (``speed``),
which is wrong for 6MWT. Naming the target files 6MWT's trials at
``{subject, task, trial}``.

What is pinned:

1. A named target files the pieces at that key, past a key the data never names.
2. The name is identity: a version key (``__distribute_to``) and an invocation term,
   NOT a call-site key; ids for ``distribute=True`` are unchanged.
3. It is stored (``_invocation.distribute_to``) and read back the same way
   everywhere: the label, the stale-id check, the predictor, the recorded level.
4. The same named run re-run is skipped.
"""

from __future__ import annotations

import pandas as pd
import pytest
import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance.graph import compute_invocation_id
from scidb.provenance.query import (
    expected_invocations_for_function,
    invocation_id_is_current,
    iterated_keys_for_invocations,
    present_invocation_schema_pairs,
    recorded_schema_keys,
    run_options_label,
)
from scidb.run.foreach_config import ForEachConfig, RunOptions, _compute_fn_hash

SCHEMA = ["subject", "task", "speed", "trial"]

CALLS: list = []


class NtRaw(BaseVariable):
    pass


class NtTrial(BaseVariable):
    pass


def nt_split(raw):
    """Two trials per (subject, task)."""
    CALLS.append(1)
    return pd.DataFrame({"value": [float(raw), float(raw) + 1.0]})


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    CALLS.clear()
    database = configure_database(tmp_path / "nt.duckdb", SCHEMA)
    NtRaw.save(1.0, subject="S1", task="6MWT")
    yield database
    database.close()
    _scifor.set_schema([])


def _run(**kw):
    return for_each(
        nt_split, {"raw": NtRaw}, [NtTrial], subject=["S1"], task=["6MWT"], **kw
    )


def _invocations(db):
    return db._duck.fetchall(
        "SELECT invocation_id, distribute, distribute_to FROM _invocation "
        "WHERE function_name = 'nt_split' ORDER BY invocation_id"
    )


class TestWhereThePiecesLand:
    def test_true_is_refused_naming_the_choices(self, db):
        """Since 2026-12-06 the target is always named: True depended on the
        order the keys were declared in (plan-order-free-keys stage C)."""
        with pytest.raises(ValueError, match=r'distribute="speed".*choices here: speed, trial'):
            _run(distribute=True)

    def test_naming_speed_files_at_speed(self, db):
        _run(distribute="speed")
        df = NtTrial.load(as_df=True)
        assert sorted(df["speed"].astype(str)) == ["1", "2"]
        assert df["trial"].isna().all()

    def test_a_named_target_skips_a_key_the_data_never_names(self, db):
        _run(distribute="trial")
        df = NtTrial.load(as_df=True)
        assert sorted(df["trial"].astype(str)) == ["1", "2"]
        assert df["speed"].isna().all()

    def test_a_named_target_the_run_iterates_is_refused(self, db):
        with pytest.raises(ValueError, match="is a key this run iterates"):
            _run(distribute="task")


class TestIdentity:
    def test_the_name_changes_the_invocation_id_and_true_does_not(self):
        base = ("h", None)
        edges = [("x", "r1", None)]
        off = compute_invocation_id(*base, False, edges)
        true = compute_invocation_id(*base, True, edges)
        named = compute_invocation_id(*base, "trial", edges)
        assert len({off, true, named}) == 3
        # "true" text and True are one value (distribute_option is the spelling).
        assert compute_invocation_id(*base, "true", edges) == true

    def test_a_version_key_but_not_a_call_site_key(self):
        true = ForEachConfig(nt_split, {"raw": NtRaw}, distribute=True)
        named = ForEachConfig(nt_split, {"raw": NtRaw}, distribute="trial")
        assert true.to_call_id() == named.to_call_id()
        assert "__distribute_to" not in true.to_config_keys()
        assert named.to_config_keys()["__distribute_to"] == "trial"

    def test_run_options_carry_the_name(self):
        assert RunOptions.from_config({"distribute": "trial"}).distribute_to == "trial"
        assert RunOptions.from_config({"distribute": True}).distribute_to is None
        assert RunOptions.from_config({"distribute": "false"}).distribute is False
        assert RunOptions(distribute="trial").to_config() == {"distribute": "trial"}

    def test_two_targets_are_two_invocations(self, db):
        _run(distribute="speed")
        _run(distribute="trial")
        rows = _invocations(db)
        assert len(rows) == 2
        assert sorted(str(r[2]) for r in rows) == ["speed", "trial"]
        assert all(r[1] for r in rows), "the BOOLEAN column stays true for both"


class TestReadBack:
    def test_the_label_spells_the_target(self):
        assert run_options_label("trial", None) == "distribute=trial"
        assert run_options_label(True, None) == "distribute=true"

    def test_the_stored_row_recomputes_its_own_id(self, db):
        _run(distribute="trial")
        inv_id = _invocations(db)[0][0]
        assert invocation_id_is_current(db._duck, inv_id)

    def test_the_level_drops_the_named_target(self, db):
        _run(distribute="trial")
        inv_id = _invocations(db)[0][0]
        assert iterated_keys_for_invocations(db._duck, [inv_id], SCHEMA) == ["subject", "task"]
        assert recorded_schema_keys(db._duck, "nt_split", SCHEMA) == ["subject", "task"]

    def test_the_predictor_rebuilds_the_named_run(self, db):
        _run(distribute="trial")
        expected = expected_invocations_for_function(db, "nt_split", _compute_fn_hash(nt_split))
        inv_ids = [r[0] for r in _invocations(db)]
        present = present_invocation_schema_pairs(db._duck, inv_ids)
        assert expected, "the prediction must not be empty"
        assert not (expected - present), "the predictor must carry the named target"


class TestSkip:
    def test_the_same_named_run_is_skipped(self, db):
        _run(distribute="trial")
        CALLS.clear()
        _run(distribute="trial", skip_computed=True)
        assert CALLS == []
        assert len(_invocations(db)) == 1
