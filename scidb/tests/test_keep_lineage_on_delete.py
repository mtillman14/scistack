"""Lineage is kept when data is deleted (plan-duckdb-owned-state WP A9; D2,
D8, D9). Runs under the append-only guard: every statement is checked, and
the only deletes allowed are the data deletes inside ``allow_data_delete``.

Pinned here:

1. A variant delete removes only the data (``<Type>_data`` and the save
   events ``_record_save``). ``_record`` and every lineage table keep their
   rows; lineage views still show the deleted results, "deleted on <date>".
2. Load, node state and "current" treat the deleted records as absent.
3. Restore brings the data back; a clear since the delete refuses it.
4. The guard refuses a delete on a lineage table even inside the allowance.
5. A clear deletes only the data, appends one cleared marker (seq from
   ``_append_seq``), keeps lineage and locations, hides run outcomes
   recorded before it, and a re-run recomputes (the skip gate does not
   skip) and brings the data back with the same record ids.
"""

from __future__ import annotations

import numpy as np
import pytest
import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import query as pq
from scidb.provenance.state import check_node_state
from scidb.store.clear_data import clear_data
from scidb.store.deleted_records import deleted_on_batch, last_clear, with_data
from scidb.store.trash import TrashConflict
from scidb.store.variant_delete import delete_plan, delete_variant, restore_deleted
from sciduckdb.append_only import AppendOnlyViolation, guard_enabled

SCHEMA = ["subject", "trial"]
SUBJECTS = ["01", "02"]

#: Lineage tables: a data delete never removes a row from them.
LINEAGE = (
    "_record", "_invocation", "_invocation_input", "_invocation_output",
    "_run", "_run_invocation", "_run_outputs", "_constant", "_schema",
)


class KlRaw(BaseVariable):
    pass


class KlFiltered(BaseVariable):
    pass


def kl_bandpass(signal, low_hz):
    return np.asarray(signal) * float(low_hz)


def _seed(db):
    for subject in SUBJECTS:
        KlRaw.save(np.array([1.0, 2.0]), subject=subject, trial=1)
    for low in (10, 20):
        for_each(
            kl_bandpass, {"signal": KlRaw, "low_hz": low}, [KlFiltered],
            subject=list(SUBJECTS), trial=[],
        )


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "kl.duckdb", SCHEMA)
    _seed(database)
    # The guard (the `append_only_guard` fixture's switch) goes on after the
    # setup: `configure_database` still rewrites `_schema_key_order` with a
    # DELETE until WP A5 converts it. Everything a test does runs under it.
    with guard_enabled():
        yield database
    database.close()
    _scifor.set_schema([])


def _n(db, table, where="", params=None) -> int:
    return int(db._duck.fetchone(f'SELECT COUNT(*) FROM "{table}" {where}', params or [])[0])


def _lineage_counts(db) -> dict:
    return {t: _n(db, t) for t in LINEAGE}


def _low20_target(db):
    for card in db.inspect.variant_cards("KlFiltered").cards:
        if card.selection.get("kl_bandpass.low_hz") == 20:
            return [{"variable": "KlFiltered", "card_id": card.card_id}]
    raise AssertionError("no low_hz=20 card")


def _node_state(db):
    return check_node_state(kl_bandpass, [KlFiltered], db=db)


class TestVariantDeleteKeepsLineage:
    def test_only_data_goes_lineage_rows_stay(self, db):
        lineage = _lineage_counts(db)
        plan = delete_plan(db, _low20_target(db))
        assert len(plan.record_ids) == 2
        result = delete_variant(db, _low20_target(db), "wrong cutoff")
        assert set(result.deleted_rows) == {KlFiltered.table_name(), "_record_save"}
        assert _lineage_counts(db) == lineage, "lineage must not lose a row"
        assert with_data(db._duck, plan.record_ids) == set()
        assert _n(db, KlFiltered.table_name()) == 2

    def test_lineage_views_still_show_the_deleted_results(self, db):
        plan = delete_plan(db, _low20_target(db))
        delete_variant(db, _low20_target(db), "wrong cutoff")
        rid = plan.record_ids[0]
        tree = db.inspect.trace(record_id=rid)
        root = next(n for n in tree.nodes if n.record_id == rid)
        assert root.function_name == "kl_bandpass"
        assert root.constants.get("low_hz") in ("20", 20)
        assert root.deleted is not None and root.deleted.startswith("deleted on ")
        assert "wrong cutoff" in root.deleted
        raw = next(n for n in tree.nodes if n.variable == "KlRaw")
        assert raw.deleted is None, "the input still has its data"
        assert pq.execution_audit(db._duck, rid), "the run history is kept"

    def test_load_node_state_and_current_treat_them_as_absent(self, db):
        plan = delete_plan(db, _low20_target(db))
        delete_variant(db, _low20_target(db), "wrong cutoff")
        gone = set(plan.record_ids)
        loaded = KlFiltered.load(subject="01", trial=1)
        loaded = loaded if isinstance(loaded, list) else [loaded]
        assert {v.record_id for v in loaded} & gone == set()
        current = {
            rid for rids in pq.current_records_by_schema_batch(db._duck, "KlFiltered").values()
            for rid in rids
        }
        assert current and not (current & gone)
        invs = {
            inv for (inv,) in db._duck.fetchall(
                "SELECT invocation_id FROM _invocation_output WHERE output_record_id IN "
                f"({', '.join('?' for _ in gone)})", sorted(gone),
            )
        }
        assert invs, "the producing invocations are kept"
        assert pq.present_invocation_schema_pairs(db._duck, invs) == set()
        # A second delete of the same results finds nothing left to delete.
        with pytest.raises(ValueError, match="match no records"):
            delete_variant(db, [{"variable": "KlFiltered", "record_ids": sorted(gone)}], "again")

    def test_node_state_turns_red_after_deleting_the_current_results(self, db):
        assert _node_state(db)["state"] == "green"
        delete_variant(db, [{"variable": "KlFiltered"}], "all of it")
        assert _node_state(db)["state"] == "red"

    def test_restore_brings_the_data_back(self, db):
        plan = delete_plan(db, _low20_target(db))
        result = delete_variant(db, _low20_target(db), "wrong cutoff")
        assert result.undoable
        restored = restore_deleted(db, result.tombstone.tombstone_id)
        assert restored.restored_rows == {KlFiltered.table_name(): 2, "_record_save": 2}
        assert with_data(db._duck, plan.record_ids) == set(plan.record_ids)
        assert deleted_on_batch(db, plan.record_ids) == {}
        assert _n(db, KlFiltered.table_name()) == 4

    def test_restore_after_a_clear_is_refused(self, db):
        result = delete_variant(db, _low20_target(db), "wrong cutoff")
        clear_data(db, "start over")
        with pytest.raises(TrashConflict, match="cleared since"):
            restore_deleted(db, result.tombstone.tombstone_id)


class TestTheGuard:
    def test_a_lineage_delete_is_refused_inside_the_allowance(self, db):
        duck = db._duck
        before = _lineage_counts(db)
        with duck.allow_data_delete("test", [KlFiltered.table_name(), "_record_save"]):
            for table in ("_record", "_invocation_output", "_run"):
                with pytest.raises(AppendOnlyViolation):
                    duck.execute(f'DELETE FROM "{table}"')
        assert _lineage_counts(db) == before


class TestClear:
    def test_clear_deletes_only_data_and_appends_one_marker(self, db):
        lineage = _lineage_counts(db)
        assert last_clear(db._duck) is None
        result = clear_data(db, "start over")
        assert set(result.deleted_rows) == {
            "_record_save", KlRaw.table_name(), KlFiltered.table_name(),
        }
        assert _lineage_counts(db) == lineage
        assert _n(db, "_data_clear") == 1
        marker = last_clear(db._duck)
        assert marker.tombstone_id == result.tombstone.tombstone_id
        assert marker.seq > 0
        assert db.distinct_schema_values("subject"), "locations are kept (D8)"
        rid = db._duck.fetchone("SELECT record_id FROM _record WHERE type = 'KlFiltered'")[0]
        assert "data cleared: start over" in deleted_on_batch(db, [rid])[rid]

    def test_after_a_clear_nothing_loads_and_the_node_is_red(self, db):
        clear_data(db, "start over")
        from scidb.model.exceptions import NotFoundError

        with pytest.raises(NotFoundError, match="no saved records"):
            KlRaw.load(subject="01", trial=1)
        assert pq.current_records_by_schema_batch(db._duck, "KlFiltered") == {}
        assert _node_state(db)["state"] == "red"

    def test_outcomes_before_the_marker_are_history(self, db):
        from scidb.provenance.outcomes import latest_outcomes, record_outcomes

        record_outcomes(
            db, "kl_bandpass", ["KlFiltered"],
            [{"metadata": {"subject": "01", "trial": "1"},
              "failure": {"error_type": "ValueError", "message": "boom", "blame": "user"}}],
        )
        keys = list(db.dataset_schema_keys)
        assert latest_outcomes(db._duck, keys, "KlFiltered")
        clear_data(db, "start over")
        assert _n(db, "_run_outcome") >= 1, "run history is kept"
        assert latest_outcomes(db._duck, keys, "KlFiltered") == []

    def test_a_rerun_after_a_clear_recomputes_with_the_same_ids(self, tmp_path):
        """The clear runs under the guard; the re-run does not, because the
        save path's `_variables` upsert is WP A6's to convert."""
        _scifor.set_schema([])
        db = configure_database(tmp_path / "kl_rerun.duckdb", SCHEMA)
        try:
            self._rerun(db)
        finally:
            db.close()
            _scifor.set_schema([])

    def _rerun(self, db):
        _seed(db)
        before = {r for (r,) in db._duck.fetchall("SELECT record_id FROM _record_save")}
        with guard_enabled():
            clear_data(db, "start over")
        assert _node_state(db)["state"] == "red"
        _seed(db)
        after = {r for (r,) in db._duck.fetchall("SELECT record_id FROM _record_save")}
        assert after == before
        assert _n(db, KlFiltered.table_name()) == 4
        assert _node_state(db)["state"] == "green"
        rid = next(iter(after))
        assert deleted_on_batch(db, [rid]) == {}
