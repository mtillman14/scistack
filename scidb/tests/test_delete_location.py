"""Deleting a location across every variable (Data popup "Delete <location>
everywhere…", 2026-12-08; plan ``.claude/plan-data-view-deletes.md``).

The use case: a PathInput key was not ticked "numeric", so ``subject="01"``
was stored beside ``subject="1"``. Deleting ``{"subject": "01"}`` must make
that location behave almost as though it had never existed:

1. every record there, of every variable, loses its data, and so does
   everything computed from them (downstream);
2. the location stops counting (``distinct_schema_values``, the Data view's
   rows), although its ``_schema`` rows stay as lineage (append-only);
3. the other spelling is untouched;
4. undo (``restore_deleted``) brings it back; redo hides it again;
5. a location naming no key (the whole dataset) or an unknown key is refused.
"""

from __future__ import annotations

import numpy as np
import pytest
import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance.data_view import data_view
from scidb.store.variant_delete import (
    delete_again,
    delete_plan,
    delete_variant,
    location_schema_ids,
    restore_deleted,
)

SCHEMA = ["subject", "trial"]


class DlRaw(BaseVariable):
    pass


class DlScaled(BaseVariable):
    pass


def dl_scale(signal):
    return np.asarray(signal) * 2.0


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "dl.duckdb", SCHEMA)
    # "01" is the wrong spelling of subject 1 (the key was not numeric).
    # Declared "string" so the two spellings stay two subjects: an undeclared
    # key with both spellings is refused before running (B1,
    # foreach_prepare._refuse_ambiguous_spellings).
    database.set_schema_key_type("subject", "string")
    for subject in ("01", "1", "2"):
        for trial in (1, 2):
            DlRaw.save(np.array([1.0, 2.0]), subject=subject, trial=trial)
    for_each(dl_scale, {"signal": DlRaw}, [DlScaled], subject=[], trial=[])
    yield database
    database.close()
    _scifor.set_schema([])


def _subjects(db) -> list[str]:
    return [str(v) for v in db.distinct_schema_values("subject")]


def _row_subjects(db) -> set[str]:
    rows = data_view(db)["locations"]
    return {part.split("=", 1)[1] for key in rows for part in key.split("|") if part.startswith("subject=")}


TARGET = [{"location": {"subject": "01"}}]


def test_plan_names_every_variable_at_the_location_and_only_there(db):
    plan = delete_plan(db, TARGET)
    assert plan.by_variable == {"DlRaw": 2, "DlScaled": 2}
    # DlScaled sits at the same location, so it is named directly, not
    # reached as downstream.
    assert plan.seed_by_variable == {"DlRaw": 2, "DlScaled": 2}
    # Both trial rows of subject 01 are named.
    assert plan.removed_schema_ids == location_schema_ids(db, {"subject": "01"})
    assert len(plan.removed_schema_ids) >= 2


def test_delete_forgets_the_location_but_keeps_the_other_spelling(db):
    assert _subjects(db) == ["01", "1", "2"]
    assert "01" in _row_subjects(db)
    n_schema = db._duck.fetchone("SELECT COUNT(*) FROM _schema")[0]

    plan = delete_plan(db, TARGET)
    result = delete_variant(db, TARGET, "subject key was not numeric", expect_fingerprint=plan.fingerprint)

    assert result.plan.total_records == 4
    assert _subjects(db) == ["1", "2"]
    assert "01" not in _row_subjects(db)
    assert {"1", "2"} <= _row_subjects(db)
    # Lineage stays: the _schema rows are not deleted, only no longer count.
    assert db._duck.fetchone("SELECT COUNT(*) FROM _schema")[0] == n_schema
    # The other spellings still load.
    assert DlRaw.load(subject="1", trial=1) is not None
    with pytest.raises(Exception):
        DlRaw.load(subject="01", trial=1)


def test_undo_brings_the_location_back_and_redo_hides_it_again(db):
    plan = delete_plan(db, TARGET)
    result = delete_variant(db, TARGET, "wrong spelling", expect_fingerprint=plan.fingerprint)
    tid = result.tombstone.tombstone_id

    restore_deleted(db, tid)
    assert _subjects(db) == ["01", "1", "2"]
    assert "01" in _row_subjects(db)

    delete_again(db, tid)
    assert _subjects(db) == ["1", "2"]


def test_saving_there_again_brings_the_location_back(db):
    plan = delete_plan(db, TARGET)
    delete_variant(db, TARGET, "wrong spelling", expect_fingerprint=plan.fingerprint)
    DlRaw.save(np.array([5.0]), subject="01", trial=1)
    assert "01" in _subjects(db)


def test_a_deeper_location_leaves_its_siblings(db):
    target = [{"location": {"subject": "01", "trial": "1"}}]
    plan = delete_plan(db, target)
    delete_variant(db, target, "bad trial", expect_fingerprint=plan.fingerprint)
    assert "01" in _subjects(db)  # trial 2 of subject 01 still has data
    combos = {tuple(map(str, c)) for c in db.distinct_schema_combinations(["subject", "trial"])}
    assert ("01", "1") not in combos
    assert ("01", "2") in combos


def test_whole_dataset_and_unknown_keys_are_refused(db):
    with pytest.raises(ValueError, match="whole"):
        delete_plan(db, [{"location": {}}])
    with pytest.raises(ValueError, match="whole"):
        delete_plan(db, [{"location": {"subject": "(all)"}}])
    with pytest.raises(ValueError, match="not schema keys"):
        delete_plan(db, [{"location": {"session": "BL"}}])
