"""A pinned code version must keep meaning the same CODE after a delete.

Plan: ``.claude/plan-pin-code-version-stability.md``.

A pin stores a card's selection, and a card names a code version by ordinal
(``__code__.scale_signal: "v2"``, ``inspect/variant_cards.py``). Ordinals are
recomputed on every read from the versions that still have saved records
(``provenance.query.function_versions``), and ``delete_variant`` removes those
records. So deleting one version renumbers the others under a pin that was
stored as a label.

Each body adds a different offset, so the loaded VALUE says which code
produced it: v1 -> 3.0, v2 -> 103.0, v3 -> 203.0 (``Raw`` sums to 3.0).

Versions are identified by function HASH, never by run order: three runs can
share a save timestamp, and ordinals then tie-break by hash.
"""

from __future__ import annotations

import json

import numpy as np
import pytest
import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance.query import function_versions
from scidb.run.foreach_config import _compute_fn_hash
from scidb.store.variant_delete import delete_variant, restore_deleted
from scidb.store.variant_pins import active_pins, pin_variant

SCHEMA = ["subject"]
SUBJECTS = ["01", "02"]
FN = "scale_signal"


class PcsRaw(BaseVariable):
    pass


class PcsScaled(BaseVariable):
    pass


def _scale_v1(raw):
    return float(np.sum(raw))


def _scale_v2(raw):
    return float(np.sum(raw)) + 100.0


def _scale_v3(raw):
    return float(np.sum(raw)) + 200.0


BODIES = {"v1": _scale_v1, "v2": _scale_v2, "v3": _scale_v3}
VALUE = {"v1": 3.0, "v2": 103.0, "v3": 203.0}
for _body in BODIES.values():
    _body.__name__ = FN


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "pcs.duckdb", SCHEMA)
    for subject in SUBJECTS:
        PcsRaw.save(np.array([1.0, 2.0]), subject=subject)
    for name in ("v1", "v2", "v3"):
        for_each(BODIES[name], {"raw": PcsRaw}, [PcsScaled], subject=[])
    yield database
    database.close()
    _scifor.set_schema([])


def _card(db, body_name):
    """The PcsScaled card produced by ``BODIES[body_name]``, as numbered NOW."""
    fn_hash = _compute_fn_hash(BODIES[body_name])
    ordinal = {
        v["function_hash"]: v["version"]
        for v in function_versions(db._duck, [FN])[FN]
    }[fn_hash]
    for card in db.inspect.variant_cards("PcsScaled").cards:
        if card.selection.get(f"__code__.{FN}") == ordinal:
            return card
    raise AssertionError(f"no PcsScaled card for {body_name} (ordinal {ordinal})")


def _delete(db, body_name):
    card = _card(db, body_name)
    return delete_variant(
        db, [{"variable": "PcsScaled", "card_id": card.card_id}], f"drop {body_name}"
    )


def _unnamed_values(db):
    """What an unnamed load returns at each subject: the pinned default."""
    out = []
    for subject in SUBJECTS:
        loaded = PcsScaled.load(subject=subject)
        out.append(float(loaded.data))
    return out


def _assert_body(db, body_name, when):
    got = _unnamed_values(db)
    assert got == [VALUE[body_name]] * len(SUBJECTS), (
        f"{when}: the pin was made on {body_name}'s code (value "
        f"{VALUE[body_name]}), but an unnamed load returned {got}. Stored pin: "
        f"{active_pins(db).get('PcsScaled')}"
    )


class TestPinnedCodeVersionSurvivesDelete:
    def test_setup_the_pin_selects_v2(self, db):
        """Guard: the failures below are about the delete, not the setup."""
        pin_variant(db, "PcsScaled", _card(db, "v2").selection, "test")
        _assert_body(db, "v2", "right after pinning")

    def test_the_row_stores_the_hash_and_a_read_gives_the_label(self, db):
        pin_variant(db, "PcsScaled", _card(db, "v2").selection, "test")
        (stored_json,) = db._duck.fetchone(
            "SELECT selection_json FROM _variant_pin WHERE released_at IS NULL"
        )
        v2_hash = _compute_fn_hash(BODIES["v2"])
        assert json.loads(stored_json) == {f"__code__.{FN}": f"sha:{v2_hash}"}
        assert active_pins(db)["PcsScaled"].selection == _card(db, "v2").selection

    def test_deleting_an_older_version_keeps_the_pin_on_its_code(self, db):
        """v1 deleted: old v2 is renumbered "v1" and old v3 "v2", so a pin
        stored as "v2" silently selects v3's code."""
        pin_variant(db, "PcsScaled", _card(db, "v2").selection, "test")
        _delete(db, "v1")
        assert "PcsScaled" in active_pins(db), "the pinned version was not deleted"
        _assert_body(db, "v2", "after deleting v1")

    def test_pin_still_works_when_only_its_version_is_left(self, db):
        """v1 and v3 deleted: one version is left, so the code axis disappears
        from the ordinals."""
        pin_variant(db, "PcsScaled", _card(db, "v2").selection, "test")
        _delete(db, "v1")
        _delete(db, "v3")
        assert "PcsScaled" in active_pins(db), "the pinned version was not deleted"
        _assert_body(db, "v2", "after deleting v1 and v3")

    def test_restoring_a_deleted_version_keeps_the_pin_on_its_code(self, db):
        """Pin made while v1 is deleted (v2's code is labelled "v1" then).
        Restoring v1 gives the label "v1" back to v1's code."""
        result = _delete(db, "v1")
        pin_variant(db, "PcsScaled", _card(db, "v2").selection, "test")
        _assert_body(db, "v2", "right after pinning, with v1 deleted")
        restore_deleted(db, result.tombstone.tombstone_id)
        _assert_body(db, "v2", "after restoring v1")
