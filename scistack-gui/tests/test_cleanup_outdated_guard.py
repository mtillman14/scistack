"""The "Clean up outdated…" route never deletes a variant that is current.

Until 2026-12-20 ``step_status_service.cleanup_outdated`` passed a fingerprint
taken at delete time, so the guard compared the database with itself.
It now goes through scidb's ``Mutator.delete_outdated``, which re-checks each
ticked variant (.claude/plan-gui-state-one-owner.md, stage 1).
"""

import pytest

from scistack_gui.services.step_status_service import cleanup_outdated


def test_a_current_variant_is_refused_and_kept(populated_db):
    (row,) = populated_db.inspect.variant_outdated("FilteredSignal")
    assert not row["outdated"], "precondition: the fixture's only variant is not outdated"
    target = {"variable": "FilteredSignal", "card_id": row["card_id"]}

    with pytest.raises(ValueError, match="no longer outdated"):
        cleanup_outdated(populated_db, [target], "clean up outdated variants")
    (still,) = populated_db.inspect.variant_outdated("FilteredSignal")
    assert still["card_id"] == row["card_id"]
