"""A place holding results of more than one save is said (2026-12-21).

``scidb.provenance.mixed``. A split that returns fewer cycles than the save
before it replaces only those it returns; the next step reads the rest too, and
nothing said so. Plan: ``.claude/plan-mixed-cycles-warning.md``.
"""

import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.mixed import mixed_saves
from scidb.store.exclusions import exclude_schema
from scidb.store.variant_delete import delete_variant, restore_deleted


class MxRaw(BaseVariable):
    pass


class MxSeg(BaseVariable):
    pass


class MxNorm(BaseVariable):
    pass


def split(name: str, values: str, args: str = "x"):
    """A split function *name* returning *values*, one per cycle."""
    ns: dict = {}
    exec(f"def {name}({args}):\n    return {values}", ns)
    return ns[name]


OLD_3 = split("mx_old", "[x + 100, x + 101, x + 102]")
OLD_2 = split("mx_old", "[x + 110, x + 111]")
NEW_2 = split("mx_new", "[x + 200, x + 201]")

seen: list = []


def mx_norm(x):
    seen.append(int(x))
    return float(x)


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "mx.duckdb", ["subject", "trial", "cycle"])
    # Uneven on purpose: S2 has no trial 2.
    for s, t in (("S1", "1"), ("S1", "2"), ("S2", "1")):
        MxRaw.save(0.0, subject=s, trial=t)
    yield database
    database.close()


def run(fn, subject=(), trial=(), inputs=None, **kw):
    for_each(
        fn, inputs or {"x": MxRaw}, [MxSeg], subject=list(subject), trial=list(trial),
        distribute="cycle", **kw,
    )


def verdict(db, name, **kw):
    return st.step_status(db, name, ["MxSeg"], **kw)


def places(db):
    return [m.location for m in mixed_saves(db, "MxSeg")]


def test_two_functions_at_one_trial(db):
    run(OLD_3)
    assert not mixed_saves(db, "MxSeg")
    run(NEW_2, ["S1"], ["1"])

    (m,) = mixed_saves(db, "MxSeg")
    assert m.location == {"subject": "S1", "trial": "1"}
    assert m.text() == (
        "MxSeg at subject=S1, trial=1 holds results from mx_new (cycle 1-2) and "
        "mx_old (cycle 1-3). The next step reads all of them."
    )
    # What it warns about is true: the next step reads all five.
    seen.clear()
    for_each(mx_norm, {"x": MxSeg}, [MxNorm], subject=["S1"], trial=["1"], cycle=[])
    assert sorted(seen) == [100, 101, 102, 200, 201]
    # Both steps say it, and neither changes colour for it.
    for name in ("mx_old", "mx_new"):
        v = verdict(db, name)
        assert v.mixed_chip() == "⚠ 1 trial mixed" and m.text() in v.notes
        assert v.to_dict()["mixed_chip"] and "1 trial mixed" in v.status_line()
    assert not verdict(db, "mx_old").needs_running


def test_an_edited_function_that_returns_fewer(db):
    run(OLD_3)
    run(OLD_2, ["S1"])

    found = mixed_saves(db, "MxSeg")
    assert places(db) == [{"subject": "S1", "trial": "1"}, {"subject": "S1", "trial": "2"}]
    assert "cycle 3 left over from an earlier run of mx_old" in found[0].text()
    v = verdict(db, "mx_old")
    assert v.mixed_chip() == "⚠ 2 trials mixed"
    assert any("The same at 1 more." in n for n in v.notes)


def test_deleting_the_leftovers_clears_it_and_undo_brings_it_back(db):
    run(OLD_3)
    run(NEW_2, ["S1"], ["1"])
    run(OLD_2, ["S1"], ["2"])
    ids = [r for m in mixed_saves(db, "MxSeg") for r in m.leftover_ids]
    assert len(ids) == 3 + 1  # the old function's trial 1, and trial 2's cycle 3

    done = delete_variant(db, [{"variable": "MxSeg", "record_ids": ids}], "left over")
    assert not mixed_saves(db, "MxSeg")
    assert not verdict(db, "mx_new").mixed_chip()
    seen.clear()
    for_each(mx_norm, {"x": MxSeg}, [MxNorm], subject=["S1"], trial=[], cycle=[])
    assert sorted(seen) == [110, 111, 200, 201]

    restore_deleted(db, done.tombstone.tombstone_id)
    assert len(mixed_saves(db, "MxSeg")) == 2


# --- not mixed


def test_a_plain_rerun_and_an_edit_with_as_many_cycles(db):
    run(OLD_2)
    run(OLD_2, skip_computed=False)
    run(split("mx_old", "[x + 120, x + 121, x + 122]"))
    assert not mixed_saves(db, "MxSeg")


def test_an_edit_that_changes_only_some_cycles(db):
    """Cycle 1 comes out the same: the same record, saved again."""
    run(split("mx_old", "[x + 1, x + 2]"))
    run(split("mx_old", "[x + 1, x + 9]"))
    assert not mixed_saves(db, "MxSeg")


def test_different_functions_at_different_places(db):
    run(OLD_3, ["S1"])
    run(NEW_2, ["S2"])
    assert not mixed_saves(db, "MxSeg")


def test_parameter_values_side_by_side(db):
    fn = split("mx_par", "[x + i for i in range(n)]", "x, n")
    run(fn, inputs={"x": MxRaw, "n": 3})
    run(fn, inputs={"x": MxRaw, "n": 2})
    assert not mixed_saves(db, "MxSeg")


def test_a_hand_save(db):
    run(OLD_2)
    MxSeg.save(7.0, subject="S1", trial="1", cycle="3")
    assert not mixed_saves(db, "MxSeg")


def test_an_excluded_cycle(db):
    run(OLD_3)
    run(OLD_2)
    exclude_schema("extra", db, cycle="3")
    assert not mixed_saves(db, "MxSeg")


def test_new_input_data_does_not_hide_or_invent_it(db):
    """Judged by where the input is, not which record it was."""
    run(OLD_3)
    MxRaw.save(1000.0, subject="S1", trial="1")
    run(OLD_3)
    assert not mixed_saves(db, "MxSeg")
    MxRaw.save(2000.0, subject="S1", trial="1")
    run(OLD_2, ["S1"], ["1"])
    assert places(db) == [{"subject": "S1", "trial": "1"}]


# --- where it is said


def test_the_log_and_the_run_report_say_it(db, caplog):
    from scidb.provenance.run_report import run_report
    from scidb.provenance.run_summary import run_summaries

    run(OLD_3)
    with caplog.at_level("INFO"):
        run(OLD_2)
    lines = [r for r in caplog.records if "[mixed]" in r.getMessage()]
    assert any(r.levelname == "WARNING" and "left over" in r.getMessage() for r in lines)
    newest = max(run_summaries(db._duck), key=lambda s: str(s.started_at))
    report = run_report(db, newest.run_id)
    assert any(a.kind == "mixed_saves" for a in report.attention)


def test_a_steps_own_selection_does_not_hide_what_it_saved(db):
    run(OLD_3)
    run(NEW_2, ["S2"])
    only_s1 = {"include": [[["subject", "S1"]]], "exclude_levels": {}}
    assert verdict(db, "mx_old", locations=only_s1).mixed_chip() == "⚠ 1 trial mixed"


def test_the_data_view_offers_the_leftovers(db):
    from scidb.provenance.data_view import data_view

    run(OLD_3)
    assert data_view(db, ["MxSeg"])["columns"][0]["mixed"] is None
    run(NEW_2, ["S1"], ["1"])
    mixed = data_view(db, ["MxSeg"])["columns"][0]["mixed"]
    assert mixed["places"] == 1 and mixed["keeps"] == ["mx_new"]
    assert len(mixed["leftover_ids"]) == 3


def test_the_step_view_offers_the_places_its_chip_counts(db):
    from scidb.provenance.data_view import data_view, step_view

    run(OLD_3)
    clean = step_view(db, verdict(db, "mx_old"))["columns"]
    assert [c.get("mixed") for c in clean] == [None, None]  # the input, the output
    run(NEW_2, ["S1"], ["1"])
    for name in ("mx_old", "mx_new"):
        v = verdict(db, name)
        (out,) = [c for c in step_view(db, v)["columns"] if c["role"] == "output"]
        assert v.mixed_chip() == "⚠ 1 trial mixed" and out["mixed"]["places"] == 1
        assert out["mixed"] == data_view(db, ["MxSeg"])["columns"][0]["mixed"]
