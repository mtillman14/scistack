"""The location picker and the Data view give one answer (2026-12-21).

Both read ``status.location_status``. For each situation: the same locations
count, the same ones hold data, the same ones are excluded. Plan:
``.claude/plan-picker-reads-data-view-status.md`` stage 2. Data is uneven on
purpose: S2 has no trial 3.
"""

import json
from pathlib import Path

import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.data_view import data_view
from scidb.provenance.locations import _leaf_states_of, intersect_location_states, location_states
from scidb.provenance.state import clear_discovery_cache
from scidb.store.exclusions import exclude_schema, mark_missing_expected
from scidb.store.key_roles import set_key_roles, set_ragged_shared
from scifor import PathInput

CASES = json.loads(
    (Path(__file__).resolve().parents[2] / "docs" / "claude" / "planning-keys-cases.json")
    .read_text(encoding="utf-8")
)["cases"]


class PvRaw(BaseVariable):
    pass


class PvOut(BaseVariable):
    pass


def pv_scale(x, k=1):
    return x * k


def pv_other(x):
    return x - 1


def pv_fragile(x):
    if x > 50:
        raise ValueError("too big")
    return x


def pv_load(path):
    return float(Path(path).read_text())


@pytest.fixture
def db(tmp_path):
    clear_discovery_cache()
    database = configure_database(tmp_path / "pv.duckdb", ["subject", "trial"])
    yield database
    database.close()
    clear_discovery_cache()


def _picker(db, variable, variant=None) -> dict:
    return _leaf_states_of(location_states(variable, variant=variant, db=db), {})


def _words(cell_key: str) -> tuple:
    """A Data view cell as a picker path: the not-recorded / all keys left out."""
    steps = (part.split("=", 1) for part in cell_key.split("|"))
    return tuple((k, v) for k, v in steps if v not in ("—", "(all)"))


def assert_agree(db, variable, variant=None) -> dict:
    leaves = _picker(db, variable, variant)
    column = data_view(db, variables=[variable], variants={variable: variant or {}})["columns"][0]
    holding = {_words(k) for k, c in column["cells"].items() if c["record_ids"] and c["state"] != st.EXCLUDED}
    excluded = {_words(k) for k, c in column["cells"].items() if c["state"] == st.EXCLUDED}
    assert set(leaves) == {_words(k) for k in column["cells"]}
    assert {c for c, s in leaves.items() if s in ("green", "amber")} == holding
    assert {c for c, s in leaves.items() if s == "grey"} == excluded
    assert sum(s != "grey" for s in leaves.values()) == column["counted"]
    return {"/".join(v for _k, v in combo): s for combo, s in leaves.items()}


def _seed():
    for s, t in [("S1", "1"), ("S1", "2"), ("S1", "3"), ("S2", "1"), ("S2", "2")]:
        PvRaw.save(float(t), subject=s, trial=t)


def _run(fn=pv_scale, subject=(), **constants):
    for_each(fn, {"x": PvRaw, **constants}, [PvOut], subject=list(subject), trial=[])


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["name"])
def test_planned_location_cases(case, tmp_path):
    db = configure_database(tmp_path / "c.duckdb", case["schema"])
    try:
        for i, rec in enumerate(case["records"]):
            PvRaw.save(float(i), **rec)
        set_key_roles(db, planning=case["roles"]["planning"], ragged=case["roles"]["ragged"])
        assert_agree(db, "PvRaw")
    finally:
        db.close()


def test_a_location_nobody_collected_is_missing(db):
    _seed()
    assert assert_agree(db, "PvRaw")["S2/3"] == "red"
    set_key_roles(db, ragged=["trial"])  # uneven trials are normal here
    assert "S2/3" not in assert_agree(db, "PvRaw")


def test_after_each_change(db):
    _seed()
    _run(k=2)
    assert assert_agree(db, "PvOut")["S1/2"] == "green"
    PvRaw.save(7.0, subject="S1", trial="2")
    assert assert_agree(db, "PvOut")["S1/2"] == "amber"
    _run(k=2)
    assert assert_agree(db, "PvOut")["S1/2"] == "green"
    _run(subject=["S1"], k=5)
    pooled = assert_agree(db, "PvOut")
    assert pooled["S1/1"] == "green" and pooled["S2/1"] == "amber"
    assert assert_agree(db, "PvOut", {"pv_scale.k": 5})["S2/1"] == "red"


def test_edited_code_is_amber(db):
    _seed()
    _run(k=2)

    def pv_scale(x, k=1):
        return x * k + 1

    leaves = _leaf_states_of(location_states("PvOut", db=db, fn_registry={"pv_scale": pv_scale}), {})
    assert leaves[("subject", "S1"), ("trial", "1")] == "amber"


@pytest.mark.parametrize("scoped", [True, False])
def test_an_exclusion_for_one_variable_or_all_is_grey(db, scoped):
    """The picker once ignored exclusions made for one variable."""
    _seed()
    _run(k=2)
    if scoped:
        mark_missing_expected("PvOut", db=db, subject="S2", trial="2")
    else:
        exclude_schema("sensor fell off", db=db, subject="S2", trial="2")
    assert assert_agree(db, "PvOut")["S2/2"] == "grey"
    assert assert_agree(db, "PvRaw")["S2/2"] == ("green" if scoped else "grey")


def test_data_saved_by_another_function_or_by_hand(db):
    _seed()
    _run(subject=["S1"], k=2)
    _run(pv_other, subject=["S2"])
    leaves = assert_agree(db, "PvOut")
    assert leaves["S1/1"] == leaves["S2/1"] == "green"
    PvOut.save(4.0, subject="S2", trial="3")
    assert assert_agree(db, "PvOut")["S2/3"] == "green"


def test_a_failed_rerun_is_amber_where_older_data_is(db):
    _seed()
    _run(pv_fragile)
    PvRaw.save(99.0, subject="S1", trial="1")
    PvRaw.save(98.0, subject="S2", trial="3")
    _run(pv_fragile)
    leaves = assert_agree(db, "PvOut")
    assert leaves["S1/1"] == "amber" and leaves["S2/3"] == "red"


def test_a_file_never_loaded_is_missing(db, tmp_path):
    for name in ("S1_1", "S1_2", "S2_1", "S3_1"):
        (tmp_path / f"{name}.txt").write_text("1")
    files = PathInput("{subject}_{trial}.txt", root_folder=str(tmp_path), name="files")
    for_each(pv_load, {"path": files}, [PvOut], subject=["S1", "S2"], trial=[])
    clear_discovery_cache()
    leaves = assert_agree(db, "PvOut")
    assert leaves["S3/1"] == "red" and leaves["S2/1"] == "green"


def test_a_variable_saved_at_two_depths_stays_selectable(db):
    """One function saves per subject, a hand save per trial: every place
    holding data has its own row."""
    whole = type("PvWhole", (BaseVariable,), {})
    whole.save(1.0, subject="S1")
    whole.save(2.0, subject="S2")
    for_each(pv_other, {"x": whole}, [PvOut], subject=["S1"])
    PvOut.save(5.0, subject="S2", trial="1")
    leaves = _picker(db, "PvOut")
    assert leaves[(("subject", "S1"),)] == "green"
    assert leaves[("subject", "S2"), ("trial", "1")] == "green"


def test_too_many_planned_locations_lists_what_is_there(db, monkeypatch, caplog):
    _seed()
    _run(k=2)
    exclude_schema("bad", db=db, subject="S1", trial="1")

    def refuse(*_a, **_k):
        raise ValueError("9,999,999 planned locations")

    monkeypatch.setattr(st, "planned_locations", refuse)
    for variable in ("PvRaw", "PvOut"):  # by hand, and made by a step
        with caplog.at_level("INFO"):
            tree = location_states(variable, db=db)
        assert tree.counts == {"green": 4, "amber": 0, "red": 0, "grey": 1}
        assert any("9,999,999" in n for n in tree.notes)
        assert any("Only the locations that hold data" in n for n in tree.notes)
        assert any("5 location(s) hold data but are not in location_status" in m for m in caplog.messages)
        caplog.clear()


def test_expected_marks_do_not_touch_the_picker(db):
    from scidb.provenance.expectation import mark_expectation

    _seed()
    before = assert_agree(db, "PvRaw")
    mark_expectation(db, "PvRaw", False, "old mark", subject="S2")
    assert assert_agree(db, "PvRaw") == before
    assert intersect_location_states(["PvRaw", "PvRaw"], db=db).total == 6


def test_ragged_values_not_shared(db):
    set_key_roles(db, planning=["subject"], ragged=["trial"])
    for t in "123":
        PvRaw.save(1.0, subject="S1", trial=t)
    PvOut.save(1.0, subject="S1", trial="1")
    set_ragged_shared(db, False)
    assert set(assert_agree(db, "PvOut")) == {"S1/1"}
