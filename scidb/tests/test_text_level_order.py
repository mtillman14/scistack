"""Undeclared schema levels: numbers, dates and PLT003-style IDs sort; any
other text keeps the order it was first saved in, so a spreadsheet's order
survives (.claude/plan-text-levels-keep-saved-order.md)."""

import pandas as pd
import pytest
import scifor as _scifor

from scidb import BaseVariable, configure_database, for_each
from scidb.store.clear_data import clear_data
from scidb.store.db_helpers import _sorted_levels

SHEET = ["Flexion", "Abduction", "Internal Rotation", "External Rotation"]


class TloRom(BaseVariable):
    pass


class TloOther(BaseVariable):
    pass


class TloPlot(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)  # no scistack.toml: nothing is declared
    _scifor.set_schema([])
    database = configure_database(tmp_path / "t.duckdb", ["subject", "group", "movement"])
    yield database
    _scifor.set_schema([])
    database.close()


def _save(db, movements, var=TloRom, subject="PLT003", group="Shoulder"):
    db.save_batch(
        var,
        [(float(i), {"subject": subject, "group": group, "movement": m}) for i, m in enumerate(movements)],
    )


def _loaded(var=TloRom, **where):
    return list(var.load(as_df=True, version="all", **where)["movement"])


@pytest.mark.parametrize(
    "values, expected",
    [
        (["10", "2", "1.5"], ["1.5", "2", "10"]),
        (["10", "02", "01"], ["01", "02", "10"]),
        (["PLT010", "PLT005", "PLT003"], ["PLT003", "PLT005", "PLT010"]),
        (["T10", "T2"], ["T2", "T10"]),
        (["2026-02-01", "2026-01-03"], ["2026-01-03", "2026-02-01"]),
        (["S01", "T01"], None),
        (["6MWT", "10MWT"], None),
        (["10", "2", "S01"], None),
        (["nan", "1"], None),
        (SHEET, None),
    ],
)
def test_which_values_have_an_order_of_their_own(values, expected):
    found = _sorted_levels(values)
    assert (found[0] if found else None) == expected


def test_one_batch_loads_in_its_row_order(db):
    _save(db, SHEET)
    assert db.distinct_schema_values("movement") == SHEET
    assert _loaded() == SHEET


def test_a_large_batch_keeps_its_row_order(db):
    names = [f"m{(i * 7919) % 5003}x" for i in range(5003)]
    _save(db, names)
    assert db.distinct_schema_values("movement") == names


def test_resaving_in_another_order_changes_nothing(db):
    _save(db, SHEET)
    _save(db, SHEET[::-1], var=TloOther)
    assert _loaded(TloOther) == SHEET


def test_a_new_level_goes_last(db):
    _save(db, SHEET)
    assert db.distinct_schema_values("movement") == SHEET  # cached
    _save(db, ["Aardvark"])
    assert db.distinct_schema_values("movement") == [*SHEET, "Aardvark"]


def test_subject_ids_sort_however_they_were_saved(db):
    _save(db, SHEET, subject="PLT005")
    _save(db, SHEET, subject="PLT003")
    frame = TloRom.load(as_df=True, version="all")
    assert list(frame["subject"]) == ["PLT003"] * 4 + ["PLT005"] * 4
    assert list(frame["movement"]) == SHEET * 2


def test_clearing_the_data_resets_the_order(db):
    _save(db, sorted(SHEET))
    assert _loaded() == sorted(SHEET)
    clear_data(db, "start over in the sheet's order")
    _save(db, SHEET)
    assert db.distinct_schema_values("movement") == SHEET
    assert _loaded() == SHEET


def test_a_declaration_still_wins(db, tmp_path):
    from scifor.project import schema_order

    _save(db, SHEET)
    (tmp_path / "scistack.toml").write_text('[schema_keys]\nmovement = ["External Rotation"]\n')
    schema_order.clear_cache()
    try:
        assert _loaded() == ["External Rotation", *SHEET[:3]]
    finally:
        schema_order.clear_cache()


def test_for_each_reads_and_iterates_in_the_sheets_order(db):
    """The user's pipeline: a sheet returned with its key columns, parsed per
    movement, then handed whole to a plot function."""

    def read_sheet():
        return pd.DataFrame(
            {"group": "Shoulder", "movement": SHEET, "rom": [1.0, 2.0, 3.0, 4.0]}
        )

    for_each(read_sheet, inputs={}, outputs=[TloRom], subject=["PLT003"])
    assert _loaded() == SHEET

    seen = []

    def parse(value):
        seen.append(float(value["rom"]))
        return 1.0

    for_each(parse, inputs={"value": TloRom}, outputs=[TloOther], subject=[], group=[], movement=[])
    assert seen == [1.0, 2.0, 3.0, 4.0]

    frames = []

    def plot(df):
        frames.append(list(df["movement"]))
        return 1.0

    for_each(plot, inputs={"df": TloOther}, outputs=[TloPlot], as_table=["df"], subject=[], group=[])
    assert frames == [SHEET]


#: The real ROM and MMT sheets' conflicting groups: no one order of `movement`
#: fits both Shoulder and Hip, or both Elbow and Knee.
GROUPS = {
    "Shoulder": ["Flexion", "Abduction", "Rotation"],
    "Elbow": ["Flexion", "Extension"],
    "Hip": ["Flexion", "Extension", "Abduction"],
    "Knee": ["Extension", "Flexion"],
}
ROWS = [(g, m) for g, ms in GROUPS.items() for m in ms]


def _rows(var):
    frame = var.load(as_df=True, version="all")
    return list(zip(frame["group"], frame["movement"]))


def test_each_group_keeps_its_own_order(db):
    db.save_batch(TloRom, [(1.0, {"subject": "PLT003", "group": g, "movement": m}) for g, m in ROWS])
    assert _rows(TloRom) == ROWS


def test_each_group_keeps_its_own_order_downstream(db):
    """for_each visits movements in one order for all groups and saves in that
    order; the result still loads in the sheet's, since its locations were
    first saved by the sheet."""
    db.save_batch(TloRom, [(1.0, {"subject": "PLT003", "group": g, "movement": m}) for g, m in ROWS])
    for_each(lambda value: value, inputs={"value": TloRom}, outputs=[TloOther], subject=[], group=[], movement=[])
    assert _rows(TloOther) == ROWS


def test_rerunning_one_location_does_not_move_it(db):
    _save(db, SHEET)
    TloRom.save(99.0, subject="PLT003", group="Shoulder", movement=SHEET[0])
    assert list(TloRom.load(as_df=True)["movement"]) == SHEET


def test_numbers_below_a_text_key_still_sort_and_stay_together(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _scifor.set_schema([])
    database = configure_database(tmp_path / "n.duckdb", ["session", "trial"])
    try:
        for session, trial in [("pre", 10), ("post", 1), ("pre", 2), ("post", 10), ("post", 2)]:
            TloRom.save(1.0, session=session, trial=trial)
        frame = TloRom.load(as_df=True)
        assert list(zip(frame["session"], frame["trial"])) == [
            ("pre", 2), ("pre", 10), ("post", 1), ("post", 2), ("post", 10),
        ]
    finally:
        _scifor.set_schema([])
        database.close()


def test_the_location_tree_lists_the_same_order(db):
    from scidb.provenance.locations import location_states

    _save(db, SHEET)
    tree = location_states("TloRom", db=db)
    assert [n.value for n in tree.roots[0].children[0].children] == SHEET
