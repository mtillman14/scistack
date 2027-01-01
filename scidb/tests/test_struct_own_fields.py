"""Struct records of one variable may differ in their fields.

User report 2026-12-31: RawEMG held RVL/LVL for one participant and the next
one was recorded with RGM/LGM. Separate runs raised ColumnSetChangedError; in
one run the second participant was skipped with only a warning. Now each record
keeps its own fields (docs/claude/variable-column-set.md).
"""

import numpy as np
import pandas as pd
import pytest
import scifor as _scifor
from scifor.hooks import LoopHooks
from scidb import (
    BaseVariable, ColumnSetChangedError, ColumnTypeChangedError, Fixed, Merge,
    configure_database, for_each,
)
from scidb.inspect.cells import cell_profile, record_cells
from scidb.store.variant_delete import delete_variant, restore_deleted

SCHEMA = ["subject", "trial"]
V = np.arange(4.0)
EVERYWHERE = {"subject": [], "trial": []}


class OfEmg(BaseVariable):
    pass


class OfPeak(BaseVariable):
    pass


class OfOther(BaseVariable):
    pass


class OfOut(BaseVariable):
    pass


class OfTable(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "own.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


def _own():
    """S1 has two trials, S2 one (uneven on purpose)."""
    return [
        ({"RVL": V, "RHAM": V + 1}, {"subject": "S1", "trial": "1"}),
        ({"RVL": V + 2, "RHAM": V}, {"subject": "S1", "trial": "2"}),
        ({"RGM": V + 3, "RHAM": V}, {"subject": "S2", "trial": "1"}),
    ]


def _save_apart(db, cls=OfEmg, items=None):
    return [db.save_batch(cls, [item])[0] for item in items or _own()]


def _data(cls):
    loaded = cls.load()
    return [v.data for v in (loaded if isinstance(loaded, list) else [loaded])]


def _same(a, b):
    assert list(a) == list(b), (list(a), list(b))
    for k in a:
        np.testing.assert_array_equal(a[k], b[k])


def _calls(inputs, db, outputs=(OfOut,), **kw):
    got = []

    def record_call(**given):
        got.append(given["x"])
        return 1.0

    for_each(lambda x: record_call(x=x), inputs=inputs, outputs=list(outputs), db=db, **kw)
    return got


# --- saving and loading ------------------------------------------------------


@pytest.mark.parametrize("together", [True, False])
@pytest.mark.parametrize("backwards", [True, False])
def test_every_record_loads_with_its_own_fields(db, together, backwards):
    items = _own()[::-1] if backwards else _own()
    rids = db.save_batch(OfEmg, items) if together else _save_apart(db, items=items)
    assert all(rids)
    # Loads come back in location order, whatever the save order.
    packed = db.load_all_as_df(OfEmg)["data"]
    for one, two, (saved, _) in zip(_data(OfEmg), packed, _own(), strict=True):
        _same(one, saved)
        _same(two, saved)


def test_stored_records_are_untouched(db):
    first = _own()[0]
    rid = db.save_batch(OfEmg, [first])[0]
    _save_apart(db, items=_own()[1:])
    assert db.save_batch(OfEmg, [first])[0] == rid  # same content, same id
    _same(OfEmg.load(version=rid).data, first[0])


def test_equal_records_store_no_hidden_column(db):
    _save_apart(db, items=_own()[:2])
    names = [r[0] for r in db._duck.fetchall('DESCRIBE "OfEmg_data"')]
    assert names == ["record_id", "RVL", "RHAM"]


def test_a_blank_field_is_still_a_field(db):
    """A NaN number is stored as NULL, like a field the record lacks."""
    items = [
        ({"peak": float("nan"), "n": 3, "trace": V}, {"subject": "S1", "trial": "1"}),
        ({"n": 4, "trace": np.array([]), "side": "L"}, {"subject": "S2", "trial": "1"}),
    ]
    _save_apart(db, OfPeak, items)
    one, two = _data(OfPeak)
    assert list(one) == ["peak", "n", "trace"] and np.isnan(one["peak"])
    assert list(two) == ["n", "trace", "side"] and two["trace"].size == 0
    assert (one["n"], two["n"], two["side"]) == (3, 4, "L")
    packed = db.load_all_as_df(OfPeak)["data"].tolist()
    assert [d["n"] for d in packed] == [3, 4]


def test_nested_structs_and_matrices(db):
    items = [
        ({"L": {"peak": 1.0}, "m": np.ones((2, 3))}, {"subject": "S1", "trial": "1"}),
        ({"R": {"peak": 2.0}}, {"subject": "S2", "trial": "1"}),
        ({"note": "flat"}, {"subject": "S3", "trial": "1"}),
    ]
    db.save_batch(OfEmg, items[:2])
    db.save_batch(OfEmg, items[2:])
    one, two, three = _data(OfEmg)
    assert one["L"] == {"peak": 1.0} and one["m"].shape == (2, 3)
    assert two == {"R": {"peak": 2.0}} and three == {"note": "flat"}


def test_datetime_fields(db):
    when = pd.Timestamp("2026-12-31 10:00", tz="Europe/Berlin")
    _save_apart(db, OfPeak, [
        ({"a": 1.0}, {"subject": "S1", "trial": "1"}),
        ({"when": when}, {"subject": "S2", "trial": "1"}),
        ({"a": 2.0, "when": when}, {"subject": "S3", "trial": "1"}),
    ])
    assert _data(OfPeak) == [{"a": 1.0}, {"when": when}, {"a": 2.0, "when": when}]


def test_a_new_set_of_fields_is_warned_about_once(db, monkeypatch):
    from scidb.store import db_save

    said = []
    monkeypatch.setattr(db_save.Log, "warn", lambda m, *a, **k: said.append(m))
    _save_apart(db)
    assert len(said) == 1 and "1 new ['RGM']" in said[0] and "not in this save ['RVL']" in said[0]
    db.save_batch(OfEmg, [({"RGM": V, "RHAM": V}, {"subject": "S3", "trial": "1"})])
    assert len(said) == 1


# --- what is still refused ---------------------------------------------------


def test_a_refused_save_adds_no_column(db):
    _save_apart(db)
    before = db._duck.fetchall('DESCRIBE "OfEmg_data"')
    with pytest.raises(ColumnTypeChangedError):
        db.save_batch(OfEmg, [({"RHAM": "text", "NEW": V}, {"subject": "S3", "trial": "1"})])
    assert db._duck.fetchall('DESCRIBE "OfEmg_data"') == before
    assert len(_data(OfEmg)) == 3


def test_names_that_differ_by_case_are_refused(db):
    _save_apart(db)
    with pytest.raises(ValueError, match="RHAM / rham"):
        db.save_batch(OfEmg, [({"rham": V}, {"subject": "S3", "trial": "1"})])


def test_tables_keep_the_strict_rule(db):
    db.save_batch(OfTable, [(pd.DataFrame({"a": [1.0]}), {"subject": "S1", "trial": "1"})])
    with pytest.raises(ColumnSetChangedError):
        db.save_batch(OfTable, [(pd.DataFrame({"b": [1.0]}), {"subject": "S2", "trial": "1"})])
    with pytest.raises(ColumnSetChangedError):
        db.save_batch(OfTable, [({"b": 1.0}, {"subject": "S2", "trial": "1"})])


def test_a_skipped_records_own_field_is_no_column(db):
    rids = db.save_batch(OfEmg, [
        ({"a": V}, {"subject": "S1", "trial": "1"}),
        ({"a": "text", "b": V}, {"subject": "S2", "trial": "1"}),
        ({}, {"subject": "S3", "trial": "1"}),
    ])
    assert [bool(r) for r in rids] == [True, False, False]
    assert db.stored_data_columns("OfEmg_data") == ["a"]


# --- inside a run --------------------------------------------------------------


@pytest.mark.parametrize("together", [True, False])
def test_a_function_gets_the_records_own_fields(db, together):
    db.save_batch(OfEmg, _own()) if together else _save_apart(db)
    got = _calls({"x": OfEmg}, db, **EVERYWHERE)
    for given, (saved, _) in zip(got, _own(), strict=True):
        _same(given, saved)


def test_a_fixed_input_gets_its_own_fields(db):
    _save_apart(db)
    got = _calls({"x": Fixed(OfEmg, subject="S2", trial="1")}, db, **EVERYWHERE)
    assert [list(g) for g in got] == [["RGM", "RHAM"]] * 3


def test_several_records_arrive_as_a_list_of_their_own_structs(db):
    _save_apart(db)
    s1, s2 = _calls({"x": OfEmg}, db, subject=[])
    assert [list(d) for d in s1] == [["RVL", "RHAM"]] * 2
    assert list(s2) == ["RGM", "RHAM"]


def test_as_table_has_a_column_per_field_of_any_record(db):
    _save_apart(db)
    got = _calls({"x": OfEmg}, db, as_table=True, **EVERYWHERE)
    assert all(list(t.columns) == ["subject", "trial", "RVL", "RHAM", "RGM"] for t in got)
    assert got[0]["RGM"].iloc[0] is None and got[2]["RVL"].iloc[0] is None


@pytest.mark.parametrize("as_table", [False, True])
def test_a_selected_field_a_subject_lacks_is_no_data(db, as_table):
    _save_apart(db)
    summary = []
    got = _calls({"x": OfEmg["RVL"]}, db, as_table=as_table,
                 hooks=LoopHooks(progress_fn=summary.append), **EVERYWHERE)
    assert len(got) == 2
    end = [e for e in summary if e.get("event") == "summary"][-1]
    assert (end["completed"], end["no_data"]) == (2, 1)
    assert len(_calls({"x": OfEmg[["RVL", "RHAM"]]}, db, as_table=as_table, **EVERYWHERE)) == 2
    assert len(_calls({"x": OfEmg["RHAM"]}, db, as_table=as_table, **EVERYWHERE)) == 3


def test_a_merge_selecting_a_field_a_subject_lacks(db):
    _save_apart(db)
    for _, at in _own():
        OfOther.save(1.0, db=db, **at)
    got = _calls({"x": Merge(OfEmg["RVL"], OfOther, name="m")}, db, **EVERYWHERE)
    assert len(got) == 2


def test_for_columns_skips_the_fields_a_subject_lacks(db):
    _save_apart(db)
    assert len(_calls({"x": OfEmg.for_columns()}, db, **EVERYWHERE)) == 6  # 3 records x 2


def test_shared_limits_still_cover_the_records(db):
    _save_apart(db)
    seen = []

    def limited(x, x_limits):
        seen.append(x_limits)
        return 1.0

    for_each(limited, inputs={"x": OfEmg}, outputs=[OfOut], db=db,
             share_limits={"x": []}, **EVERYWHERE)
    assert seen == [(0.0, 6.0)] * 3


def test_a_function_may_return_different_fields_per_subject(db):
    """The user's case: one run over both subjects, then a step that reads it."""
    _save_apart(db, OfOther, [(float(i), at) for i, (_, at) in enumerate(_own())])
    returned = [data for data, _ in _own()]
    for_each(lambda x: returned[int(x)], inputs={"x": OfOther}, outputs=[OfEmg], db=db, **EVERYWHERE)
    for loaded, saved in zip(_data(OfEmg), returned, strict=True):
        _same(loaded, saved)


# --- readers of the table, delete and undo -------------------------------------


def test_the_hidden_column_is_not_shown(db):
    _save_apart(db)
    fields = ["RVL", "RHAM", "RGM"]
    assert db.stored_data_columns("OfEmg_data") == fields
    assert db.data_column_names(OfEmg) == fields
    assert list(db.record_store.stored_column_types("OfEmg")) == fields
    view = [r[0] for r in db._duck.fetchall('DESCRIBE "OfEmg"')]
    assert "__fields" not in view and set(fields) < set(view)


def test_a_field_a_record_lacks_is_not_a_blank_cell(db):
    rids = _save_apart(db)
    profile = cell_profile(db, OfEmg)
    assert profile.problems == []
    cells = record_cells(db, OfEmg, rids)
    assert [sorted(cells[r].cells) for r in rids] == [["RHAM", "RVL"]] * 2 + [["RGM", "RHAM"]]


def of_scaled(x, k):
    return {name: np.asarray(v) * k for name, v in x.items()}


@pytest.mark.parametrize("delete_first", [True, False])
def test_delete_and_undo_bring_back_the_own_fields(db, delete_first):
    """``delete_first``: the rows were trashed before the table had the
    hidden column; the column's default is their list."""
    db.save_batch(OfPeak, _own()[:2])
    for k in (1, 2):
        for_each(of_scaled, inputs={"x": OfPeak, "k": k}, outputs=[OfEmg], db=db, **EVERYWHERE)

    def add_other_fields():
        db.save_batch(OfPeak, _own()[2:])
        for_each(of_scaled, inputs={"x": OfPeak, "k": 1}, outputs=[OfEmg], db=db, **EVERYWHERE)

    if not delete_first:
        add_other_fields()
    (card,) = [
        c for c in db.inspect.variant_cards("OfEmg").cards if c.selection.get("of_scaled.k") == 2
    ]
    targets = [{"variable": "OfEmg", "card_id": card.card_id}]
    done = delete_variant(db, targets, "wrong factor")
    if delete_first:
        add_other_fields()
    restore_deleted(db, done.tombstone.tombstone_id)
    for v in OfEmg.load(version="all"):
        assert list(v.data) == [["RGM", "RHAM"], ["RVL", "RHAM"]][v.metadata["subject"] == "S1"]


def test_verify_compares_a_record_by_its_own_fields(db, tmp_path):
    """One project also has a participant with other muscles, one does not:
    the shared record is still equal, and a changed value still is not."""
    from scidb.project.verify import _data_rows

    class Side:
        def __init__(self, duck):
            self.duck = duck

        def has(self, table):
            return self.duck.table_exists(table)

        def table(self, sql, params=()):
            rows = self.duck.fetchdf(sql, list(params))
            return list(rows.columns), self.duck.fetchall(sql, list(params))

    rid = db.save_batch(OfEmg, _own()[:1])[0]
    before = _data_rows(Side(db._duck), "OfEmg", rid)
    db.save_batch(OfEmg, _own()[2:])
    assert _data_rows(Side(db._duck), "OfEmg", rid) == before
    assert before[0] == ["RVL", "RHAM"]


def test_a_project_bundle_carries_the_own_fields(tmp_path):
    from scidb.project.bundle import ExportOptions, export_project, import_project

    _scifor.set_schema([])
    root = tmp_path / "from"
    root.mkdir()
    db = configure_database(root / "own.duckdb", SCHEMA)
    db.save_batch(OfEmg, _own())
    bundle = export_project(root, db, tmp_path / "data", options=ExportOptions(include_data=True))
    db.close()
    target = tmp_path / "to"
    import_project(bundle, target)
    _scifor.set_schema([])
    got = configure_database(next(target.glob("*.duckdb")), SCHEMA)
    try:
        for loaded, (saved, _) in zip(_data(OfEmg), _own(), strict=True):
            _same(loaded, saved)
    finally:
        _scifor.set_schema([])
        got.close()
