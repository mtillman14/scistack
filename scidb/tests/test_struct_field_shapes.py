"""The fields of one struct are stored alike, and no record is lost to shape.

MATLAB hands a 1x2 over as a vector of length 2 and a 1x1 as a number, so one
record's field can look one level shallower than it is. Real case,
scistack-debug.log 2026-12-22: ``SPM_EMG_6MWT``, clusters x 2 per muscle, with
one cluster for ``TA``: DOUBLE[] beside DOUBLE[][] HAM, RF, MG and GLUT. A
second subject with two TA clusters would have been skipped, or its save
refused by a DuckDB cast error. Plan: the shape rules in
docs/claude/struct-columns.md.
"""

import itertools
import logging

import numpy as np
import pandas as pd
import pytest
import scifor as _scifor

from scidb import BaseVariable, ColumnTypeChangedError, configure_database, for_each, using_db
from scidb.store.trash import TrashConflict
from scidb.store.variant_delete import delete_variant, restore_deleted

M = np.array([[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]])
ROW = np.array([7.5, 8.5])


class Spm(BaseVariable):
    """Rebound to an unused variable for each test (``_unused_variable``)."""


class Raw(BaseVariable):
    pass


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    """One database for the file: opening one per test took most of its time."""
    _scifor.set_schema([])
    db = configure_database(tmp_path_factory.mktemp("shapes") / "shapes.duckdb", ["subject"])
    yield db
    _scifor.set_schema([])
    db.close()


_numbers = itertools.count(1)


@pytest.fixture(autouse=True)
def _unused_variable(db, clear_global_db, monkeypatch):
    name = f"Spm{next(_numbers)}"
    monkeypatch.setitem(globals(), "Spm", type(name, (BaseVariable,), {}))
    with using_db(db):
        yield


def _types(db):
    return db.stored_data_column_types(Spm.table_name())


def _load(subject):
    return Spm.load(subject=subject).data


def _save(db, values, together):
    """Subjects 1, 2, ... in one save, or one save each."""
    if together:
        ids = db.save_batch(Spm, [(v, {"subject": i}) for i, v in enumerate(values, 1)])
        assert all(ids), ids
    else:
        for i, v in enumerate(values, 1):
            Spm.save(v, subject=i)


both_ways = pytest.mark.parametrize("together", [True, False], ids=["one save", "two saves"])


def test_one_cluster_beside_matrices_is_a_one_row_matrix(db, caplog):
    with caplog.at_level(logging.INFO):
        Spm.save({"HAM": M, "RF": M[:2], "TA": ROW, "GLUT": M}, subject=1)

    assert set(_types(db).values()) == {"DOUBLE[][]"}
    np.testing.assert_array_equal(_load(1)["TA"], [[7.5, 8.5]])
    assert any(
        f"{Spm.__name__}.TA" in r.getMessage() and "neighbouring" in r.getMessage() for r in caplog.records
    )


@both_ways
@pytest.mark.parametrize("order", [(ROW, M), (M, ROW)], ids=["row first", "matrix first"])
@pytest.mark.parametrize("beside", [{"HAM": M}, {}], ids=["beside matrices", "alone"])
def test_a_row_and_a_matrix_in_either_order(db, together, order, beside):
    _save(db, [{**beside, "TA": v} for v in order], together)

    assert _types(db)["TA"] == "DOUBLE[][]"
    for subject, value in enumerate(order, 1):
        np.testing.assert_array_equal(_load(subject)["TA"], np.atleast_2d(value))


@both_ways
@pytest.mark.parametrize(
    "order", [(3.2, np.array([1.0, 2.0])), (np.array([1.0, 2.0]), 3.2)],
    ids=["number first", "vector first"],
)
def test_a_number_and_a_vector_in_either_order(db, together, order):
    _save(db, [{"peak": v, "trace": np.arange(4.0)} for v in order], together)

    assert _types(db)["peak"] == "DOUBLE[]"
    for subject, value in enumerate(order, 1):
        np.testing.assert_array_equal(_load(subject)["peak"], np.atleast_1d(value))


@both_ways
def test_a_real_scalar_beside_a_vector_stays_a_number(db, together):
    _save(db, [{"peak": 3.2, "trace": np.arange(4.0)}, {"peak": 4.0, "trace": ROW}], together)

    assert _types(db) == {"peak": "DOUBLE", "trace": "DOUBLE[]"}
    assert _load(1)["peak"] == 3.2


def test_vectors_of_two_lengths_never_become_rows(db):
    """A number becomes a vector, but a matrix is then refused by name: the
    stored vectors have lengths 1 and 2, so they are not rows of one matrix."""
    Spm.save({"x": 1.0}, subject=1)
    Spm.save({"x": ROW}, subject=2)
    with pytest.raises(ColumnTypeChangedError, match="x: stored as DOUBLE"):
        Spm.save({"x": M}, subject=3)
    assert _types(db) == {"x": "DOUBLE[]"}
    np.testing.assert_array_equal(_load(1)["x"], [1.0])


def test_square_matrices_count_too(db):
    Spm.save({"R": np.eye(3), "t": np.array([1.0, 2.0, 3.0])}, subject=1)
    np.testing.assert_array_equal(_load(1)["t"], [[1.0, 2.0, 3.0]])


@pytest.mark.parametrize(
    "beside", [{"A": M}, {"A": M, "B": np.eye(3)}], ids=["other length", "widths differ"]
)
def test_a_vector_of_another_length_is_left_alone(db, beside):
    vector = np.arange(5.0) if len(beside) == 1 else ROW
    Spm.save({**beside, "v": vector}, subject=1)
    assert _types(db)["v"] == "DOUBLE[]"
    np.testing.assert_array_equal(_load(1)["v"], vector)


def test_only_the_record_that_does_not_fit_is_skipped(db):
    ids = db.save_batch(
        Spm, [({"v": v}, {"subject": i}) for i, v in enumerate([M, ROW, np.arange(5.0)], 1)]
    )
    assert [bool(i) for i in ids] == [True, True, False]
    np.testing.assert_array_equal(_load(2)["v"], [[7.5, 8.5]])


def test_neighbours_do_not_overrule_the_stored_vectors(db):
    """Stored vectors of another length keep the column a vector column, and
    a vector that only its neighbours would make a matrix row still fits."""
    Spm.save({"A": M, "v": np.arange(5.0)}, subject=1)
    Spm.save({"A": M, "v": ROW}, subject=2)
    assert _types(db)["v"] == "DOUBLE[]"
    np.testing.assert_array_equal(_load(2)["v"], ROW)


def test_neighbours_do_not_skip_a_level(db):
    """A number column meets a vector that only its neighbour makes a row."""
    Spm.save({"A": M, "v": 1.0}, subject=1)
    Spm.save({"A": M, "v": ROW}, subject=2)
    assert _types(db)["v"] == "DOUBLE[]"
    np.testing.assert_array_equal(_load(2)["v"], ROW)


def test_nested_structs_compare_fields_of_one_struct(db):
    Spm.save({"left": {"HAM": M, "TA": ROW}, "right": {"TA": ROW}, "n": 2.0}, subject=1)
    assert _types(db) == {
        "left.HAM": "DOUBLE[][]", "left.TA": "DOUBLE[][]", "right.TA": "DOUBLE[]", "n": "DOUBLE",
    }
    np.testing.assert_array_equal(_load(1)["left"]["TA"], [[7.5, 8.5]])


@both_ways
def test_nested_structs_of_vectors_only(db, together):
    values = [{"left": {"v": ROW}, "right": {"v": ROW * k}} for k in (1, 2)]
    _save(db, values, together)
    np.testing.assert_array_equal(_load(2)["right"]["v"], ROW * 2)


def test_a_struct_inside_a_table(db):
    frame = pd.DataFrame({"side": ["L"], "s": [{"HAM": M, "TA": ROW}]})
    Spm.save(frame, subject=1)
    assert _types(db)["s.TA"] == "DOUBLE[][]"
    np.testing.assert_array_equal(_load(1)["s"].iloc[0]["TA"], [[7.5, 8.5]])


@both_ways
@pytest.mark.parametrize("blank", [None, np.nan], ids=["None", "NaN"])
@pytest.mark.parametrize("value", [2.5, 3, ROW, M, "text"], ids=["float", "int", "vec", "mat", "text"])
def test_a_blank_after_a_value_fits_any_column(db, together, blank, value):
    _save(db, [{"x": value, "k": 1.0}, {"x": blank, "k": 2.0}], together)

    np.testing.assert_array_equal(_load(1)["x"], value)
    assert not np.size(_load(2)["x"]) or bool(np.all(pd.isna(_load(2)["x"])))


@pytest.mark.parametrize("value", [2.5, ROW, M], ids=["float", "vec", "mat"])
@both_ways
def test_a_nan_before_a_value(db, together, value):
    _save(db, [{"x": np.nan}, {"x": value}], together)
    np.testing.assert_array_equal(_load(2)["x"], value)
    assert not np.size(_load(1)["x"]) or bool(np.all(pd.isna(_load(1)["x"])))


@both_ways
@pytest.mark.parametrize(
    "first, second",
    [(3, 2.7), (np.array([3, 4]), np.array([2.7, 1.5])), (np.array([[3, 4]] * 2), M + 0.5)],
    ids=["numbers", "vectors", "matrices"],
)
def test_fractions_after_integers_keep_their_value(db, together, first, second):
    """2.7 was stored as 3 (the 2026-12-16 fix was documented, never committed)."""
    _save(db, [{"n": first}, {"n": second}], together)
    np.testing.assert_array_equal(_load(1)["n"], first)
    np.testing.assert_array_equal(_load(2)["n"], second)


@both_ways
@pytest.mark.parametrize("order", [(2.0, ROW), (ROW, 2.0), (ROW, M), (M, ROW), (3, 2.7)],
                         ids=["num vec", "vec num", "vec mat", "mat vec", "int frac"])
def test_a_variable_that_is_one_value_follows_the_same_rules(db, together, order):
    _save(db, order, together)
    for subject, value in enumerate(order, 1):
        np.testing.assert_array_equal(np.ravel(_load(subject)), np.ravel(value))


def test_text_after_numbers_is_refused(db):
    Spm.save({"x": 1.0}, subject=1)
    with pytest.raises(ColumnTypeChangedError):
        Spm.save({"x": "a"}, subject=2)


def test_a_save_that_fails_leaves_the_column_as_it_was(db, monkeypatch):
    Spm.save({"x": 1.0}, subject=1)

    def broken(*args, **kwargs):
        raise RuntimeError("insert failed")

    with monkeypatch.context() as m:
        m.setattr(type(db._duck), "insert_frame", broken)
        with pytest.raises(RuntimeError):
            Spm.save({"x": ROW}, subject=2)
    assert _types(db) == {"x": "DOUBLE"}
    assert _load(1) == {"x": 1.0}


def test_the_conversion_is_logged_with_the_count(db, caplog):
    Spm.save({"x": 1.0}, subject=1)
    with caplog.at_level(logging.INFO):
        Spm.save({"x": ROW}, subject=2)
    assert any(
        f"{Spm.__name__}: column x DOUBLE -> DOUBLE[]" in m and "1 stored" in m
        for m in (r.getMessage() for r in caplog.records)
    )


def test_for_each_saves_every_subject(db):
    for subject, k in ((1, 1), (2, 3)):
        Raw.save(float(k), subject=subject)

    def clusters(k):
        return {"HAM": M, "TA": ROW if k == 1 else M}

    for_each(clusters, {"k": Raw}, [Spm], subject=[1, 2])
    np.testing.assert_array_equal(_load(1)["TA"], [[7.5, 8.5]])
    np.testing.assert_array_equal(_load(2)["TA"], M)


# --- undo of a delete, after the column was converted ----------------------


def _delete(db, subject):
    rid = Spm.load(subject=subject).record_id
    return delete_variant(db, [{"variable": Spm.__name__, "record_ids": [rid]}], "test").tombstone.tombstone_id


@pytest.mark.parametrize("old, new", [(1.5, ROW), (ROW, M)], ids=["number", "vector"])
def test_undo_wraps_the_restored_values(db, old, new):
    Spm.save({"x": old}, subject=1)
    Spm.save({"x": old}, subject=2)
    tombstone = _delete(db, 1)
    Spm.save({"x": new}, subject=3)

    restore_deleted(db, tombstone)

    np.testing.assert_array_equal(_load(1)["x"], [old])
    np.testing.assert_array_equal(_load(2)["x"], [old])


def test_undo_is_refused_when_the_values_no_longer_fit(db):
    Spm.save({"x": ROW}, subject=1)
    Spm.save({"x": np.arange(3.0)}, subject=2)
    tombstone = _delete(db, 2)
    Spm.save({"x": M}, subject=3)

    with pytest.raises(TrashConflict, match="length"):
        restore_deleted(db, tombstone)
