"""Append-only log tables (plan-duckdb-owned-state.md §3.1, WP A1).

A mutable concept is a log table ``<name>__log`` that only gains rows,
read through a view ``<name>`` of the latest row per key. These tests pin
the public behaviour (what the view shows) AND the log (what was written:
rows are only ever added, never updated or deleted).
"""

import logging
import threading
import time

import pandas as pd
import pytest

from sciduckdb import DuckConnection, LogTable, OldTableShapeError, append_log

POS = LogTable(
    "_node_pos",
    columns={"pipeline_id": "VARCHAR", "node_id": "VARCHAR", "x": "DOUBLE", "y": "DOUBLE"},
    keys=("pipeline_id", "node_id"),
)


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    append_log.ensure_log(db, POS)
    yield db
    db.close()


def _current(duck, table=POS) -> list[tuple]:
    cols = ", ".join(f'"{c}"' for c in table.column_names)
    return duck.fetchall(f'SELECT {cols} FROM "{table.name}" ORDER BY ALL')


def _log(duck, table=POS) -> list[tuple]:
    cols = ", ".join(f'"{c}"' for c in table.column_names)
    return duck.fetchall(
        f'SELECT {cols}, removed, change_id FROM "{table.log_name}" ORDER BY seq'
    )


def _row(node, x, y=0.0, pipeline="p"):
    return {"pipeline_id": pipeline, "node_id": node, "x": x, "y": y}


# ---------------------------------------------------------------------------
# append / change / remove / re-add
# ---------------------------------------------------------------------------

def test_append_shows_in_view_and_log(duck):
    assert append_log.append(duck, POS, [_row("a", 1.0), _row("b", 2.0)]) == 2
    assert _current(duck) == [("p", "a", 1.0, 0.0), ("p", "b", 2.0, 0.0)]
    assert len(_log(duck)) == 2


def test_append_unchanged_is_skipped(duck, caplog):
    append_log.append(duck, POS, [_row("a", 1.0)])
    with caplog.at_level(logging.DEBUG, logger="sciduck"):
        assert append_log.append(duck, POS, [_row("a", 1.0)]) == 0
    assert len(_log(duck)) == 1
    assert "appended=0 skipped_unchanged=1" in caplog.text


def test_change_appends_and_view_shows_latest(duck):
    append_log.append(duck, POS, [_row("a", 1.0), _row("b", 2.0)])
    assert append_log.append(duck, POS, [_row("a", 5.0), _row("b", 2.0)]) == 1
    assert _current(duck) == [("p", "a", 5.0, 0.0), ("p", "b", 2.0, 0.0)]
    # nothing updated: the old value is still in the log
    assert [r[2] for r in _log(duck)] == [1.0, 2.0, 5.0]


def test_last_row_of_a_key_wins_within_one_call(duck):
    assert append_log.append(duck, POS, [_row("a", 1.0), _row("a", 3.0)]) == 1
    assert _current(duck) == [("p", "a", 3.0, 0.0)]


def test_remove_appends_tombstone_and_hides_key(duck):
    append_log.append(duck, POS, [_row("a", 1.0), _row("b", 2.0)])
    assert append_log.remove(duck, POS, [{"pipeline_id": "p", "node_id": "a"}]) == 1
    assert _current(duck) == [("p", "b", 2.0, 0.0)]
    log = _log(duck)
    assert len(log) == 3 and log[-1][:2] == ("p", "a") and log[-1][4] is True


def test_remove_absent_or_removed_key_is_skipped(duck):
    append_log.append(duck, POS, [_row("a", 1.0)])
    key = {"pipeline_id": "p", "node_id": "a"}
    assert append_log.remove(duck, POS, [key]) == 1
    assert append_log.remove(duck, POS, [key]) == 0
    assert append_log.remove(duck, POS, [{"pipeline_id": "p", "node_id": "zz"}]) == 0
    assert len(_log(duck)) == 2


def test_remove_accepts_full_rows(duck):
    append_log.append(duck, POS, [_row("a", 1.0)])
    assert append_log.remove(duck, POS, [_row("a", 1.0)]) == 1
    assert _current(duck) == []


def test_re_add_after_remove(duck):
    append_log.append(duck, POS, [_row("a", 1.0)])
    append_log.remove(duck, POS, [{"pipeline_id": "p", "node_id": "a"}])
    # identical to the row before the tombstone, but the key is not live: appended
    assert append_log.append(duck, POS, [_row("a", 1.0)]) == 1
    assert _current(duck) == [("p", "a", 1.0, 0.0)]
    assert [r[4] for r in _log(duck)] == [False, True, False]


def test_append_takes_a_dataframe(duck):
    df = pd.DataFrame([_row("a", 1.0), _row("b", 2.0)])
    assert append_log.append(duck, POS, df) == 2
    assert append_log.append(duck, POS, df) == 0
    assert append_log.append(duck, POS, []) == 0


def test_unknown_or_missing_columns_are_refused(duck):
    with pytest.raises(ValueError, match="unknown columns"):
        append_log.append(duck, POS, [{**_row("a", 1.0), "z": 1}])
    with pytest.raises(ValueError, match="lack columns"):
        append_log.append(duck, POS, [{"pipeline_id": "p", "node_id": "a", "x": 1.0}])
    with pytest.raises(ValueError, match="lack columns"):
        append_log.remove(duck, POS, [{"pipeline_id": "p"}])


# ---------------------------------------------------------------------------
# NULLs
# ---------------------------------------------------------------------------

def test_null_key_columns(duck):
    append_log.append(duck, POS, [_row("a", 1.0, pipeline=None), _row("a", 2.0)])
    assert append_log.append(duck, POS, [_row("a", 1.0, pipeline=None)]) == 0
    assert append_log.append(duck, POS, [_row("a", 9.0, pipeline=None)]) == 1
    assert _current(duck) == [("p", "a", 2.0, 0.0), (None, "a", 9.0, 0.0)]
    assert append_log.remove(duck, POS, [{"pipeline_id": None, "node_id": "a"}]) == 1
    assert _current(duck) == [("p", "a", 2.0, 0.0)]


def test_null_values_compare_equal(duck):
    append_log.append(duck, POS, [_row("a", None)])
    assert append_log.append(duck, POS, [_row("a", None)]) == 0
    assert append_log.append(duck, POS, [_row("a", 1.0)]) == 1
    assert append_log.append(duck, POS, [_row("a", None)]) == 1
    assert _current(duck) == [("p", "a", None, 0.0)]


def test_typed_columns_and_lists():
    table = LogTable(
        "_typed",
        columns={"k": "INTEGER", "label": "VARCHAR NOT NULL DEFAULT ''",
                 "vals": "DOUBLE[]", "n": "BIGINT"},
        keys=("k",),
    )
    assert table.column_type("label") == "VARCHAR"
    db = DuckConnection(":memory:")
    try:
        append_log.ensure_log(db, table)
        rows = [{"k": 1, "label": "a", "vals": [1.0, 2.0], "n": None}]
        assert append_log.append(db, table, rows) == 1
        assert append_log.append(db, table, rows) == 0
        assert append_log.append(db, table, [{**rows[0], "vals": [1.0, 3.0]}]) == 1
        # tombstone of a NOT NULL value column gets its DEFAULT
        assert append_log.remove(db, table, [{"k": 1}]) == 1
        assert _current(db, table) == []
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Rekey, change ids
# ---------------------------------------------------------------------------

def test_rekey_in_one_transaction(duck):
    append_log.append(duck, POS, [_row("old", 1.0, 2.0)])
    with duck.transaction("rename node"):
        append_log.remove(duck, POS, [{"pipeline_id": "p", "node_id": "old"}])
        append_log.append(duck, POS, [_row("new", 1.0, 2.0)])
    assert _current(duck) == [("p", "new", 1.0, 2.0)]


def test_rekey_rolls_back_whole(duck):
    append_log.append(duck, POS, [_row("old", 1.0)])
    with pytest.raises(RuntimeError, match="boom"):
        with duck.transaction("rename node"):
            append_log.remove(duck, POS, [{"pipeline_id": "p", "node_id": "old"}])
            append_log.append(duck, POS, [_row("new", 1.0)])
            raise RuntimeError("boom")
    assert _current(duck) == [("p", "old", 1.0, 0.0)]
    assert len(_log(duck)) == 1


def test_change_id_is_stamped(duck):
    append_log.append(duck, POS, [_row("a", 1.0)])
    with duck.change("c1"):
        assert duck.current_change() == "c1"
        append_log.append(duck, POS, [_row("a", 2.0)])
        with duck.change("c2"):
            append_log.remove(duck, POS, [{"pipeline_id": "p", "node_id": "a"}])
        assert duck.current_change() == "c1"
    assert duck.current_change() is None
    assert [r[5] for r in _log(duck)] == [None, "c1", "c2"]


def test_change_id_is_per_thread(duck):
    inside = threading.Event()
    done = threading.Event()

    def other():
        inside.wait(5)
        assert duck.current_change() is None
        append_log.append(duck, POS, [_row("t", 1.0)])
        done.set()

    worker = threading.Thread(target=other)
    worker.start()
    with duck.change("main"):
        inside.set()
        assert done.wait(5)
        append_log.append(duck, POS, [_row("m", 1.0)])
    worker.join(5)
    stamped = {r[1]: r[5] for r in _log(duck)}
    assert stamped == {"t": None, "m": "main"}


# ---------------------------------------------------------------------------
# Shape: the view refuses writes, an old plain table is refused
# ---------------------------------------------------------------------------

def test_write_to_the_view_fails(duck):
    with pytest.raises(Exception, match="not an? table|view"):
        duck.execute("INSERT INTO _node_pos VALUES ('p', 'a', 1.0, 2.0)")


def test_ensure_log_is_idempotent_and_shares_the_sequence(duck):
    other = LogTable("_other", columns={"k": "VARCHAR", "v": "INTEGER"}, keys=("k",))
    append_log.ensure_log(duck, POS)
    append_log.ensure_log(duck, other)
    append_log.append(duck, POS, [_row("a", 1.0)])
    append_log.append(duck, other, [{"k": "x", "v": 1}])
    append_log.append(duck, POS, [_row("a", 2.0)])
    seqs = duck.fetchall(
        "SELECT seq FROM _node_pos__log UNION ALL SELECT seq FROM _other__log ORDER BY seq"
    )
    assert len({s for (s,) in seqs}) == 3  # one global order, no collisions


def test_old_shape_table_is_refused(caplog):
    db = DuckConnection(":memory:")
    try:
        db.execute(
            "CREATE TABLE _node_pos (pipeline_id VARCHAR, node_id VARCHAR, x DOUBLE, y DOUBLE)"
        )
        with caplog.at_level(logging.ERROR, logger="sciduck"):
            with pytest.raises(OldTableShapeError) as info:
                append_log.ensure_log(db, POS)
        assert str(info.value) == (
            "This project file was created by an older SciStack (table _node_pos "
            "has the old shape). Create a new project."
        )
        assert info.value.table == "_node_pos"
        assert "_node_pos" in caplog.text
        assert not db.table_exists("_node_pos__log")
    finally:
        db.close()


@pytest.mark.parametrize(
    "columns,keys,match",
    [
        ({}, (), "no columns"),
        ({"k": "VARCHAR", "seq": "BIGINT"}, ("k",), "bookkeeping"),
        ({"k": "VARCHAR"}, ("nope",), "not columns"),
        ({"k": "VARCHAR", "v": "VARCHAR NOT NULL"}, ("k",), "without a DEFAULT"),
    ],
)
def test_bad_declarations_are_refused(columns, keys, match):
    with pytest.raises(ValueError, match=match):
        LogTable("_bad", columns=columns, keys=keys)


def test_keyless_table_holds_one_current_row():
    table = LogTable("_setting", columns={"value": "VARCHAR"}, keys=())
    db = DuckConnection(":memory:")
    try:
        append_log.ensure_log(db, table)
        append_log.append(db, table, [{"value": "a"}])
        assert append_log.append(db, table, [{"value": "a"}]) == 0
        append_log.append(db, table, [{"value": "b"}])
        assert _current(db, table) == [("b",)]
        with pytest.raises(ValueError, match="keyless"):
            append_log.remove(db, table, [{"value": "b"}])
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Timing over 200k log rows (20k keys x 10 versions)
# ---------------------------------------------------------------------------

def test_read_and_append_time_over_200k_log_rows(duck, capsys):
    duck.execute(
        "INSERT INTO _node_pos__log (pipeline_id, node_id, x, y) "
        "SELECT 'p', 'n' || (i % 20000), i::DOUBLE, 0.0 FROM range(200000) t(i) ORDER BY i"
    )
    t0 = time.perf_counter()
    n = duck.fetchone("SELECT count(*) FROM _node_pos")[0]
    full_ms = (time.perf_counter() - t0) * 1000
    t0 = time.perf_counter()
    point = duck.fetchone("SELECT x FROM _node_pos WHERE pipeline_id = 'p' AND node_id = 'n7'")
    point_ms = (time.perf_counter() - t0) * 1000
    t0 = time.perf_counter()
    assert append_log.append(duck, POS, [_row("n7", -1.0)]) == 1
    one_ms = (time.perf_counter() - t0) * 1000
    # all unchanged (n7 now holds the -1.0 just appended)
    batch = [_row(f"n{i}", -1.0 if i == 7 else 180000.0 + i) for i in range(1000)]
    t0 = time.perf_counter()
    assert append_log.append(duck, POS, batch) == 0
    batch_ms = (time.perf_counter() - t0) * 1000
    with capsys.disabled():
        print(
            f"\n[append_log timing] 200k log rows / 20k keys: full view read "
            f"{full_ms:.1f} ms, point read {point_ms:.1f} ms, append 1 row "
            f"{one_ms:.1f} ms, append 1000 unchanged rows {batch_ms:.1f} ms"
        )
    assert n == 20000
    assert point == (180007.0,)
    assert full_ms < 2000 and point_ms < 2000 and one_ms < 2000 and batch_ms < 2000


ONE_KEY = LogTable("_one_key", columns={"node_id": "VARCHAR", "label": "VARCHAR"}, keys=("node_id",))


def test_removed_keys_names_only_keys_whose_latest_row_is_a_tombstone():
    """What a caller needs to refuse a reference to a removed row
    (scistack-gui put_edge, 2026-12-08): written then removed is in;
    never written, still live, or re-added after removal is out."""
    db = DuckConnection(":memory:")
    append_log.ensure_log(db, ONE_KEY)
    append_log.append(db, ONE_KEY, [
        {"node_id": "gone", "label": "a"},
        {"node_id": "live", "label": "b"},
        {"node_id": "back", "label": "c"},
    ])
    append_log.remove(db, ONE_KEY, [{"node_id": "gone"}, {"node_id": "back"}])
    append_log.append(db, ONE_KEY, [{"node_id": "back", "label": "c2"}])

    assert append_log.removed_keys(db, ONE_KEY, ["gone", "live", "back", "never"]) == {"gone"}
    assert append_log.removed_keys(db, ONE_KEY, []) == set()


def test_removed_keys_needs_one_key_column(duck):
    with pytest.raises(ValueError, match="exactly one key column"):
        append_log.removed_keys(duck, POS, ["a"])
