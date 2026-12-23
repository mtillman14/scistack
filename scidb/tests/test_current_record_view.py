""""Which result is current?" as SQL the database owns (plan B3).

``provenance.query.current_record_ids`` used to compute the rule in Python
(variant keys from a lineage walk, then four supersession rules). It is now
the ``scidb_current_record()`` table macro (with ``scidb_record_variant()``
and ``scidb_current_run_options()``), created on every open by
``tables.ensure_macros``, and every Python reader reads it.

This file keeps the OLD Python rule as a test-only oracle
(:func:`_oracle_current`, the pre-B3 code with its logging trimmed) and checks
the macro against it on scenarios covering each rule: constant variants, a
code-edit re-run, different input locations, a run-option flip (family and
global rules), a rename, hand saves, an exclusion and a data delete. It also
pins that raw SQL (what MATLAB sees) and the Python readers agree, that the
macros exist on a read-only connection, and that reading writes nothing.
"""

from __future__ import annotations

import time

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each, rename_functions
from scidb.provenance import query as pq
from scidb.provenance.graph import SAVE_FUNCTION_NAME
from scidb.run.bindings import variant_signature
from scidb.store.record_exclusion import exclude, not_excluded_sql
from scidb.store.sciduck import SciDuck


# ---------------------------------------------------------------------------
# The oracle: the Python rule the view replaced (2026-12-08).
# ---------------------------------------------------------------------------
def _oracle_consumed(duck, ids):
    rows = pq._chunked_in(
        duck,
        "SELECT io.output_record_id, r.schema_id, ii.param_name, r.type, p.param_name "
        "FROM _invocation_output io "
        "JOIN _invocation_input ii ON ii.invocation_id = io.invocation_id "
        "JOIN _record r ON r.record_id = ii.input_record_id "
        "LEFT JOIN _invocation_pooled p ON p.invocation_id = ii.invocation_id "
        "AND p.param_name = ii.param_name "
        "WHERE io.output_record_id IN ({ph}) "
        f"AND r.type NOT IN {pq._types_sql(pq.NON_VARIABLE_INPUT_TYPES)} "
        "AND r.schema_id IS NOT NULL",
        ids,
        tail_params=pq.NON_VARIABLE_INPUT_TYPES,
    )
    locations: dict = {}
    pooled: dict = {}
    for rid, schema_id, param, rtype, pooled_param in rows:
        if pooled_param is None:
            locations.setdefault(rid, set()).add(schema_id)
        else:
            pooled.setdefault(rid, set()).add((param, rtype))
    return {
        rid: (*sorted(locations.get(rid, ())), *sorted(pooled.get(rid, ())))
        for rid in {*locations, *pooled}
    }


def _oracle_variant_keys(duck, ids, inv_map):
    bp_map = pq.branch_params_batch(duck, ids)
    consumed_map = _oracle_consumed(duck, ids)
    names_map = pq.path_outputs_batch(duck, {inv[0] for inv in inv_map.values() if inv})
    out = {}
    for rid in ids:
        inv = inv_map.get(rid)
        if inv is None:
            out[rid] = pq.RAW_VARIANT
            continue
        key = (inv[1], variant_signature(bp_map.get(rid, {})), consumed_map.get(rid, ()))
        names = names_map.get(inv[0])
        if names:
            key = key + (tuple(sorted(names.items())),)
        out[rid] = key
    return out


def _oracle_current_run_options(duck, fn_names):
    names = sorted({n for n in fn_names if n and n != SAVE_FUNCTION_NAME})
    if not names:
        return {}
    rows = pq._chunked_in(
        duck,
        "SELECT inv.function_name, inv.distribute, inv.as_table, inv.for_columns, "
        "inv.across_variants, inv.iteration_level, orec.type, MAX(rs.timestamp) "
        "FROM scidb_invocation() inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record orec ON orec.record_id = io.output_record_id "
        "JOIN _record_save rs ON rs.record_id = io.output_record_id "
        "WHERE inv.function_name IN ({ph}) "
        "GROUP BY inv.function_name, inv.distribute, inv.as_table, inv.for_columns, "
        "inv.across_variants, inv.iteration_level, orec.type",
        names,
    )
    newest: dict = {}
    for fn_name, dist, at, fc, av, lvl, out_type, ts in rows:
        label = pq.run_options_label(dist, at, fc, av, lvl)
        candidate = (ts or "", label)
        if (fn_name, out_type) not in newest or candidate > newest[(fn_name, out_type)]:
            newest[(fn_name, out_type)] = candidate
    return {key: label for key, (_ts, label) in newest.items()}


def _oracle_run_option_stale(duck, rids, inv_map, run_map):
    if not pq.run_option_axes(duck, {inv[1] for inv in inv_map.values()}):
        return set()
    current = _oracle_current_run_options(duck, pq.run_option_axes(
        duck, {inv[1] for inv in inv_map.values()}))
    types = dict(pq._chunked_in(
        duck, "SELECT record_id, type FROM _record WHERE record_id IN ({ph})", rids))
    stale = set()
    for rid in rids:
        inv = inv_map.get(rid)
        if inv is None:
            continue
        label = run_map.get(inv[0])
        wanted = current.get((inv[1], types.get(rid)))
        if label is not None and wanted is not None and label != wanted:
            stale.add(rid)
    return stale


def _oracle_renamed(duck, rids, inv_map):
    renamed = dict(duck.fetchall(
        "SELECT old_name, MAX(renamed_at) FROM _function_rename GROUP BY old_name"))
    cands = [rid for rid in rids if rid in inv_map and inv_map[rid][1] in renamed]
    if not cands:
        return set()
    saved = dict(pq._chunked_in(
        duck, "SELECT record_id, MAX(timestamp) FROM _record_save "
        "WHERE record_id IN ({ph}) GROUP BY record_id", cands))
    return {rid for rid in cands if (saved.get(rid) or "") <= renamed[inv_map[rid][1]]}


def _oracle_hand(rows, vkeys):
    def is_hand(key):
        return key == pq.RAW_VARIANT or key[0] == SAVE_FUNCTION_NAME

    newest: dict = {}
    for rid, rtype, sid, ts in rows:
        if is_hand(vkeys[rid]) and ((rtype, sid) not in newest or ts > newest[(rtype, sid)]):
            newest[(rtype, sid)] = ts
    return {
        rid for rid, rtype, sid, ts in rows
        if not is_hand(vkeys[rid]) and (rtype, sid) in newest and ts < newest[(rtype, sid)]
    }


def _oracle_current(duck, rows):
    """The pre-B3 ``current_record_ids``: ``(kept, variant_keys)``."""
    rows = [r for r in rows if r[3] is not None]
    rids = [r[0] for r in rows]
    if not rids:
        return set(), {}
    inv_map = pq.producing_invocation_batch(duck, rids)
    vkeys = _oracle_variant_keys(duck, rids, inv_map)
    run_map = pq.invocation_run_options_batch(duck, [inv[0] for inv in inv_map.values()])
    groups: dict = {}
    families: dict = {}
    for rid, rtype, sid, ts in rows:
        key = (rtype, sid, vkeys[rid])
        groups.setdefault(key, []).append((ts, rid))
        inv = inv_map.get(rid)
        if inv is not None:
            families.setdefault(key, {}).setdefault(run_map.get(inv[0]), []).append((ts, rid))
    dropped: set = set()
    for by_run in families.values():
        if len(by_run) < 2:
            continue
        newest_run = max(by_run, key=lambda run: max(by_run[run]))
        dropped.update(rid for run, ms in by_run.items() if run != newest_run for _ts, rid in ms)
    dropped |= _oracle_run_option_stale(duck, rids, inv_map, run_map)
    dropped |= _oracle_renamed(duck, rids, inv_map)
    dropped |= _oracle_hand(rows, vkeys)
    kept = set()
    for members in groups.values():
        live = [m for m in members if m[1] not in dropped]
        if live:
            kept.add(max(live)[1])
    return kept, vkeys


def _candidates(duck, type_name):
    return duck.fetchall(
        "SELECT r.record_id, r.type, r.schema_id, max(rs.timestamp) "
        "FROM _record_save rs JOIN _record r ON r.record_id = rs.record_id "
        f"WHERE r.type = ? AND {not_excluded_sql('r')} GROUP BY ALL",
        [type_name],
    )


def _partition(vkeys: dict) -> set:
    """The variant key as a partition of record ids (the two sides spell the
    key differently; what must agree is which records share one)."""
    groups: dict = {}
    for rid, key in vkeys.items():
        groups.setdefault(key, set()).add(rid)
    return {frozenset(g) for g in groups.values()}


def assert_matches_oracle(db, type_name):
    """The view and the old Python rule agree on ``type_name``; returns the
    current record ids."""
    duck = db._duck
    rows = _candidates(duck, type_name)
    t0 = time.perf_counter()
    want_kept, want_keys = _oracle_current(duck, rows)
    t_old = time.perf_counter() - t0
    t0 = time.perf_counter()
    got = pq.current_record_ids(duck, rows, context="oracle")
    t_new = time.perf_counter() - t0
    print(f"{type_name}: {len(rows)} candidates, python {t_old * 1000:.1f} ms, "
          f"view {t_new * 1000:.1f} ms")
    assert set(got.kept) == want_kept
    assert _partition(got.variant_keys) == _partition(want_keys)
    by_schema = pq.current_records_by_schema_batch(duck, type_name)
    assert {r for rids in by_schema.values() for r in rids} == want_kept
    # The same readers inside a canvas build's snapshot (one all-types read,
    # filtered by type): the same answer, every scenario (2026-12-08).
    all_rids = sorted({r[0] for r in rows})
    latest = pq.latest_at_location_batch(duck, all_rids)
    with pq.current_record_snapshot(duck):
        snap_got = pq.current_record_ids(duck, rows, context="oracle")
        assert set(snap_got.kept) == want_kept
        assert snap_got.variant_keys == got.variant_keys
        assert pq.current_records_by_schema_batch(duck, type_name) == by_schema
        assert pq.latest_at_location_batch(duck, all_rids) == latest
    return want_kept


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
class CurIn(BaseVariable):
    pass


class CurOut(BaseVariable):
    pass


class CurDown(BaseVariable):
    pass


class CurLoaded(BaseVariable):
    pass


def _numbers(x):
    return np.concatenate(
        [np.ravel(np.asarray(v, dtype=float)) for v in np.asarray(x, dtype=object).ravel()]
    )


def total(x):
    return float(np.sum(_numbers(x)))


def total_edited(x):
    return float(np.sum(_numbers(x))) + 0.0


total_edited.__name__ = total_edited.__qualname__ = "total"


def scaled(x, k):
    return float(np.sum(_numbers(x))) * k


def halve(y):
    return y / 2


def make_rows():
    return pd.DataFrame({"v": [10.0, 20.0, 30.0]})


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "current.duckdb", ["subject", "trial"])
    for s in ("1", "2"):
        for t in ("1", "2"):
            CurIn.save(np.arange(3.0) + int(t), db=database, subject=s, trial=t)
    yield database
    _scifor.set_schema([])
    database.close()


def _rids(db, type_name):
    return {r[0] for r in db._duck.fetchall("SELECT record_id FROM _record WHERE type = ?", [type_name])}


def _run(db, fn, trial, subjects=("1", "2"), **constants):
    for_each(
        fn,
        {"x": CurIn, **constants},
        [CurOut],
        schema_keys=["subject"],
        schema_filter={"subject": list(subjects), "trial": [trial]},
        db=db,
    )


def test_constant_variants_and_a_newer_version(db):
    _run(db, scaled, "1", k=20)
    _run(db, scaled, "1", k=30)  # a second variant at each location
    _run(db, total, "1")
    _run(db, total_edited, "1")  # a newer version of `total`
    _run(db, total, "2")  # other input locations: another variant
    current = assert_matches_oracle(db, "CurOut")
    assert len(current) == 2 * 4  # per subject: k=20, k=30, total@1, total@2


def test_downstream_constants_accumulate(db):
    _run(db, scaled, "1", k=20)
    _run(db, scaled, "1", k=30)
    for_each(halve, {"y": CurOut}, [CurDown], subject=["1", "2"], db=db)
    assert len(assert_matches_oracle(db, "CurDown")) == 4
    rows = dict(db._duck.fetchall(
        "SELECT record_id, branch_signature FROM scidb_record_variant(types := ['CurDown'])"))
    assert all("scaled.k=" in sig for sig in rows.values()), rows


def test_hand_saves_replace_and_coexist(db):
    _run(db, total, "1")
    CurOut.save(99.0, db=db, subject="1")  # replaces subject 1's pipeline output
    _run(db, scaled, "1", subjects=("2",), k=2)
    CurOut.save(98.0, db=db, subject="2")  # replaces both variants at subject 2
    _run(db, total_edited, "1", subjects=("2",))  # saved after: coexists
    current = assert_matches_oracle(db, "CurOut")
    why = dict(db._duck.fetchall(
        "SELECT record_id, superseded_by FROM scidb_current_record(types := ['CurOut'])"))
    assert sorted(v for v in why.values() if v) == ["hand_save", "hand_save", "hand_save"]
    assert len(current) == 3


def test_run_option_flip_supersedes_the_older_set(db):
    for_each(make_rows, {}, [CurLoaded], subject=["1"], trial=[1, 2, 3], db=db)
    for_each(make_rows, {}, [CurLoaded], subject=["1"], distribute="trial", db=db)
    current = assert_matches_oracle(db, "CurLoaded")
    reasons = {
        r for (r,) in db._duck.fetchall(
            "SELECT DISTINCT superseded_by FROM scidb_current_record(types := ['CurLoaded']) "
            "WHERE NOT is_current")
    }
    assert reasons and reasons <= {"run_options", "run_options_family"}
    assert len(current) == 3
    assert pq.current_run_options(db._duck, ["make_rows"]) == {
        ("make_rows", "CurLoaded", ""): "distribute=trial, level=subject"
    }
    olds = _rids(db, "CurLoaded") - current
    assert pq.run_option_superseded_records(db._duck, olds) == olds


def test_a_renamed_function_is_history(db):
    from scidb.run.foreach_config import function_hash_for

    _run(db, total, "1")
    old = _rids(db, "CurOut")
    rename_functions(db, {"total": "lib.total"}, {"lib.total": function_hash_for(total)})
    current = assert_matches_oracle(db, "CurOut")
    assert len(current) == 2 and not current & old  # the carried records
    why = dict(db._duck.fetchall(
        "SELECT record_id, superseded_by FROM scidb_current_record(types := ['CurOut'])"))
    assert {why[r] for r in old} == {"renamed"}


def test_excluded_and_deleted_records_are_not_current(db):
    _run(db, total, "1")
    _run(db, total_edited, "1")
    current = assert_matches_oracle(db, "CurOut")
    newest = sorted(current)[0]
    with db._duck.transaction():
        exclude(db._duck, [newest])
    after = assert_matches_oracle(db, "CurOut")
    assert newest not in after and len(after) == len(current)  # the older one is back
    # include_excluded: the excluded record competes again (inspect.records).
    rows = _candidates(db._duck, "CurOut") + [
        r for r in db._duck.fetchall(
            "SELECT r.record_id, r.type, r.schema_id, max(rs.timestamp) FROM _record_save rs "
            "JOIN _record r USING (record_id) WHERE r.record_id = ? GROUP BY ALL", [newest])
    ]
    assert pq.current_record_ids(db._duck, rows, include_excluded=True).kept == current
    # Node state still names the current record of an excluded record's variant.
    latest = pq.latest_at_location_batch(db._duck, [newest])
    assert latest[newest]["latest_variant"] in after


def test_a_record_whose_data_was_deleted_is_not_current(db):
    from scidb.store.deleted_records import data_tables

    _run(db, total, "1")
    _run(db, total_edited, "1")
    before = assert_matches_oracle(db, "CurOut")
    gone = sorted(before)[0]
    duck = db._duck
    with duck.transaction(), duck.allow_data_delete("b3 test", tables=data_tables(duck, ["CurOut"])):
        duck.execute("DELETE FROM _record_save WHERE record_id = ?", [gone])
    after = assert_matches_oracle(db, "CurOut")
    assert gone not in after and len(after) == len(before)


# ---------------------------------------------------------------------------
# One answer for every reader, raw SQL included
# ---------------------------------------------------------------------------
def test_raw_sql_load_and_node_state_agree(db):
    _run(db, scaled, "1", k=20)
    _run(db, total, "1")
    CurOut.save(99.0, db=db, subject="1")
    raw = {r for (r,) in db._duck.fetchall(
        "SELECT record_id FROM scidb_current_record() WHERE is_current AND type = 'CurOut'")}
    loaded = set(db._find_record(
        "CurOut", nested_metadata={"schema": {}}, version_id="latest")["record_id"])
    by_state = {r for rids in pq.current_records_by_schema_batch(db._duck, "CurOut").values()
                for r in rids}
    assert raw == loaded == by_state
    latest = pq.latest_at_location_batch(db._duck, sorted(_rids(db, "CurOut")))
    assert {info["latest_variant"] for info in latest.values()} - {None} == raw


def test_snapshot_reads_once_and_again_after_a_write(db, caplog):
    """A canvas build shares one read of the view (current_record_snapshot);
    a write inside the block makes the next reader read again."""
    import logging

    from sciduckdb import statement_tally

    _run(db, scaled, "1", k=20)
    _run(db, total, "1")
    duck = db._duck

    prefix = "SELECT " + ", ".join(pq._VERDICT_COLUMNS)  # shapes are cut short

    def macro_reads(tally):
        return sum(st.count for shape, st in tally.by_shape.items() if shape.startswith(prefix[:100]))

    with caplog.at_level(logging.DEBUG, logger="scidb.provenance.query"):
        with pq.current_record_snapshot(duck), statement_tally("t") as tally:
            pq.current_records_by_schema_batch(duck, "CurOut")
            pq.current_records_by_schema_batch(duck, "CurIn")
            pq.current_record_ids(duck, _candidates(duck, "CurOut"))
            assert macro_reads(tally) == 1
            CurOut.save(99.0, db=db, subject="1")  # a hand save: CurOut changes
            after = pq.current_records_by_schema_batch(duck, "CurOut")
            assert macro_reads(tally) == 2
    outside = pq.current_records_by_schema_batch(duck, "CurOut")
    assert after == outside
    assert any("re-read after a write" in r.getMessage() for r in caplog.records)


def test_include_excluded_readers_bypass_the_snapshot(db):
    _run(db, total, "1")
    duck = db._duck
    rows = _candidates(duck, "CurOut")
    with pq.current_record_snapshot(duck):
        pq.current_records_by_schema_batch(duck, "CurOut")
        with_excluded = pq.current_record_ids(duck, rows, include_excluded=True)
    assert with_excluded.kept == pq.current_record_ids(duck, rows, include_excluded=True).kept


def test_reading_the_view_writes_nothing(db):
    _run(db, total, "1")
    counts = {t: db._duck.fetchone(f"SELECT count(*) FROM {t}")[0]
              for t in ("_record", "_record_save", "_invocation", "_invocation_output")}
    pq.current_records_by_schema_batch(db._duck, "CurOut")
    db._duck.fetchall("SELECT * FROM scidb_current_record()")
    assert counts == {t: db._duck.fetchone(f"SELECT count(*) FROM {t}")[0] for t in counts}


def test_the_macros_exist_on_a_read_only_connection(tmp_path):
    path = tmp_path / "ro.duckdb"
    rw = configure_database(path, ["subject"])
    CurIn.save(1.0, db=rw, subject="1")
    rw._duck.execute("DROP MACRO TABLE scidb_current_record")
    rw.close()
    ro = SciDuck(path, ["subject"], read_only=True)
    try:
        assert ro.fetchall(
            "SELECT count(*) FROM scidb_current_record() WHERE is_current") == [(1,)]
    finally:
        ro.close()
