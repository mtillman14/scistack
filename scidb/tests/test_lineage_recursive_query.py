"""The upstream lineage walk as one recursive query (plan B2).

``provenance.query._build_upstream_closure`` used to walk the graph one
generation per round trip; it is now one ``WITH RECURSIVE ... USING KEY``
query plus two fixed reads. This file keeps the OLD level-by-level walk as a
test-only oracle (:func:`_reference_walk`, copied verbatim apart from its
names) and checks that the query returns exactly the same maps on a graph
holding every edge kind the walk classifies (constants, display text,
PathInputs, glue, merges, selections, unknown records), several producers for
one record, a diamond, a cycle, and a chain longer than ``max_depth``.

It also pins the table macros (``scidb_invocation()``,
``scidb_lineage_edge()``): created on open, idempotent, current after a
reopen, and present (as TEMP copies) on a read-only connection.
"""

from __future__ import annotations

import pytest

from scidb import configure_database
from scidb.model.display import DISPLAY_SELECTOR, is_display_selector
from scidb.provenance import query as pq
from scidb.provenance.graph import (
    CONSTANT_GLUE_TYPE,
    CONSTANT_TYPE,
    GLUE_TYPE,
    MERGE_TYPE,
    PATHINPUT_GLUE_TYPE,
    PATHINPUT_TYPE,
    SELECTION_TYPE,
    distribute_sql,
)
from scidb.run.selection_axis import SelectionAxis
from scidb.store.sciduck import SciDuck

SCHEMA = ["subject"]


# ---------------------------------------------------------------------------
# The oracle: the level-by-level walk the recursive query replaced (2026-12-07).
# ---------------------------------------------------------------------------
def _reference_walk(duck, seed_record_ids, max_depth: int = 20):
    rec_to_inv: dict = {}
    inv_constants: dict = {}
    inv_var_inputs: dict = {}
    inv_fn_name: dict = {}
    inv_fn_hash: dict = {}
    inv_run_options: dict = {}
    rec_type: dict = {}

    seen_records: set = set()
    frontier = list(dict.fromkeys(seed_record_ids))
    depth = 0
    while frontier and depth <= max_depth:
        new_records = [r for r in frontier if r not in seen_records]
        seen_records.update(new_records)
        if not new_records:
            break
        inv_rows = pq._chunked_in(
            duck,
            "SELECT io.output_record_id, io.invocation_id, inv.function_name, "
            "inv.function_hash, " + distribute_sql("inv") + ", inv.as_table, inv.for_columns, "
            "inv.across_variants, inv.iteration_level, orec.type "
            "FROM _invocation_output io "
            "JOIN _invocation inv ON inv.invocation_id = io.invocation_id "
            "LEFT JOIN _record orec ON orec.record_id = io.output_record_id "
            "WHERE io.output_record_id IN ({ph})",
            new_records,
        )
        for (out_rid, inv_id, fn_name, fn_hash, distribute, as_table, for_columns,
             across_variants, iteration_level, out_type) in inv_rows:
            rec_type[out_rid] = out_type
            prev = rec_to_inv.get(out_rid)
            if prev is None or inv_id < prev[0]:
                rec_to_inv[out_rid] = (inv_id, fn_name)
            inv_fn_name[inv_id] = fn_name
            inv_fn_hash[inv_id] = fn_hash
            inv_run_options[inv_id] = pq.run_options_label(
                distribute, as_table, for_columns, across_variants, iteration_level
            )
        inv_ids = list(dict.fromkeys(
            rec_to_inv[r][0] for r in new_records
            if r in rec_to_inv and rec_to_inv[r][0] not in inv_var_inputs
        ))
        if not inv_ids:
            depth += 1
            frontier = []
            continue
        in_rows = pq._chunked_in(
            duck,
            "SELECT ii.invocation_id, ii.param_name, ii.input_record_id, r.type, c.value_repr, "
            "ii.selector "
            "FROM _invocation_input ii "
            "LEFT JOIN _record r ON r.record_id = ii.input_record_id "
            "LEFT JOIN _constant c ON c.record_id = ii.input_record_id "
            "WHERE ii.invocation_id IN ({ph})",
            inv_ids,
        )
        for inv_id in inv_ids:
            inv_var_inputs.setdefault(inv_id, [])
            inv_constants.setdefault(inv_id, {})
        next_frontier: list = []
        var_pairs: dict = {}
        const_glue_src = pq.glue_source_batch(
            duck, [row[2] for row in in_rows if row[3] == CONSTANT_GLUE_TYPE]
        )
        for inv_id, param_name, in_rid, rtype, value_repr, selector in in_rows:
            if rtype == CONSTANT_TYPE and is_display_selector(selector):
                continue
            if rtype in (PATHINPUT_TYPE, PATHINPUT_GLUE_TYPE):
                continue
            if rtype == MERGE_TYPE:
                continue
            if rtype == SELECTION_TYPE:
                inv_constants[inv_id][f"{inv_fn_name.get(inv_id)}.{param_name}"] = (
                    pq._selection_label(value_repr)
                )
                continue
            if rtype in (CONSTANT_TYPE, CONSTANT_GLUE_TYPE):
                fn_name = inv_fn_name.get(inv_id)
                inv_constants[inv_id][f"{fn_name}.{param_name}"] = (
                    (const_glue_src.get(in_rid) or {}).get("constant_value")
                    if rtype == CONSTANT_GLUE_TYPE
                    else pq._safe_literal(value_repr)
                )
            else:
                var_pairs.setdefault(inv_id, []).append((param_name, in_rid))
                next_frontier.append(in_rid)
        for inv_id, pairs in var_pairs.items():
            inv_var_inputs[inv_id] = [rid for _p, rid in sorted(pairs)]
        depth += 1
        frontier = next_frontier
    return rec_to_inv, inv_constants, inv_var_inputs, inv_fn_hash, inv_run_options, rec_type


# ---------------------------------------------------------------------------
# A hand-written graph with every edge kind
# ---------------------------------------------------------------------------
_SEL = SelectionAxis(keep=(("subject", ("S01",)),)).to_json()


def _record(duck, rid, rtype, value_repr=None):
    duck.execute(
        "INSERT INTO _record (record_id, created_at, type) VALUES (?, '2026-12-07', ?)",
        [rid, rtype],
    )
    if value_repr is not None:
        duck.execute("INSERT INTO _constant (record_id, value_repr) VALUES (?, ?)", [rid, value_repr])


def _call(duck, inv_id, fn, outputs, inputs, *, distribute=False, distribute_to=None,
          as_table=None, level=None):
    duck.execute(
        "INSERT INTO _invocation (invocation_id, function_name, function_hash, as_table, "
        "distribute, distribute_to, iteration_level) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [inv_id, fn, f"h_{fn}", as_table, distribute, distribute_to, level],
    )
    for num, rid in enumerate(outputs):
        duck.execute(
            "INSERT INTO _invocation_output (invocation_id, output_num, output_record_id) "
            "VALUES (?, ?, ?)", [inv_id, num, rid],
        )
    for param, rid, *selector in inputs:
        duck.execute(
            "INSERT INTO _invocation_input (invocation_id, param_name, input_record_id, selector) "
            "VALUES (?, ?, ?, ?)", [inv_id, param, rid, selector[0] if selector else None],
        )


@pytest.fixture(scope="module")
def graph(tmp_path_factory):
    # Module-scoped: built once, only read by the tests below.
    db = configure_database(tmp_path_factory.mktemp("lineage") / "lineage.duckdb", SCHEMA)
    d = db._duck
    for rid, rtype, value in [
        ("raw0", "Raw", None), ("raw1", "Raw", None),
        ("c_5", CONSTANT_TYPE, "5"), ("c_np", CONSTANT_TYPE, "np.float64(1.5)"),
        ("c_txt", CONSTANT_TYPE, "'My title'"), ("c_7", CONSTANT_TYPE, "7"),
        ("c_8", CONSTANT_TYPE, "8"), ("c_g", CONSTANT_TYPE, "[1, 2]"),
        ("pi", PATHINPUT_TYPE, "{'template': '{subject}.csv'}"),
        ("merge", MERGE_TYPE, "{'a': 'b'}"), ("sel", SELECTION_TYPE, _SEL),
        ("cglue", CONSTANT_GLUE_TYPE, None), ("piglue", PATHINPUT_GLUE_TYPE, None),
        ("vglue", GLUE_TYPE, None),
        ("A", "Alpha", None), ("B", "Beta", None), ("C", "Gamma", None),
        ("X", "Ex", None), ("Y", "Why", None), ("Z", "Zed", None),
    ] + [(f"L{i:02d}", "Long", None) for i in range(30)]:
        _record(d, rid, rtype, value)
    # glue hops: a Parameter-fed one, a PathInput-fed one, a variable one
    _call(d, "g_c", "glue_a > glue_b", ["cglue"], [("input", "c_g")])
    _call(d, "g_p", "glue_p", ["piglue"], [("input", "pi")])
    _call(d, "g_v", "glue_v", ["vglue"], [("input", "raw1")])
    # one call with every edge kind
    _call(d, "i1", "f1", ["A"], [
        ("signal", "raw0"), ("k", "c_5"), ("scale", "c_np"),
        ("title", "c_txt", DISPLAY_SELECTOR), ("title2", "c_7", '{"columns": ["x"]}'),
        ("path", "pi"), ("pathg", "piglue"), ("m", "merge"), ("m", "raw1"),
        ("__selection__", "sel"), ("g", "cglue"), ("v", "vglue"),
        ("ghost", "not_a_record"),
    ], distribute=True, distribute_to="trial", as_table=["m"], level=["subject"])
    # B has two producers: the lower invocation id is the one walked
    _call(d, "i2", "f2", ["B"], [("x", "A"), ("k", "c_8")])
    _call(d, "i0", "f2", ["B"], [("x", "raw1"), ("k", "c_5")])
    # a diamond: C reads B and A (A at depth 1 and 2); f1 again further up
    _call(d, "i3", "f3", ["C", "Z"], [("b", "B"), ("a", "A"), ("k", "c_7")])
    # a cycle
    _call(d, "ix", "fx", ["X"], [("y", "Y"), ("k", "c_5")])
    _call(d, "iy", "fy", ["Y"], [("x", "X"), ("k", "c_8")])
    # a chain longer than max_depth
    for i in range(29):
        _call(d, f"l{i:02d}", "step", [f"L{i:02d}"], [("prev", f"L{i + 1:02d}"), ("k", "c_5")])
    yield d
    db.close()


ALL = ["A", "B", "C", "Z", "X", "Y", "raw0", "cglue", "vglue", "L00", "L05", "nope"]


@pytest.mark.parametrize("max_depth", [0, 1, 2, 3, 20, 50])
@pytest.mark.parametrize("seeds", [[s] for s in ALL] + [ALL, ["L00", "L03"], []])
def test_recursive_query_matches_the_level_walk(graph, seeds, max_depth):
    new = pq._build_upstream_closure(graph, seeds, max_depth)
    old = _reference_walk(graph, seeds, max_depth)
    assert new == old


def test_every_edge_kind_lands_where_the_walk_put_it(graph):
    rec_to_inv, consts, var_inputs, fn_hash, run_opts, rec_type = (
        pq._build_upstream_closure(graph, ["C"])
    )
    assert rec_to_inv["B"] == ("i0", "f2")  # lowest producing invocation
    assert var_inputs["i1"] == ["not_a_record", "raw1", "raw0", "vglue"]
    assert consts["i1"] == {
        "f1.k": 5, "f1.scale": "np.float64(1.5)", "f1.title2": 7,
        "f1.__selection__": SelectionAxis.from_json(_SEL).label, "f1.g": [1, 2],
    }
    assert "trial" in run_opts["i1"]  # distribute read through scidb_invocation()
    assert rec_type["C"] == "Gamma" and "Z" not in rec_type  # only walked records
    assert fn_hash["i3"] == "h_f3"


def test_cycle_and_depth_limit(graph):
    rec_to_inv, *_ = pq._build_upstream_closure(graph, ["X"])
    assert set(rec_to_inv) == {"X", "Y"}
    rec_to_inv, *_ = pq._build_upstream_closure(graph, ["L00"], max_depth=20)
    assert set(rec_to_inv) == {f"L{i:02d}" for i in range(21)}


def test_a_cycle_ends_the_recursion_without_the_depth_bound(graph):
    # UNION, not UNION ALL (DuckDB 2.0.1): with USING KEY (.., min(depth)) a
    # UNION recursion stops on a cycle by itself; a UNION ALL one goes round
    # until the depth bound. A huge bound must therefore cost nothing.
    import time

    started = time.perf_counter()
    rec_to_inv, *_ = pq._build_upstream_closure(graph, ["X"], max_depth=1_000_000)
    assert set(rec_to_inv) == {"X", "Y"}
    assert time.perf_counter() - started < 5.0


def test_branch_params_and_chain_read_the_same_closure(graph):
    seeds = ["C", "X", "L00"]
    closure = _reference_walk(graph, seeds, 20)
    assert pq.branch_params_batch(graph, seeds) == pq.branch_params_batch(
        graph, seeds, closure=closure
    )
    assert pq.chain_batch(graph, seeds) == pq.chain_batch(graph, seeds, closure=closure)


def test_closure_is_a_fixed_number_of_queries(graph, monkeypatch):
    calls = []
    real = type(graph).fetchall

    def counting(self, sql, params=None):
        calls.append(sql)
        return real(self, sql, params)

    monkeypatch.setattr(type(graph), "fetchall", counting)
    pq._build_upstream_closure(graph, ["L00"], max_depth=25)
    assert len(calls) <= 3, calls  # anc+producers, edges, glue sources


# ---------------------------------------------------------------------------
# The macros
# ---------------------------------------------------------------------------
def test_scidb_invocation_reads_distribute_once(graph):
    rows = dict(graph.fetchall("SELECT invocation_id, distribute FROM scidb_invocation()"))
    assert rows["i1"] == "trial" and rows["i2"] == "false"


def test_macros_are_idempotent_and_replaced_on_reopen(tmp_path):
    path = tmp_path / "m.duckdb"
    duck = SciDuck(path, SCHEMA)
    duck.execute("CREATE OR REPLACE MACRO scidb_invocation() AS TABLE SELECT 1 AS stale")
    duck.close()
    duck = SciDuck(path, SCHEMA)  # reopen: the body is the current one again
    try:
        cols = [r[0] for r in duck.fetchall("DESCRIBE SELECT * FROM scidb_invocation()")]
        assert "distribute" in cols and "stale" not in cols
    finally:
        duck.close()


def test_read_only_connection_gets_temp_macros(tmp_path):
    path = tmp_path / "ro.duckdb"
    rw = SciDuck(path, SCHEMA)
    # A file last written by code without the macros has none stored.
    rw.execute("DROP MACRO TABLE scidb_lineage_edge")
    rw.execute("DROP MACRO TABLE scidb_invocation")
    rw.close()
    ro = SciDuck(path, SCHEMA, read_only=True)
    try:
        assert ro.fetchall("SELECT count(*) FROM scidb_lineage_edge()") == [(0,)]
        assert pq._build_upstream_closure(ro, ["nope"]) == ({}, {}, {}, {}, {}, {})
    finally:
        ro.close()
