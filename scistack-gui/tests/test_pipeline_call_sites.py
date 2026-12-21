"""Integration tests: canvas nodes group for_each call sites by WIRING.

Since 2026-07-18 (user decision), the same function invoked with different
constant values renders as ONE canvas node (fn + loadable inputs + outputs
= the wiring), with each call site as a variant row carrying its OWN state
chip. The 2026-07-16 no-blur guarantee ("a partial run for one constant
value degrades only that call site") is preserved — it moved from separate
nodes to separate chips: scidb call_id semantics and per-call-site state
computation are untouched, only the presentation groups.

Sits at the same layer as test_api.py (TestClient + populated_db).
"""

from __future__ import annotations

import numpy as np
import pytest
import scistack_gui.runtime.db as _gui_db
from conftest import FilteredSignal, RawSignal, bandpass_filter
from fastapi.testclient import TestClient
from scidb.store.database import _local
from scistack_gui.project import registry as _registry
from scistack_gui.app import create_app
from scistack_gui.domain.graph_builder import edge_dedup_key, wiring_id
from scistack_gui.ids import fn_node_id

from scidb import BaseVariable, configure_database, for_each


@pytest.fixture
def two_call_sites_client(tmp_path):
    """A DB with two for_each call sites for bandpass_filter (low_hz=20 and 50)."""
    if hasattr(_local, "database"):
        delattr(_local, "database")
    _gui_db._db = None

    db = configure_database(tmp_path / "twosite.duckdb", ["subject", "session"])
    for subj in [1, 2]:
        for sess in ["pre", "post"]:
            RawSignal.save(np.random.randn(10), subject=subj, session=sess)

    for_each(
        bandpass_filter,
        inputs={"signal": RawSignal, "low_hz": 20},
        outputs=[FilteredSignal],
        subject=[1, 2],
        session=["pre", "post"],
    )
    for_each(
        bandpass_filter,
        inputs={"signal": RawSignal, "low_hz": 50},
        outputs=[FilteredSignal],
        subject=[1, 2],
        session=["pre", "post"],
    )

    _gui_db._db = db
    _gui_db._db_path = tmp_path / "twosite.duckdb"
    _registry._functions["bandpass_filter"] = bandpass_filter

    from scistack_gui.stores import pipeline_store

    pipeline_store._ensure_tables(db)

    with TestClient(create_app()) as c:
        yield c

    db.close()


def _bp_group_node_id(db=None) -> str:
    """The node both call sites group into.

    They share one wiring (same fn, loadable inputs, outputs), so they are one
    node — but since 2026-09-22 that node's id is ALLOCATED, not derived from
    the wiring, so it has to be looked up (``docs/claude/node-identity.md``).
    """
    from scistack_gui.stores import node_wiring
    from scistack_gui.runtime.db import get_db

    db = db or get_db()
    wid = wiring_id("bandpass_filter", {"signal": "RawSignal"}, {"FilteredSignal"}, {})
    node_id = node_wiring.node_for_wiring(db, wid)
    assert node_id is not None, (
        "no node has been allocated for the bandpass wiring — build the graph "
        "(GET /api/pipeline) before asking for its id"
    )
    return node_id


def _bp_nodes(nodes) -> list[dict]:
    return [
        n
        for n in nodes
        if n.get("type") == "functionNode" and n["data"]["label"] == "bandpass_filter"
    ]


def test_two_call_sites_group_into_one_node(two_call_sites_client):
    nodes = two_call_sites_client.get("/api/pipeline").json()["nodes"]
    bp_nodes = _bp_nodes(nodes)
    assert len(bp_nodes) == 1, (
        f"expected ONE wiring-grouped bandpass_filter node, got "
        f"{[n['id'] for n in bp_nodes]}"
    )
    assert bp_nodes[0]["id"] == _bp_group_node_id()


def test_grouped_node_carries_both_variants_with_states(two_call_sites_client):
    nodes = two_call_sites_client.get("/api/pipeline").json()["nodes"]
    node = _bp_nodes(nodes)[0]
    variants = node["data"]["variants"]
    by_low_hz = {
        v["constants"]["low_hz"]: v
        for v in variants
        if "low_hz" in v.get("constants", {})
    }
    assert set(by_low_hz) == {20, 50}
    # Both fully run → both chips green; the composite id suffix is the
    # wiring id, and each row keeps its own call_id.
    assert by_low_hz[20]["state"] == "green"
    assert by_low_hz[50]["state"] == "green"
    assert by_low_hz[20]["call_id"] != by_low_hz[50]["call_id"]
    assert node["id"].endswith("__" + node["data"]["call_id"])


def test_grouped_node_has_single_edge_set(two_call_sites_client):
    """RawSignal/const/output edges target the ONE grouped node (deduped)."""
    graph = two_call_sites_client.get("/api/pipeline").json()
    nid = _bp_group_node_id()

    in_edges = [
        e
        for e in graph["edges"]
        if e["source"] == "var__RawSignal" and e["target"] == nid
    ]
    const_edges = [
        e
        for e in graph["edges"]
        if e["source"] == "param__low_hz" and e["target"] == nid
    ]
    out_edges = [
        e
        for e in graph["edges"]
        if e["source"] == nid and e["target"] == "var__FilteredSignal"
    ]
    assert len(in_edges) == 1
    assert len(const_edges) == 1
    assert len(out_edges) == 1


def test_grouped_node_state_is_green_when_all_variants_current(two_call_sites_client):
    nodes = two_call_sites_client.get("/api/pipeline").json()["nodes"]
    assert _bp_nodes(nodes)[0]["data"]["run_state"] == "green"


def test_variants_differing_only_in_a_run_option_say_so(tmp_path):
    """Two runs with equal constants and different run options are two call
    sites. The second run supersedes the first (one current option set per
    function and output), so the canvas, a live view, draws ONE chip: the
    as_table run. The first is history (docs/claude/live-vs-history.md,
    2026-12-17). Two LIVE rows differing in an option still say so:
    test_graph_builder.py::test_one_row_per_call_not_per_output."""
    if hasattr(_local, "database"):
        delattr(_local, "database")
    _gui_db._db = None

    def option_probe(signal, low_hz):
        return np.asarray([float(low_hz)])

    db = configure_database(tmp_path / "options.duckdb", ["subject", "session"])
    for sess in ["pre", "post"]:
        RawSignal.save(np.random.randn(10), subject=1, session=sess)
    for options in ({}, {"as_table": ["signal"]}):
        for_each(
            option_probe,
            inputs={"signal": RawSignal, "low_hz": 20},
            outputs=[FilteredSignal],
            subject=[1],
            session=["pre", "post"],
            **options,
        )

    recorded = db.list_pipeline_variants(include_history=True)
    assert len({v["call_id"] for v in recorded}) == 2, "both calls are kept"
    [live] = db.list_pipeline_variants()
    assert live["run_options"] == "distribute=false, as_table=[signal]"

    _gui_db._db = db
    _gui_db._db_path = tmp_path / "options.duckdb"
    _registry._functions["option_probe"] = option_probe
    from scistack_gui.stores import pipeline_store

    pipeline_store._ensure_tables(db)
    try:
        with TestClient(create_app()) as c:
            nodes = c.get("/api/pipeline").json()["nodes"]
    finally:
        _registry._functions.pop("option_probe", None)
        db.close()

    [node] = [n for n in nodes if n["data"].get("label") == "option_probe"]
    rows = node["data"]["variants"]
    assert [r["constants"] for r in rows] == [{"low_hz": 20}]
    assert [r["call_id"] for r in rows] == [live["call_id"]]
    assert [r["distinguishing_options"] for r in rows] == [""]
    # The two recorded option sets disagree, so adoption stored neither: the
    # node states the default, the live run used as_table. Said, not silent.
    assert node["data"]["unreflectedRunOptions"] == {
        "as_table": {"stated": [], "recorded": ["signal"]}
    }


def test_partial_run_reddens_only_its_own_variant_chip(tmp_path):
    """A partial run for one constant value degrades ONLY that variant's
    chip (the no-blur behavior the user asked for on 2026-07-16, now at
    chip level); the node border shows the worst member state."""
    if hasattr(_local, "database"):
        delattr(_local, "database")
    _gui_db._db = None

    db = configure_database(tmp_path / "split.duckdb", ["subject", "session"])
    for subj in [1, 2]:
        for sess in ["pre", "post"]:
            RawSignal.save(np.random.randn(10), subject=subj, session=sess)

    # Variant A: fully run.
    for_each(
        bandpass_filter,
        inputs={"signal": RawSignal, "low_hz": 20},
        outputs=[FilteredSignal],
        subject=[1, 2],
        session=["pre", "post"],
    )
    # Variant B: only subject=1 (partial).
    for_each(
        bandpass_filter,
        inputs={"signal": RawSignal, "low_hz": 50},
        outputs=[FilteredSignal],
        subject=[1],
        session=["pre", "post"],
    )

    _gui_db._db = db
    _gui_db._db_path = tmp_path / "split.duckdb"
    _registry._functions["bandpass_filter"] = bandpass_filter
    from scistack_gui.stores import pipeline_store

    pipeline_store._ensure_tables(db)

    try:
        with TestClient(create_app()) as c:
            nodes = c.get("/api/pipeline").json()["nodes"]
    finally:
        db.close()

    node = _bp_nodes(nodes)[0]
    by_low_hz = {
        v["constants"]["low_hz"]: v
        for v in node["data"]["variants"]
        if "low_hz" in v.get("constants", {})
    }
    assert by_low_hz[20]["state"] == "green", "fully-run variant chip must remain green"
    assert by_low_hz[50]["state"] == "red", (
        "partial variant chip must be red (binary call-site state)"
    )
    assert node["data"]["run_state"] == "red", (
        "node border shows the worst member state"
    )


# ---------------------------------------------------------------------------
# Manual function node vs. a same-name, differently-wired real call site
# ---------------------------------------------------------------------------
#
# Regression coverage for a real bug: placing a SECOND manual functionNode
# with the same label as an already-executed function, but wired to a
# DIFFERENT input/output variable type, must neither graduate into the
# executed call site's canonical id (merge_manual_nodes matches candidates
# by (type, label) only) nor inherit its green run state
# (_own_state_for_function's scidb.check_node_state call had no call_id,
# so it answered "has this FUNCTION NAME ever produced these outputs",
# blind to which inputs actually fed it). Found via a real GUI session:
# a second compute_rolling_vo2 wired to RawHeartRate (instead of RawVO2)
# turned green immediately, without ever being run.


class OtherSignal(BaseVariable):
    pass


class OtherFiltered(BaseVariable):
    pass


def test_differently_wired_manual_node_does_not_graduate_or_show_green(client):
    OtherSignal.save(np.zeros(5), subject=1, session="pre")

    client.put(
        "/api/layout/mv_other_in",
        json={"x": 0, "y": 0, "node_type": "variableNode", "label": "OtherSignal"},
    )
    client.put(
        "/api/layout/mf_bp2",
        json={"x": 10, "y": 0, "node_type": "functionNode", "label": "bandpass_filter"},
    )
    client.put(
        "/api/layout/mv_other_out",
        json={"x": 20, "y": 0, "node_type": "variableNode", "label": "OtherFiltered"},
    )
    client.put("/api/edges/e_in2", json={
        "source": "mv_other_in", "target": "mf_bp2", "target_handle": "in__signal",
    })
    client.put("/api/edges/e_out2", json={"source": "mf_bp2", "target": "mv_other_out"})

    nodes = client.get("/api/pipeline").json()["nodes"]
    bp_nodes = [
        n
        for n in nodes
        if n["type"] == "functionNode" and n["data"]["label"] == "bandpass_filter"
    ]

    assert len(bp_nodes) == 2, (
        "the differently-wired manual node must not graduate into (merge "
        f"with) the real bandpass_filter(RawSignal) node, got {[n['id'] for n in bp_nodes]}"
    )
    new_node = next(n for n in bp_nodes if n["id"] == "mf_bp2")
    assert new_node["data"]["run_state"] == "red", (
        "must not inherit the RawSignal call site's green state just "
        "because the function NAME matches — it has never itself been run"
    )


def test_unwired_manual_node_stays_its_own_node(client):
    """Function nodes no longer graduate (plan-canvas-as-document Stage 5).
    Until 2026-10-22 an unwired same-label node folded into the one history
    node, swapping its id. It is now its own node, red until it is wired and
    run."""
    client.put(
        "/api/layout/mf_bp3",
        json={"x": 0, "y": 0, "node_type": "functionNode", "label": "bandpass_filter"},
    )

    nodes = client.get("/api/pipeline").json()["nodes"]
    bp_nodes = [
        n
        for n in nodes
        if n["type"] == "functionNode" and n["data"]["label"] == "bandpass_filter"
    ]
    assert len(bp_nodes) == 2, "the placed node stays beside the history node"
    placed = next(n for n in bp_nodes if n["id"] == "mf_bp3")
    assert placed["data"]["run_state"] == "red"


def test_manual_node_graduates_after_running_despite_shared_label_ambiguity(client):
    """Regression test: once a differently-wired manual node has actually
    been run (a second real call site now shares the function's label
    with the original), it must graduate into its own real node on the
    next graph build — not stay stuck as a permanent duplicate "replica"
    alongside the real one. merge_manual_nodes' (type, label) matching
    alone refuses to graduate once >1 real candidate shares a label
    (ambiguous); the fix resolves each manual function node's own wiring
    and matches against the correct candidate regardless of how many
    OTHER candidates share the label. Found via a real GUI session: a
    successfully-run, green compute_rolling_vo2(RawHeartRate) node never
    merged with its own real call site once compute_rolling_vo2(RawVO2)
    also existed — both stayed visible as separate nodes forever."""

    class OtherSignal4(BaseVariable):
        pass

    class OtherFiltered4(BaseVariable):
        pass

    OtherSignal4.save(np.zeros(5), subject=1, session="pre")

    client.put("/api/layout/mv_o4_in", json={
        "x": 0, "y": 0, "node_type": "variableNode", "label": "OtherSignal4",
    })
    client.put("/api/layout/mf_bp_other4", json={
        "x": 10, "y": 0, "node_type": "functionNode", "label": "bandpass_filter",
    })
    client.put("/api/layout/mv_o4_out", json={
        "x": 20, "y": 0, "node_type": "variableNode", "label": "OtherFiltered4",
    })
    client.put("/api/edges/e_o4_in", json={
        "source": "mv_o4_in", "target": "mf_bp_other4", "target_handle": "in__signal",
    })
    client.put("/api/edges/e_o4_out", json={"source": "mf_bp_other4", "target": "mv_o4_out"})
    client.put("/api/edges/e_o4_const", json={
        "source": "param__low_hz", "target": "mf_bp_other4", "target_handle": "in__low_hz",
    })

    # Simulate the manual node having been successfully run (what
    # /api/run + derive_target_for_node would do) — a second real
    # bandpass_filter call site now exists, sharing the label with the
    # original RawSignal-wired one.
    for_each(
        bandpass_filter,
        inputs={"signal": OtherSignal4, "low_hz": 20},
        outputs=[OtherFiltered4],
        subject=[1],
        session=["pre"],
    )

    nodes = client.get("/api/pipeline").json()["nodes"]
    bp_nodes = [
        n
        for n in nodes
        if n["type"] == "functionNode" and n["data"]["label"] == "bandpass_filter"
    ]
    assert len(bp_nodes) == 2, (
        "the manual node must graduate into its own real call site, not "
        f"stay stuck as a permanent duplicate, got {[n['id'] for n in bp_nodes]}"
    )
    assert "mf_bp_other4" not in {n["id"] for n in bp_nodes}
    graduated = next(
        n for n in bp_nodes if n["data"].get("input_params", {}).get("signal") == "OtherSignal4"
    )
    assert graduated["data"]["run_state"] == "green"


def test_first_build_after_run_has_no_duplicate_edges(client):
    """Regression test: the FIRST graph build after a manual node graduates
    must not return two edges for the same wire.

    build_edges dedups manual edges against DB-derived ones, but it runs
    BEFORE graduation — while the manual edge still names the manual node id,
    so it doesn't compare equal to the DB-derived edge. Graduation then
    rewrites its endpoints onto the DB-derived ids, which is exactly what
    makes it a duplicate, and nothing re-checked afterwards. Found in a real
    GUI session (examples/vo2max/scidb.model.log): the post-run build reported
    "4 total edges (2 DB-derived, 2 manual)" and the very next rebuild
    reported "2 total edges (... 2 manual superseded by DB-derived)". The
    doubled edges stay on the canvas until some unrelated refresh, and
    deleting one leaves its twin.

    Asserting on the first build is the whole point — a second GET would
    mask the bug.
    """

    class OtherSignal5(BaseVariable):
        pass

    class OtherFiltered5(BaseVariable):
        pass

    OtherSignal5.save(np.zeros(5), subject=1, session="pre")

    client.put("/api/layout/mv_o5_in", json={
        "x": 0, "y": 0, "node_type": "variableNode", "label": "OtherSignal5",
    })
    client.put("/api/layout/mf_bp_other5", json={
        "x": 10, "y": 0, "node_type": "functionNode", "label": "bandpass_filter",
    })
    client.put("/api/layout/mv_o5_out", json={
        "x": 20, "y": 0, "node_type": "variableNode", "label": "OtherFiltered5",
    })
    client.put("/api/edges/e_o5_in", json={
        "source": "mv_o5_in", "target": "mf_bp_other5", "target_handle": "in__signal",
    })
    client.put("/api/edges/e_o5_out", json={"source": "mf_bp_other5", "target": "mv_o5_out"})

    for_each(
        bandpass_filter,
        inputs={"signal": OtherSignal5, "low_hz": 20},
        outputs=[OtherFiltered5],
        subject=[1],
        session=["pre"],
    )

    graph = client.get("/api/pipeline").json()
    edges = graph["edges"]

    keys = [
        edge_dedup_key(e["source"], e["target"], e.get("targetHandle")) for e in edges
    ]
    duplicated = {k for k in keys if keys.count(k) > 1}
    assert not duplicated, (
        "the first build after graduation returned duplicate edges for "
        f"{sorted(duplicated)}: {[(e['id'], e['source'], e['target']) for e in edges]}"
    )

    # The wires must still be THERE — dropping the duplicate must not drop
    # the connection itself.
    graduated = next(
        n
        for n in graph["nodes"]
        if n["type"] == "functionNode"
        and n["data"].get("input_params", {}).get("signal") == "OtherSignal5"
    )
    assert edge_dedup_key("var__OtherSignal5", graduated["id"], "in__signal") in keys
    assert edge_dedup_key(graduated["id"], "var__OtherFiltered5") in keys


def test_disconnected_duplicate_survives_wired_siblings_graduation(client):
    """Regression test: a manual functionNode left with NO wiring at all
    must not be silently deleted just because a SIBLING manual node with
    the same label graduates into the one real call site that both happen
    to (individually) match.

    merge_manual_nodes and the Pass 1 "absence of wiring is not a
    conflict" rule (see test_unwired_manual_node_still_graduates_immediately)
    each decide, per manual node, "does THIS ONE graduate" — neither knows
    about siblings. Two manual nodes sharing a label can therefore both
    resolve to the SAME target: the wired one legitimately matches it, and
    the unwired one also "graduates" since it has no wiring to contradict
    anything. graduate_manual_node only deletes the manual row (the target
    already exists from real data), so the second graduation silently
    deleted the unwired node with nothing left to show for it. Found via a
    real GUI session: two compute_rolling_vo2 placeholders, one wired to
    RawVO2 and run, one left completely disconnected — running the wired
    one made the disconnected one vanish from the canvas."""
    # A wired manual node matching the real call site `populated_db` already
    # seeded (bandpass_filter fed by RawSignal -> FilteredSignal).
    client.put(
        "/api/layout/mv_wired_in",
        json={"x": 0, "y": 0, "node_type": "variableNode", "label": "RawSignal"},
    )
    client.put(
        "/api/layout/mf_wired",
        json={"x": 10, "y": 0, "node_type": "functionNode", "label": "bandpass_filter"},
    )
    client.put(
        "/api/layout/mv_wired_out",
        json={"x": 20, "y": 0, "node_type": "variableNode", "label": "FilteredSignal"},
    )
    client.put("/api/edges/e_wired_in", json={
        "source": "mv_wired_in", "target": "mf_wired", "target_handle": "in__signal",
    })
    client.put("/api/edges/e_wired_out", json={"source": "mf_wired", "target": "mv_wired_out"})

    # A second manual node, same label, with NO edges at all.
    client.put(
        "/api/layout/mf_disconnected",
        json={"x": 100, "y": 100, "node_type": "functionNode", "label": "bandpass_filter"},
    )

    nodes = client.get("/api/pipeline").json()["nodes"]
    bp_nodes = [
        n
        for n in nodes
        if n["type"] == "functionNode" and n["data"]["label"] == "bandpass_filter"
    ]
    # The wired placeholder STATES the recorded wiring, so it claims that
    # history (node-identity rule 1, graph_builder.document_stated_claims) and
    # is re-keyed into the id grammar; the disconnected one survives as its
    # own node. Nothing is deleted.
    assert len(bp_nodes) == 2, (
        "the disconnected duplicate must survive as its own node, got "
        f"{[n['id'] for n in bp_nodes]}"
    )
    assert "mf_disconnected" in {n["id"] for n in bp_nodes}, (
        "the disconnected node's manual id must remain (demoted back to a "
        "separate manual node, not graduated and deleted)"
    )
    disconnected_node = next(n for n in bp_nodes if n["id"] == "mf_disconnected")
    assert disconnected_node["data"]["run_state"] == "red", (
        "must not inherit its wired sibling's green state"
    )


def _place_wired_short_id_node(client):
    """A hand-placed bandpass_filter whose id is outside the function-node id
    grammar, wired exactly like the call site `populated_db` recorded — so the
    next identity resolution re-keys it."""
    client.put(
        "/api/layout/mv_in",
        json={"x": 0, "y": 0, "node_type": "variableNode", "label": "RawSignal"},
    )
    client.put(
        "/api/layout/mf_short",
        json={"x": 10, "y": 0, "node_type": "functionNode", "label": "bandpass_filter"},
    )
    client.put(
        "/api/layout/mv_out",
        json={"x": 20, "y": 0, "node_type": "variableNode", "label": "FilteredSignal"},
    )
    client.put("/api/edges/e_in", json={
        "source": "mv_in", "target": "mf_short", "target_handle": "in__signal",
    })
    client.put("/api/edges/e_out", json={"source": "mf_short", "target": "mv_out"})


def _stale_identity_inputs(db):
    """What a build reads BEFORE it resolves identity — captured once, so two
    resolutions can be fed the same pre-re-key picture, as two racing builds
    were (scistack-debug.log 2026-12-10 15:59:11)."""
    from scistack_gui.domain.edge_view import effective_edges
    from scistack_gui.services.graph_service import build_aggregate

    view = effective_edges(db, None, caller="test")
    return (
        build_aggregate(db, db.get_aggregated_variants()),
        view.wiring_list,
        view.manual_nodes,
        set(view.hidden_edge_ids),
    )


def _bandpass_claimants(db):
    from scistack_gui.stores import node_wiring

    return {
        r["node_id"]
        for r in node_wiring.associations(db)
        if r["node_id"].startswith("fn__bandpass_filter__")
    }


def test_a_hand_placed_node_is_re_keyed_once_by_stale_builds(client, populated_db):
    """Two builds that read the canvas before either re-keyed must not mint
    two ids: the second must see the first's claim and re-key nothing. The
    phantom was the second id's claim, recorded on `main`
    (docs/claude/node-rekey-and-per-node-glue.md §1)."""
    from scistack_gui.services.graph_service import _resolve_node_identity

    _place_wired_short_id_node(client)
    db = populated_db
    stale = _stale_identity_inputs(db)
    first, _ = _resolve_node_identity(db, *stale)
    second, _ = _resolve_node_identity(db, *stale)

    assert list(first.rekeys) == ["mf_short"]
    assert second.rekeys == {}, f"re-keyed twice: {second.rekeys}"
    assert _bandpass_claimants(db) == {first.rekeys["mf_short"]}


def test_concurrent_builds_mint_one_id_for_a_hand_placed_node(client, populated_db):
    import threading

    from scistack_gui.services.graph_service import _resolve_node_identity

    _place_wired_short_id_node(client)
    db = populated_db
    stale = _stale_identity_inputs(db)
    barrier = threading.Barrier(2)
    errors = []

    def build():
        try:
            barrier.wait()
            _resolve_node_identity(db, *stale)
        except Exception as exc:  # surfaced below; a thread swallows it
            errors.append(exc)

    threads = [threading.Thread(target=build) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert not errors, errors
    claimants = _bandpass_claimants(db)
    assert len(claimants) == 1, f"two builds minted {sorted(claimants)}"


def _bandpass_nodes(db) -> list[str]:
    from scistack_gui.stores import pipeline_store

    return sorted(
        nid for nid, meta in pipeline_store.get_manual_nodes(db).items()
        if meta.get("type") == "functionNode" and meta.get("label") == "bandpass_filter"
    )


def test_a_build_overtaken_by_another_does_not_store_the_step_twice(
    client, populated_db, monkeypatch
):
    """Build B starts, build A re-keys the hand-placed node, B goes on. B kept
    the old id from before and adoption stored it again: a second node of the
    step (2026-12-16)."""
    from scistack_gui.services import graph_service

    _place_wired_short_id_node(client)
    real, overtaken = graph_service.build_aggregate, []

    def build_aggregate(db, agg):
        out = real(db, agg)
        if not overtaken:
            overtaken.append(True)
            graph_service.build_graph(db, "main")
        return out

    monkeypatch.setattr(graph_service, "build_aggregate", build_aggregate)
    graph = graph_service.build_graph(populated_db, "main")

    assert overtaken
    nodes = _bandpass_nodes(populated_db)
    assert len(nodes) == 1 and nodes != ["mf_short"], nodes
    assert [n["id"] for n in graph["nodes"] if n["data"].get("label") == "bandpass_filter"] == nodes


def test_adoption_never_stores_an_id_that_was_replaced(client, populated_db):
    """The backstop: the node is re-keyed after the plan was made."""
    from scistack_gui.domain.adoption import AdoptionPlan
    from scistack_gui.services import adoption, graph_service

    _place_wired_short_id_node(client)
    graph_service.build_graph(populated_db, "main")
    before = _bandpass_nodes(populated_db)
    stale = AdoptionPlan(
        nodes=[("mf_short", "functionNode", "bandpass_filter", "main")],
        edges=[{"id": "e_stale", "source": "mf_short", "target": "var__FilteredSignal"}],
    )
    assert adoption.write(populated_db, stale, []) is None
    assert _bandpass_nodes(populated_db) == before and "mf_short" not in before


def test_a_re_key_that_moved_nothing_records_no_claim(
    client, populated_db, caplog, monkeypatch
):
    """The backstop for a race the lock cannot see (another process): a
    re-key whose old id is already gone writes no claim for its new id."""
    import logging

    from scistack_gui.domain import node_identity
    from scistack_gui.services.graph_service import _resolve_node_identity

    _place_wired_short_id_node(client)
    db = populated_db
    stale = _stale_identity_inputs(db)
    first, _ = _resolve_node_identity(db, *stale)
    winner = first.rekeys["mf_short"]

    # Replay the loser's decision: it read the table before the winner wrote,
    # so it saw no associations and planned the same re-key, minted afresh.
    real = node_identity.resolve_identities
    monkeypatch.setattr(
        node_identity,
        "resolve_identities",
        lambda history, **kw: real(history, **{**kw, "associations": []}),
    )
    with caplog.at_level(logging.WARNING):
        second, _ = _resolve_node_identity(db, *stale)

    assert second.rekeys.get("mf_short") not in (None, winner)
    assert any("moved nothing" in r.getMessage() for r in caplog.records)
    assert _bandpass_claimants(db) == {winner}
