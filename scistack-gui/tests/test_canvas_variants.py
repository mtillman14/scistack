"""The Variable node shows the CURRENT variant, the one the Variants popup marks.

Before 2026-10-16 the node printed every record of the type: all variants
pooled, plus older saves newer ones had replaced. Now it carries the popup's
current card(s) (scidb ``_mark_defaults``' ``is_default``), with their
"V{n}". Pinned here:

* the node's current cards ARE the popup's ``is_default`` cards, same ids and
  V-numbers, never a second rule;
* a pin moves the node to the pinned variant, and a release moves it back;
* a sweep with no pin reports every live variant as current;
* ``total_records`` keeps the pooled count (the tooltip's "in all").
"""

import pytest
from conftest import FilteredSignal, RawSignal, bandpass_filter

from scidb import for_each
from scistack_gui.domain.graph_builder import build_variable_nodes
from scistack_gui.services import variant_cards_service as svc


@pytest.fixture
def two_cards(populated_db):
    """``populated_db`` holds FilteredSignal at low_hz=20; add low_hz=30."""
    for_each(
        bandpass_filter,
        inputs={"signal": RawSignal, "low_hz": 30},
        outputs=[FilteredSignal],
        subject=[1, 2],
        session=["pre", "post"],
    )
    return populated_db


def _node(client, variable="FilteredSignal"):
    nodes = client.get("/api/pipeline").json()["nodes"]
    (node,) = [n for n in nodes if n["id"] == f"var__{variable}"]
    return node["data"]


def _popup_current(db, variable="FilteredSignal"):
    payload = svc.variable_variants(db, variable)
    return [(c["card_id"], c["ordinal"]) for c in payload["cards"] if c["is_default"]]


def test_the_node_carries_the_popups_current_cards(client, two_cards):
    data = _node(client)
    variant = data["variant"]
    assert variant["variant_count"] == 2
    assert [(c["card_id"], c["ordinal"]) for c in variant["current"]] == _popup_current(two_cards)
    # No pin: both sweep values are live, so both are current (newest first).
    assert [c["ordinal"] for c in variant["current"]] == [2, 1]
    assert variant["has_default"] is False


def test_the_pooled_count_is_kept_for_the_tooltip(client, two_cards):
    data = _node(client)
    per_card = sum(c["record_count"] for c in data["variant"]["current"])
    assert data["total_records"] == data["variant"]["pooled_record_count"] == per_card == 8


def test_a_pin_moves_the_node_to_the_pinned_variant(client, two_cards):
    payload = svc.variable_variants(two_cards, "FilteredSignal")
    older = next(c for c in payload["cards"] if c["selection"]["bandpass_filter.low_hz"] == 20)
    svc.pin_variant(two_cards, "FilteredSignal", older["selection"], "test")

    variant = _node(client)["variant"]
    (current,) = variant["current"]
    assert current["card_id"] == older["card_id"]
    assert current["ordinal"] == 1
    assert current["is_pinned"] is True
    assert variant["has_default"] is True
    assert current["record_count"] == 4
    assert [(current["card_id"], current["ordinal"])] == _popup_current(two_cards)

    svc.release_pin(two_cards, "FilteredSignal", "test")
    assert len(_node(client)["variant"]["current"]) == 2


def test_a_single_variant_is_current_alone(client, populated_db):
    variant = _node(client)["variant"]
    assert variant["variant_count"] == 1
    (current,) = variant["current"]
    assert current["ordinal"] == 1 and current["record_count"] == 4


def test_a_tab_reads_only_the_variables_it_draws(two_cards, monkeypatch):
    """Every build used to read every variable in the project: 12 for a tab
    that draws 2 (2026-12-21, .claude/plan-get-pipeline-pileup.md)."""
    from scistack_gui.services.pipeline_service import get_pipeline_graph
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps

    whole = {n["id"]: n["data"] for n in get_pipeline_graph(two_cards, "main")["nodes"]}
    tab = ps.create_hypothesis(two_cards, "tab")
    layout_store.write_node_position("var__FilteredSignal", 0, 0, tab)

    asked = []
    real = svc.canvas_variants
    monkeypatch.setattr(
        svc, "canvas_variants",
        lambda db, names, counts: asked.append(set(names)) or real(db, names, counts),
    )
    graph = get_pipeline_graph(two_cards, tab)
    (node,) = [n for n in graph["nodes"] if n["type"] == "variableNode"]
    assert asked == [{"FilteredSignal"}]
    assert "RawSignal" in {d.get("label") for d in whole.values()}, "the project has more"
    assert node["data"]["variant"] == whole["var__FilteredSignal"]["variant"]


def test_attach_reads_the_submodules_variables_but_marks_only_the_nodes(two_cards):
    nodes = [
        {"type": "variableNode", "data": {"label": "FilteredSignal"}},
        {"type": "variableNode", "data": {"label": "NoRecords"}},
        {"type": "functionNode", "data": {"label": "RawSignal"}},
    ]
    counts = {"FilteredSignal": 8, "RawSignal": 4, "NoRecords": 0}
    cards = svc.attach_canvas_variants(two_cards, nodes, counts, also={"RawSignal"})
    assert set(cards) == {"FilteredSignal", "RawSignal"}
    assert ["variant" in n["data"] for n in nodes] == [True, False, False]


def test_build_variable_nodes_keeps_the_pooled_count():
    (node,) = build_variable_nodes({"A"}, {"A": 3})
    assert node["data"]["total_records"] == 3
    assert "variant" not in node["data"]


def test_a_tab_within_a_key_value_counts_its_own_records(client, populated_db, caplog):
    """A pasted 5x STS tab showed every variable green with the 6MWT tab's
    counts (2026-12-24). Nothing for this tab: no colour, and it says so."""
    from scidb import set_key_scope

    plain = _node(client, "RawSignal")
    assert "within" not in plain and plain["run_state"] == "green"
    try:
        set_key_scope("main", {"session": ["pre"]}, db=populated_db)
        here = _node(client, "RawSignal")
        assert here["within"] == {"text": "session = pre", "record_count": 2, "variant_count": 1}
        assert here["run_state"] == "green" and here["total_records"] == plain["total_records"]
        with caplog.at_level("INFO"):
            set_key_scope("main", {"session": ["follow-up"]}, db=populated_db)
            none = _node(client, "RawSignal")
        assert none["within"]["record_count"] == 0 and "run_state" not in none
        assert "with data only outside it" in caplog.text
    finally:
        set_key_scope("main", None, db=populated_db)


def test_a_tab_names_only_the_variants_with_data_in_it(client, populated_db):
    """The 6MWT tab's nodes read "V3 of 3" with the 5x STS tab's settings:
    a variant made only for the other task (2026-12-24)."""
    from scidb import set_key_scope

    for_each(
        bandpass_filter, inputs={"signal": RawSignal, "low_hz": 30}, outputs=[FilteredSignal],
        subject=[1, 2], session=["post"],
    )
    try:
        set_key_scope("main", {"session": ["pre"]}, db=populated_db)
        data = _node(client)
        assert data["within"]["variant_count"] == 1
        assert [(c["ordinal"], c["record_count"]) for c in data["variant"]["current"]] == [(1, 2)]
        set_key_scope("main", {"session": ["post"]}, db=populated_db)
        data = _node(client)
        assert data["within"]["variant_count"] == 2
        assert [c["ordinal"] for c in data["variant"]["current"]] == [2, 1]
    finally:
        set_key_scope("main", None, db=populated_db)
