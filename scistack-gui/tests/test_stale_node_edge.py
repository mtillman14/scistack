"""An edge drawn from a node id the server has since folded away or removed.

scistack-debug.log 2026-12-08. The user dropped Parameter
``delsys_sampling_frequency`` (client id ``param__delsys_sampling_frequency__xd3lim``)
at 11:41:10. The next graph build folded it into
``param__delsys_sampling_frequency::main`` (graduation) at 11:41:13. That build
reached the canvas only at 11:41:16, and in between (11:41:15) the user drew an
edge from the old id. It was stored pointing at nothing. The canvas could not
draw it, so the user drew it again. At 12:31 extract_to_submodule turned the
dead edge into an extra input port named after the dead id.

Plan: ``.claude/plan-stale-graduated-node-edge.md``.
"""

from __future__ import annotations

import pytest

from scistack_gui.domain.edge_view import effective_edges
from scistack_gui.runtime.db import get_db
from scistack_gui.stores import pipeline_store as ps


def _place(client, node_id, node_type, label, pipeline_id="main"):
    r = client.put(
        f"/api/layout/{node_id}",
        json={"x": 0, "y": 0, "node_type": node_type, "label": label, "pipeline_id": pipeline_id},
    )
    assert r.status_code == 200, r.text
    return r


def _stored_edges() -> list[dict]:
    return list(effective_edges(get_db(), None, caller="test").drawn_list)


def _build(pid="main") -> dict:
    from scistack_gui.services.pipeline_service import get_pipeline_graph

    return get_pipeline_graph(get_db(), pid)


def _dangling(graph) -> list:
    on = {n["id"] for n in graph["nodes"]}
    return [(e["source"], e["target"]) for e in graph["edges"] if e["source"] not in on or e["target"] not in on]


class TestAnEdgeFromAFoldedNode:
    """The user's sequence: drop, fold (a build), then draw from the old id."""

    def test_lands_on_the_node_it_was_folded_into(self, client):
        stale = "param__low_hz__stale1"
        _place(client, stale, "parameterNode", "low_hz")
        _place(client, "mf_b", "functionNode", "fcn_b")
        _build()  # folds the dropped box into the history node of low_hz
        folded_into = ps.resolve_node_redirect(get_db(), stale)
        assert folded_into == "param__low_hz::main", "the build did not fold the dropped Parameter"

        r = client.put(
            "/api/edges/manual__late",
            json={"source": stale, "target": "mf_b", "target_handle": "in__low_hz"},
        )

        assert r.status_code == 200, r.text
        edge = next(e for e in _stored_edges() if e["id"] == "manual__late")
        assert edge["source"] == folded_into
        graph = _build()
        assert _dangling(graph) == []
        assert [e["source"] for e in graph["edges"] if e["target"] == "mf_b"] == [folded_into]


class TestAnEdgeFromARemovedNode:
    def test_is_refused_and_not_stored(self, client):
        _place(client, "mv_gone", "variableNode", "VarGone")
        _place(client, "mf_b", "functionNode", "fcn_b")
        ps.delete_node(get_db(), "mv_gone")  # removed, folded into nothing

        r = client.put(
            "/api/edges/manual__dead",
            json={"source": "mv_gone", "target": "mf_b", "target_handle": "in__x"},
        )

        assert r.status_code == 400, r.text
        assert "mv_gone" in r.text and "removed" in r.text
        assert all(e["id"] != "manual__dead" for e in _stored_edges())


class TestRedirectsNeverMoveALiveNode:
    def test_a_stored_node_resolves_to_itself(self, client):
        _place(client, "mv_live", "variableNode", "VarLive")
        ps.record_node_redirect(get_db(), "mv_live", "somewhere_else")
        assert ps.resolve_node_redirect(get_db(), "mv_live") == "mv_live"

    def test_a_chain_is_followed(self, client):
        _place(client, "mv_end", "variableNode", "VarEnd")
        ps.record_node_redirect(get_db(), "mv_a", "mv_b")
        ps.record_node_redirect(get_db(), "mv_b", "mv_end")
        assert ps.resolve_node_redirect(get_db(), "mv_a") == "mv_end"


class TestAReKeyedNodeLeavesARedirect:
    """A placed function node's first Run re-keys it; the canvas names the old
    id until it refreshes (2026-12-16, "not a function node this GUI
    recognises" from Plot Studio)."""

    def test_the_old_id_still_finds_it(self, client):
        _place(client, "fn__plot_x__abc123", "functionNode", "plot_x")
        ps.rebase_node(get_db(), "fn__plot_x__abc123", "fn__plot_x__0123456789abcdef")
        assert ps.resolve_node_redirect(get_db(), "fn__plot_x__abc123") == "fn__plot_x__0123456789abcdef"

    def test_plot_studio_follows_it(self, client):
        from scistack_gui.services.custom_plot_service import describe_function

        _place(client, "fn__plot_x__abc123", "functionNode", "plot_x")
        ps.rebase_node(get_db(), "fn__plot_x__abc123", "fn__plot_x__0123456789abcdef")
        # The node is found; only its (unregistered) code is missing.
        with pytest.raises(Exception, match="not found in the Python") as refused:
            describe_function(get_db(), "fn__plot_x__abc123")
        assert "not a function node" not in str(refused.value)


class TestExtractIgnoresAnEdgeOnARemovedNode:
    def test_no_phantom_port(self, client):
        """Both edges into one argument, as in the log: the live one and the
        dead one stored before put_edge checked endpoints."""
        _place(client, "param__gain", "parameterNode", "gain")
        _place(client, "param__gain__dead1", "parameterNode", "gain_old")
        _place(client, "mf_b", "functionNode", "fcn_b")
        _place(client, "mv_c", "variableNode", "VarC")
        client.put("/api/edges/p", json={"source": "param__gain", "target": "mf_b", "target_handle": "in__gain"})
        client.put("/api/edges/o", json={"source": "mf_b", "target": "mv_c"})
        db = get_db()
        ps.write_manual_edge(db, {
            "id": "manual__dead", "source": "param__gain__dead1",
            "target": "mf_b", "targetHandle": "in__gain",
        })
        ps.delete_node(db, "param__gain__dead1")

        r = client.post("/api/pipelines/main/extract", json={"node_ids": ["mf_b"], "name": "sub"})

        assert r.status_code == 200, r.text
        assert client.get(f"/api/pipelines/{r.json()['pipeline_id']}/interface").json() == {
            "inputs": ["gain"],
            "outputs": ["VarC"],
        }
