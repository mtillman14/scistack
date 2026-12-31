"""Where a Variable is made: "Show origin" in a variable node's menu.

Read from what the canvases connect NOW (``domain.edge_view``), never from run
history, so it cannot lead to a step that has been removed. A step inside a
submodule is one place per tab that holds the submodule, reached by the path of
placements a user would click through.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def variable_origins(variable: str) -> dict:
    """``{"origins": [{node_id, function, path}], "text"}``. *path* is the
    breadcrumb to the step's canvas, its tab first. *text* says why there is
    none. A step the asking tab also holds is listed on that tab only."""
    from scistack_gui.domain.edge_view import effective_edges
    from scistack_gui.domain.graph_builder import endpoint_ref
    from scistack_gui.domain.tabs import current_tab
    from scistack_gui.runtime.db import get_db
    from scistack_gui.stores import pipeline_store as ps

    db = get_db()
    view = effective_edges(db, None, caller=f"variable_origins({variable})")
    made: dict[str, tuple[str, str]] = {}  # step's node id -> (function, canvas)
    for edge in view.wiring_list:
        source = edge.get("source") or ""
        if endpoint_ref(edge.get("target") or "", view.manual_nodes) != f"var:{variable}":
            continue
        function = _function_name(source, view.manual_nodes)
        if function:
            made[source] = (function, view.visibility.canvas_of_node(source))

    names = {p["pipeline_id"]: p["name"] for p in ps.list_pipelines(db)}
    tabs = [h["pipeline_id"] for h in ps.list_hypotheses(db)]
    uses = ps.get_pipeline_uses(db)
    paths = {tab: _paths_from(tab, uses, names) for tab in tabs}
    asking = current_tab()
    origins, unplaced = [], []
    for node_id, (function, canvas) in made.items():
        holding = [t for t in tabs if canvas in paths[t]]
        if asking in holding:
            holding = [asking]
        if not holding and canvas in names:
            unplaced.append(f"{function} in the submodule {names[canvas]}")
        origins += [{"node_id": node_id, "function": function, "path": paths[t][canvas]} for t in holding]
    origins.sort(key=lambda o: (o["path"][0]["pipeline_id"] != asking, [c["name"] for c in o["path"]], o["function"]))
    text = ""
    if not origins:
        text = (
            f"{variable} is made by {', '.join(sorted(unplaced))}, which is not placed on any pipeline."
            if unplaced
            else f"No step in any pipeline makes {variable}: it was saved by hand, or by code outside the pipelines."
        )
    logger.info(
        "[origin] %s asked from tab %s: %s", variable, asking,
        "; ".join(" > ".join([*(c["name"] for c in o["path"]), o["function"]]) for o in origins) or text,
    )
    return {"origins": origins, "text": text}


def _function_name(node_id: str, manual_nodes: dict) -> "str | None":
    from scistack_gui.ids import parse_fn_node_id, strip_placement

    parsed = parse_fn_node_id(node_id)
    if parsed is not None:
        return parsed[0]
    meta = manual_nodes.get(node_id) or manual_nodes.get(str(strip_placement(node_id))) or {}
    return meta.get("label") if meta.get("type") == "functionNode" else None


def _paths_from(tab: str, uses: list, names: dict) -> "dict[str, list[dict]]":
    """``{canvas: breadcrumb}`` for *tab* and every submodule under it, by the
    shortest way in."""
    paths = {tab: [{"use_id": None, "pipeline_id": tab, "name": names.get(tab, tab), "binding": None}]}
    todo = [tab]
    while todo:
        parent = todo.pop(0)
        for u in uses:
            child = u["child_pipeline_id"]
            if u["parent_pipeline_id"] == parent and child in names and child not in paths:
                paths[child] = [*paths[parent], {
                    "use_id": u["use_id"], "pipeline_id": child, "name": names[child], "binding": u["binding"] or None,
                }]
                todo.append(child)
    return paths
