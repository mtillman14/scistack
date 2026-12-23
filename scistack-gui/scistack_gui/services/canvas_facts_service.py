"""What the canvases say about recorded Parameter values, for scidb.

scidb decides which recorded results are no longer in use
(``scidb.provenance.query.replaced_inputs``). This module only states the
facts it cannot know (``scidb.store.canvas_facts``): the values unticked on a
canvas, the Parameter wired into each step's arguments now, and the arguments
each step's function takes now.

Entered with the tab's key scope (``key_scope_service.node_scope`` /
``pipeline_scope``), which every run and status path of the GUI goes through.
"""

from __future__ import annotations

import logging
import time
from functools import cached_property

from scistack_gui.domain.edge_view import effective_edges
from scistack_gui.ids import strip_placement

logger = logging.getLogger(__name__)


class CanvasFacts:
    """The facts of one database, read once for many nodes. *view*: an
    ``EdgeView`` the caller already has (any canvas's: stored edges are judged
    on their own canvases)."""

    def __init__(self, db, view=None):
        self._db = db
        if view is not None:
            self._view = view.project_wide  # in place of the cached read below

    @cached_property
    def _view(self):
        return effective_edges(self._db, None, caller="canvas_facts")

    @cached_property
    def fed_by(self) -> "dict[str, dict[str, list[str]]]":
        """``{output variable: {"fn.argument": [Parameter]}}`` over every
        canvas: two tabs may write one variable from two Parameters, and both
        are then in use."""
        from scistack_gui.domain.edge_resolver import resolve_function_edges

        t0 = time.perf_counter()
        nodes, edges = self._view.manual_nodes, self._view.wiring_list
        out: dict[str, dict[str, list[str]]] = {}
        for node_id in dict.fromkeys(e.get("target") or "" for e in edges):
            meta = nodes.get(node_id) or nodes.get(str(strip_placement(node_id))) or {}
            if meta.get("type") != "functionNode":
                continue
            resolved = resolve_function_edges({node_id}, edges, nodes, {})
            for output in resolved.output_types:
                for arg, name in resolved.parameter_params.items():
                    names = out.setdefault(output, {}).setdefault(f"{meta['label']}.{arg}", [])
                    if name not in names:
                        names.append(name)
        logger.debug("[canvas_facts] fed_by in %.1f ms: %s", (time.perf_counter() - t0) * 1000, out)
        return out

    @cached_property
    def arguments(self) -> "dict[str, list[str]]":
        """``{function: the names it can be passed now}`` for every function on
        a canvas; one that takes any name, or cannot be read, is left out."""
        from scifor.signature import accepted_names

        from scistack_gui.services.graph_service import fn_arguments

        labels = {
            m["label"] for m in self._view.manual_nodes.values()
            if m.get("type") == "functionNode" and m.get("label")
        }
        found = {fn: accepted_names(fn_arguments(fn)) for fn in sorted(labels)}
        return {fn: names for fn, names in found.items() if names is not None}

    def unused(self, canvas: "str | None") -> "dict[str, list[str]]":
        """``{Parameter: [str(value)]}``: declared values unticked on *canvas*."""
        from scistack_gui.domain.variant_resolver import is_hidden_value
        from scistack_gui.project import registry

        if not canvas or self._view.visibility is None:
            return {}
        declared = registry.get_parameters_registry()
        out = {
            name: [str(v) for v in declared[name].values if is_hidden_value(v, hidden)]
            for name, hidden in self._view.visibility.hidden_values_on(canvas).items()
            if name in declared
        }
        return {name: values for name, values in out.items() if values}

    def on(self, canvas: "str | None") -> dict:
        """What ``scidb.store.canvas_facts`` takes, for a run on *canvas*; {}
        when it cannot be read (the declaration alone then decides)."""
        try:
            return {k: v for k, v in (("unused", self.unused(canvas)), ("fed_by", self.fed_by), ("arguments", self.arguments)) if v}
        except Exception:
            logger.warning("[canvas_facts] not read; only declared values decide", exc_info=True)
            return {}


    def on_node(self, node_id: "str | None") -> dict:
        """:meth:`on` the canvas *node_id* sits on."""
        try:
            canvas = self._view.visibility.canvas_of_node(node_id) if node_id else None
        except Exception:
            logger.warning("[canvas_facts] no canvas found for %s", node_id, exc_info=True)
            canvas = None
        return self.on(canvas)


def on_node(db, node_id: "str | None") -> dict:
    return CanvasFacts(db).on_node(node_id)
