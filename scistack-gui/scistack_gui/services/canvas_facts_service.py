"""What the canvases say about recorded Parameter values, for scidb.

scidb decides which recorded results are no longer in use
(``scidb.provenance.query.replaced_inputs``). This module only states the
facts it cannot know (``scidb.store.canvas_facts``): the values a tab does
not use, the Parameter wired into each step's arguments now, the arguments
each step's function takes now, and which locations each step selects now.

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
        self._unused: dict = {}  # by tab
        if view is not None:
            self._view = view.project_wide  # in place of the cached read below

    @cached_property
    def _view(self):
        return effective_edges(self._db, None, caller="canvas_facts")

    @cached_property
    def _steps(self) -> list:
        """``(node id, label, its resolved edges)`` per function node on any canvas."""
        from scistack_gui.domain.edge_resolver import resolve_function_edges

        nodes, edges = self._view.manual_nodes, self._view.wiring_list
        out = []
        for node_id in dict.fromkeys(e.get("target") or "" for e in edges):
            meta = nodes.get(node_id) or nodes.get(str(strip_placement(node_id))) or {}
            if meta.get("type") == "functionNode":
                out.append((node_id, meta["label"], resolve_function_edges({node_id}, edges, nodes, {})))
        return out

    def _on_its_canvas(self, node_id: str) -> str:
        """The key of the settings *node_id* has on the canvas it sits on."""
        from scistack_gui.ids import placement_id

        canvas = self._view.visibility.canvas_of_node(node_id) if self._view.visibility else None
        bare = str(strip_placement(node_id))
        return str(placement_id(bare, canvas)) if canvas else bare

    @cached_property
    def makers(self) -> "dict[str, list[dict]]":
        """``{variable: [{"step", "locations", "inputs"}]}`` over every canvas,
        or {} when no step selects locations: then nothing is left out."""
        from scistack_gui.stores import pipeline_store

        configs = pipeline_store.get_node_configs(self._db)
        out: dict[str, list[dict]] = {}
        selecting = set()
        for node_id, label, resolved in self._steps:
            config = configs.get(node_id) or configs.get(self._on_its_canvas(node_id)) or configs.get(str(strip_placement(node_id))) or {}
            selection = config.get("schemaSelection") or None
            if selection:
                selecting.add(label)
            reads = sorted({t for types in resolved.input_type_candidates.values() for t in types if t})
            for output in resolved.output_types:
                out.setdefault(output, []).append({"step": label, "locations": selection, "inputs": reads})
        logger.debug("[canvas_facts] makers: %d variable(s), %s select locations", len(out), sorted(selecting) or "none")
        return out if selecting else {}

    @cached_property
    def fed_by(self) -> "dict[str, dict[str, list[str]]]":
        """``{output variable: {"fn.argument": [Parameter]}}`` over every
        canvas: two tabs may write one variable from two Parameters, and both
        are then in use."""
        t0 = time.perf_counter()
        out: dict[str, dict[str, list[str]]] = {}
        for _node_id, label, resolved in self._steps:
            for output in resolved.output_types:
                for arg, name in resolved.parameter_params.items():
                    names = out.setdefault(output, {}).setdefault(f"{label}.{arg}", [])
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

    @cached_property
    def _makers_of(self) -> "dict[str, dict[str, set[str]]]":
        """``{variable: {Parameter: {tab}}}``: the tabs with a step that makes
        *variable* from *Parameter*."""
        from scistack_gui.domain.tabs import tabs_placing

        tabs: dict[str, set[str]] = {}
        out: dict[str, dict[str, set[str]]] = {}
        for node_id, _label, resolved in self._steps:
            canvas = self._view.visibility.canvas_of_node(node_id)
            if canvas not in tabs:
                tabs[canvas] = tabs_placing(self._db, canvas) or {canvas}
            for output in resolved.output_types:
                for name in resolved.parameter_params.values():
                    out.setdefault(output, {}).setdefault(name, set()).update(tabs[canvas])
        return out

    def unused(self, canvas: "str | None") -> "dict[str, dict[str, list[str]]]":
        """``{variable: {Parameter: [str(value)]}}``: declared values no longer
        in use for *variable*, asked from *canvas*'s tab: the ones that tab
        does not use when it makes the variable, else the ones no tab that
        makes it uses (a variable another tab reads from its own sheet stays in
        use here). ``"*"``: any other variable, values no tab uses."""
        from scistack_gui.domain.parameter_values import ParameterValues

        if not canvas or self._view.visibility is None:
            return {}
        here = ParameterValues.for_canvas(self._db, canvas)
        if here.tab not in self._unused:
            self._unused[here.tab] = self._unused_from(here)
        return self._unused[here.tab]

    def _unused_from(self, here) -> "dict[str, dict[str, list[str]]]":
        from scistack_gui.domain.parameter_values import is_one_of

        chosen = [name for name in here.choices if name in here.declared]

        def left(name, tabs) -> list[str]:
            used = set().union(*(here.in_tab(t).texts(name) for t in tabs))
            return [str(v) for v in here.declared[name].values if not is_one_of(v, used)]

        out = {"*": {n: left(n, {here.tab, *here.choices[n]}) for n in chosen}}
        for variable, by_name in self._makers_of.items():
            for name, tabs in by_name.items():
                if name in chosen:
                    out.setdefault(variable, {})[name] = left(
                        name, {here.tab} if here.tab in tabs else tabs
                    )
        # An empty list says "all in use", which only "*" makes worth saying.
        any_left = {n for by_name in out.values() for n, v in by_name.items() if v}
        out = {k: {n: v for n, v in by.items() if n in any_left} for k, by in out.items()}
        return {k: by for k, by in out.items() if by}

    def on(self, canvas: "str | None") -> dict:
        """What ``scidb.store.canvas_facts`` takes, for a run on *canvas*; {}
        when it cannot be read (the declaration alone then decides)."""
        from scistack_gui.domain.tabs import within_tab_of

        try:
            with within_tab_of(self._db, canvas):  # each tab selects its own locations
                return {k: v for k, v in (("unused", self.unused(canvas)), ("fed_by", self.fed_by), ("arguments", self.arguments), ("makers", self.makers)) if v}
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
