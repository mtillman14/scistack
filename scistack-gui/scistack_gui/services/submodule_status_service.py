"""What a submodule's node and its Step view show: its steps, how its end
results stand, and why it is red (docs/claude/submodule-step-view.md).

Owns none of the answers. Which steps are inside is
``scope_service._steps_inside``; a step's verdict and question are
``step_status_service``'s; its colour ``run_state``'s; which step a bad record
starts at ``scidb.provenance.step_group``'s; what a port carries
``domain.ports``'. This module puts them in one tree per placement, on the
node, from the verdicts the canvas build has already made (no query here).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from scistack_gui import ids
from scistack_gui.domain import ports

logger = logging.getLogger(__name__)


@dataclass
class JudgedSteps:
    """What one canvas build knows about every step it judged, keyed by bare
    function node id."""

    #: The nodes themselves (``data.label``, ``judged_as``, ``verdict``).
    nodes: dict[str, dict] = field(default_factory=dict)
    #: scidb's full ``StepVerdict`` (the node keeps only counts and words).
    verdicts: dict = field(default_factory=dict)
    #: The variables each step reads that are not up to date.
    waits: dict[str, list[str]] = field(default_factory=dict)
    #: Steps hidden on their canvas: never judged, never shown.
    hidden: frozenset = frozenset()


def _output_variables(port_name: str, child_id: str, walk) -> list[str]:
    """The variables that come out of *child_id*'s port *port_name*."""
    edges, manual_nodes, uses, hidden, judged = walk
    out: list[str] = []
    for source, handle in ports.port_sources(child_id, port_name, edges, manual_nodes, uses, hidden):
        bare = str(ids.strip_placement(source))
        step = judged.nodes.get(bare)
        if step is not None:
            data = step["data"]
            handles = list(data.get("output_types") or [])
            classes = list(data.get("output_classes") or handles)
            name = ids.handle_name(handle, ids.OUT_HANDLE_PREFIX)
            if name in handles:
                name = classes[handles.index(name)] if len(classes) == len(handles) else name
            out += [name] if name else classes
        elif bare.startswith(ids.VAR_ID_PREFIX) or ports.entity_type(source, manual_nodes) == "variableNode":
            meta = manual_nodes.get(source) or manual_nodes.get(bare) or {}
            out.append(meta.get("label") or bare[len(ids.VAR_ID_PREFIX):])
    return list(dict.fromkeys(out))


def _in_order(entries: list[dict]) -> list[dict]:
    """*entries* so that each comes after what it reads, then top to bottom."""
    left = sorted(entries, key=lambda e: (e["_at"], e["title"], e["ref"]))
    out: list[dict] = []
    while left:
        for e in left:
            made_later = set().union(*(o["_makes"] for o in left if o is not e))
            if not (e["_reads"] - e["_makes"]) & made_later:
                break
        else:
            e = left[0]  # a loop of steps: take them as they lie
        left.remove(e)
        out.append(e)
    return out


def _titles(step_ids, judged: JudgedSteps) -> dict[str, str]:
    """What to call each step: its function, and what it writes when another
    step inside is the same function."""
    labels = {i: str((judged.nodes.get(i, {}).get("data") or {}).get("label") or i) for i in step_ids}
    seen = list(labels.values())
    out = {}
    for i, label in labels.items():
        writes = ((judged.nodes.get(i, {}).get("data") or {}).get("judged_as") or {}).get("outputs") or []
        out[i] = f"{label} → {', '.join(writes)}" if seen.count(label) > 1 and writes else label
    return out


def _steps_of(inside: list[dict]) -> list[dict]:
    """The steps of a tree, nested submodules' included, in order."""
    return [s for e in inside for s in ([e] if e["kind"] == "step" else _steps_of(e["inside"]))]


def describe(use: dict, name: str, steps: dict[str, str], *, judged: JudgedSteps, by_canvas: dict,
             uses: list[dict], names: dict, interface_of, edges, manual_nodes: dict,
             hidden_ports, positions_by_scope: dict) -> dict:
    """What placement *use* of the submodule *name* carries for its bar, its
    "why" line and its Step view: ``{"inside", "output_variables", "group",
    "why"}`` (the node's own ``outputs`` are its port names).
    *steps*: ``{node id: colour}`` of every step inside
    (``scope_service._steps_inside``: the ones its own colour is made of)."""
    from scidb.provenance.step_group import Member, group_status

    from scistack_gui.domain.run_state import placement_state

    titles = _titles(steps, judged)
    walk = (edges, manual_nodes, uses, hidden_ports, judged)

    def leaving(child_id: str) -> list[str]:
        return list(dict.fromkeys(
            v for port in interface_of(child_id)["outputs"] for v in _output_variables(port, child_id, walk)
        ))

    def step_entry(node_id: str, canvas: str) -> dict:
        data = (judged.nodes.get(node_id) or {}).get("data") or {}
        verdict = data.get("verdict") or {}
        at = (positions_by_scope.get(canvas) or {}).get(node_id) or {}
        question = data.get("judged_as")
        return {
            "kind": "step", "ref": node_id, "label": data.get("label") or node_id, "title": titles[node_id],
            "state": steps[node_id], "needs_running": bool(verdict.get("needs_running", True)),
            "glyph": verdict.get("glyph") or "○",
            "standing": verdict.get("standing") or [{"state": "", "text": "not judged: it names no output"}],
            "waits_on": judged.waits.get(node_id, []), "judged_as": question,
            "_at": (at.get("y", float("inf")), at.get("x", float("inf"))),
            "_reads": set(judged.verdicts[node_id].inputs) if node_id in judged.verdicts else set(),
            "_makes": set((question or {}).get("outputs") or []),
        }

    def look(placed: dict, child_name: str, seen=()) -> dict:
        at, use_id, child_id = placed["parent_pipeline_id"], placed["use_id"], placed["child_pipeline_id"]
        binding = placed.get("binding")
        entries = [step_entry(i, child_id) for i in by_canvas.get(child_id, {}) if i in steps]
        for inner in uses:
            if inner["parent_pipeline_id"] != child_id or inner["child_pipeline_id"] in (*seen, child_id):
                continue
            grandchild = inner["child_pipeline_id"]
            entry = look(inner, names.get(grandchild, grandchild), (*seen, child_id))
            entries.append(entry)
        inside = _in_order(entries)
        flat = _steps_of(inside)
        state, _deciding = placement_state({s["ref"]: s["state"] for s in flat})
        outputs = leaving(child_id)
        members = [Member(s["ref"], s["title"], judged.verdicts[s["ref"]]) for s in flat if s["ref"] in judged.verdicts]
        group = group_status(child_name, members, outputs) if members else None
        where = (positions_by_scope.get(at) or {}).get(use_id) or {}
        return {
            "kind": "submodule", "ref": use_id, "binding": binding, "pipeline_id": child_id, "label": child_name, "title": child_name,
            "state": state, "inside": inside, "output_variables": group.outputs if group else outputs,
            "group": group.to_dict() if group else None, "why": _why(group, flat, state),
            "_at": (where.get("y", float("inf")), where.get("x", float("inf"))),
            "_reads": set().union(*(e["_reads"] for e in entries)) if entries else set(),
            "_makes": set().union(*(e["_makes"] for e in entries)) if entries else set(),
        }

    tree = look(use, name)
    _drop_private(tree)
    group = tree["group"]
    logger.info(
        "[submodule] placement %s (%s): bar %s; why: %s; waits on %s; %d hidden step(s) left out",
        use["use_id"], name, (group or {}).get("coverage_text") or "nothing counted",
        (tree["why"] or {}).get("text") or "-", sorted({v for s in _steps_of(tree["inside"]) for v in s["waits_on"]}),
        len(judged.hidden & _placed_inside(use["child_pipeline_id"], uses, positions_by_scope)),
    )
    return {k: tree[k] for k in ("inside", "output_variables", "group", "why")}


def _placed_inside(child_id: str, uses: list[dict], positions_by_scope: dict) -> set[str]:
    canvases, new = set(), {child_id}
    while new:
        canvases |= new
        new = {u["child_pipeline_id"] for u in uses if u["parent_pipeline_id"] in canvases} - canvases
    return {i for c in canvases for i in positions_by_scope.get(c) or {}}


def _drop_private(entry: dict) -> None:
    for key in [k for k in entry if k.startswith("_")]:
        del entry[key]
    for e in entry.get("inside") or []:
        _drop_private(e)


def _why(group, flat: list[dict], state: "str | None") -> "dict | None":
    """The line under the bar: ``{"text", "ref", "more"}``, the step to look at
    first and how many others there are. A submodule that is red with nothing
    of its own to run says what it waits on. None: nothing to say."""
    starts = group.starts_at if group else []
    if state == "red" and not any(s["needs_running"] for s in flat):
        made = {v for s in flat for v in ((s["judged_as"] or {}).get("outputs") or [])}
        outside = sorted({v for s in flat for v in s["waits_on"]} - made)
        if outside:
            return {"text": f"waits on {', '.join(outside)}, not up to date", "ref": None, "more": 0}
    if starts:
        first = starts[0]
        return {"text": f"{first['label']}: {first['text']}", "ref": first["ref"], "more": len(starts) - 1}
    red = next((s for s in flat if s["state"] == "red"), None)
    return {"text": f"{red['title']}: {red['standing'][0]['text']}", "ref": red["ref"], "more": 0} if red else None
