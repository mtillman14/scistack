"""What each role is CALLED, on every surface: the one owner
(docs/claude/studio-unification.md).

The roles themselves (:class:`~scistackplot.model.spec.Role`) are the library's
vocabulary and appear in specs and logs. These are the user's words. Plot
Studio, StatStudio (its rail and its step-by-step view) and the canvas's
Schema Level line all read them from here, so a figure and a table built
from one design describe it in the same words.

The verb says what happens to a key's levels, and only the noun changes
with the output (user decision 2026-11-01):

| Role | figure | table |
|---|---|---|
| GROUP | Compare | Compare |
| FACET | Separate panels | Separate sections |
| ITERATE | Separate figures | Separate tables |
| COLLAPSE | Average over | Average over |

``process`` is the canvas: a step only has the ITERATE idea (Schema Level's
ticked keys). Unticked keys reach the function together; they are not
averaged, so that surface has no COLLAPSE word.
"""

from __future__ import annotations

from typing import Callable

from scistacklog import Log

from .spec import Role

LAYER = "scistackplot"

#: The surfaces that show role names.
SURFACES = ("figure", "table", "process")

ROLE_LABELS: dict[str, dict[Role, str]] = {
    "figure": {
        Role.GROUP: "Compare",
        Role.FACET: "Separate panels",
        Role.ITERATE: "Separate figures",
        Role.COLLAPSE: "Average over",
    },
    "table": {
        Role.GROUP: "Compare",
        Role.FACET: "Separate sections",
        Role.ITERATE: "Separate tables",
        Role.COLLAPSE: "Average over",
    },
    "process": {
        Role.ITERATE: "Separate",
    },
}


def role_label_for(role: Role | str, surface: str = "figure") -> str:
    """The user's name for *role* on *surface* (``figure``, ``table`` or
    ``process``). A role the surface has no word for falls back to the
    figure's word, with a warning, rather than showing the library's name."""
    if surface not in ROLE_LABELS:
        raise ValueError(f"unknown role-label surface {surface!r}; expected one of {SURFACES}")
    role = Role(role) if not isinstance(role, Role) else role
    label = ROLE_LABELS[surface].get(role)
    if label is None:
        Log.warn("[role labels] %s has no word for %s; using the figure's", surface, role, layer=LAYER)
        return ROLE_LABELS["figure"][role]
    return label


def role_labels_payload(surface: str) -> dict[str, str]:
    """``{role id: label}`` for one surface, for a webview that renders the
    names it is handed."""
    if surface not in ROLE_LABELS:
        raise ValueError(f"unknown role-label surface {surface!r}; expected one of {SURFACES}")
    return {str(role): label for role, label in ROLE_LABELS[surface].items()}


def role_caption(
    roles: dict[str, Role],
    *,
    figure_level: str | None,
    color: str | None = None,
    shade: str | None = None,
    surface: str = "figure",
    only_where: "list[str] | None" = None,
    display: "Callable[[str], str]" = str,
) -> list[dict[str, str]]:
    """What each key is doing in this figure, in the user's words:
    ``[{"key": "Separate figures", "value": "subject"}, …]``, outermost
    idea first. Shown under the preview so a figure says how it was built
    (layers plan, Stage 7); never exported. ``[]`` without a plot level —
    the old per-factor rail already names every role on its own controls.
    ``only_where``: the key comparisons that filter the rows
    (``reduction.MatchKeys.text``), so a figure of half the rows says so.
    ``display``: what a key is called (``LongTable.display_of``), so a joined
    column reads ``Variable.column`` here as everywhere else.
    """
    if figure_level is None:
        return []
    by_role: dict[Role, list[str]] = {}
    for name, role in roles.items():
        by_role.setdefault(role, []).append(name)
    caption: list[dict[str, str]] = []

    def add(label: str, names: list[str]) -> None:
        if names:
            caption.append({"key": label, "value": ", ".join(display(name) for name in names)})

    add(role_label_for(Role.ITERATE, surface), by_role.get(Role.ITERATE, []))
    add("Colour", [color] if color else [])
    add("Shade", [shade] if shade else [])
    add(role_label_for(Role.FACET, surface), by_role.get(Role.FACET, []))
    add(role_label_for(Role.COLLAPSE, surface), by_role.get(Role.COLLAPSE, []))
    if only_where:
        caption.append({"key": "Only where", "value": ", ".join(only_where)})
    Log.debug("[caption] %s", caption, layer=LAYER)
    return caption
