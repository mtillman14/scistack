"""Where a figure's legend goes: the one owner (user, 2026-12-15).

``StyleOptions.legend`` is one of :data:`LEGEND_PLACES`:

- ``"auto"`` (the default, what every plot did before): at the right of the
  panels, moved below them when it cannot fit there.
- ``"right"`` / ``"left"``: outside the panels, entries in one column. It
  stays on that side even when it is wide (a WARN says so).
- ``"above"`` / ``"below"``: outside the panels, entries in rows.
- ``"upper_right"`` / ``"upper_left"`` / ``"lower_right"`` /
  ``"lower_left"``: INSIDE one panel's axes, in that corner, one column.
  ``StyleOptions.legend_panel`` names the panel by its facet values as text
  (the same ``match`` a :class:`~.panels.PanelOverride` stores); empty, or
  naming a panel this figure does not have, it is the first panel.

The renderers (``render.mpl``, ``render.plotly_``) and the exported code
(``export.codegen``) only read these names; none of them keeps its own list.
"""

from __future__ import annotations

from typing import Any

from scistacklog import Log

from .panels import PanelOverride

LAYER = "scistackplot"

LEGEND_AUTO = "auto"
LEGEND_RIGHT = "right"
LEGEND_LEFT = "left"
LEGEND_ABOVE = "above"
LEGEND_BELOW = "below"
LEGEND_UPPER_RIGHT = "upper_right"
LEGEND_UPPER_LEFT = "upper_left"
LEGEND_LOWER_RIGHT = "lower_right"
LEGEND_LOWER_LEFT = "lower_left"

#: Beside the panels: entries in a column.
LEGEND_SIDES = (LEGEND_RIGHT, LEGEND_LEFT)
#: Over or under the panels: entries in rows.
LEGEND_ROWS = (LEGEND_ABOVE, LEGEND_BELOW)
#: Inside one panel's axes.
LEGEND_CORNERS = (
    LEGEND_UPPER_RIGHT,
    LEGEND_UPPER_LEFT,
    LEGEND_LOWER_RIGHT,
    LEGEND_LOWER_LEFT,
)
LEGEND_PLACES = (LEGEND_AUTO, *LEGEND_SIDES, *LEGEND_ROWS, *LEGEND_CORNERS)


def legend_place_problem(value: object) -> str | None:
    """Why *value* is not a usable ``StyleOptions.legend``, or None."""
    if value in LEGEND_PLACES:
        return None
    return f"must be one of {list(LEGEND_PLACES)}, not {value!r}"


def is_inside(place: str) -> bool:
    """Whether *place* is a corner of a panel's axes."""
    return place in LEGEND_CORNERS


def corner_words(place: str) -> str:
    """``"upper_right"`` as matplotlib's ``loc`` (``"upper right"``)."""
    return place.replace("_", " ")


def legend_panel_index(match: dict[str, str] | None, keys: list[dict[str, Any]]) -> int:
    """The index (in *keys*, the figure's panels in order) of the panel a
    corner legend is drawn in.

    ``PanelOverride.matches`` is the one matcher of a stored panel match. No
    match stored is the first panel; one that names no panel of this figure
    (another subject's figure, a facet since removed) is the first panel too,
    with a WARN.
    """
    if not match or not keys:
        return 0
    wanted = PanelOverride(match=dict(match))
    for index, key in enumerate(keys):
        if wanted.matches(key):
            return index
    Log.warn(
        "legend panel %s is not a panel of this figure (%d panel(s)); "
        "the legend goes in the first panel",
        wanted.describe(), len(keys),
        layer=LAYER,
    )
    return 0
