# Where a plot's legend goes

*Written 2026-12-15 with the build. Python tests and the GUI have not been run
against it yet (no Python in the authoring environment).*

**One owner:** `scistackplot/reduce/legendplace.py`. It lists the places
(`LEGEND_PLACES`), says which are sides / rows / corners, and picks the panel a
corner legend is drawn in (`legend_panel_index`). Nothing else keeps a list.

## The setting

`StyleOptions.legend` (default `"auto"`) and `StyleOptions.legend_panel`:

| value | where | entries |
|---|---|---|
| `auto` | right of the panels; below them when it cannot fit or leaves the x labels overlapping (the behaviour before this option) | column, or rows once moved |
| `right`, `left` | outside the panels, on that side. It is narrowed like `auto` (title wrap, short handles, smaller text) but **stays** there; a WARN says when it is over the width budget | column |
| `above`, `below` | outside the panels | rows, as many columns as fit 95% of the width |
| `upper_right`, `upper_left`, `lower_right`, `lower_left` | **inside one panel's axes**, in that corner, framed | column |

`legend_panel` is the panel's facet values as text, the same `match` shape a
`PanelOverride` stores, and `PanelOverride.matches` is the matcher. Empty, or
naming a panel the figure does not have, it is the first panel (WARN for the
second case). It is read only for a corner place.

Both fields are template settings in `model/presets.py` and are validated in
`roles.validate` (`legend_place_problem`).

## Who draws it

- **Saved image** (`render/mpl.py`): `_apply_legend` dispatches on the place.
  `_Legend.where` records the place DRAWN (never `auto`) and `panel` the corner
  panel's index; both are in `describe()`, so they reach the preview as
  `decisions["legend"]`. `_arrange` reserves the strip on the side used.
  Above, the legend hangs under the figure title (`_legend_top`).
  A place the user chose is not a "step" of the fit, so the auto text size does
  not count it as a degradation; `auto` moving below still is.
- **Preview** (`render/plotly_.py`): `_legend_where` (the export's decision,
  else the spec's place) feeds `_frame` (the margin on that side) and
  `_place_legend`, the one function that positions the legend. A corner is the
  corner of that panel's axis domains, over a translucent box.
- **Exported script** (`export/codegen.py`): `_legend_place_layout_lines`
  moves seaborn's legend with `sns.move_legend` and lays the panels out beside
  it. Rows hold at most `EXPORT_LEGEND_COLUMNS` entries (the saved image fits
  the column count instead; the script states a number).

## GUI

Figure settings > **Legend**: a Place select, and a Panel select that appears
only for an inside place on a figure with several panels
(`PlotStudio/legendPlace.ts`, panels from `layout.meta.panel_overrides`). The
labels are a `Record` over the generated wire type, so a place Python adds
fails the type check until it is worded.

## Known limits

- Inside a panel nothing is fitted: a long legend can cover marks.
- A corner legend in the exported script is still a figure legend anchored to
  the panel's axes (`bbox_transform`), not an axes legend.
- Left of the panels with a shared x title: the title stays centred on the
  figure, as it does with the legend at the right.

Tests: `scistackplot/tests/test_legend_place.py`,
`scistack-gui/frontend/src/components/PlotStudio/legendPlace.test.ts`.
