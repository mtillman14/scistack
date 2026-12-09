# Plot levels, layers, panels and axis lines: how they fit together

**Written:** 2026-12-09, after the layers plan shipped in v0.4.31
(`.claude/plan-plot-studio-layers-and-levels.md`). The decisions behind it are
in [plot-studio-vs-ggplot2.md](plot-studio-vs-ggplot2.md). The GUI controls are
mapped in [plot-studio-controls.md](plot-studio-controls.md). This doc covers
the part the others leave out: **what happens to one spec, in order, and which
module owns each step.**

## The model in one paragraph

A plot level (`PlotSpec.figure_level`) answers "one figure per what?". From that
one answer, scistackplot derives every key's role. Each variable row
(`VariantSet`) is a **layer** drawn in the same figure, in its own panel unless
it is told to share one (`VariantSet.panel`). Axis lines (`PlotSpec.references`)
are scalar variables drawn across a panel's axis, never as marks. Everything
the user sees about these choices is reported by the backend (`mark_plan`, the
caption, the conflicts and problems) and displayed verbatim by the GUI.

With `figure_level = None`, none of this applies and behaviour is unchanged
from before v0.4.31. Saved plots and presets open exactly as they did.

## The spec fields

| Field | Values | Owner of its meaning |
|---|---|---|
| `figure_level` | `None`, a schema key, or `WHOLE_DATASET` (`"*"`, in `model/spec.py`, mirrored in `layers.ts`) | `roles.figure_level_roles` |
| `summary` | bool: Individual (one mark per sample) or Summary (averaged into a band) | `figure_level_roles` (COLLAPSE vs GROUP for the deepest key) |
| `shade` | `"mono"` (default, dropped from `to_dict`) or `"gradient"` | `resolve._shade_styles`, `render/base.shaded_color` |
| `variant_sets[].panel` | `None` (own panel) or another row's name | `reduce/panel_assignment.py` |
| `references` | `[ReferenceLine(variable, axis)]`, with axis `"x"` or `"y"` | `reduce/reference.py` |

The vocabularies (`SHADES`, `REFERENCE_AXES`) live in `model/spec.py`. The
wire model (`scistack_gui/api/spec_wire.py`) and the generated TS types both
read them from there.

## What happens to one spec, in order

1. **Rows become layers** (`reduce/variants.apply_variant_sets`). Two or more
   rows still produce the `Variant` factor. With a level set, they also produce
   the derived **`Panel`** factor (`PANEL_FACTOR`). Its labels come from
   `panel_labels`, which follows `panel` chains (C → B → A all land in A's
   panel).
2. **Sharing is checked** (`panel_conflicts`). A row may not share a panel
   when:
   - its declared `[units]` differ from the anchor's (undeclared never blocks;
     see `scifor.project.units`);
   - its shape differs (a vector beside a scalar);
   - or its anchor names no row.

   Each refusal logs `[panel_conflict]` at WARN and is reported in
   `capabilities.panels.conflicts`. The row keeps its own panel.
3. **The level decides roles** (`roles.figure_level_roles`). Its result is
   merged with `setdefault`, so an explicit `spec.roles` entry always wins.
   - Keys at or above the level → ITERATE (separate figures).
   - **Numeric plots (1-D, x–y)**, inside the figure:
     - `spec.color` → a coloured GROUP layer (only when the user chose it;
       never automatic).
     - The deepest key → the sample: one line each (GROUP), or averaged into
       a band when `summary` (COLLAPSE).
     - Every other key → FACET.
   - **Categorical plots**, inside the figure:
     - Explicit GROUP keys stay on x. If there are none, the outermost key
       inside the figure goes on x.
     - Every leftover key → COLLAPSE. The outermost one averaged is the sample
       the error bars are drawn over.
   - `Panel` → FACET.
   - A level the table doesn't have (one figure per trial, for a
     subject-level variable) puts every key at or above it.
4. **Axis-line values join the table** (`attach_references`, called from the
   GUI's `_table_for`). The source loads each reference variable with the
   covariate loader (`ScidbSource.covariate_values`). `join_reference`
   broadcasts it onto rows by the keys it is recorded at: a subject-level
   value lands on every trace of that subject. It joins as a scalar
   **measure**, so it never takes a role. `reference_problem` refuses, with a
   reason, a variable that isn't loaded, isn't scalar, or has a unit that
   differs from the axis.
5. **Resolve** (`reduce/resolve.py`). With a level set, overlaid lines are
   **never dashed**:
   - `_shade_styles` gives the shade ramp over the deepest key's declared
     order when `shade="gradient"`.
   - `_attach_references` puts `ReferenceMark`s on each panel
     (`reference_marks`), deduplicated by the reference's own keys:
     - one value per series → one line in the series' colour;
     - several values per series (Summary averaged them) → a mean line plus
       an error band (`series_stats`);
     - one value shared by every series → one neutral line.
6. **Render.**
   - matplotlib: `_draw_references` (`gid="reference"`).
   - plotly: `_add_reference_shapes` (layout shapes named
     `reference:<var>:<i>` and `reference-band:<var>:<i>`).
   - Both draw line colour through `shaded_color`.
   - The legend shows one shade entry, "trial 1 → 7" (`shade_label`).
7. **Explain.**
   - `capability.mark_plan` gives one `MarkPlan` per layer: what one mark is,
     the panel keys, the averaged keys, the shade key, and the `text` shown in
     the Figure group.
   - `role_labels.role_caption` produces `layout.meta.caption`, which the GUI
     shows as the strip above the preview (outside `canvasRef`, so it never
     changes the preview's size).

## The GUI side (display only)

- **Figure group** (`FigureGroup.tsx`): every edit is a `plotSpecReducer`
  action over the pure helpers in `layers.ts`. Setting a level clears `roles`
  and `groups`, so the level decides first. Switching Summary also flips
  line ↔ band.
- **Shelves** (`ShelvesSection`): they replace Factors only when a level is
  set on a categorical plot. The shelf each key sits on is read from
  `capabilities.marks[0]` (`shelvesOf`). Moving a key writes an explicit role
  through `setRole`, which wins over the level.
- **Never derived in the GUI:** roles, mark text, panel refusals, reference
  problems, the caption. If one looks wrong, the bug is in scistackplot.

## Colouring each layer (2026-12-09)

Each layer can be given its own hex code, with no new spec field:

- With Colour by on the automatic option (`spec.color` None) and 2+ layers,
  the backend paints by `Variant`: one colour per layer, in its own panel or a
  shared one.
- `layout.meta.colorable` lists `Variant` with one level per layer name.
  Appearance › Colours shows a hex box for each, and an edit writes
  `PlotSpec.colors["Variant"][<layer name>]`. "↑ project" writes
  `[colors.Variant]`.
- That is the same three-layer lookup as every factor
  ([plot-colors.md](plot-colors.md)). Plotly, matplotlib and the exported code
  all honour it.
- The Figure group labels the empty Colour by option from `colorable`
  (`layers.automaticColourLabel`: "Automatic: Variant"), never by guessing.
- **One colour channel.** Choosing a schema key in Colour by paints by that key
  instead. The Figure group says so (`layerColourNote`).
- Pinned by `scistackplot/tests/test_layer_colors.py`.

## The empty studio

A spec with no measures is valid (`PlotSpec.is_empty`):

- `plot_service` returns an empty response, and `capabilities.empty` is true.
- The canvas says "No data in this figure".
- The other settings are kept, so adding a variable back restores the figure.
- `saved_plot_service.save` refuses to save an empty spec.

## Not built (deliberately)

- "Show data" under a 1-D Summary (the individual traces drawn faintly behind
  the band).
- Widening `where` to filter a layer (decision 8).
- An own panel for an axis line that matches no series: it is refused instead.
- Axis lines in exported code: they appear in the preview only, and codegen
  WARNs.

## Diagnosing

| Symptom | Look at |
|---|---|
| A key has the wrong role under a level | `[figure_level]` (debug) in `scistack.log`; an explicit `spec.roles` entry overriding it |
| Two rows won't share a panel | `grep "\[panel_conflict\]" scistack.log`; `[units]` in `scistack.toml` |
| An axis line is missing | `capabilities.references[i].problem`; the reference's recorded keys versus the figure's |
| Lines are dashed under a level | should never happen: `_uses_dashes` / `_dash_ids` |
| Preview and export differ | axis lines are expected to differ (preview only); for shade, compare `plot_geometry` across both renderers and codegen |

## Tests that pin this

- `scistackplot/tests/`: `test_figure_level.py`, `test_shade_gradient.py`,
  `test_mark_plan.py`, `test_panel_assignment.py`, `test_reference_lines.py`
  (the peak-angle example), `test_role_labels.py`.
- `scistackplotdb/tests/`: `test_reference_broadcast.py`, plus the units case
  in `test_variant_rows_multivariable.py`.
- `scifor/tests/test_project_units.py`.
- `scistack-gui/tests/`: `test_spec_wire.py`, `test_plot_service.py`,
  `test_plot_saved.py`; frontend `layers.test.ts`.
- `scistack-gui/tests/e2e/test_plot_layers_journey.py`: the whole path in a
  browser (opt-in).
