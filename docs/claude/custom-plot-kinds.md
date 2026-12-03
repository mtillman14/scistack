# Plot types: your own `plot_` function as a first-class Plot Studio kind

*Rewritten 2026-12-02 (plan `.claude/plan-plot-types-first-class.md`), replacing
the node-bound "custom plot kinds" of 2026-10-14. Figure hooks have their own
doc: `figure-hooks.md`. Read this before touching
`scistackplot/export/custom.py`, `scistack_gui/services/custom_plot_service.py`,
`scistack_gui/project/plot_types.py`, or anything that dispatches on
`PlotKind.CUSTOM`.*

## What a plot type is (vs a processing function)

| | Processing function | Plot type |
|---|---|---|
| Bound to | specific variables, by edges | **no variable**: its *slots* take any variable that fits |
| Produces | recorded data | marks on one panel's `ax` |
| Defined by | code + inputs + parameters | code + the shapes it draws + display **options** |
| Reused | in a pipeline / library | on any variable, in any project that sees its library |

The frame (Plot Studio, `scistackplot`) owns everything around the marks: data,
variants, filters, roles, collapse, facets, ticks, legend, colours, text, size,
saving, stamping, figure hooks. A plot type is the one mark-drawing call.

## The contract: the signature is the declaration

One owner reads it: `custom.inspect_function` → `CustomSignature`.

| Element | Meaning |
|---|---|
| name starts `plot_` **and** takes `ax` | a plot type (`is_plot_type`), listed in every Chart grid |
| parameters without a default (not `ax`/`context`) | **data slots** (`data_params`). The first is the plotted measure; the others are measure pickers under Data (`spec.custom.inputs`) |
| parameters with a default | **options** (`OptionInfo`): bool → toggle, int → integer, float → number, `Literal[...]` → choice, str → text, `Optional[X]` nullable. Other types are `hidden_options` (default kept, logged) |
| `context` | optional `PlotContext`; `context.label("y")` names the slot's variable |
| `plot_x.accepts = {"shapes": [...], "needs_sample": bool}` | optional plain attribute (not a decorator, so the file imports without scistack) narrowing where it is offered |
| docstring first line / name | description / label (`plot_rain_cloud` → "Rain cloud") |

A `plot_` function **without** `ax` is a figure-level pipeline endpoint: it still
opens only from its canvas node and is not in the grid (decision 4). Its value
columns keep the variable's name (as `for_each` passes them, `test_custom_parity`).

**The value column is named after the PARAMETER** (`y["y"]`) for a plot type,
so one function works on every variable. A schema key named like a parameter
is refused (`prepare`).

## Owners

| Concept | Owner | Consumers |
|---|---|---|
| What a signature declares | `custom.inspect_function` | grid, prepare, codegen, GUI hooks section |
| Availability of a user type | `custom.plot_type_problem` (entries: `plot_type_entries`) | `capability.capabilities(plot_types=)`, presets `_fit_plot_type` |
| One kind list (built-ins + types) | `capability.capabilities(..., plot_types=)` | GUI: `plot_service.capability_report` (the only GUI caller for built-in specs), `custom_capabilities` |
| Finding a type by name (exact, else a unique bare-name match, else none) | `custom.find_plot_type` | `plot_type_call` (scripts), presets, `scistackplotdb._check_plot_type`, GUI `plot_types.find` |
| Option values vs today's function | `custom.option_values` | `prepare` (passes), `custom_capabilities` (`option_values`, `option_notes`) |
| A script's call | `custom.plot_type_call` (`render(data, spec, plot_types=[fn])`; `data` may be a source, a table, or `{variable: table}`) | `render_all`, generated endpoints |
| The project's plot types | `scistack_gui/project/plot_types.py` (`plot_type_signatures`, `plot_type_hashes`, `find`) | grid, presets, saved plots, sidebar partition |
| Save data | `custom.plot_type_data` (one table per slot, figure/panel keys as columns) | `custom_plot_service.save_data` |
| The pipeline endpoint | `scistackplotdb.generate_plot_type_endpoint` | `custom_plot_service.generate_code` → Export code / Add to pipeline |
| "New plot type" text | `custom.template_source` | `plot_code_service.new_file` |

## Spec

`kind="custom"`, `PlotSpec.custom = CustomPlot(function, as_table, inputs, node,
options)`. `inputs` = slots after the first; `options` = values the user set
(JSON scalars). `node` is used only by figure-level functions.

- **Presets**: `custom` and `hooks` are TEMPLATE (they travel to any variable).
  `_settle_custom` drops a `custom` beside a built-in kind; a pre-2026-12-02
  preset with kind custom and no function falls back with a note.
  `_fit_plot_type` checks the target with `plot_types`.
- **Saved plots**: keyed by variable like any plot. The envelope's
  `plot_type = {function, hash}` (`save_plot(plot_type_hash=)`); opening with
  `plot_type_hashes=` renames a moved type, notes a missing one, and adds a
  `code_changed` note (never frozen: only today's code runs).

## GUI routing

`custom_plot_service.build_call`: a registered plot type binds from the spec
(`_plot_type_call`; an unchosen slot is not refused there, so the report with
its slot pickers still reaches the panel, and `prepare` names it); anything
else is figure-level and reads its node (`_node_call`). Opening a plot type's
node seeds a variable figure (`_seed_plot_type`): first slot's variable, type
selected, other slots from the edges, no node recorded.

The tile model is the backend's: a type's entry carries `id`
(`custom:<fn>`), `selected`, and the `custom` patch; `kindTiles.applyTile`
sets `custom` (keeping options when the same type is clicked) and a built-in
tile clears it.

Plot types and hook candidates are off the sidebar palette
(`get_registry().sidebar_functions`) but stay in `functions`.

## The pipeline

**A saved plot on the canvas (2026-12-03)** uses the variable-agnostic
generator instead (`custom_plot_service.generate_pipeline_code` →
`scistackplotdb.generate_figure_endpoint`, each slot an input, the type imported
at module level): one function per saved plot, drawing whatever each instance
is fed. What follows is "Export code".

Export code / Add to pipeline embed the spec (variant rows removed: the
`for_each` input's `Variant(...)` pins the data) and call
`scistackplot.render(tables, spec, plot_types=[fn])`, rebuilding each slot's
table with its factors and schema levels. The plot type is imported at
MODULE level above the generated `def`, because `scicanonicalhash` recurses
through module globals only: editing the type marks the endpoint stale.
Refused (with the reason): several variant rows, grouping variables.
Iteration keys come from `endpoint.endpoint_iterate_keys` (shared with the
built-in `generate_endpoint`): a field factor (`ColName` of a several-column
variable) is never a `for_each` key; narrowed by the filters to one column it
is no fan-out (the endpoint melts the record's fields itself), and several
columns are refused (`EndpointExportError`; `PlotTypeExportError` is one).
Before 2026-12-03 both generators wrote `ColName=[]` and every run failed.
Tests: `scistackplotdb/tests/test_endpoint_field_factors.py`.
Parity: `scistackplotdb/tests/test_plot_type_endpoint.py`.

## Preview

A plot type's preview (and any figure the hooks finish) is the finished
matplotlib figure converted to plotly (`render.mpl_plotly.to_plotly`, every
artist mapped through display coordinates) when EVERY artist converts;
otherwise the exact-file PNG with `unconverted` naming what could not
(`custom.preview_payload(interactive=)`). Lossless or image, never a preview
that silently differs from the file. Tests: `scistackplot/tests/test_mpl_plotly.py`.
`custom.measuring()` keeps autosize's trial layouts from calling the function.

## Not done

MATLAB plot types; variant pins for secondary slots in the intent store;
grouping variables and several variant rows in exported plot-type endpoints;
user types reading the Statistics group (a later `context.summary`).
