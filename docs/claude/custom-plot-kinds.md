# Custom plots: your own `plot_` function, on the canvas and in Plot Studio

*Rewritten 2026-12-15 (plan `.claude/plan-custom-plot-fidelity.md`), replacing
"plot types". Figure hooks have their own doc: `figure-hooks.md`. Read this
before touching `scidb/run/figure_preview.py`,
`scistack_gui/services/{custom_plot_service,node_figure_service}.py` or
`frontend/src/components/NodeFigure/`.*

## The rule (user decision, 2026-12-15)

| | Built-in plot | Custom plot |
|---|---|---|
| Opened from | a variable (right-click) | its `plot_` node on the canvas, even with one input |
| Configured by | Plot Studio | the function's code and its node |
| Plot Studio is | the editor | a **viewer**: choose the figure, Redraw, Copy, Save as, Open code |

A `plot_` function makes its own figure and returns it. One whose `ax` is
required (a former "plot type", called once per panel) is refused with the fix
(`custom_plot_service.RETIRED`), kept off the palette
(`project/plot_types.needs_ax`, THE rule), and a saved plot or preset that
used one still opens and says the same. `ax=None` is fine.

## How the viewer draws: the run's own path, stopped before saving

`scidb.preview_figure(steps, show=, index=)` (`run/figure_preview.py`) runs the
node's compiled steps through `for_each` with `RunContext.preview` set:

1. Every step and every `EachOf` alternative is prepared, so every figure the
   node draws is listed (`FigurePreview.figures`): several variables on one
   input are one set of figures per variable.
2. Only the chosen figure's combination executes, in the ordinary wrapper
   (`foreach_load._make_plot_wrapper`): same data, `context`, hooks, size.
3. `show(figure)` gets the finished figure in place of `savefig`. The run stops
   before its recorder starts, so there is no record, file or run row.

The steps come from `execution_service.compile_node`, the one node compile a
pipeline run also uses (`claim=False`: no wiring is claimed). So there is no
second description of what the node would do, and
`test_plot_node_runs.py` compares the viewer's files with Run's, pixel for pixel.

- The image is at the figure's own size (read off the PNG, so a tight bounding
  box is right); a plotly figure stays interactive; a file the function saved
  itself is shown if a browser can.
- The function's exception comes back with its traceback from the function's
  own file on.
- Cost: each draw loads the node's inputs again. No cache yet.

## Where Run saves it: the Output section (2026-12-16)

The node's panel has an **Output** section: the figure's name, its file
(placeholder: the default template) and the folder it goes under (Paths >
Output folder; `plots` when unset). The viewer shows the resulting path.
Nothing has to be filled in. Plot Studio only displays; **Run** saves.

- `pathoutput_inputs.figure_output` is THE reading of the setting, for the run,
  the panel (`data.figure_output`) and the MATLAB command. The rules are
  scidb's (`plotting-leaf-nodes.md`).
- The setting is stored as before (`pathOutputs` / `pathOutputNames`), under
  `figure_path` unless the function has an argument for it. With exactly one
  unfilled argument (an older `filename`) it fills that one.
- A placed node's first Run re-keys it (`node-identity.md`). The canvas holds
  the old id until it refreshes, so Plot Studio follows
  `pipeline_store.resolve_node_redirect`.

## A `plot_` node runs without an output line

Its figure is recorded into an implicit type (`figure_identity.figure_type`),
which nobody draws. `execution_service.with_implicit_figure` gives a Python
`plot_` node that output in the three places that ask (targets, "why can't it
run", the canvas colour). Until 2026-12-15 nothing did, and a `plot_` node
placed by hand could not run at all: refused without a line, and refused by
scidb with one. `BaseVariable.get_subclass_by_name` makes the type in a new
process; before, a finished node was red after a restart.

## Saved plots on the canvas are different

A node running a saved plot's GENERATED function opens as the plot's shared
look in Plot Studio (`_seed_instance`), not in the viewer. The frontend asks
once (`PlotNodeGate` → `plot_describe_function`): `node_figure` in the reply
means viewer. With several variables on an input, the look opens on the first
(`node_wiring`, with a note).

## Owners

| Concept | Owner |
|---|---|
| Which figures a node draws, drawing one | `scidb.run.figure_preview` |
| Compiling a node into steps | `execution_service.compile_node` |
| Writing a returned figure | `foreach_load.save_figure` (runs, Save as) |
| A figure as a panel's JSON | `scistackplot.figure_payload` |
| Which function a node runs, and whether it opens | `custom_plot_service.node_function`, `drawable_function` |
| Needs `ax` | `scistack_gui/project/plot_types.needs_ax` |
| "New plot function" text | `scidb.plot_function_template` |
| Opening a source file in VS Code | `extension/src/revealInEditor.ts` |

## Still in the library: `ax` functions from scripts

`scistackplot.render(data, spec, plot_types=[fn])` and
`scistackplotdb.generate_plot_type_endpoint` still work; only the GUI stopped
offering them. The rest of this file is about those.

### The contract: the signature is the declaration

One owner reads it: `custom.inspect_function` → `CustomSignature`.

| Element | Meaning |
|---|---|
| name starts `plot_` **and** takes `ax` | a plot type (`is_plot_type`), a plot type |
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

### Exported endpoints (`generate_plot_type_endpoint`)

The generated code embeds the spec (variant rows removed: the
`for_each` input's `Variant(...)` pins the data) and calls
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
