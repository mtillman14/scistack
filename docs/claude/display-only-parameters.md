# Figure identity: names, display-only text, and instances

*Written 2026-12-03 from a design discussion about reusing one plotting
function across several canvas instances with per-instance titles and labels,
then corrected the same day after the build. Plan:
`.claude/plan-plot-canvas-display-text.md`.*

**Status:** built (stages 0–4, 2026-12-03). `PathOutput` requires `name=`
everywhere; a `plot_` step takes no `outputs=`; saved plots put one
variable-agnostic function on the canvas; Plot Studio opens an instance with its
canvas-set text read-only.

## The rule

A figure's identity = **function + inputs + identity settings + name**.
Two instances that agree on all four are the same entity.

| A figure's fact | Identity? | Changing it… |
|---|---|---|
| function code | yes (`__fn_hash`) | replaces the figure (a newer version) |
| inputs | yes | another figure |
| identity settings (iteration level, filters, ordinary constants) | yes, as a **variant** (`__branch_params`) | a rival variant that coexists |
| **name** (`PathOutput(..., name=)`) | yes, as **which figure** (not a variant) | another figure; old records stay |
| **display text** (`title`, `x_label`, `y_label`) | **no** (record id and invocation id only) | **replaces** that named figure |
| path template (where the file goes) | no | the same figure, written elsewhere |

`scidb/tests/test_identity_table.py` pins the rows (`display params`,
`PathOutput name`, `PathOutput template only`).

## Why a name, not the path or an output variable

- **Not the path:** `PathInput` is identified by its name, never its template,
  so moving data or changing machines changes no id (`identity-layers-pathinput.md`).
  `PathOutput(template, name=...)` mirrors it: `to_key()` is the name.
- **Not a declared output variable:** a `plot_` step declares none. scidb
  records each figure into an implicit type it owns, **one per name**
  (`figure_type("my_thing")` = `Figure_my_thing`, a `FigureRecord` subclass),
  and the name is the handle: `scidb.load_figure("my_thing", subject="01")`.
- **Not a `for_each` kwarg:** unknown `for_each` (and `load`) kwargs are schema
  keys, and "name" is a common column.

### Why one implicit type per name (the storage stage 0 picked)

Two instances of one function on one input differ only by name. A type per name
makes them differ by **output type** too, and output types are already in the
wiring id that every reader (scidb's `call_site_wiring_ids`, the GUI's
`graph_builder.wiring_id`, canvas adoption) computes with one shared recipe. So
two instances are two canvas nodes with no change to the wiring recipe, and they
can never compete in a latest collapse. A `path_outputs` term in the wiring id
was tried first and reverted: the GUI computes wiring ids in a dozen places, and
each would have needed the names threaded through.

## How the name reaches each id

| id | how |
|---|---|
| `call_id` | `CallSite.path_outputs` → `__path_outputs` (only when present) |
| `record_id` | the same config key |
| `invocation_id` | `compute_invocation_id(path_outputs=...)`, stored in `_invocation_path_output` so `invocation_id_is_current`, the expected-invocation predictor and `rename_functions` rebuild it |
| `wiring_id` | through the output type (above) |
| latest collapse | `variant_keys_batch` appends the names (only when present) |
| skip gate | `_find_skip_gate_record(target_path_outputs=...)` |

Backward readers (`pipeline_variants`, `function_variant_configs`,
`config_call_id`, the GUI's `variant_resolver.compute_call_id`) read the names
from `_invocation_path_output` / the binding's `name`, so forward and backward
call ids agree (`test_figure_identity.test_backward_ids_match_forward`).

## Why display text must not be a variant

`load()` defaults to "latest", which keeps the newest record per
`(function_name, branch_params, consumed input locations)` (`variant-space.md` §3),
plus the names. A constant is in `__branch_params`, so as an ordinary constant
a title typo fix would make a second variant whose record describes a file the
new run overwrote.

**What was built:** a display-only constant is

- out of `__constants` (so out of `call_id`) and out of `__branch_params`
  (`_build_upstream_closure` skips it);
- in the config keys as `__display` (so `record_id` moves);
- an invocation **edge** like any constant, marked with the selector
  `{"display": true}` (`scidb.model.display.DISPLAY_SELECTOR`). The edge keeps
  `invocation_id` reproducible from stored edges by every backward reader, and
  the marker is how `invocation_edges_batch` / `stored_invocation_signature`
  put it in their own `display` bucket instead of `constants`.

The skip hook finds the figure by its identity constants and name, then
compares the stored display hashes: a changed title logs
`[figure] … display text changed` and re-draws.

It is not folded into `__fn_hash` the way figure hooks are (`figure-hooks.md`
§ Identity): display text is per call, and `function_hash_for` /
`function_sources_for` recompute the hash from the function alone.

## Owners

| Concept | Owner |
|---|---|
| A PathOutput name's rule and key | `scifor.pathoutput.validate_path_output_name` / `path_output_key` |
| A call's names, the implicit figure type, default and next instance names | `scidb.model.figure_identity` (`path_output_names`, `figure_type`, `default_output_name`, `next_instance_name`) |
| Where a figure goes when its function takes no path | `figure_identity.with_figure_path` (`FIGURE_PATH_PARAM`, `DEFAULT_FIGURE_TEMPLATE`) |
| Which params are display-only | the function's plain attribute `display_params`, read only by `scidb.model.display` |
| Which `StyleOptions` fields the canvas may set | `scistackplot.model.CANVAS_TEXT_FIELDS` |
| Shared look vs per-instance settings | `scistackplot.model.presets.FIELD_CLASSES` (`make_template`) |
| The variable-agnostic generated function | `scistackplotdb.figure_endpoint` (`generate_figure_endpoint`, run-time `draw`) |
| A stated name on a canvas node | the `pathoutput` intent statement (`{"template", "name"}`; shape owner `scidb.provenance.intent.normalize_pathoutput_inputs` / `normalize_pathoutput_names`), blob keys `pathOutputs` + `pathOutputNames` |
| Naming, duplicating and opening instances | `scistack_gui.services.plot_instance_service` |

## Rules

- `PathOutput` requires `name=` everywhere (`plot_` and `stat_`, Python and
  MATLAB), like `PathInput`. Clean break (user, 2026-12-03): no migration code.
  Old figure records keep their old ids; each figure re-renders once.
- A `plot_` step takes no `outputs=` in Python (`TypeError` naming the fix).
  **MATLAB `plot_` steps still list their output** (`{PlotFigure()}`): the
  MATLAB loop collects into its own declared outputs, and changing that could
  not be tested here. The name still reaches every id through the bridge.
- A display-only parameter is still passed to the function.
- **Never use display-only for anything that changes the drawn data.** Only
  generated plot functions declare it.
- Two steps in one pipeline with the same function, same inputs and same
  name are refused at registration (`pipeline._refuse_duplicate_named_step`).
- GUI default names: function name without `plot_`, then `_2`, `_3`, … (`_v2`
  would read as a code version). A node with a template but no stated name is
  named by the function at run time (`default_output_name`).
- A `stat_` step's name is identity (call, record, invocation, collapse) but,
  with a declared output variable, not a separate canvas node: two named
  `stat_` instances on one input are variants of one node (identity table:
  `PathOutput name` → wiring "no").

## The generated function (D7)

```python
PLOT_MY_THING_LOOK = {...}   # make_template(saved spec)

def plot_my_thing(df, filename, context=None, title=None, x_label=None, y_label=None):
    from scistackplotdb.figure_endpoint import draw
    return draw(PLOT_MY_THING_LOOK, {"df": df}, context, fallback={"df": "StepLength"},
                plot_types=(), title=title, x_label=x_label, y_label=y_label)

plot_my_thing.display_params = ("title", "x_label", "y_label")
```

- `context` is a `scidb.figure_hooks.FigureInfo` the plot wrapper passes to a
  `plot_` function that declares it; `FigureInfo.inputs` is `{param: variable}`
  as scidb resolved the edges (and `variables` is now filled, plan F5).
- `draw` builds the long table from the `for_each` frame
  (`table_from_frame`: schema keys as factors, a several-column record melted
  into `ColName`), fits the look with `apply_preset` (its notes logged under
  `[figure]`), lets non-None canvas text override the style, and renders.
- Falls back to the literal function (bound to its variable) for a grouping
  variable, an x variable or several variant rows (`AgnosticExportError`).
- "Export code" (literal code for scripts) is unchanged, minus `outputs=` and
  plus the name.

## GUI (stage 3)

- Placing a saved plot names the first instance (`raw_gait`); canvas paste
  (`scope_service.paste_nodes` → `_clone_nodes(name_instances=True)`) and Plot
  Studio's **Duplicate** (`plot_duplicate_instance`) give copies `_2`, `_3`.
  Duplicate keeps the input edges. Duplicating a whole hypothesis keeps names.
- Re-save targets the node Plot Studio was opened from (`SavedSaveRequest.node_id`,
  F4): the look is rebased onto the saved plot (`plot_instance_service.rebase_save`)
  and canvas-set text is kept out of it. With several instances and no target,
  only the shared block is rewritten (every instance re-draws), logged.
- Opening an instance (`plot_describe_function` → `_seed_instance`): the shared
  look fitted onto the node's variable, the node's wired text merged in, and
  `plot_instance.read_only` listing it; the Labels rows show those read-only
  with "Set on the canvas" (`plotInstance.ts`, tested). There is no link to the
  node yet: the Plot Studio webview cannot select a canvas node.
- The node's Inputs section has a **name** row beside the output path
  (`outputName.ts`); the port reads `→ template (name)`.

## Related

`identity-table.md`, `variant-space.md` §3, `figure-hooks.md`,
`input-markers-colname-pathinput-pathoutput.md` (§ Version keys),
`identity-layers-pathinput.md`, `plotting-leaf-nodes.md`, `plot-presets.md`,
`saved-plots.md`.
