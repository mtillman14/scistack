# Plan: reusable plot instances (one function, many figures, text from the canvas)

*Drafted 2026-12-03; rewritten the same day after the design discussion.
Concept note: `docs/claude/display-only-parameters.md`.*

## Goal

One plotting function, placed on the canvas as many **instances** as needed.
Instances are told apart by their edges and their **name**. Each has its own
input variable and its own title/axis labels from Parameter edges. No
per-instance functions and no output variables:

```
StepLength ─► [plot_my_thing]  name=my_thing     ◄─ title="Step length",     y_label="m"
StepLength ─► [plot_my_thing]  name=my_thing_2   ◄─ title="Step length (L)", y_label="cm"
Cadence    ─► [plot_my_thing]  name=my_thing_3   ◄─ title="Cadence",         y_label="steps/min"
```

Moving between the canvas and Plot Studio is seamless. Plot Studio edits the
shared look, and the canvas owns each instance's data, name and text.

## Decisions (user, 2026-12-03)

- **D1** Aliases are not enough: one variable can need different labels in
  different plots. Per-instance text comes from canvas Parameters.
- **D2** One node per plotting-function **instance**. No paired/zip axis (one
  node fed by 3 variables and 3-valued Parameters would cross to 9 figures).
- **D3** A figure's identity = function + inputs + identity settings + **name**.
  Same everything → same entity.
- **D4** Display text (`title`, `x_label`, `y_label`) is **not** identity:
  editing it replaces that named figure, and never adds a variant.
- **D5** The name lives on `PathOutput`, mirroring `PathInput(template,
  name=...)`: `PathOutput("plots/{name}/{subject}.png", name="my_thing")`.
  The name is the identity and the template is only a location, so moving the
  plots folder or changing machines changes no ids. It is not a `for_each`
  kwarg, because unknown `for_each` kwargs are schema keys.
- **D6** A `plot_` step needs **no output variable**. scidb owns an implicit
  figure record, and the name is the handle for loading it.
- **D7** ONE generated function per saved plot, for **all** chart kinds
  (built-ins included). It holds only the shared look and draws with
  `scistackplot.render` at run time. scidb tells it which variable fed which
  input.
- **D8** GUI default names: the first instance takes the function's bare name
  (`my_thing`), and copies take `my_thing_2`, `my_thing_3`, … (not `_v2`, which
  already means code versions). Renaming = a new figure; old records stay.
- **D9** Plot Studio shows a canvas-wired text field read-only, with "Set on
  the canvas" and a link to the node. Fields: `title`, `x_label`, `y_label`.
- **D10** Copies come from canvas copy/paste (`scope_service.paste_nodes`) and a
  new Plot Studio **Duplicate**, both through `_clone_nodes`.

- **D11 Clean break, no migration code (user, 2026-12-03).** `PathOutput`
  requires `name=` everywhere, exactly like `PathInput` (keyword-only, no
  default), for `plot_` and `stat_` alike, in Python and MATLAB. The name is
  identity wherever a `PathOutput` appears (`to_key()` = the name).
  Consequences, accepted:
  - Every existing `PathOutput(...)` call raises `TypeError` until it is given a
    name. No shim, no fallback, no legacy branch.
  - A `plot_` step no longer takes `outputs=` (one way to record a figure: its
    name). Passing `outputs=` to a `plot_` step is an error naming the fix.
  - Existing figure records keep their old ids; the next run records new ones
    (each figure re-renders once). Nothing converts old records.
  - The error text is the migration guide: it says what to add, with an example.

### What the break touches (grep of `PathOutput(`, 2026-12-03)

| Area | Sites |
|---|---|
| scifor (`pathoutput.py`, tests) | class + 2 test files |
| scidb (`run/`, `provenance/`, tests) | 3 source, 8 tests |
| scimatlab (`+scifor/PathOutput.m`, `+scidb`, bridge, tests) | 5 source, 4 tests |
| scistackplotdb (`endpoint.py`, `source.py`, tests) | 2 source, 5 tests |
| scistack-gui (`domain/edge_resolver.py`, `domain/pathoutput_inputs.py`, `services/execution_service.py`, tests) | 3 source, 2 tests |
| docs (`docs/claude`, `docs/plotting`, `docs/api`) | 8 |

Stage 1 updates all of them in the same change, so the tree never has a
half-named state. `examples/` is checked by grep at that point too.

## Findings this plan rests on (read in code, 2026-12-03)

- **F1** Every direct constant reaches `__branch_params` (`foreach_save`,
  `"{fn}.{param}"`), which is in the latest-collapse key
  (`database._find_record`), so a title change today makes a rival variant.
  `_build_skip_hook` keeps **its own copy** of the constants rule.
- **F2** Generated endpoints are bound to one variable: built-in codegen names
  the column (`y="StepLength"`), chooses code by the variable's shape, and
  hard-codes auto text sizes. The plot-type generator hard-codes
  `measures=["StepLength"]`. `scistackplot.render(data, spec)` already draws every kind.
- **F3** `PathOutput` is outside identity: excluded from `_get_direct_constants`
  ("write bookkeeping"; the input-markers doc says "if output paths ever need to
  fork variants, this is the line to revisit"). `wiring_id` = function +
  input types + **output types** + PathInput names.
- **F4** `place()` finds "the" node by `("functionNode", function_name)`, so
  with several instances a re-save updates an arbitrary one.
- **F5** In the pipeline, `FigureInfo.variables` is never filled
  (`foreach_load._finish_with_hooks`).

## Stage 0: reproduce and measure (diagnostics first, NOTE 2)

Failing integration tests, each with logging at the place it shows up:

1. `scidb/tests/test_figure_identity.py::test_title_change_replaces`: one
   named instance; run; change the title; run → ONE latest figure per location
   (today: two variants).
2. `…::test_two_named_instances_coexist`: same function, same input, two names,
   two titles → two figures, two files.
3. `…::test_plot_without_outputs`: `plot_` with a named `PathOutput` and no
   `outputs=` → recorded, loadable by name, `skip_computed` works.
4. `scistackplotdb/tests/test_endpoint_any_variable.py`: one generated
   function run on `StepLength` and on `Cadence` (built-in kind and plot type)
   → both draw, matching the preview of each (parity).
5. `scistack-gui/tests/test_plot_instances.py`: paste a plot node; check the
   copy's default name, path and the re-save target.
6. Checks (no test yet): how a defaulted `title=None` shows as a canvas
   handle a Parameter can feed (`function-node-input-params.md`); whether the canvas
   tolerates two nodes of one function on the same input; MATLAB
   `+scifor/PathOutput.m` shape.

## Stage 1: scidb identity (NOTE 3: identity is scidb's job)

**1a. Named PathOutput.** `scifor.PathOutput(template, *, name)` (required, D11);
`to_key()` returns the name (path-free, like `PathInput.to_key`). A `{name}`
token in the template resolves to it. MATLAB `+scifor/PathOutput.m` gets the
same required `name`; identity is computed Python-side, so this is a pass-through.

**1b. The figure's identity** (one owner: `scidb/model/figure_identity.py`,
`figure_name(inputs) -> str | None`), consumed by:
- `CallSite` / `call_id`: includes the name.
- `compute_wiring_id`: the name takes the place of output types for an
  output-less `plot_` (two named instances = two canvas nodes).
- `to_config_keys` → record_id: includes the name.
- latest-collapse key (`database._find_record`, `provenance_query.variant_keys_batch`):
  includes the name, so two instances never supersede each other.
- `foreach_save`: name **not** in `__branch_params` (it isn't a variant of anything).

**1c. Display-only parameters** (owner: `scidb/model/display.py`,
`display_params(fn)` reading the plain attribute `fn.display_params`;
`split_constants`), consumed by:
- `_get_direct_constants` → identity constants only (display values stay out of
  `call_id` and `__branch_params`).
- `to_config_keys` → `__display = {name: value}`, so record_id changes and the newer
  record wins the collapse.
- `foreach_save` "constants as direct keys": skip display values.
- `_build_skip_hook`: calls the owner (removes its duplicate rule); a stored
  `__display` that differs → not computed.
- Not folded into `__fn_hash`: display text is per call, and
  `function_hash_for` / `function_sources_for` recompute from `fn` alone.

**1d. Output-less `plot_` steps.** With a named `PathOutput` and no `outputs=`,
scidb records into one implicit figure type it owns (stage 0 picks the storage).
Loading by name goes through a function, e.g. `scidb.load_figure(name, **where)`,
because `load()` kwargs are schema keys. `outputs=` on a `plot_` step is an error (D11).

**1e. Guards.**
- `PathOutput(template)` with no name → `TypeError` from the class itself (D11), with an
  example in the message. `plot_` step with `outputs=` → error naming the fix.
- Two steps in one pipeline with the same function, same inputs and same name →
  error at prepare: "give one a different name".

**Logging:** `[figure]` lines with the name, the display-only params split
out, and a skip-hook `__display` mismatch (stored vs current).

**Tests:** stage 0 tests 1–3 go green. `test_identity_table.py` gets two rows:
"display params" (`record_id` yes, `invocation_id` yes, `call_id` no, `wiring_id` no)
and "PathOutput name" (all yes). "PathOutput template only" stays no. A
`stat_` step with a named `PathOutput` gets the name in its ids too.

## Stage 2: one variable-agnostic generated function (scistackplotdb, scistackplot)

- **Context from scidb:** `FigureInfo` gains `inputs: {param: variable}` (fill
  `variables` too, fixing F5). The plot wrapper passes it as `context` to a
  `plot_` function that declares it (the hook convention). Owner: scidb, which
  resolved the edges.
- **The generated function** (one generator for every kind, generalising
  `generate_plot_type_endpoint`):
  ```python
  def plot_my_thing(y, filename, context=None, title=None, x_label=None, y_label=None):
      spec = fit_shared_look(SHARED_LOOK, variable=context.inputs["y"], table=..., 
                             title=title, x_label=x_label, y_label=y_label)
      return render(tables, spec)
  plot_my_thing.display_params = ("title", "x_label", "y_label")
  ```
  - `SHARED_LOOK` = the saved plot's spec with DATA and VARIABLE_TEXT stripped
    (`scistackplot.model.presets.make_template`, the one owner of that split).
  - `fit_shared_look` = `apply_preset` onto the wired variable (owner of the
    fitting, with its notes logged). Text arguments override `style.*` when not None.
  - Auto text sizes are settled by `render` for the variable actually drawn.
- **Field list owner:** `scistackplot.model.CANVAS_TEXT_FIELDS = ("title",
  "x_label", "y_label")`. Consumers: the generator and the GUI.
- **"Export code"** (readable literal code for scripts) is unchanged. Only the
  pipeline function changes form.
- **Tests:** stage 0 test 4 green; parity preview vs pipeline for each kind on
  two variables; text overrides; `None` → the shared look's own text.

## Stage 3: instances on the canvas and in Plot Studio (GUI)

- **An instance is a node.** Instance-specific: input edges, name (on its
  `PathOutput` binding), display Parameter edges, `pathOutputs` template.
  Shared: the generated function block.
- **Copying (one owner, `_clone_nodes`)**, used by canvas paste and Plot Studio
  **Duplicate**. Afterwards `endpoint_node_service.name_instance(node_id)`
  assigns the next free name (D8). Duplicate keeps the input edge and opens the
  copy in Plot Studio.
- **Default path template:** `…/{name}/…`, so a new name means new files.
- **Re-save targets the node** Plot Studio was opened from (fixes F4).
  Rewriting the shared block makes every instance stale (code hash). From the
  saved-plots rail with several instances: block only, no node settings (logged).
- **Open a node in Plot Studio:** shared look + the node's variable + its wired text
  merged, so the preview matches its file; wired fields read-only (D9).
- **Name editing:** on the node (Inputs → output path row), validated against
  the guard in 1e before saving.
- **Logging:** `[endpoint-node]` lines for name assignment, the re-save target, and
  which fields came from the canvas on open.
- **Tests:** stage 0 test 5 green; Duplicate → `_2` name and distinct path;
  re-save from instance 2 leaves instance 1's node untouched; open-node merge; a
  frontend test for the read-only state.

## Stage 4: docs and manual check

- Update `display-only-parameters.md` (Status), `identity-table.md`,
  `input-markers-colname-pathinput-pathoutput.md` (named PathOutput),
  `plotting-leaf-nodes.md` (no outputs, loading by name), `saved-plots.md`,
  `custom-plot-kinds.md`, `figure-hooks.md` (`context.inputs`).
- ADR in `docs/claude/decisions.md`.
- Manual test: one plot, three instances (two on StepLength), three titles;
  Duplicate from Plot Studio; fix a typo; run → one figure per instance per
  location, distinct files; edit the shared look → all three re-draw.

## Not doing (now)

- A paired/zip axis (D2).
- Names for `stat_` outputs (same mechanism fits later).
- Display-only params on non-plot steps (the mechanism is generic; only codegen
  declares them).
- MATLAB `plot_` functions that are variable-agnostic (MATLAB `PathOutput`
  gets the name, nothing more).

## Risks

- A number-changing param marked display-only would let records silently replace
  valid results. Only codegen sets the attribute; documented rule.
- Name, display split and skip hook must agree forward and backward
  (identity-table test).
- `apply_preset` fitting a shared look onto a variable of another shape may
  drop settings: surfaced as logged notes and shown in Plot Studio on open.
