# Plan: user plot types as first-class as the built-in ones

Status: IMPLEMENTED 2026-12-02 (all stages + the matplotlib → plotly preview layer; plotly → plotly hooks not yet). Hooks have ONE phase (after drawing), not a before-drawing rc phase: see docs/claude/figure-hooks.md. Replaces the node-bound model in
`docs/claude/custom-plot-kinds.md` (plan `.claude/plan-custom-plot-kinds.md`).
Step by step vs Advanced is deliberately ignored here (user, 2026-12-02).

## The problem today

A custom kind is a canvas node, not a plot type:
- It is reached only by right-clicking a `plot_` node. A variable's Chart grid
  never offers it.
- Its inputs are bound by that node's edges (`CustomPlot.node`), so one
  function draws exactly one wiring. To draw another variable you need a
  second node.
- Its data column is named after the variable, so the function body
  hard-codes `df["StepLength"]` and cannot be reused.
- Saved plots are keyed by function name, presets treat it as DATA
  (`_kind_follows_function`), and Export code / Add to pipeline / Save data
  refuse.
- It has no options. Changing a marker size means editing code.

## What a plot type is (vs a processing function)

| | Processing function | Plot type |
|---|---|---|
| Bound to | specific variables, through edges | **no variable**. It names *slots* ("the measure", "an x measure"), and any variable that fits can fill them |
| Produces | data, recorded | marks on an axes. The figure, the file and the provenance belong to the frame |
| Defined by | code + inputs + parameters (identity, re-runs) | code + **shape it accepts** + **its own display options** |
| Options | parameters change results, so they're sweeps/variants | display options with defaults. They are settings, like a built-in's "bin width" |
| Reuse unit | a pipeline/library | a function you'd use on any variable, in any project |

So a plot type defines **only the marks for one panel**. The frame owns
everything else, as it does for the built-ins: data selection, variants,
filters, roles, collapse, facets, ticks, legend, colours, text, size, saving,
stamping. "First-class" means the frame can't tell the two apart except at
the single mark-drawing call.

## The author's interface: a plain function

```python
def plot_raincloud(y, ax, context=None, bandwidth: float = 0.3,
                   show_box: bool = True, side: Literal["left", "right"] = "right"):
    """Half violin, box and jittered points for each group."""
    for level, rows in y.groupby(context.color if context else lambda _: 0):
        x = context.x(level) if context else 0
        ...
```

The signature is the whole declaration. One owner reads it:
`scistackplot.export.custom.inspect_function`.

| Signature element | Meaning | Default behaviour |
|---|---|---|
| name starts `plot_` **and** has `ax` | it is a plot type, listed in every Chart grid | (a `plot_` function with no `ax` stays a figure-level pipeline endpoint, as today) |
| parameters without a default (except `ax`) | **data slots**. The first is the plotted measure (the Variants rows). Any others are extra measures picked in the Data group, like regression's x measure | one slot = works on any single variable |
| parameters with a default | **options**, shown as controls under Chart. The control comes from the annotation or default: bool → toggle, int/float → number, `Literal[...]` → menu, str → text. Anything else isn't shown and keeps its default (logged) | the author's defaults are the defaults |
| `context` | opt-in `PlotContext`: `x(level)`, `color_of(level)`, labels, groups, sample | `None` when called outside the frame |
| docstring first line | the ⓘ text in the grid | — |
| function name | label: `plot_raincloud` → "Raincloud" | — |

**What each data slot receives:** one DataFrame per panel, already through
variants, filters, ITERATE/FACET selection and the inner-collapse chain (the
current `CustomDraw` rules, unchanged). The GROUP keys and the sample key are
columns. **The value column is named after the parameter** (`y["y"]`), not the
variable, so the same code works on every variable. The variable's display
name is `context.label("y")`. With several variables in the Variants rows, a
`Variable` column separates them, as for the built-ins.

**Optional restriction** (the only extra API): a function attribute that
hides the type where it can't apply. The type is still offered everywhere
when the attribute is absent, and a failure shows the function's own error
in the preview (as today).

```python
plot_raincloud.accepts = {"shapes": ["scalar"], "needs_sample": True}
```

It is a plain attribute, not a decorator, so the file imports without
scistack installed (lock-in rule). `available_plots` reads it and gives the
same "why not" reasons as for a built-in.

**The function works with no framework at all:**
```python
fig, ax = plt.subplots()
plot_raincloud(df.rename(columns={"StepLength": "y"}), ax=ax)
```

## The scientist's interface: one Chart grid

- **One list of plot types**, with sections: *Built-in*, *This project*, and one
  per library (`emg_tools`). Each entry is available or greyed out with a
  reason from the same `available_plots` judgment. Built-ins get a `KindInfo`
  descriptor (name, label, description, source, level, options) too, so the
  grid renders one list from one owner.
- **Choosing a user type** keeps every Data/Structure/Appearance setting. Only
  mark-only Statistics settings go away (Show sample, Compare, Difference
  bars), with the reason shown, as today.
- **Options** appear under Chart, each with "reset to default". Values are
  stored in `PlotSpec.custom.options`.
- **Extra slots** (a type with 2+ data parameters) appear in the Data group as
  measure pickers, offered through `joinable_with`, like the x measure.
- **✚ New plot type…** in the grid writes a template function (like the one
  above, runnable as-is) into a folder you choose: project code, or one of
  your libraries. It opens the file in the editor. On save it appears in the
  grid. This is the default way in.
- **Opening a `plot_` node** in Plot Studio (when it takes `ax`) opens its
  first input variable with that type selected and other slots filled from the
  edges. It is a starting point, not a binding: there is no `CustomPlot.node`
  any more.
- Preview: user types show the exact-file PNG, as today. Interactive plotly
  stays built-in-only (it would mean every author writes two renderers).

## Saved plots, presets, versions

- **Saved plots** are keyed by variable, like every other plot. The type is
  part of the spec.
- **Presets**: a user type and its options are TEMPLATE, so "Raincloud,
  bandwidth 0.2" applies to any variable. `_kind_follows_function` is removed.
  `_fit_kind` falls back to the default type, with a note, when the target
  can't take it.
- **Identity** = the qualified function name (`plot_raincloud`, or
  `emg_tools.plot_raincloud` from a library), the same naming as processing
  functions. A missing name is salvaged: if exactly one discovered type has
  that bare name (you moved it into a library), use it, with a note.
  Otherwise use the default type, with a `kind_unavailable` note. Options the
  function no longer has → `unknown_setting`. A wrong type → default value
  (the `restore_spec` policy, no migration).
- **Code changes**: the saved envelope records the type's code hash
  (scicanonicalhash, recursive through helpers). Opening a plot whose type
  code has changed shows a note. It does not freeze, since old code can't be
  run.

## Other projects and other people: no new mechanism

A plot type in a library folder is shared by the existing `.scimodule`
Export/Import. It is found where libraries are found (`libs/` or under
`modules`), and is named `lib.plot_x`. Projects that see the same folder see
the same types (linked, as for library functions). Nothing new to build.

## The pipeline: Add to pipeline / Export code

A figure using a user type exports a `plot_` endpoint whose body calls
`scistackplot.render` with the spec embedded, plus the usual `for_each`
(ITERATE → iteration keys, `PathOutput`, the parity test). Reasons:
- Parity holds by construction: the pipeline uses the same renderer as the
  preview, so there's no second layout implementation to drift.
- The runtime dependency on scistackplot applies only to figures whose author
  already chose a scistack plot type. Built-ins keep literal seaborn.
- Editing the plot type re-renders the endpoint, because function hashes are
  recursive through user callees.

Save data: write each slot's table the type received (the per-call frames
already exist in `CustomDraw`). One CSV per slot.

## Where it lives (NOTE 3 / NOTE 4)

| Concept | Owner | Consumers |
|---|---|---|
| What a signature declares (slots, options, level, accepts) | `scistackplot.export.custom.inspect_function` | grid, prepare, codegen, scaffold |
| The list of plot types, built-in and user, with availability | `scistackplot.model.capability` (`kinds` in the capabilities report) | GUI grid, `_fit_kind`, `render` |
| Name → callable (project / library, bare-name salvage) | `scistackplotdb` kind resolver over the discovered functions | GUI service, `render` from scripts |
| Option values: validation and salvage | `restore_spec` (driven by the signature) | saved plots, presets |
| Template text for "New plot type" | `scistackplot.export.custom.template_source` | GUI scaffold handler, CLI `scistack plot new-type` |
| Plot types are not canvas functions | the GUI function registry's partition (one predicate: `inspect_function(fn).level == "panel"`) | function sidebar, canvas |

Removed: `CustomPlot.node` and edge binding for Plot Studio, "a variable's
Plot Studio never offers custom kinds", saved plots keyed by function name,
`_kind_follows_function`, the refusals in Export code and Save data.
Kept: figure-level (no `ax`) `plot_` functions opened from their node,
unchanged.

## Logging (NOTE 2)

- `[plot-kinds]`: types discovered per source, each one's slots/options/
  accepts, options not shown and why, name collisions.
- `[plot-kind-resolve]`: requested name → resolved callable, salvage path taken.
- `[custom-call]` (exists): add the option values passed and the slot →
  variable map, plus timing per call.
- `[plot-kind-scaffold]`: target folder, file written, function name.

## Tests

- scistackplot: signature → slots/options/controls table. An options round
  trip through `to_dict`/`restore_spec`, including a removed option and a
  wrong-typed value. The value column is named by parameter. `accepts` gates
  `available_plots` with a reason. The scaffolded template renders on a scalar
  and a 1-D table. `PlotSpec(kind=fn)` and `render` in a script.
- scistackplotdb: name resolution for project / library / moved-to-library /
  missing. A preset with a user type applied to another variable. A saved
  plot keyed by variable. The code-hash-changed note.
- scistack-gui integration: capabilities list both sections. A library type
  appears after `.scimodule` import into a second project. Opening a `plot_`
  node seeds the variable, type and slots. The panel-level type is absent
  from the canvas function list.
- Pipeline parity: Add to pipeline for a user type, ITERATE over subject →
  the same figure set (and pixels, at a fixed dpi) as the preview. Editing
  the type marks the endpoint stale.
- One Playwright e2e: pick a user type in the grid, change an option, save,
  reopen.

## Stages (one commit each)

1. scistackplot: `KindInfo` for every type, signature → slots/options,
   parameter-named columns, `options` in the spec, `PlotSpec(kind=callable)`,
   `accepts`. Drop `CustomPlot.node`.
2. scistackplotdb: resolver, saved plots by variable, presets TEMPLATE,
   salvage notes, code-hash note.
3. GUI backend: unified capabilities, registry partition, node → seed,
   scaffold handler.
4. Frontend: sectioned grid, option controls, slot pickers, New plot type.
5. Add to pipeline / Export code / Save data for user types.
6. Figure hooks (see that section).
7. Docs: rewrite `docs/claude/custom-plot-kinds.md`, `docs/gui/visualize.ui.md`,
   a "Write your own plot type" user page, `docs/sharing/libraries*.md`
   (libraries can carry plot types), glossary, manual-testing checklist.

## Out of scope

MATLAB plot types. Interactive (plotly) previews of user types. User types
reading the Statistics group's error-bar choice (a later `context.summary`).
"Duplicate a built-in as my own type" (codegen could seed it later).

## Decisions (user, 2026-12-02)

1. Restriction mechanism: left to Claude. Chosen: the plain `accepts` function
   attribute. It is optional, and the file imports without scistack.
2. Pipeline export embeds the spec and calls `scistackplot.render`.

3. The value column is named after the parameter.
4. Figure-level (no `ax`) functions stay node-only, as today.
5. Add figure hooks (below), in both the GUI and code.

## Figure hooks (post-plot functions)

A **figure hook** is a function that runs on every finished figure, whether
built-in, a user plot type, or a hand-written `plot_` endpoint, before it is
shown or saved. Example: organisation branding.

```python
def apply_branding(fig, context=None, logo_corner: Literal["bottom-right", "top-right"] = "bottom-right",
                   footer: str = "ACME Lab"):
    """Logo, footer and house font."""
    fig.text(0.99, 0.01, footer, ha="right", fontsize=6)
```

### The contract
- **First parameter `fig`**: a matplotlib Figure, already laid out. The hook
  edits it in place (returns None) or returns a Figure to use instead.
  Anything else returned is an error naming the hook.
- **`context`** is optional (the opt-in precedent): `FigureInfo` with the plot
  type / function, the variables, this figure's schema combo, the output path
  (None in a preview), size and dpi, and draft vs record.
- **Parameters with defaults are options**, shown by the same signature reader
  as plot-type options (`scistackplot.export.custom`, consumed by the GUI).
  Calling a hook needs only `fn(fig, **options)` and "does it accept
  context", and that belongs to scidb's runner. They are two concepts with
  one owner each. They are split this way because scidb must not import
  scistackplot, and scistackplot must not import scifor (checked in the
  pyprojects, 2026-12-02).
- Hooks decorate. They must not read data. Plot Studio does not re-autosize
  around what a hook adds, so the docs say to draw in figure coordinates
  inside the margins.

### Which hooks run: one owner, the project config
```toml
[[figure_hooks]]                       # ordered; runs top to bottom
function = "acme_brand.apply_branding" # project or library function, usual naming
footer = "ACME Lab, 2026"              # any option the function declares
```
- Owner of the shape: `scifor.project.figure_hooks`, the same pattern as
  `scifor.project.colors`. It is read live, like `[colors]`.
- Org-wide branding = the hook lives in a library (`.scimodule`), and each
  project lists it. That's one line per project. A per-user list is not in v1.
- **Opting one figure out**: in Plot Studio, the spec field `hooks: bool = True`
  (TEMPLATE, so presets carry it). In code, the function attribute
  `plot_x.figure_hooks = False`. Add to pipeline writes that line when the
  figure had hooks off. No new `for_each` keyword.

### Where hooks run: one runner, every route
Runner: `scidb.figure_hooks.finish(fig, info)`. It loads the config, resolves
names, calls the hooks in order, and logs each hook's time.
- **Pipeline**: scidb's `_make_plot_wrapper` calls it before `savefig`. This
  covers generated endpoints (built-in and user type), hand-written `plot_`
  functions, and drafts (👁 Show).
- **Plot Studio**: preview and Save pass it in through a new
  `finish=` callback on `scistackplot.render` / `write_figure` /
  `preview_payload`. scistackplot stays scistack-agnostic (it takes any
  callable), and the GUI is a consumer only.
- **Scripts**: `scidb.apply_figure_hooks(fig)` for a figure made by hand, or
  `render(source, spec, finish=apply_branding)` with no project at all.
- Not run while autosize measures a layout (the `custom.measuring()` guard).
- Plotly figures (figure-level returns) and MATLAB figures: skipped with a
  visible note. Not in v1.
- **A hook that raises fails that figure loudly**, naming the hook. It is
  never skipped silently, since an unbranded file that looks finished is the
  silent-wrongness case.

### Provenance and staleness
- The artifact stamp gains `hooks: [{function, hash, options}]`.
- A `plot_` call's identity includes the active hooks' names, code hashes and
  options. Changing the branding marks figure endpoints stale and nothing else.
  (This touches `scidb/run/foreach.py`, a hot spot. It's a small addition at
  the existing identity seam, with a test.)

### GUI
- **Appearance → Figure hooks**: the project's ordered list, each with option
  controls built from its signature, plus add (a picker of discovered
  functions whose first parameter is `fig`), remove and reorder. Edits write
  `scistack.toml`, and the section says "applies to every figure in this
  project". It also has an "Apply to this figure" toggle (`spec.hooks`) and
  **✚ New hook…**, which writes a template the same way as New plot type.
- Hook functions are not canvas functions. They use the same registry
  partition as plot types, with the predicate `is_figure_hook(fn)` (first
  parameter `fig`, not `plot_`/`stat_`), owned next to the runner.
- **Preview**: see open question A.

### Logging
`[figure-hooks]`: config read (hooks, options), each hook's resolve, its
time, a returned replacement, and skips (plotly/MATLAB, opted out) with the
reason.

### Tests
- scifor: `[[figure_hooks]]` parse and write round trip. Signature options
  are shared by plot types and hooks.
- scidb: a `for_each` `plot_` run applies hooks in order (checked through
  figure contents, e.g. a text artist). `figure_hooks = False` skips them. A
  raising hook fails the combo with the hook's name. Editing a hook makes the
  endpoint stale, and a re-run re-renders only figures. The stamp lists the
  hooks.
- scistackplot: `finish=` runs after layout and not during autosize.
- GUI integration: preview and Save both carry the hook's text artist. Hooks
  off in the spec skip them. A hook from an imported `.scimodule` library
  works in a second project.

### Stage
This becomes stage 6. Docs become stage 7.

A. (user, 2026-12-02) The preview stays aligned with the exact file. While a
   figure has hooks, it shows the exact-file image. Hooks are matplotlib only
   for now.
   **Future (not this plan):** a matplotlib → plotly conversion layer, so a
   hooked figure can preview interactively, and plotly → plotly hooks for
   plotly figures. Keep the seam ready: `finish=` takes a callable and the
   runner dispatches on the figure type, so a plotly path is a new branch,
   not a redesign.

## Answered questions (kept for the record)

A. Preview while hooks are on. Built-in previews are interactive plotly, and
   a matplotlib hook can't show there. Recommended: when the figure has
   hooks, the preview is the exact-file image (as for user plot types), which
   keeps "the preview is the saved file". The alternative is to stay
   interactive with a "hooks apply on save" badge.

3. Should the value column be named after the parameter (recommended), or
   after the variable as `for_each` does?
4. Figure-level (no `ax`) functions: keep them node-only as today
   (recommended), or also list them in the grid?
