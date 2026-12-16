# Plan: Plot Studio renders custom plots; the code configures them

Status: all stages implemented 2026-12-15.

Built differently from the text below:
- Stage 2: a saved plot's generated function follows before hooks without being
  regenerated (it draws through scistackplot, which reads the shared style), so
  there is no `context.rc` and no "regenerate" warning.
- Stage 3 also fixed two faults it depended on: a `plot_` node placed on the
  canvas could not run (no output line possible), and a finished one showed red
  after a server restart.
- Stage 4: the library keeps `render(plot_types=)`; only the GUI dropped it.
What was built is described in docs/claude/custom-plot-kinds.md and figure-hooks.md.
Background: `docs/claude/custom-plot-kinds.md`, `docs/claude/figure-hooks.md`.

## The rule

- **Built-in plot**: opened from a variable. Plot Studio configures and draws it.
- **Custom plot**: a `plot_` function on the canvas. The code and the node
  configure it. Plot Studio only shows the result.

| Question | Owner |
|---|---|
| Which variables, parameters, columns | the node's edges |
| Which keys get one figure each, filters, table or value inputs | the node's run settings |
| Marks, panels, axes, legend, labels, size | the function |
| House style (fonts, colours, sizes) | the figure hooks |
| Which of the resulting figures is on screen | Plot Studio |

## Decisions (user, 2026-12-15)

1. Custom functions are canvas-only, including one-input ones. Several
   variables on one input is an `EachOf`: one node, one set of figures each.
2. For built-in plots, a text size pinned in Plot Studio beats a "before" hook.
3. The function's own figure size is used everywhere.
4. Plot Studio is a renderer for custom functions (proposed by the user).
5. `ax` plot types leave the GUI; none are in use.
6. The variable's name is part of the file name when one input has several.

## Stage 0: hooks on custom previews (done)

Both preview routes go through `figure_finish.preview_fields`.
Tests: `test_plot_types_and_hooks.py`.

## Stage 1: several variables on one input (done)

Confirmed by running it: two variables, or two values of a parameter, on one
input wrote the same file without a warning. Each `EachOf` alternative is its
own `for_each` call, so the collision guard (one call) could not see it.

- `{param}` in a `PathOutput` template is that input's variable name or value.
- With several alternatives and no `{param}`, `_<name>` goes before the extension.
- Owner: `foreach_prepare._name_inputs_in_paths`, for Python `for_each`.
- Upstream variants are unchanged: two that share a path are still refused,
  with the placeholder to add.
- Not covered: MATLAB's own `EachOf` expansion (`+scidb/for_each.m`), and
  `EachOf` on `where=` or on PathInputs.

Plot Studio still refuses a node with several variables on one input
(`node_wiring`). Stage 3 replaces that code.

Column names are not a concern: by default a function receives values, not a
table. Only "pass as table" inputs have a column named after the variable.

Several variables on each of two inputs gives every combination, not pairs.

## Stage 2: hooks that run before drawing

```toml
[[figure_hooks]]
function = "apply_branding.set_default_font_and_text_color"
when = "before"                 # default "after", so existing entries keep working
font_dir = "{root}/branding/fonts"
```

A "before" hook needs no `fig`; it sets `plt.rcParams`. The user's function
needs `Path(font_dir)` inside, because config values arrive as text.

`scidb.figure_hooks.before_settings(hooks, info) -> dict` runs the hooks inside
`plt.rc_context()` and returns the keys they set. It records writes rather than
comparing before and after, so choosing a value equal to the default counts.

**Custom functions:** matplotlib defaults, then "before" hooks, then the
function's code, then "after" hooks. `_make_plot_wrapper` applies this, so
pipeline runs and Plot Studio cannot differ. A personal `matplotlibrc` stops
affecting these figures, which may change some existing ones.

**Built-in plots:** Plot Studio defaults, then "before" hooks, then sizes pinned
in Plot Studio, then "after" hooks. `scistackplot.text.paper` owns the merge.
- `apply_paper_axes` and the `PAPER.text` / `PAPER.axis_line` uses in
  `render/mpl.py` must read the merged settings, or they repaint axes black.
- Generated code opens its own `rc_context` with literals. It will declare
  `context=None` and merge `context.rc` between defaults and pinned sizes.
  Functions generated earlier need regenerating; warn when one runs.

Identity: "before" hooks join `hooks_digest`. An "after"-only list must keep its
digest, or every existing figure becomes outdated.
`plot_x.figure_hooks = False` skips both phases.
Known limit: built-in mark colours come from `[colors]`, not rcParams.
Log one INFO line per figure: each hook, the keys it set, what overrode them.

Tests: same fonts, colours and sizes from preview, Save and a run; rcParams
restored, including after an exception; pinned size wins; digest stability.

## Stage 3: Plot Studio as the renderer

**One path.** scidb gains a way to run a `plot_` step for one location and return
the finished figure, with nothing recorded or written. It uses the same input
loading, `_make_plot_wrapper` call and hooks as a run. Plot Studio stops binding
inputs itself (`node_wiring`, `_node_call`, `prepare`) for canvas functions.
First task: check how cleanly `for_each`'s prepare step can be used for a single
location. If it can't, revisit this stage before building on it.

**What the window has:**
- the image, at the function's own size, as PNG
- a figure picker: location, variable (for `EachOf`), parameter values, variants
- Redraw, Save as, Copy, and the function's error with its traceback
- what produced the figure: inputs, parameter values, hooks applied, size
- buttons to open the function's code and the node's settings

**What it loses for custom functions:** the Data, Structure, Chart, Statistics
and Appearance settings, saved plots and presets. The node and the code already
are the saved plot. No "Interactive" toggle: the conversion to Plotly can
substitute fonts. A function that returns a plotly figure stays interactive.

Run already records and saves figures, so Export code and Add to pipeline are
not needed here.

Image previews also become the default for built-in plots finished by hooks.

Tests: Plot Studio's figure equals the run's figure (size, fonts, colours,
data); an `EachOf` node lists every variable's figures; rewiring and code edits
show on the next draw; nothing is recorded by a preview.

## Stage 4: retire `ax` plot types from the GUI

Functions that take `ax` exist so that Plot Studio can supply panels, grouping,
legend and options. Under the rule above, the function does that itself.

- Remove them from the variable's Chart grid, with the options controls and the
  extra-input pickers.
- "New plot function" writes a function that returns a figure, with parameters
  and no `ax`.
- A `plot_` function that takes `ax` is refused on the canvas with the fix:
  create the figure inside and return it.
- Saved plots that use one still open, read-only, with the same message.
- Delete the unused code only after a release without it, and after checking
  scripts that call `render(plot_types=[...])`.

Cost: a custom mark can no longer borrow Plot Studio's panels, grouping, legend,
averaging, project colours and display names. This reverses much of `.claude/plan-plot-types-first-class.md`.

## Order

1, 2, 3, 4. Stage 1's filename check protects files in ordinary runs, so it goes
first. Stage 3 relies on Stage 2's wrapper. Stage 4 only after 3 works.
