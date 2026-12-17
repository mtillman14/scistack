# Figure hooks: functions that finish every figure

*Written 2026-12-02 with the feature (plan `.claude/plan-plot-types-first-class.md`,
stage 6). Read before touching `scidb/figure_hooks.py`,
`scifor/project/figure_hooks.py`, `scistack_gui/services/figure_finish.py`, or
the `finish=` arguments of `write_figure` / `custom.preview_payload`.*

## What it is

A function whose first parameter is `fig`, listed in the project config, that
runs on **every** finished figure before it is shown or saved: built-in kinds,
hand-written `plot_` endpoints, drafts. The use case is
organisation branding (the user's model: `/workspace/apply_branding.py`).

```toml
[[figure_hooks]]                         # ordered
function = "sralab_brand.apply_branding" # the recorded name (scifor.project.names)
font_dir = "{root}/branding/fonts"       # options = every other key
```

- Edits `fig` in place (returns None) or returns a matplotlib Figure.
  Anything else is a `FigureHookError` naming the hook.
- Optional `context`: `scidb.FigureInfo(drawn_by, variables, inputs, figure_key, path,
  purpose ∈ preview|save|pipeline|script, project_root)`.
- Parameters with defaults are options, shown with scistackplot's controls
  (`inspect_function`), values from the config entry.
- While it runs, `fig` is pyplot's current figure (`_make_current`), so code
  written with `plt.gcf()` / `plt.tight_layout()` (as in the user's
  `brand_figure`) acts on it.

`inputs` (2026-12-03) is `{param: variable}` as scidb resolved a `plot_` step's
edges, and `variables` is now filled from it in the pipeline (it was always
empty there). The same `FigureInfo` is passed to a `plot_` function that
declares a `context` parameter, which is how a generated function draws the
variable its canvas instance is fed (`display-only-parameters.md`).

## Two phases: `when = "before"` and `when = "after"` (2026-12-15)

```toml
[[figure_hooks]]
function = "brand.set_default_font_and_text_color"
when = "before"                          # sets plt.rcParams; "after" is the default
```

- **after**: takes `fig`, edits the finished figure (above).
- **before**: takes no `fig`; whatever it writes to `plt.rcParams` is the style
  figures are drawn with. `before_settings` runs it once per process, records
  the keys it WROTE (a write of the default counts; `backend` is dropped), and
  restores rcParams. A `Path`-annotated parameter gets a `Path`.

**One owner of the style in force: `scistacklog.figures.figure_session`**
(scistackplot and scidb may not import each other, and both depend on
scistacklog). Runs, the canvas viewer and Plot Studio all draw inside it, and
`scistackplot.text.paper` / `textsize` read it where they would pin a colour,
font or size. From weakest to strongest: matplotlib's defaults, Plot Studio's
defaults, before hooks, a text size PINNED in Plot Studio, after hooks (user
decision 2026-12-15).

A saved plot's generated function draws through `scistackplot.render`, so it
follows a changed before hook without being regenerated. Literal "Export code"
keeps the look it was exported with.

## Owners

| Concept | Owner | Consumers |
|---|---|---|
| The `[[figure_hooks]]` grammar, read/write | `scifor.project.figure_hooks` (`normalize`, `hooks_in`, `project_hooks`, `render_figure_hooks_table`, `with_hooks`) | scidb runner, GUI writer (`scistack_gui/project/figure_hooks.write`), `config_file.render` (TABLE_ORDER) |
| What can be a hook | `scidb.figure_hooks.is_figure_hook` | GUI candidates, sidebar partition, `resolve_hooks` |
| Finding and calling hooks | `scidb.figure_hooks` (`resolve_hooks(lookup=)`, `finish`) | scidb `_make_plot_wrapper` (`_finish_with_hooks`), GUI `figure_finish.finisher`, `apply_figure_hooks` (scripts) |
| Hooks in a figure's identity | `figure_hooks.hooks_digest`, folded by `foreach_config._with_hooks` into `_compute_fn_hash` **and** `function_sources_for` | staleness, source store |
| The stamp | `figure_hooks.record_applied`/`applied_for` → `_build_stamp_blob` `hooks` | artifact provenance |
| Option controls | `scistackplot.export.custom.inspect_function` | GUI hooks section |

scidb must not import scistackplot, and scistackplot must not import scifor
(both pyprojects). So calling a hook (`fn(fig, **options)`) is scidb's, and
showing its options is scistackplot's.

## Where it is edited (2026-12-17)

`FigureHooksList` (`PlotStudio/FigureHooksSection.tsx`) is the one editor of the
list. It is shown in the Paths popup (**Plot hooks (all plots)**, linked from a
Python `plot_` node's Output section through `openPaths('hooks')`) and in Plot
Studio, where `FigureHooksSection` adds the per-figure on/off switch.

## Where it runs

- **Pipeline**: `_make_plot_wrapper` → `_finish_with_hooks` before `savefig`.
  `plot_x.figure_hooks = False` opts a function out (`opted_out`).
- **Plot Studio, built-in plots**: `figure_finish.finisher(spec, purpose, path)`
  returns a `Finish` (the after hooks to call, and `rc`, the before settings),
  passed to `write_figure` (Save) and `preview_fields`. `PlotSpec.hooks = False`
  turns both phases off for one figure.
- **Plot Studio, a `plot_` node**: the pipeline path itself
  (`custom-plot-kinds.md`), with `purpose="preview"`.
- **Scripts**: `scidb.apply_figure_hooks(fig, drawn_by=...)`;
  `scistackplot` itself never reads a project (`finish=` is a callable).
- Not during autosize measuring. Plotly figures are skipped with a log note
  (`finish` dispatches on the figure type, so plotly hooks are a new branch later).
- **MATLAB `plot_` steps: never.** The figure is drawn and saved in MATLAB
  (`+scidb/for_each.m` `plot_endpoint_call`). The bridge's prepare calls
  `note_skipped_language(fn, "MATLAB")`, which WARNs once per function per
  process when hooks are listed (reads the config only). Their identity is
  untouched too: a MATLAB function carries its own `source_hash`, which
  `function_hash_for` returns before any fold. MATLAB hooks (a `.m` function
  in `[[figure_hooks]]`) are not built (2026-12-03).
- **skip_computed** compares `_compute_fn_hash(fn)` (hook-folded), the same
  hash the save path stores. It used the bare code hash until 2026-12-03, so
  every hooked figure re-drew on every run
  (`test_skip_computed_skips_hooked_figures_until_a_hook_changes`).

## The preview of a hooked figure is the file's image (2026-12-15)

`figure_finish.preview_fields` asks for an image, not a plotly conversion: the
conversion uses the browser's fonts, and fonts are what hooks are for (an
interactive version of 2026-12-13 looked different from the saved file).
`render/mpl_plotly.py` stays for `preview_payload(interactive=True)`.

## Failure

A hook that raises, or a listed hook that cannot be found, fails that figure
with the hook's name: in the pipeline the combo fails, and in Plot Studio the
preview/save shows the message. A finished-looking file without its branding
is the silent-wrongness case this avoids.

## Identity

`_compute_fn_hash(plot_fn)` = `sha256(own_hash:hooks_digest)[:16]` when hooks
are configured and the function did not opt out. With no hooks, the hash is
unchanged, so existing databases are unaffected. The digest covers each
hook's name, its recursive code hash and its options, so a branding change
marks figure endpoints stale and nothing else.

## Tests

`scidb/tests/test_figure_hooks.py` (pipeline order, opt-out, raising/unknown,
hash fold + read/save agreement, stamp, script, config round trip),
`scistack-gui/tests/test_plot_types_and_hooks.py` (preview + save, spec off,
missing hook, both phases, list read/write, new hook file), `test_plot_custom.py`
(a canvas node), `scistackplot/tests/test_project_style.py` (the style reaches
built-in figures).
