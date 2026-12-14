# Figure hooks: functions that finish every figure

*Written 2026-12-02 with the feature (plan `.claude/plan-plot-types-first-class.md`,
stage 6). Read before touching `scidb/figure_hooks.py`,
`scifor/project/figure_hooks.py`, `scistack_gui/services/figure_finish.py`, or
the `finish=` arguments of `write_figure` / `custom.preview_payload`.*

## What it is

A function whose first parameter is `fig`, listed in the project config, that
runs on **every** finished figure before it is shown or saved: built-in kinds,
user plot types, hand-written `plot_` endpoints, drafts. The use case is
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

## One phase: after drawing (decision 2026-12-02)

The user's model has two phases: rcParams set *before* drawing
(`set_default_font_and_text_color`) and edits *after* (`brand_figure`). Only
the after phase exists, because Plot Studio (`text/paper.py`'s
`figure_rc_params`, `apply_paper_axes`) and exported code (a literal
`rc_context`) pin text and axis colours. A before-drawing rc change would reach
one path and not the other, breaking "the preview is the file". Everything is
done on the finished figure instead (`findobj(Text)` for fonts and colours,
`tick_params`). `scidb.figure_hooks.template_source` is that conversion.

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

## Where it runs

- **Pipeline**: `_make_plot_wrapper` → `_finish_with_hooks` before `savefig`.
  `plot_x.figure_hooks = False` opts a function out (`opted_out`).
- **Plot Studio**: `figure_finish.finisher(spec, purpose, path)` builds
  `finish(fig, resolved)`, passed to `write_figure(finish=)` (Save) and
  `custom.preview_payload(finish=)` (preview). A hooked figure previews as the
  exact-file image (user decision 2026-12-02), including built-ins
  (`plot_service._preview`). `PlotSpec.hooks = False` turns them off for one
  figure (TEMPLATE in presets; written as `figure_hooks = False` by the
  plot-type endpoint generator).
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

## The interactive preview of a hooked figure (2026-12-13)

A hooked figure's preview is the finished matplotlib figure converted to
plotly (`scistackplot/render/mpl_plotly.py`, lossless or the exact-file image).
Two things learned from the user's `brand_figure` (30pt titles, 22pt ticks):

- **Rotated text is placed by the centre of its box.** matplotlib aligns a
  rotated text in the text's own frame (a y title is `ha="center",
  va="bottom"`, so it lies wholly left of its anchor). plotly's
  `xanchor`/`yanchor` are edges of the ROTATED box. Copying ha/va put every y
  title half its thickness right (over the tick labels) and half its length
  up. It was always wrong, and only visible at large sizes. `_annotation` now
  uses `get_window_extent` centre + `center`/`middle` for any rotated text
  (`test_a_rotated_y_title_stays_left_of_its_tick_labels`). The saved file was
  never affected. Unrotated text keeps its ha/va anchors.
- **What a hook does not set stays Plot Studio's.** `brand_figure` sets sizes
  only. Its colours and the Gibson font live in
  `set_default_font_and_text_color` (rcParams, before drawing), which is not a
  hook (see "One phase"). So black text and the default font under that hook
  are expected, not a GUI fault. The preview's font is the browser's for the
  family name (`sans-serif`), the file's is matplotlib's (DejaVu Sans).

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
missing hook, list read/write, new hook file).
