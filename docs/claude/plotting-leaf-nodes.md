# Endpoint leaf nodes: `plot_` and `stat_` functions, and drafts

Plots and statistics are the **leaf nodes** of a processing pipeline: they
consume saved variables and emit a figure or a statistical result rather than
data to process further. scidb gives both first-class support so they
participate in the same `for_each` iteration, aggregation auto-split, lineage,
and `skip_computed` machinery as any other step. Design decisions: D2–D5 in
[endpoints-viz-and-stats-design.md](endpoints-viz-and-stats-design.md).

Detection is by name prefix (`foreach.py` Steps 1.55/1.56): `plot_*` is a
plotting leaf, `stat_*` a statistics leaf.

## Record by default; `save=False` for a draft

Endpoints record like every other function: outputs are saved as queryable
records with full provenance, and `skip_computed` works. There is no separate
endpoint flag. `save=` is the one owner of whether a run writes to the database.

`for_each(..., save=False)`, and `Pipeline.show()` / **👁 Show** which use it, make a
**draft**: nothing is written (no records, no lineage, no graph), and the in-memory
result table is still returned. A `plot_` figure IS still rendered to its path, while
a `stat_` result is pretty-printed to the console and any `PathOutput` resolves to
`None` (so e.g. csv-stats' `filename=None` contract disables its PDF report).

- Drafts never skip (`skip_computed` has no record to gate against).
- Drafts leave no record to promote: recording means running again.

A `finalized=` flag used to choose between these, with draft as the default. It was
removed on 2026-11-03. Because `for_each` takes unknown keywords as iteration keys, a
stale `finalized=` argument raises `TypeError` (`scifor.options.REMOVED_OPTIONS`)
instead of silently becoming an iteration key.

## Plotting leaves (`plot_`)

A `plot_` function returns its figure; scidb names the file and saves it
(2026-12-16, plan `.claude/plan-figure-path-not-an-argument.md`). It declares **no output variable** (2026-12-03): scidb
records the figure into an implicit type per name (`figure_type(name)`), loaded
with `scidb.load_figure(name, **location)`; passing `outputs=` raises `TypeError`
naming the fix (`display-only-parameters.md`). On the canvas the node needs no
output line either (`custom-plot-kinds.md`):

```python
def plot_timeseries(signal, subject=None, signal_limits=None):
    fig, ax = plt.subplots()
    ax.plot(signal)
    return fig            # framework saves + closes it

for_each(
    plot_timeseries,
    inputs={"signal": RawSignal},
    share_limits={"signal": ["subject"]},
    subject=["1", "2"], trial=["1", "2", "3"],
)

load_figure("timeseries", subject="1", trial="2").data
# -> "plots/timeseries/RawSignal_1_2.png"
```

### Where the file goes

| Stated | What happens |
|---|---|
| nothing | `figure_identity.DEFAULT_FIGURE_TEMPLATE`, `{name}/{auto}.png`, named after the function (`default_output_name`) |
| `PathOutput` for an argument the function has (`filename`) | the function receives the path, as before; its ids do not change |
| `PathOutput` under any other key | used only to save. Its key becomes `FIGURE_PATH_PARAM` (`figure_path`), so the spelling is not part of call identity |

- **One owner**: `figure_identity.with_figure_path(fn, inputs, filled)` decides
  which row applies, for `for_each`, the viewer and the MATLAB bridge;
  `foreach_prepare.settle_figure_template` finishes the template.
- **`{auto}`** is everything that tells two figures of one function apart:
  input variables, constants (`color-red`; display-only text is not one), the
  iterated column, the iterated keys. The same call always gives the same name.
  `{variant}` (a digest) is appended only when two upstream variants would
  share a file; write `{low_hz}` in a template for a readable one.
- **The root folder** is `[outputs] folder` in scistack.toml, and `plots/` when
  that is unset (`scifor.project.outputs.under_plot_folder`). The default is for
  figures only: another output file may be read back by a later `PathInput`.
  An absolute template is never moved; `plots/x.png` is not nested twice.
- **A changed file, folder or a deleted file is drawn again by the next run**
  (`foreach_prepare._figure_file_missing`). The path is not part of which figure
  it is, so `skip_computed` alone would call it up to date and write nothing.
  The canvas stays green meanwhile: colour reads the database, not the disk. A
  function that saves its own file somewhere else is redrawn by every run.
- **File types** (2026-12-17): `PathOutput(..., formats=["png", "svg", "eps"])`,
  the checkboxes in a node's Output section (blob key `pathOutputFormats`, the
  same statement as the path and name). The function draws once and
  `save_figure` writes one file per type. Owners: `scifor.PathOutput.files` (which
  files a path has; the types replace the template's extension, and PNG comes
  first) and `figure_identity.artifact_files` (which files a recorded figure
  has). The record keeps the first file's path; each file is stamped, and the
  stamp's `files` names them all (`inspect.report` `other_files`). Types are not
  identity. `_figure_file_missing` draws again when one is missing, so adding a
  type redraws and removing one leaves the old files. None chosen: the
  template's own extension, so `.pdf` still works. A function that saves its own
  file fails when asked for two or more types: only the returned figure can be
  written twice. MATLAB exports them in `plot_endpoint_call`
  (`prep["more_figure_formats"]`).
- **No guessing**: with a required argument unfilled the run is refused
  (`UnfilledPlotArgumentError`, blamed on the setup) and names it. It may be
  data the user forgot to connect.
- **Two input variables, one figure name** are two current figures: the
  variant key of a `Figure_…` record counts its input variables
  (`figure_inputs` in `scidb_record_variant()`, so any SQL client sees it).
  `load_figure("timeseries", signal=RawSignal)` says which; an ambiguous call
  returns a list.

- **Figure wrapper** (`_make_plot_wrapper`): saves the returned Figure to the
  resolved `PathOutput` path (`fig.savefig`), **closes** it (bounds memory
  across combos), and returns the path **string** — which in record mode flows
  through the normal lineage + save path as a queryable `VARCHAR` record. A
  `str`/`Path` return passes through (fn saved it itself). The path is dropped
  from the call when the function does not take it.
- **`context`**: a `plot_` function that declares a `context` parameter receives
  a `scidb.figure_hooks.FigureInfo` whose `inputs` is `{param: variable}` as scidb
  resolved the edges — how a generated function draws whatever its instance is
  fed (`scistackplotdb.figure_endpoint`).
- **Display-only text**: `plot_x.display_params = ("title",)` keeps a title out
  of the call id and the branch params; editing it replaces that named figure.
- **`share_limits={"input": [keys_to_hold_fixed]}`** — scifor prepass giving
  every combo in a group a shared `{input}_limits=(min, max)` kwarg (only
  injected if the signature accepts it). General, not plot-specific.
- Faceting is deliberately NOT framework work (D2): non-iterated schema keys
  arrive as DataFrame columns, which is exactly seaborn's faceting contract.

## Statistics leaves (`stat_`)

A `stat_` function returns a **dict** (e.g. a csv-stats result) or a ready
JSON **string**; anything else raises `TypeError`. The wrapper
(`_make_stat_wrapper`) normalizes numpy values, **strips the top-level
`"date"` key** (csv-stats stamps a wall-clock timestamp; identical reruns
must store identical bytes — the DB save timestamp is the time authority),
and stores a canonical JSON string as the record data.

```python
class StepLengthTTest(BaseVariable):
    pass

def stat_step_length(df, filename):
    from csvstats.ttest import ttest_dep
    return ttest_dep(df, "session", "StepLength",
                     repeated_measures_column="subject", filename=filename)

for_each(stat_step_length,
         inputs={"df": StepLength,
                 "filename": PathOutput("reports/step_length_ttest.pdf", name="step_length_ttest")},
         outputs=[StepLengthTTest])   # no iteration kwargs: grand aggregation fans in
```

- **`as_table` defaults ON for `stat_`**: statistics need the long-format
  table — schema keys (subject, session, …) as ordinary columns, which is
  exactly csv-stats' `group_column`/`repeated_measures_column` contract.
  An explicit user `as_table` (including `False`) is respected.
- **`PathOutput` is OPTIONAL for `stat_`** (unlike `plot_`): the record is
  the deliverable; the PDF report is a sidecar. In record mode the resolved
  path passes through to the fn (hand it to csv-stats' `filename=`) and is
  embedded as `"report_path"` in the stored JSON so the artifact is
  discoverable from the record. In draft mode it resolves to `None`.
- **No csv-stats dependency in scidb**: the integration is convention-level —
  any dict works. csv-stats (import path `csvstats`) is the recommended
  companion; its results are exercised in an `importorskip` test.
- **Variant auto-split composes** (D1): a `stat_` over an input with multiple
  upstream branch_param variants runs **one test per variant group**, each
  record carrying its group's branch_params — multiverse comparison in one
  call. Family-wise p-value correction remains a second-stage step consuming
  `TTestResult.load(as_df=True)` (results are ordinary data).

## Artifact provenance stamping (D4)

Every endpoint artifact gets an embedded JSON provenance blob
(`scidb/artifact_stamp.py`; `read_artifact_stamp` / `stamp_artifact` exported):
the artifact's own `record_id`, producing `function`, consumed input
record_ids per param (`inputs`), the row's `schema` combo, `database` name,
and `timestamp`. `picture` is what is drawn, to tell
whether a redraw changed it ([run-report.md](run-report.md)). **Drafts embed the full blob with `draft: true` in place of
the record_id** — a draft figure on disk is fully traceable to its exact
input records. `stat_` PDF reports (the `report_path` artifact) are stamped
identically; `stat_` drafts resolve PathOutput to None, so they have no
artifact.

- Formats (all stdlib-only): PNG `tEXt` chunk, SVG `<metadata>` element,
  PDF **incremental update** (original bytes untouched; classic-xref
  producers — reportlab and matplotlib both qualify). Anything else, or a
  parse failure, falls back to a `<artifact>.provenance.json` **sidecar**
  (embedded metadata travels with the file; a sidecar can be left behind by
  a copy — it is strictly the fallback).
- Stamping lives in the scidb save phase (record mode: inside
  `_save_results`, where the record_id exists; draft mode: in
  `_for_each_save_resolved`), never in the renderer — so MATLAB-rendered
  figures (stage 4) inherit it for free. Failures warn and continue.

## PathOutput branch_param placeholders (per-group artifact paths)

`PathOutput` templates may reference branch_params with the same `{}` syntax
as schema keys, so each variant group writes its OWN file:

```python
PathOutput("plots/{subject}_{low_hz}.png")            # bare name, suffix-matched
PathOutput("plots/{subject}_{bandpass.low_hz}.png")   # namespaced
PathOutput("plots/{subject}_{variant}.png")           # 8-char group digest
```

- Bare names follow the `Variant()`/`branch_param()` matching contract
  (suffix match; ambiguity across two namespaced keys → hard error; a key
  with conflicting values across this call's inputs → hard error).
  `{variant}` digests the group's canonical signature — stable across runs,
  defined even with zero variants.
- Mechanics (NOTE 3, zero scifor changes): `PathOutput.resolve` is a literal
  `str.replace` per combo key, so scidb injects per-group values into the
  expanded combos at Step 12 / rid expansion, and strips those keys before
  save/introspect (they never become branch_params or result columns). An
  unmatched placeholder warns and leaves the literal `{name}` in the path.
- **Collision guard**: when one resolved path is shared by combos that agree
  on schema identity but differ in variant identity, for_each raises BEFORE
  anything renders, naming the differing branch_param and the one-line fix.
  Schema-key-omission collisions (e.g. a template without `{trial}`) are
  deliberately not errors — pre-existing overwrite behavior. `{ColName}`
  templates are covered (the for_columns axis is concrete before prepare).
  Editing a template changes the call's `__inputs` identity → endpoints
  re-render once. Tests: `scidb/tests/test_pathoutput_variants.py`.

## MATLAB path (D7)

Everything above works from MATLAB with the same shape — the policy,
normalization, save suppression, stamping, placeholder resolution, and
collision guard all run Python-side (prepare/save), so correctness lives in
one place. MATLAB specifics:

```matlab
scidb.for_each(@plot_timeseries, ...
    struct('signal', RawSignal(), ...
           'filename', scifor.PathOutput("plots/{subject}_{low_hz}.png", name="timeseries")), ...
    {PlotFigure()}, subject=["1" "2"], trial=["1" "2" "3"]);
```

- A MATLAB `plot_` step still lists its output (`{PlotFigure()}`): only the
  Python path records into the implicit per-name type. The name still reaches
  every id through the bridge (`PathOutput.m` requires `name=`).
- Endpoint detection needs a **NAMED** `plot_*`/`stat_*` function handle
  (`func2str(@(x)...)` starts with `@`).
- A `plot_` fn returns a graphics handle → exported via `exportgraphics`
  (`print -dsvg` for `.svg`) to the combo's pre-resolved path and closed
  (the path is left out of the call when `path_is_for_saving_only`, or when
  the function declares fewer arguments);
  or returns a path char (saved it itself). Figure handles never cross the
  bridge — only path strings.
- A `stat_` fn returns a struct (or JSON char) → `jsonencode` → bridge
  `normalize_stat_result`, so MATLAB- and Python-run stats store
  **byte-identical** payloads (cross-language skip_computed works). Draft
  passes `[]` as the report path.
- PathOutput branch_param placeholders are resolved **Python-side** during
  prepare (dotted keys can't be MATLAB struct fields); the finished per-combo
  paths cross the bridge. Pure-MATLAB `scifor.for_each` calls get native
  schema-key + `{ColName}` resolution only.
- `share_limits` (MATLAB port): limits arrive as **trailing positional args**
  in `share_limits` field order — declare `function f(signal, filename,
  signal_limits)`; a fn whose `nargin` has no capacity runs unchanged.
- `scidb.AcrossVariants(X)` mirrors the Python wrapper (builder only; pooling
  happens in Python prepare).

## Deliberately out of scope

- Auto-creating `PathOutput` parent directories (must exist).
- Framework faceting (D2 — delegated to plotting libraries).
- csv-stats' `data_column="_"` all-columns loop (a `for_columns` analog;
  future).

## Reporting

`scidb report db <path> [-o dir]` (or `db.inspect.write_report(dir)`)
collects every endpoint record into a self-contained HTML
report folder — figures grouped by function with variant-labeled captions,
per-test-family stats tables, `stats.csv`, `manifest.json`, and verified
provenance stamps (an overwritten artifact is flagged STALE; `provenance/figure_files.py` is the one
check). Drafts never
appear (no records). See the report row in
[observability-api-design.md](observability-api-design.md).

## Tests

`scidb/tests/test_figure_default_path.py` — every row of the table above.
`scistack-gui/tests/e2e/test_custom_plot_saves_itself_journey.py` — the same in
a browser: place, connect, Run, compare the files, open in Plot Studio.
`scidb/tests/test_plotting.py` — files written + path records queryable,
draft renders-without-recording, `share_limits`, skip_computed.
`scidb/tests/test_stat_leaves.py` — JSON record + date-stripping + numpy
normalization, draft print/no-write, PathOutput None/report_path, return
contract, one-stat-per-variant-group, skip_computed, stale `finalized=` refused,
csv-stats end-to-end (importorskip).
