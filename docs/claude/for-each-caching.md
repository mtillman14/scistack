# for_each: which combinations run, and which are skipped

*Rewritten 2026-12-08 (plan: `.claude/plan-rerun-skip-and-ragged-pathinput-combos.md`).
The earlier version described `scihist.for_each`, which no longer exists.*

Two questions decide what a `scidb.for_each` call computes, in this order:

1. **Which combinations exist?** (`foreach_prepare._existing_combos`)
2. **Which of those are already done?** (`skip_computed`)

Both are answered in Python scidb, in `_for_each_prepare`. The MATLAB bridge
(`scimatlab.bridge.entry.for_each_prepare`) and the GUI both go through it, so
Python, MATLAB and the GUI cannot disagree.

## 1. Which combinations exist

Keys passed as `[]` mean "every value". With several such keys, the call does
not run the Cartesian product. It runs only the combinations recorded in the
database (`distinct_schema_combinations`), unless one of the reasons below
applies (`_existing_filter_skip_reason`; DEBUG `[locations] no
existing-combinations filter: <reason>`):

| Reason the filter does not apply | Why |
|---|---|
| No key passed as `[]` | Explicit values are the caller's intent |
| PathInput discovery drives iteration | The files on disk decide |
| A key was filled from disk only | No `_schema` row names those values yet |
| Only PathInputs and constants feed the call | A loader creates locations the database does not have yet |

A PathInput **beside a database variable** is filtered like any other call.
Until 2026-12-08 any PathInput skipped the filter. A subject/session config
file next to trial-level EMG then ran 2 subjects × 11 trials = 22 combinations
for 14 real trials, and recorded the 8 that never existed as "no data". A
missing file still fails at the real combinations: the filter removes only
combinations that never existed.

**Not planned locations.** Runs never read key roles (`planning-keys.md`).
With no roles declared every key is crossed, so the planned set would be the
full Cartesian product.

## 2. skip_computed

### The default has one owner

`scidb.run.foreach_call.SKIP_COMPUTED_DEFAULT = True`. Everything else passes
"not given" through to it:

| Caller | "Not given" spelled as |
|---|---|
| `scidb.for_each(skip_computed=None)` | `None`, resolved right after the deferred-pipeline check (`resolve_skip_computed`) |
| `scifor.options.FOR_EACH_OPTIONS` | default `None` ("scidb decides") |
| MATLAB `scidb.for_each` | `opts.skip_computed = []`, sent as `py.None` |
| `scimatlab.bridge.entry.for_each_prepare` | `None`, resolved with `resolve_skip_computed` |
| GUI run options | `domain.run_options.run_option_defaults()` resolves it through scidb; the node checkbox "Skip up-to-date results" |

A deferred Pipeline step left at `None` follows the pipeline run's option.
Storing `True` there would win the step's `registered or run` merge forever,
and then `run_all(skip_computed=False)` could never recompute.

A GUI **Try** run never skips: it exists to show the function's output.

### How "done" is decided

Today the per-combination hook decides (`foreach._build_skip_hook`). For each
combination it finds the newest output of this function, with these constants,
at this location, then compares the stored invocation's function hash, input
record ids, selectors, constants, PathInput specs, run options and Merge
records with the current ones. Every `[skip]` / `[recompute] <reason>` line
goes to DEBUG.

**Shadow (since 2026-12-08):** `scidb.provenance.done` answers the same
question in one query. It computes each combination's `invocation_id` with THE
recipe (`provenance.save.invocation_identity`, from the run's config keys and
the combination's edges), then checks that the id has an output of every
output type at the location, with data, not excluded.
`_apply_pre_combo_hook` runs both and logs:

- INFO `[skip-shadow] <fn>: hook skips N/T in X ms, set query skips M/T in Y ms, K disagreement(s)`
- WARN `[skip-shadow] <fn> <location>: hook=skip set=compute invocation=...` for each disagreement (first 20)

The shadow check already found one hook bug (fixed 2026-12-08): a `Fixed` pin
matching several records is resolved only at save time, and in aggregation
mode the hook left pinned records out of its comparison. A run pinned to `t2`
was skipped on the `t1` run's output. The hook now recomputes while a pin is
unsettled, and otherwise requires the stored computation to have read every
record pinned now (`tests/test_selection_axis.py::TestAddedData::test_fixed_pins_still_coexist`).

Once real runs show no disagreement, the set query becomes the decision and
node state (`check_node_state`) reads the same function. The Run button and
the node colour then share one answer.

### A step may not read its own output type

`foreach_prepare._refuse_self_cycle` raises `PipelineCycleError` when a
variable input's type is also an output type, before anything loads (dry run
included). `Pipeline._topo_order` already refused this for registered steps.
Refusing it for every call let the skip hook drop its special case for "the
input record IS the output record".

## A skipped run still records the run

A combination skipped as up to date is not silent. Its EXISTING output records
go to the same `provenance.save.record_run` call as the computed ones
(`provenance.done.skipped_graph_records`, via
`foreach_save.skipped_graph_records_of`; `record_skipped_only` when nothing was
computed, which is also MATLAB's 0-combo path). `record_run` writes the graph
with `ON CONFLICT DO NOTHING` (an output keeps its slot) and appends this run's
rows, so the run shows in the records' history and records its step name,
declared Parameter names and PathInput specs (a moved folder). No data row is
written. Dry runs and Try runs record nothing (save off). Log: `[skip-refresh]`.
Tests: `scidb/tests/test_skip_refreshes_run_details.py`,
`scimatlab/tests/test_bridge_skip_computed.py::test_all_skipped_save_records_the_run`.

**A changed `outputs=` order recomputes.** Order is not identity, so a skip
would leave the values in the old order's types while the run records the new
order. `provenance.done.output_order_change` compares the call's order with the
newest recorded order over the SAME set of types (a function called with other
outputs elsewhere is another step) and, when it differs, every combo
recomputes. Log: `[recompute] <fn>: outputs order changed (A, B -> B, A)`.

## Known gap

**A file's contents are not part of a PathInput's identity.** The identity is
the spec (template, root, name), so editing a file that a PathInput reads (a
raw data file, a config) and re-running is skipped as done, and node state
stays green. Pipeline runs always behaved this way. Since skip_computed is on
by default (decision 2026-12-08, option B), so does a node Run. Turn "Skip
up-to-date results" off (its tooltip says so), or pass `skip_computed=False`,
after editing such a file. The fix, when wanted: fold each file's size and
mtime (or a content hash) into the PathInput edge.
`tests/test_latest_same_invocation.py::test_an_edited_file_rerun_wins` and
`tests/test_reload_supersedes_changed_file.py` pin `skip_computed=False` for
this reason.
