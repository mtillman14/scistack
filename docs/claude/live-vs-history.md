# Live and history: what a reader shows by default

*Written 2026-12-17, from the "two chips after a clear" investigation
(`pandas.read_excel` on the ROM canvas). Concerns `scidb`, `scistack-gui` and
the `scidb` CLI. Plan: `.claude/plan-live-view.md`. Prerequisites:
`intent-and-fact.md` (the intent/fact cut), `append-only-database.md`,
`deleting-entries-with-data.md`, `duckdb-owned-state.md` item 3 ("which
result is current").*

## The principle (user decision, 2026-12-17)

History is preserved 100% and stays auditable. But **by default a reader
shows the live database, not its past.** When something becomes the past (it
is deleted, cleared, or overridden by a newer run) it stops being shown, and
is returned only when the caller asks for history.

- GUI: the canvas is a live view. A single "show history" toggle may make the
  past visible.
- Python and CLI: a `include_history` kwarg / `--history` flag. Unset means
  live only.

This is the fact-side twin of the append-only rule: the database never
forgets, and readers never show what it remembers unless asked.

## Three scopes, and which reader uses which (user point, 2026-12-17)

Live-only is the default for what a reader **shows**. It is the wrong scope
for anything that hands out or checks a **name or identity**: a name that is
free in the live view can still exist in history, and reusing it merges two
things or forces a rename later.

| Scope | For | Examples |
|---|---|---|
| **Live** | display and status | chips, counts, node colour, what a load returns |
| **All together** (live + history) | identity and naming | is a variable / function / Parameter name taken, rename bookkeeping (`_function_rename`), id allocation, code-version labels |
| **History** | audit | `scidb trace`, lineage, the undo log, `--history` views |

The worked case was code-version labels. "v1" / "v2" were names numbered
over the versions with data, so "v2" became "v1" after a clear. Since Stage 7
a version is named by its code hash, which no scope can change; **whether
the version axis is shown reads live** (more than one version with data).
A stored pin names the full hash.

A reader must state its scope. "Unfiltered because nobody thought about it"
and "unfiltered because it allocates names" look the same in code today.

## Why this is a bug class and not one bug

"Is this still live?" is five rules today, each with its own owner:

| Rule | Owner | Answers |
|---|---|---|
| Superseded | `scidb_current_record()` macro (`provenance/query.py`) | a newer run or run-option set replaced it |
| Data gone | `store/deleted_records.has_data_sql` / `with_data` | deleted or cleared, lineage kept |
| Location gone | `deleted_records.live_locations_sql` (D16) | nothing saved there since the clear |
| Run outcome stale | `deleted_records.last_clear` | recorded before the clear |
| Declaration changed | the entities TOML | argument removed, Parameter replaced |

Each rule is right. The failure is that every reader starting from `_record`,
`_invocation*` or `_run*` must remember which rules apply to it. The recorded
bugs are all "a reader forgot one":

| Date | Symptom | Reader that forgot |
|---|---|---|
| 2026-09-22 | finished step red forever (`grSides`) | node state enumerated records the load path drops |
| 2026-12-08 | cleared loader red forever (`loadXSENSOneFile`) | the expected set read every location ever written |
| 2026-12-17 | two chips on a node with no data | `pipeline_variants` reads all of `scidb_invocation()` |

## Bug classes the principle removes

1. **Readers that disagree.** Status red while the chips say it ran.
2. **Ghosts** after a clear, delete or rename: chips, counts, locations,
   suggestions describing data that is not there.
3. **"Red forever".** An expected set built from history that live data can
   never satisfy.
4. **Resurrection.** A run or an adoption picking up a configuration that
   was since overridden.
5. **Cost that grows with history.** On 2026-12-17 `get_pipeline` took
   4066 ms on a database with zero live records.

Not removed: what "overridden" means (per location, or per function
globally). That is one decision, made in the owner
(`run_option_superseded_records`' docstring explains the current answer).

## What is done (2026-12-17)

- `provenance.query._annotate_variants` gives every variant
  `live_record_count`: its records that are current by THE rule
  (`scidb_current_record() WHERE is_current`, which starts from save events,
  so data-gone records are absent, and applies every supersession rule).
  0 = history only. No new macro was needed for this (Stage 1). `current` / `current_record_count` are unchanged
  and remain the run-option verdict alone (`scidb variants` words it
  "SUPERSEDED (an older run-option set)").
- `store.database.aggregate_pipeline_variants` carries it on each row.
- `graph_builder.is_live_row`: a row with `live_record_count == 0` draws no
  chip (filtered per row, before the one-row-per-call fold, so a call that
  still holds one of its outputs keeps its chip) and does not count as "run"
  in `_values_not_run`, so the stated value gets its staged "not run" row.
- Tests: `scidb/tests/test_cleared_loader_state.py::
  test_a_cleared_variant_is_history_only_until_it_runs_again`,
  `scistack-gui/tests/test_graph_builder.py::
  test_a_call_with_no_live_data_gives_no_row`.

Stage 1b: `variant_identity_batch` numbers a type's code versions over the
records that still have data, so a cleared version is not an axis
(`test_variant_identity.py::TestAClearedVersionIsHistory`).

Stage 2: `pipeline_variants`, `db.list_pipeline_variants()`,
`db.get_aggregated_variants()`, `Inspector.variants` / `topologies` take
`include_history` (default False); `scidb variants NAME --history`. Every
caller states its scope:

- live: `Inspector._variant_counts`. The canvas build reads history for
  structure and filters its rows (below).
- history, with the reason in a comment: adoption, node identity
  (`ensure_node_identities`), hidden-edge lookups, library rename,
  `canvas_shape_cli`, `inspect.graph.build_pipeline_graph` (no stored canvas:
  the recorded calls are the pipeline).

What the canvas now shows:

- a node whose runs were all cleared, deleted or superseded says **not run**
  (user decision 2026-12-17): its stated Parameter values as "(not run)"
  rows, or one bare "not run" row when it has none. No row names a past
  input or variant. For this the canvas build reads history for STRUCTURE
  (it must know the node ran) and draws rows from live records only
  (`graph_builder.is_live_row`); a first attempt at a live-only build drew
  the node with no row at all;
- of two runs differing only in a run option, only the current one draws a
  chip (`test_pipeline_call_sites.py::
  test_variants_differing_only_in_a_run_option_say_so`).

Stage 3: run targets read live rows only (`execution_service.
derive_target_for_node`, the "why can't this run" reader beside it, and
`matlab_command_service`). A recorded row adds its exact detail to a target;
a cleared, deleted or superseded call is built from the stored edges and the
node's settings, like a first run (the path a never-run node already takes,
and what `_apply_node_pooling` and adoption were written for). Before, every
recorded row matching the stated wiring and constants became a target,
history included, so two option sets with equal constants gave two targets
for one stated combination. Run options at dispatch always came from the
node (`run_service._resolve_run_options`). The diagnostic log line stays.

Stage 5: `scidb/tests/test_live_view_guard.py`. (1) Raw SQL against
`_record`, `_invocation*`, `_run*` lives only in the listed modules, each
with its scope; a new module fails. (2) Every caller of
`list_pipeline_variants` / `get_aggregated_variants` / `pipeline_variants`
passes `include_history=`.

Stage 6: the canvas's "Show history" checkbox (top centre). It sends
`include_history=true` on `get_pipeline`; `graph_builder` keeps the rows
`is_live_row` leaves out in `AggregatedData.fn_history_rows` (never among the
live rows, so no reader of `data.variants` can pick one up), and
`attach_history_rows` puts them on function nodes as `data.historyVariants`
only for such a request. The node draws them struck through, marked
"(history)", with the run's options in full. Nothing else in the build
changes (states, edges, live rows): `test_canvas_document.py::
test_show_history_lists_the_cleared_runs_and_changes_nothing_else`. Chips
only; variable nodes and the sidebar have no history view. Off on every load.

Stage 7: a code version is named by its **code hash**, not `v1`/`v2`
(user, 2026-12-17: "why do I only see v2 and v3, where is v1" was a question
about the label).

- One owner: `provenance.query.code_version_labels` (the first 7 characters,
  longer only where two versions of the function share them).
  `function_versions`, `code_version_ordinals` (name kept, values are labels)
  and `variant_identity_batch`'s `fn_version` all read it.
- **A label carries no order.** Oldest-first is the list order of
  `function_versions`. scistackplot cannot import scidb, so the order travels
  with the data: each code axis from `attach_variants` has `"order"`, the
  source lists a code factor's levels oldest first
  (`scistackplotdb.variants.code_levels_oldest_first`), and
  `scistackplot.reduce.variants.version_rank(level, order)` replaces the old
  `ordinal_rank`, which parsed the number out of `vN`. "latest" in a plot and
  saved-plot thawing use it.
- `Variant(X, code_version=...)` takes the label, a longer start of the hash,
  the full hash, or `"latest"` (`match_code_version`). **No backwards
  compatibility** (user): `"v2"` raises, on every path, with a message that
  says numbered versions are gone.
- A stored pin already named code by full hash (`sha:<hash>`,
  `variant_pins`), and a saved plot froze hashes, so both read unchanged. A
  saved PlotSpec whose slot names `Code:fn = "v2"` by hand now matches no
  level and says "Not plotted".
- Shown with its date: the function-node picker ("3f9c2ab — 2026-12-01") and
  the Variable sidebar ("3f9c2ab · 2026-12-01 · latest", from
  `variable_service`'s new `first_saved`), because a hash alone does not say
  which version is older.
- Tests ask for the label (`scidb/tests/conftest.code_labels`,
  `scistackplotdb/tests/conftest.ver`); none spells one.

## Stated run options versus the run that is live

A node's `distribute` / `as_table` are intent, stored in `_node_config`
(in the `.duckdb`, not in Python or frontend memory). A recorded row is
fact. They can differ on purpose: the option was changed and not run, or a
script ran with its own. Status is computed for the call as the node states
it, and Run uses the node's options (`run_service._resolve_run_options`), so
nothing wrong is dispatched; the gap was that nothing said why the node read
not run.

`graph_builder.mark_unreflected_run_options` (2026-12-17) stamps
`unreflectedRunOptions` (`{option: {stated, recorded}}`) on a function node
whose stored options differ from its most recently saved LIVE row. Per node,
from its own rows, never per function name. The sidebar's Run Options
section shows it as an amber "not reflected" note, the same marker column
selections use (`mark_unused_intent`). The aggregate rows carry
`distribute`, `as_table` and `last_saved` for it. Tests:
`test_graph_builder.py::TestUnreflectedRunOptions`,
`test_pipeline_call_sites.py::test_variants_differing_only_in_a_run_option_say_so`.

## The reader audit, and what Stage 4 did with it (2026-12-17)

| Reader | Where | Scope now |
|---|---|---|
| Variable record counts in the canvas aggregate | `scidb/store/database.py` `get_aggregated_variants` | **live**: current records (THE rule), through the build's snapshot. It counted `_record` rows, so a cleared variable kept its number |
| `scidb status` totals | `scidb/inspect/api.py` `overview`, `render.render_overview` | **both, labelled**: "records N current, M recorded"; invocations and runs are history counts and say "recorded" |
| Producers / consumers of a variable | `scidb/inspect/api.py` | **all together, on purpose**: outside the GUI there is no stored canvas, so the recorded calls are the pipeline's structure. Same reason `build_pipeline_graph` reads history |
| Key-order suggestions | `scidb/store/key_order_suggest.py` | **all together, on purpose**: it reads PathInput templates (structure), not data |
| Run and MATLAB-command targets | `execution_service.derive_target_for_node`, `matlab_command_service.py` | **live** (Stage 3 above) |

History tools, which should keep showing the past by default: `scidb trace`,
lineage views, the undo log (`_canvas_change`), export bundles, and the
verdict column of `scidb variants`.

Readers that need history as *structure* and must say so explicitly once the
default flips: adoption (`services/adoption.py`), hidden-edge lookups,
library rename (`library_authoring._record_new_wirings`),
`inspect.graph.build_pipeline_graph`.

## The target architecture

1. **One definition, in SQL, in scidb.** `scidb_current_record()` starts
   from save events, so a cleared record is already absent from it. The other
   live objects are derived from it as sibling table macros: a live
   invocation has a live output, a live variant has a live invocation, a live
   location has a live record. `live_record_count` becomes a read of that.
   Python, the CLI, MATLAB and a plain SQL client then get one answer.
2. **History is a named argument.** `include_history=False` on the public
   readers; `--history` on the CLI.
3. **A guard test.** SQL against the lineage tables is allowed only in a
   short list of owner modules (precedents: the append-only write guard,
   `test_every_gui_table_is_classified`).
4. **One GUI toggle**, one request field, the same readers.

## Live intent, live fact, and TOML

- **Live fact belongs to the database.** A TOML snapshot of which runs are
  live would be a second owner that can drift (CLAUDE.md NOTE 4).
- **Live intent for declarations is already TOML.** `scistack_entities.toml`
  is overwritten in place, so it holds only what is declared now, and scidb
  already reads it: the "'colName' is no longer an argument" and "(replaced)"
  lines in the node-state log are that rule.
- **Canvas intent is the gap.** See below.

## The canvas intent gap (future work, not planned in detail)

Everything the canvas *says* is rows in the `.duckdb`
(`project-state-locations.md`): edges and Parameter selections (`_intent`),
node settings such as `distribute`, `as_table` and the iteration level
(`_node_config`), wirings (`_node_wiring`), which nodes exist
(`_pipeline_nodes`).

Consequences:

- A git checkout has the code and the declarations but not the pipeline.
- A Python script or the CLI cannot ask "what does this project intend to
  run?" without opening the GUI's tables. The script's own `for_each` calls
  are a second statement of the same intent, free to drift from the canvas.
- After a clear, the only plaintext trace of a run option like
  `distribute="group"` is gone; it survives only in `_node_config` and in
  history.

What closing it would look like: a plaintext, overwritten-in-place statement
of canvas intent (for example a `[pipeline]` section or a
`scistack_pipeline.toml` beside the entities file), with **one** owner.
Open questions to settle before any design:

1. Which is the owner, the file or the tables? Two writable copies is the
   bug this project keeps having. Either the tables stay the owner and the
   file is a generated, read-only projection (cheap, gives diffs and a
   script-readable view, cannot be hand-edited), or the file becomes the
   owner and the tables a cache (a rewrite of the stores).
2. Layout (positions, notes) is not intent to run; it should probably stay
   out.
3. Node ids are placement-qualified (`node-identity.md`,
   `placement-qualified-ids.md`); a diffable file needs them stable and
   readable.
4. The append-only tables give the canvas undo and an audit trail; a file
   owner must not lose that.
5. `scistack export`'s `gui/gui.json` and `canvas_shape_cli` already produce
   plaintext views. The 80/20 may be to write one of them on save rather
   than design a new format.
