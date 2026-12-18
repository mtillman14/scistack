# Plan: readers show the live database; history is opt-in

*Drafted 2026-12-17. Approved 2026-12-17 with: "live" = the full
current-record rule; canvas intent out of scope; Stage 1b added; tests run by
the agent with `.venv-linux/bin/python -m pytest` after each stage. Concept doc:
`docs/claude/live-vs-history.md` (principle, bug classes, audit, canvas
intent gap).*

## Goal

By default every reader in scidb, the CLI and the GUI returns the live
database: nothing deleted, cleared or overridden. History stays complete and
is returned when the caller asks (`include_history=True`, `--history`, one
GUI toggle).

## Already done (uncommitted, untested: no Python in the agent environment)

- `live_record_count` on every variant (`provenance/query._annotate_variants`),
  carried through `aggregate_pipeline_variants`.
- Canvas variant rows skip history-only calls (`graph_builder.is_live_row`).
- Two regression tests (see the concept doc).

Run before anything else:

```
python -m pytest scidb/tests/test_cleared_loader_state.py scidb/tests/test_run_option_variants.py scidb/tests/test_clear_data.py -q
python -m pytest scistack-gui/tests/test_graph_builder.py -q
```

## Stages

Each stage is one commit, shippable on its own, with its log lines and tests
(CLAUDE.md NOTE 2). Stop after any stage.

### Stage 1: one owner of "live" in SQL (scidb)

- Add table macros beside `scidb_current_record()` in
  `provenance/query.current_record_macros`, created by
  `store/tables.ensure_macros`:
  - `scidb_live_record()`: `scidb_current_record() WHERE is_current` (already
    starts from `_record_save`, so data-gone records are absent). Confirm
    that with a test before relying on it.
  - `scidb_live_invocation()`: invocations with at least one live output.
- `_annotate_variants` reads `live_record_count` from the macro instead of
  combining `run_option_superseded_records` and `with_data` in Python.
- Decide and write down, in the macro's comment, whether "live" uses
  `is_current` in full (which also drops `newer_version`, `renamed`,
  `hand_save`) or only the run-option rules used today. Expected answer: in
  full, since that is what a load returns.
- Tests: a variant is not live after a clear, a variant delete, a run-option
  flip, a rename; it is live again after a re-run. MATLAB/plain-SQL parity is
  free (same macro).
- Log: one DEBUG line per `pipeline_variants` call with live / history-only
  counts (exists).

**Stage 1 as built (2026-12-17):** no new macro. `scidb_current_record()
WHERE is_current` already is the live record, so `_annotate_variants` reads
it through `_current_record_rows` (shares the canvas build's snapshot). A
`scidb_live_invocation()` macro is added only when a Stage 4 reader needs it.

### Stage 1b: the code-version axis is shown from live records

Symptom (2026-12-17): after a clear and a re-run, the Variable sidebar said
"records produced by more than one version of its function's source" and
showed "v2 (latest)". `variant_identity_batch` numbers versions over every
`_record` row of the type; a clear keeps those rows.

- Scopes (concept doc, "Three scopes"): version LABELS are names, stored in
  variant pins, so numbering keeps reading all together and never changes.
  Whether the axis is SHOWN reads live.
- `variant_identity_batch`: `fn_version` is set only when the type holds
  more than one version among its LIVE records; the ordinal itself is still
  the all-history one. `is_latest` is judged among live peers.
- Same pass, same rule: `code_version_ordinals` / `run_option_axes`
  ("presence means axis"), `variant_cards`, Plot Studio's `Code:<fn>` and
  `Run:<fn>` columns. Check each; change only those that read history.
- Log: per type, the versions numbered and which are history only. Also log
  both hashes, to explain why a re-run after a clear had a new hash at all.
- Tests: clear then re-run under edited code shows no axis and the label
  would still be v2; two live versions show v1/v2; a stored `code_version`
  pin means the same code before and after a clear.

### Stage 2: `include_history` on the public readers (scidb + CLI)

- `DatabaseManager.list_pipeline_variants(output_type=None, *, include_history=False)`
  and `get_aggregated_variants(..., include_history=False)`. The filter lives
  in `provenance.query.pipeline_variants` (one owner).
- Every existing caller is given an explicit value in the same commit, so no
  behaviour changes silently:
  - `include_history=True` (need structure): `services/adoption.py`,
    `execution_service` hidden-edge lookup, `library_authoring.
    _record_new_wirings`, `inspect.graph.build_pipeline_graph`,
    `Inspector.variants` when `--history` is given.
  - live (default): canvas build (`graph_service`), `Inspector._variant_counts`,
    `filter_variants_for_execution`.
  - decided in Stage 3: `execution_service.derive_target_for_node` area,
    `matlab_command_service`.
- CLI: `scidb variants NAME --history`; without it only live variants. The
  SUPERSEDED / PARTIAL verdicts stay, shown under `--history`. Same flag on
  `scidb status` totals and `scidb pipeline`.
- Tests to update: `test_run_option_variants.py`
  `TestTheVariantsViewShowsTheSupersession` (pass history), plus any of the
  82 test call sites that assert on superseded or deleted variants. Run the
  full scidb and scistack-gui suites; expect a short list.
- Once the canvas build asks for live variants, `graph_builder.is_live_row`
  has nothing to drop. Keep it one release as a logged assertion, then delete.

### Stage 3: run targets (GUI)

- First, diagnostics: log, in `derive_target_for_node`, which matched
  variants are history-only. Reproduce: run with `distribute=false`, re-run
  with `distribute="group"`, clear, press Run. Read the log to see which
  configuration is dispatched.
- If a stale configuration can run: match against live variants, and fall
  back to the node's stored document settings (they were adopted from
  history, D-2026-10-22-1) when there are none.
- If it cannot: record why in the concept doc and leave the reader on
  explicit `include_history=True`.

**Stage 3 as built (2026-12-17):** run options at dispatch always came from
the node, so a stale option set could not be dispatched; but every recorded
row matching the stated wiring became a target, history included. Run
targets now read live rows only (`derive_target_for_node`, the "why can't
this run" reader, `matlab_command_service`); a node with no live row is
built from the stored edges and its settings, like a first run.

### Stage 4: the remaining unfiltered readers (scidb)

One small commit each, from the audit table in the concept doc: variable
record counts in the aggregate, `scidb status` totals, producers/consumers of
a variable, key-order suggestions. Each becomes a read of the Stage 1 macros.

### Stage 5: the guard test (scidb + GUI)

- A test that scans source for SQL against `_record`, `_invocation*`,
  `_run*` and fails outside an allow-list of owner modules
  (`provenance/query.py`, `store/deleted_records.py`, `store/variant_delete.py`,
  `store/clear_data.py`, lineage/trace readers). New readers go through the
  macros or are added to the list with a reason.
- Modelled on the append-only write guard. A scan, not a framework.

**Stage 5 as built:** `scidb/tests/test_live_view_guard.py`: the SQL scan
with a per-module scope note, and an AST check that every caller of the
three variant readers passes `include_history=`.

### Stage 6: the GUI "show history" toggle

- One field on the `get_pipeline` request, passed to the same readers as
  `include_history`. History rows are drawn dimmed and cannot be run.
- 80/20: variant chips only. Counts and edges follow only if asked for.
- Frontend change, so both bundles are rebuilt.

**Stage 6 as built:** "Show history" checkbox on the canvas (top centre),
`include_history` on `get_pipeline`. History rows are kept apart from the
live ones (`AggregatedData.fn_history_rows`) and attached as
`data.historyVariants` only on request (`attach_history_rows`); drawn struck
through and marked "(history)". They were never runnable: run targets read
live rows (Stage 3). Off on every load.

### Stage 7: code versions are named by hash, not v1 / v2 / v3

Approved 2026-12-17. Code version is the only "v#" in run data, made in two
places that number independently (`function_versions` per function,
`variant_identity_batch` per type), and the number shifts after a delete or a
clear ("where is v1?").

- Label: short hash plus first-run date (`a3f9c21 · 12 Dec`), full hash on
  hover; 7 characters, lengthened when two versions of a function share a
  prefix. One owner in scidb, `code_version_label`, used by both producers.
  Order comes from first-saved, never from the label; "latest" stays.
- `Variant(X, code_version=...)` takes a hash prefix or `"latest"`.
  **No backwards compatibility (user, 2026-12-17): "v2" is rejected.**
- Pins: stored form (`sha:<hash>`) unchanged; the read-side translation to
  numbers (`variant_pins._live_form`) is deleted.
- Plot Studio: `Code:<fn>` levels are the label; "highest ordinal" becomes
  "newest by date".
- GUI sidebar, variant cards and popups show the label; both bundles rebuilt.
- About 29 test files mention "v1"/"v2".

**Stage 7 as built:** owner is `provenance.query.code_version_labels`
(+ `match_code_version`). The date is not part of the label (a label has to
be typed into `Variant(...)`); it is shown beside it in the node picker and
the Variable sidebar. `variant_pins._live_form` stays: it turns the stored
full hash into today's label, which can lengthen. Order travels with the
data to the plotting layer (`"order"` on a code axis, `version_rank`,
`code_levels_oldest_first`); nothing parses a label. `"v2"` raises on every
path, including where a pin would be a no-op.

## Scope rule for every stage

Each reader touched states its scope in its docstring: live (display),
all together (identity, naming, allocation), or history (audit). Readers that
allocate or check names are NOT moved to live. Stage 5's allow-list records
the scope of each owner module.

## Not in this plan

- **Canvas intent in plaintext.** Described with its open questions in the
  concept doc ("The canvas intent gap"). Needs its own decision on file-owner
  versus generated projection before any design.
- Changing what "overridden" means (per location versus per function).
- Any change to what a clear or a delete keeps.

## Risks

- Stage 2 changes a default with 82 test call sites and nine source callers.
  Mitigated by giving every caller an explicit value in the same commit.
- `is_current` in full is stricter than today's `live_record_count`
  (Stage 1). A node could lose a chip it shows today; the Stage 1 tests name
  each case.
- A history-only node shows only "not run" rows. That is the intended live
  view, but it is the visible behaviour change users will notice.

## Order and size

Stages 1 and 2 are the principle. 3 is a possible real bug and should not
wait on 4 to 6. Rough size: 1 small, 2 medium (mostly call sites and tests),
3 small once diagnosed, 4 small each, 5 small, 6 medium (frontend).
