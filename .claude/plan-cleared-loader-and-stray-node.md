# Plan: loader stays red after a clear; a node run creates a second node

Evidence: `scistack-debug.log`, 2026-12-08 (AbilityForLife, XSENS submodule
`pipe_903afd1666cd`).

## The shared root: two spellings of one trial

The XSENS files are zero-padded (`6mwt-001.xlsx`). Early runs (~17:13) saved
RawXSENS at trial `'001'`..`'011'`. Later runs, with `trial` declared numeric,
save at `'1'`..`'11'`. Both spellings were in `_schema`, and both bugs below
follow from that.

---

## Part A: `loadXSENSOneFile` red after clear + re-run (scidb)

### Cause

- `check_node_state` (`scidb/provenance/state.py`) compares two sets:
  - **expected**: for a loader with no database inputs, `realized_inputless_invocations`
    (`scidb/provenance/query.py:4773`) = every (invocation, location) the loader
    has ever written to;
  - **present**: `present_invocation_schema_pairs` = the same, but only where
    the record still has data (`deleted_records.has_data_sql`).
- The clear deletes data and keeps lineage (D1/D2/D8). The `'001'` outputs stay
  in **expected** but drop out of **present**. The re-run writes `'1'`, so
  they can never be filled again: 14 of 28 missing, red forever.
- These two readers disagree about the same concept: whether a record with
  deleted data counts. That breaks NOTE 4.

### Why not delete the schema combos on a clear?

1. **The database already ignores old locations after a clear.** This is D16
   (`deleted_records.live_locations_sql`): after a clear, a location counts only
   if something was saved there since. `for_each(key=[])`, expected locations
   and the GUI's level lists all use it. The log shows it working: "database
   was cleared, so only locations saved to since the latest clear count".
2. **It would not fix this bug.** The expected set does not read `_schema`. It
   reads `_invocation_output -> _record.schema_id`. Deleting `_schema` rows
   would leave those records pointing at missing rows, so the node would still
   be red, now at empty locations `{}`.
3. **It breaks the append-only design.** Lineage (`_record`, `_invocation*`)
   points at `_schema`. D8 deliberately replaced the earlier rule that a clear
   empties `_schema`.

What's actually wrong is one reader that does not apply the existing rule.

### Fix

- In `realized_inputless_invocations`, join only output records with data
  (`AND {has_data_sql('r')}`). **present** already uses the same predicate, so
  the two sets can no longer disagree.
- Effects:
  - **After a clear, before any re-run:** expected is empty, so the node is red
    with "nothing expected yet". The discovery gate also lists every file on
    disk as missing. Correct.
  - **After the re-run:** expected = present = 14 at `'1'`..`'11'`, and
    discovery agrees. Green.
  - **A variant delete of one loader output whose file still exists:** it
    leaves expected. `_discovery_gate` reports its file as missing. Red. Correct.
  - **The PathInput check** (`realized_inputless_schema_ids`) is the other
    consumer. It gets the same rule, so the discovery shortfall now also
    counts deleted outputs as not loaded. Previously a deleted output counted as
    loaded there.
- Function-hash filtering is unchanged.

### Logging

- In `realized_inputless_invocations`: at DEBUG, log how many
  (invocation, location) pairs were left out because their data was deleted,
  with up to 3 example locations. Counted in the same query, with no extra
  round trip if possible.
- Keep the existing red-reason line. It already names the missing locations.

### Tests (`scidb/tests/`, integration style)

1. Load files with zero-padded trial names under a non-numeric `trial`. Declare
   `trial` numeric, re-run, clear, re-run. The loader node is green.
2. Load, clear, don't re-run. The node is red with nothing expected, and the
   discovery gate lists every file.
3. Load, variant-delete one output, file still on disk. The node is red and
   that location is reported missing.

---

## Part B: running `filterXSENS` created a second `filterXSENS` node on main

### What happened (17:14 run `1cfw276p`, node `fn__filterXSENS__i0wgku`)

1. `for_each` filled `trial=[]` from the database (`foreach_prepare.py:448`,
   `distinct_schema_values`). It got **22 values**, both spellings:
   `['001'..'011', '1'..'11']`. This happened before the clear, so D16 did not
   apply.
2. In MATLAB, trial `'001'` matched the rows of trial `1` (the column is
   double), so all 22 PLT003 combos "completed". The `'001'` combos ran on the
   data of trial `1`.
3. Python's record-ID tracking had no RawXSENS record at `'001'`. The 11
   `'001'` outputs were saved under one invocation **without** the `loaded_data`
   input (`compute_invocation_id(... 2 bindings) = b86842eeac3c0cbe`).
   Their lineage is wrong: they look like outputs of a filter with no input.
4. That invocation has a different wiring shape (`9892650f3747b247`: Fs +
   runConfig, no RawXSENS). At dispatch the node claimed only its predicted
   wiring `ad8126b525113897`. On the next graph build nobody claimed
   `9892650f…`, so `node_identity` allocated `fn__filterXSENS__72872b3dbd574a60`
   and adoption placed it on **main**. That was the popup.
5. That node is the hidden call site `fbe152ebb2bbc20e` that later shows red.

### B1: scidb. A grid must not hold two spellings of one numeric key

**Correction found while implementing:** at 17:14 `trial` was NOT yet
declared (declared at 17:23). Python's `for_each` already canonicalizes
DB-resolved values when a key is numeric (`foreach_prepare` step 5), so
canonicalizing the grid would not have changed this run. What happened: the
key was undeclared, so the grid kept both spellings, and `scifor.keys.numeric_mask`
matched "001" to the int-typed rows of trial 1.

**Implemented instead:** `foreach_prepare._refuse_ambiguous_spellings` raises
`SchemaKeyTypeError` for an undeclared key whose grid holds two spellings of
one number. The save-time tripwire is `foreach_save._warn_partially_unbound`.
Tests are in `scidb/tests/test_grid_spelling_clash.py`.

Original text, superseded:

- In `foreach_prepare.py` (DB resolution, around line 448), canonicalize
  numeric keys with `schema_values.canonical_numeric_value`. That is the same
  owner discovery already uses at `foreach_prepare.py:646`. Then deduplicate.
  - Decide in review: should `distinct_schema_values` itself return canonical
    values for numeric keys? That would make it the one owner for every reader,
    which is better for NOTE 4. Check its consumers first, because the key-type
    check deliberately reads raw values (`SciDuck.distinct_schema_values`).
- **Lineage guard:** when a combo produces output but its tracked variable
  input contributes **no** record IDs, while that input has records elsewhere
  in the run, log a WARN naming the combo and input. Python and MATLAB then
  disagree about which rows belong to the combo. Whether to refuse the save is
  a separate decision. Log first, as NOTE 2 asks.
- Logging: DEBUG line "canonicalized N DB-resolved value(s) for numeric key
  'trial', e.g. '001' -> '1' (22 -> 11)".
- Test: a database with both `'001'` and `'1'` in `_schema` under a numeric
  `trial`. `for_each(trial=[])` iterates 11 combos, and every saved output has
  its input lineage.

### B2: GUI. A node's run never allocates a node elsewhere

**STATUS: paused, needs a decision.** `_run` stores only `origin='gui'`, not
the GUI run id, so there is no join. Reusing step names (`step_claims`) would
treat the extra wiring as a REWIRE: the node follows it and
`retire_rewired_edges` drops its RawXSENS edge. A correct guard needs (1) a
"dispatched by node" tag on scidb runs, written from both the Python and
MATLAB paths (like `set_ambient_step`), and (2) a history-only claim kind in
`node_identity` that attributes the wiring without changing the node's current
shape.

Original text:

- A run dispatched from node N should have every call site it records
  attributed to N. Today N claims only the wiring predicted at dispatch
  (`execution_service.py:~1190`), and any other shape the run records gets a
  new node (`node_identity.py:~345`) adopted onto `main`.
- Fix: when the graph builds, a wiring whose invocations came from a run
  claimed by node N (`_node_wiring.run_id`) goes to N instead of a new node.
  Verify first that `_invocation` can be joined to the GUI run id. If it can't,
  record the extra wirings at `run_done`, which already knows the run, the node
  and the wirings it wrote.
- Logging: INFO "run X on node N recorded wiring W it did not claim at
  dispatch; attributed to N (would have minted a node)". Seeing this line means
  B1-style drift happened somewhere upstream, so it is a useful tripwire.
- Test (`scistack-gui/tests/`): dispatch a run on N that records one extra
  wiring. The graph build allocates no node, and N owns both wirings.

B1 fixes the actual cause. B2 is the guard the user asked for ("should never
happen") and is small. If B2 turns out not to be small (no run-id join),
ship B1 with its tests and revisit B2.

---

## Existing project data

- The `'001'` lineage and the hidden node `fn__filterXSENS__72872b3dbd574a60`
  stay in history (append-only). After Part A the loader goes green. The hidden
  call site stays hidden and is excluded from the status cascade. No migration
  is needed.

## Docs

- Add to `docs/claude/deleting-entries-with-data.md`: the inputless expected
  set uses `has_data_sql`, with the reason (the `'001'` case).
- Add a short note to `docs/claude/expected-locations.md` (or a new
  `numeric-key-spellings.md`): where numeric keys are canonicalized (discovery,
  DB grid resolution) and what happens when one path skips it.

## Order

A (fix, log, tests), then B1, then B2. Run the scidb and scistack-gui test
suites after each part.
