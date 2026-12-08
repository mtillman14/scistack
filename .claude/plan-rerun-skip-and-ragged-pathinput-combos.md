# Plan: re-run skips computed trials; no phantom "no data" rows (revised)

Diagnosed from scistack-debug.log (2026-12-08, filterDelsys, MATLAB, runs
8fc806f5 then 14d139a5). Revised after an adversarial review. The first draft
patched two gate conditions and left two owners for each concept.

## Observed

- Run 1: 22 combos (2 subjects x 11 trials). PLT003 11 computed; PLT005 3 failed
  (config missing), 8 no_data.
- Run 2: 22 combos, 14 computed, up_to_date=0, 8 no_data (PLT005 trials 4..11,
  which never existed). Node state: green 14/14. Run report: 8 "No input data".

## The real problem: two owners for each of two concepts

| Concept | Owner at run time | Owner for node color / status |
|---|---|---|
| Where should this step run? | `foreach_prepare._existing_combos` (distinct combos, but turned off for any PathInput), else disk discovery, else the Cartesian product | `status.planned_locations` (planning / crossed / ragged roles) |
| Is this location done? | `foreach._build_skip_hook`: per combo, `find_record_id` + `stored_invocation_signature` | `state.check_node_state` -> `expected_invocations_for_function`: set of (invocation_id, schema_id), presence = done |
| Default for skip_computed | Python `for_each` signature False; MATLAB `for_each.m:2139` restates False; Pipeline True | (GUI reads the Python signature) |

Both symptoms come from these divergences. Combinations sit in Python scidb
(`_for_each_prepare`, which the MATLAB bridge calls too). So fixing them there
covers Python, MATLAB and the GUI with no per-language work.

## Step 1: one owner for "where to run"

For keys passed as [] (resolved from the DB), `_existing_combos` delegates to
`planned_locations(db, level, variables=<input variables>)` instead of its own
distinct-combinations filter. Disk discovery stays only for keys the DB cannot
supply (a PathInput loader's first run). Explicit user values stay Cartesian.

- Behaviour change: under the key roles, crossed-key gaps become "expected", so
  for_each would run them as no_data, just as status already reports them
  missing. Run and status then agree by construction.
- Logging: one INFO line per run: `[locations] source=planned|discovered|cartesian
  n=.. (planning=.. crossed=.. ragged=..)`. The reason the other sources were not
  used goes to DEBUG (this replaces the misleading "skipping combo pre-filtering"
  line).
- Tests: the ragged PathInput case from the log (14, not 22). A PathInput loader
  first run (disk-filled key) still iterates. An integration test asserting
  for_each's combo set == planned_locations for the same step.

## Step 2: one owner for "is this location done", as one DB query

The run already knows, per combo, the inputs that decide its invocation
identity (fn hash, input rids, constants, level). Compute each combo's
expected invocation_id in prepare, using the same function save uses. Then
answer "done?" for all combos with ONE SQL membership query against the graph
(invocation_id, schema_id has an output). status uses the same function.

Chesterton's fence: `_build_skip_hook` keeps a special case for a step whose
output type is also its input type (input rid == output rid), which a plain
membership test cannot express. Checked 2026-12-08: that is a one-step cycle.
Cycles are refused by `Pipeline._topo_order` / `Pipeline.use` (PipelineCycleError,
tested in test_pipeline_registry.py) and by the canvas (PipelineDAG.tsx
isValidConnection, frontend only). Bare `scidb.for_each`, which the GUI node
Run and MATLAB scripts call, does NOT refuse it. Plan: refuse it in
`scidb.for_each` itself (PipelineCycleError when an output type is also an input
variable type, raised before anything loads; Python and MATLAB both reach it
through prepare), with a test. Then delete the special case instead of carrying
it into the set query. The special case dates from 401d2fe1 (graph-DB conversion);
no test exercises it.

Diagnostics before switching: shadow mode. With skip_computed on, run both the
old hook and the new set query, and log every location where they disagree
(`[skip-shadow] loc=.. hook=skip set=compute reason=..`) plus timings. Switch
only after there are no disagreements across the test suite and a few real runs.

## Step 3: one default, flipped

With skip == the node color's notion of "done", `scidb.for_each`
skip_computed defaults to True (beta: no migration). The MATLAB `for_each.m`
stops restating it: an unspecified option is not sent, and Python decides.
The GUI run options gain "Recompute all" (= skip_computed False) through
`domain/run_options.RUN_OPTION_KWARGS`, still reading the default from the
signature. Drop the hardcoded `skip_computed=False` in `run_service.py` and the
MATLAB-format exclusion.

Tests: the kwarg-parity test covers the MATLAB default; run_service and
matlab_command_format emit the flag only when not the default.

## Not moved to the DB (and why)

- planned_locations as a SQL view/macro: it is already a few distinct queries
  over `_schema`, and key roles come from the entities file, not the DB. No
  measured cost. Revisit only if `[timing] step_status ... planned` grows.
- Anything that writes: nothing here writes, so the append-only rules are
  untouched.

## Order

Step 1 (fixes the phantom rows alone). Step 2 shadow -> switch. Step 3 last:
flipping the default is only safe once skip shares status's notion of "done".

## Status (2026-12-08, implemented)

- Step 1 DONE, revised: NOT planned_locations. `docs/claude/planning-keys.md`
  says runs never read key roles, and with no roles declared every key is
  crossed, so planned_locations would be the full Cartesian product. Instead
  `_existing_combos`' existing-combinations filter now applies with a PathInput
  too, unless discovery drives, a key came from disk only, or the call is a
  PathInput-only loader (`_existing_filter_skip_reason`). The original fence
  (2026-02-22: "filesystem ingestion where data isn't in the DB yet") is the
  loader case, still unfiltered. Test: scidb/tests/test_pathinput_ragged_existing_combos.py.
  test_hist_foreach.py's two "PathInput present => full product" tests now
  pin the new rule (filtered beside a variable; a loader-only twin keeps 4).
- Step 2 DONE up to shadow: cycle guard (`_refuse_self_cycle`,
  test_foreach_self_cycle.py), self-referential special cases removed from
  `_build_skip_hook`, `scidb/provenance/done.py` set query running in shadow
  in `_apply_pre_combo_hook`. NOT switched: waiting on real runs.
- Step 3 DONE: `SKIP_COMPUTED_DEFAULT` in foreach_call.py; None = not given in
  for_each, scifor.options, bridge entry/pipeline, MATLAB for_each.m; GUI
  checkbox "Skip up-to-date results" + "Recomputes all" badge; run_service
  passes it (Try never skips); generated MATLAB emits `'skip_computed', false`
  only when off. Test: scidb/tests/test_skip_computed_default.py.
- Known gap found: outputs= order is not in invocation identity (see
  docs/claude/for-each-caching.md "Known gap").

Remaining: switch skip to `done_combos` and have check_node_state read it,
once `[skip-shadow]` shows 0 disagreements on real (MATLAB) runs.
