# Free-Code "Glue" Nodes

> **Status: IMPLEMENTED across all six stages, 2026-09-03. Amended
> 2026-09-10** after the first real GUI test, which found four defects: a glue
> chain could only start from a *variable* (§4a), a constant-fed chain had no
> application site (§1), the MATLAB run command never emitted `glue` at all,
> and `for_each`'s EachOf recursion dropped `glue=` (§1). All fixed;
> **uncommitted, and the Python test suites have not been run.**
> Plan of record: `.claude/plan-free-code-glue-nodes-26-09-03.md` (decisions
> D1–D6), which carries the per-stage status and the two places the
> implementation deliberately departs from the plan. If you are reading this
> and the code disagrees, **the code wins**. (See
> `gui-export-to-plain-python.md`, which sat at "not yet built" long after the
> feature shipped, for why this warning is here.)
>
>
> **Amended 2026-11-17 (issue #21):**
> - A **PathInput** may now feed a glue node (§1, "A PathInput-fed parameter").
> - **Glue language no longer has to match the run's language** (§1, "Which language runs where").
> - The one refusal left is MATLAB glue in a Python run.
> - Plan of record: `.claude/plan-pathinput-glue-26-11-17.md`.
>
> **Amended 2026-12-10 (glue runs per iteration by default):**
> - D4 is flipped. A glue node gets the **same slice its consumer gets**, once
>   per iteration. Reading the whole loaded table is the opt-in,
>   `GlueSpec(whole_table=True)` (renamed from `per_schema_key`, whose meaning
>   was the reverse). The GUI cannot set it, so every GUI glue runs per iteration.
> - A per-iteration virtual record no longer folds in the whole input set, so
>   **adding a trial computes only that trial** (§2, "Which set signature").
> - The mode is part of `chain_hash` and is stored on the hop
>   (`_invocation.glue_whole_table`), which node-state prediction reads back.
> - ~~A MATLAB run cannot apply per-iteration Python glue, so
>   `+scidb/for_each.m` sends Python glue as whole-table.~~ Replaced
>   2026-12-12, below.
> - Plan of record: `.claude/plan-glue-per-iteration-default-26-12-10.md`.
>
> **Amended 2026-12-12 (the same rule in a MATLAB run):**
> - The 2026-12-10 flip reached Python runs only. In a MATLAB run every
>   variable-fed glue, in either language, still got the whole loaded table,
>   once. Found on afl.duckdb: a seconds-to-samples glue written for one
>   trial's value converted row 0 only, and the other trials were segmented
>   with seconds used as sample indices, without an error.
> - Now a glue node gets **the slice its consumer gets, once per iteration,
>   in a MATLAB run too** (§1, "Per-iteration glue in a MATLAB run").
> - MATLAB glue is always per iteration (`GlueSpec` refuses
>   `language="matlab", whole_table=True`). Python glue may still opt in to
>   `whole_table` from the library.
> - No migration: stored hops recorded with the old mode differ in
>   `chain_hash`, so the affected steps go stale and re-run.
> - **Glue bodies written for the whole table break**, and should: rewrite
>   them for one iteration's value.
> - Plan of record: `.claude/plan-glue-per-iteration-in-matlab-runs.md`.
>
> **Amended 2026-12-10 (column selection first):** an input's column
> selection is applied before the glue in both modes (§4c).
>
> **Amended 2026-12-10 (Test glue):** a glue node's right-click runs the glue
> on its own, in Python, so a breakpoint in it stops even when it feeds a
> MATLAB function (§5a). Plan of record:
> `.claude/plan-debug-python-glue-in-matlab.md`.
>
> Entry points: `scidb/run/glue.py` (the contract and the fusion),
> `scidb.provenance.graph.compute_glue_record_id` (§2's virtual record),
> `scidb.model.roles.function_role` (§0), `scistack_gui/services/glue_service.py`
> and `frontend/src/components/Sidebar/GlueSettingsPanel.tsx` (the panel).

## The question this answers

Function nodes are project-agnostic computations. Between them, real projects
need one-off reshaping: rename a column, change a dtype, drop or append a
column, restructure a dict. Today that forces a full pipeline function with a
declared output variable type, so the database fills with data that is purely
transitional.

A **glue node** is free-form user code — a `glue_`-prefixed function in a
GUI-owned file — that runs *in memory* between a variable and the function
consuming it, and is never saved.

| # | Decision | Choice |
|---|---|---|
| D1 | Where the code lives | A real `.py`/`.m` file per node in `glue_dir` (default `src/scistack_glue/`) |
| D1a | How it is edited | A Monaco panel inside the GUI; the file is persistence, not a place the user navigates to |
| D2 | Graph attachment | A standalone node wired by edges |
| D3 | Output persistence | Not saved; fused in-memory into the consuming function's call |
| D4 | Iteration | **Per iteration** by default: the slice the consumer receives (flipped 2026-12-10). The whole loaded table is the opt-in, `whole_table=True` |
| D5 | Runnability | No run button, no own run state |
| D6 | Sidebar presentation | A function-role filter over the Functions list — Process / Plots / Stats / Glue / All, defaulting to Process |

## 0. Function role

The naming convention is the existing one: `glue_`, alongside `plot_`/`stat_`.
It is checked on the function *name* (`foreach.py:3708-3710`,
`inspect/report.py:183`), and names cross the MATLAB bridge unchanged — which is
why it needs no decorator (Python-only) and no classdef (MATLAB-only).

A fourth prefix makes the previously-implicit concept worth naming. **Function
role** is a first-class classification:

| Role | Identified by |
|---|---|
| `process` | **No recognized prefix** — the default bucket, the ordinary pipeline step |
| `plot` | `plot_` |
| `stat` | `stat_` — **singular**. A function named `stats_summary` is a `process` function |
| `glue` | `glue_` |

**The classifier lives in `scidb`, not the GUI**:
`scidb.project.discover.function_role(name)`. These prefixes already drive execution
behaviour inside scidb, so the GUI must not hold a second copy of the strings.
It also collapses the three existing hardcoded `startswith("plot_")` /
`startswith("stat_")` sites into one call, so a fifth role later touches one
function instead of four.

The **dropdown** that consumes it is pure display and lives in the GUI layer
(CLAUDE.md NOTE 3) — the same reasoning that put
`_pipeline_parameter_value_groups` there. It filters the sidebar list only,
never the canvas, which always shows whatever is wired.

Two details that make the default safe. Filtering to Process by default is a
behaviour change from today's show-everything list, so the dropdown **shows a
count per role** (`Process (12) · Plots (3) · Stats (2) · Glue (7)`) — nothing
becomes invisible, only collapsed. And creating a function of a given role
selects that role, so a just-created node is never filtered out of view.

This is what keeps glue from polluting the Functions list even when a project
accumulates dozens of one-line reshapers.

---

## 1. The fusion point, and why it is the only good one

**Two application sites, one identity site.** Since 2026-12-10 a glue node runs
per iteration by default, at the Step-16 per-combo wrapper (§1, end), on exactly
the value the consumer is about to receive. A `whole_table=True` node runs at
the fusion point described here. Identity (§2) is computed at the fusion point
for **both** modes, so it never depends on where a body runs.

Whole-table glue applies to the **bulk-loaded input table for one parameter of the consuming
function**, between Step 10 (`_convert_inputs` / `_load_var_type_all`) and
Step 11 (`__record_id` → `__rid_{param}` renaming) of `scidb/run/foreach.py`.

Everything good about this feature follows from that one placement:

- The loaded table already carries schema-key columns, so the consumer's
  per-combo slicing (Steps 12/15/17) keeps working with **no changes**.
- It is *before* rid renaming and combo expansion, so variant tracking, the save
  path and `branch_params` inheritance are untouched.
- **MATLAB gets Python glue for free.** `+scidb/for_each.m` delegates all
  pre-loop work to `scimatlab.bridge.for_each_prepare` — its own header says
  "MATLAB owns only step 2 and the bridge plumbing. All correctness-critical
  work is Python's." Anything done inside `_convert_inputs` therefore applies
  identically to a MATLAB run.

**MATLAB-authored glue cannot live there**, because a `.m` function cannot
execute inside Python's prepare step. Since 2026-12-12 it has no whole-table
form at all: it runs in the MATLAB loop, once per iteration (below).

### Which language runs where (since 2026-11-17)

Glue does not care which language feeds it, or which language the function it feeds is written in. Glue usually reshapes simple structures, and making users rewrite a reshaper because the consumer changed language had no benefit. A chain runs **where its input exists**, in its own language:

| Glue \ Run | Python run | MATLAB run |
|---|---|---|
| Python glue | Every head | Every head: per iteration through the bridge (variable), in Python prepare (constant, or a `whole_table` variable chain), per path through the bridge (PathInput) |
| MATLAB glue | **Refused** | Every head: applied by `+scidb/for_each.m` (variable per iteration in the loop, constant before prepare, PathInput per path in the loop) |

#### Per-iteration glue in a MATLAB run (since 2026-12-12)

A MATLAB run loops in `+scifor/for_each.m`, which never sees the Python loop's
Step-16 wrapper. Its per-iteration site is scifor's `_input_transforms` option:
a per-input handle applied to the value right after `prepare_value`, inside
that iteration's try/catch (for a `for_columns` input, once per column group,
`call_group`). PathInput glue already used it.

| Step | Owner |
|---|---|
| Which chains run per iteration | `glue.fuse_glue` (`GlueFusion.per_combo`), the only decider |
| Telling MATLAB | `for_each_prepare` returns `iteration_glue: {param: 'matlab' \| 'python'}` |
| Installing the handles | `+scidb/for_each.m:build_glue_transforms`. It installs exactly that list, and errors if an input would get two handles |
| MATLAB chain | `iteration_glue_matlab` → `apply_one_glue` |
| Python chain | `from_python(scimatlab.bridge.apply_iteration_glue(handle, param, to_python(v)))`; the chain runs in the run's `glue.PerIterationGlue`, the class the Python loop uses |

Because prepare is the only decider, a chain cannot run both before the loop
and in it, or in neither. Before 2026-12-12 `+scidb/for_each.m` sent every
Python glue with `whole_table=true` and applied MATLAB glue to the whole table
itself (`apply_matlab_glue`, removed), while the bridge refused whatever was
left for the per-iteration site (`check_per_iteration_glue_reachable`, removed).

**What a Python glue receives from MATLAB.** The value the MATLAB function was
about to get, converted by `scidb.internal.to_python` (the conversion a save
uses), and its return goes back through `from_python` (the conversion a load
uses). A struct arrives as a `dict`, a numeric vector as a 1-D numpy array, a
table as a DataFrame. Limits:
- An identity glue leaves a scalar, a column vector and a struct of those
  unchanged (`TestGlueIteration.m`). A **row** vector returns as a column,
  because `from_python` makes every 1-D array a column.
- Each call converts the value afresh, so a glue that mutates its argument
  cannot compound across iterations that share one loaded value.
- Cost: one bridge crossing and two conversions per iteration. The run logs
  `[glue] '<param>': <names> ran per iteration: N call(s), T s`; read it
  before blaming the function for a slow run.
- A glue that fails fails that iteration only, as a failing function does.

**MATLAB glue in a Python run is refused**, with the glue and the param named. A Python run is a Python process, and scidb has no way to execute a `.m` file. `matlab.engine` was considered and deferred: it is an optional dependency, its first start is slow, and no table type crosses it.

**One gate owns the rule:** `glue.check_glue_executable(chains, run_language)`. It replaced `check_run_language` (variable heads) and `check_constant_glue_language` (constant heads), which enforced opposite rules for the same concept.

**A chain must still be single-language** (`_validate_chain`). On a variable head, the Python part runs in prepare and the MATLAB part runs after it. A mixed chain would therefore run out of the order it was drawn in, unless every element ran MATLAB-side with the table crossing the bridge once per element.

**Until 2026-11-17 the rule was "glue language must match the run language"**, plus the inverse for constants ("always Python"). It existed to keep the exported plain script faithful and to have one rule. It cost the user a rewrite whenever a consumer changed language.

### The one exception: a constant-fed parameter

A `Parameter`-fed parameter has **no loaded table at all** — a `scidb.Parameter`
*is* a `scifor.EachOf`, a fan-out axis, and by the time prepare runs,
`for_each`'s Step 1 has already expanded it into one recursive call per
concrete value. Its glue is therefore applied earlier still, in
`scidb.run.glue.apply_constant_glue`, **before Step 8 builds the version keys**.

That placement is not a convenience, it is the identity story: the glued
value's hash is known before identity is built.

**What gets recorded (since 2026-10-21).** The Parameter keeps its own value;
the glue is a history hop, the constant-head twin of §2's virtual record:

```
_record __constant__  crid(raw value)      ← declared_name = the Parameter, on THIS edge
   │ (glue_inv, 'input')
_invocation  <glue names>   function_hash = chain hash
   │ output
_record __constant_glue__   vrid = compute_glue_record_id(chain_hash, crid(raw), glued_hash)
   │ (fn_inv, <argument>)
_invocation  <the function>
```

- `__constants` holds the **raw** value, so variant labels and the call_id
  read `config = <path>`, the value the user declared. The glue's identity is
  a version key, `__constant_glue = {param: {chain, glued}}`. It is not a
  call-site key, so an edited body or a changed glued value is a new version
  at the same call site.
- The function's edge binds `vrid`, so an edited glue body (`chain_hash`)
  **or a changed glued value** (`glued_hash`, e.g. a config file edited behind
  an unchanged path) moves the binding and the result goes stale.
- `__constant_glue__` is its own record type, so "is this a variable input?"
  is answered by the type: `provenance.NON_VARIABLE_INPUT_TYPES`. All the
  type sets are owned by `scidb.provenance.graph` (`GLUE_RECORD_TYPES`,
  `NON_VARIABLE_INPUT_TYPES`, `INTERNAL_RECORD_TYPES`). An AST test refuses
  the type strings anywhere else.
- Readers (`invocation_edges_batch`, `invocation_call_ids_batch`,
  `_build_upstream_closure`, `realized_inputless_schema_ids`) put such a param
  back among the call's **constants** with its raw value, plus the
  `constant_glue` detail beside it.

**Single owners:**

| Concept | Owner |
|---|---|
| The record a constant's edge binds | `provenance_save.constant_edge_rid` (`constant_bindings`, `record_run`) |
| A glue record's id, either head | `glue.virtual_rid_map` / `glue.constant_glue_rid` (side by side) |
| The rows of one glue hop | `provenance_save._add_glue_hop` |
| A single-valued Parameter as its value | `parameter.single_value` |
| The skip gate's target for a glued constant | computed once in `_for_each_prepare` (after `declared_spelling`), handed to the hook via `_constant_glue_ref` |

**On the canvas (either head).** `pipeline_variants` reports `glue_chains`
per argument, and `aggregate_pipeline_variants` carries it as
`functions[...]["glue_chains"]` into the GUI's `AggregatedData.fn_glue_chains`.
`graph_builder.build_edges` then leaves out the direct history `source → fn`
edge wherever the drawn glue chain into that handle equals the recorded one
(`history_glue_on_canvas`, which resolves the drawn chain with
`edge_resolver.resolve_glue_chain`, the same owner the run uses). With no
matching glue drawn, the direct edge stays, and an INFO line names it.

**Until 2026-10-21 the glued value itself was recorded as the constant.** That
did invalidate on an edit, but it caused two bugs. History named the Parameter
with the glue's *output* (a dict where the user declared a path), and drew
`Parameter → fn` straight past the glue. And the skip hook, built *before*
prepare, hashed the raw value while history held the glued one, so a
Parameter-fed glue step **never skipped**.

**MATLAB glue on a constant (MATLAB run only, since 2026-11-17).** Prepare is Python, so a MATLAB body cannot run there. MATLAB runs it instead, *before* prepare:
- `+scidb/for_each.m` applies the chain to the concrete constant after Step 0 has expanded every EachOf.
- It sends prepare the **raw** value as the input and the glued value as `glued_constants`.
- `apply_constant_glue` takes the glued value as given instead of calling the body. Everything after that is the same code: the raw value goes in `__constants`, the glued hash goes in `glued`, and the same `__constant_glue__` hop is written.
- Identity therefore cannot tell which language ran the body.

Applying MATLAB constant glue per combo inside the loop instead would record the *pre*-glue constant and reintroduce exactly the silent staleness this placement removes.

**How Python glue reaches a MATLAB run.** The GUI emits the chain element as `struct('name', …, 'language', 'python', 'source_file', …)` rather than a handle (`+scidb/for_each.m:build_glue_chains`). `scimatlab.bridge` then loads the body with `scidb.run.glue.resolve_python_glue`. MATLAB's interpreter has no function registry, so the *path* is what travels.

### A PathInput-fed parameter (since 2026-11-17)

A `PathInput` resolves to one file path per combo, inside the loop (scifor's `path_input_resolver` in Python, `prepare_value` in `+scifor/for_each.m`). No table exists before that point, so a PathInput-fed chain runs **per path**:
- The first glue receives the **resolved path**: a `pathlib.Path` in Python, a `string` in MATLAB. This is exactly what the function would otherwise have received.
- The glue returns what the function should get instead, typically the file's parsed contents.

**It runs at the PathInput's level, not the function's.** Within one run, the chain runs **once per distinct resolved path**, and every later combo that resolves to the same file gets the cached result.
- A PathInput with no keys is glued once per dataset.
- A `{subject}` PathInput feeding a `[subject, session, trial]` function is glued once per subject, not once per trial.
- The cache key is `(param, str(path))` and the cache lives for one run. Its owner is `glue.PerPathGlue`.
- Python hands each combo a `copy.deepcopy` of the cached value, so a function that mutates its input cannot leak into the next combo.
- MATLAB glue uses a `containers.Map` with the same key in `+scidb/for_each.m`. MATLAB's value semantics make the copy unnecessary.
- `whole_table` means nothing here, so it is ignored.

**Where each language runs it:**

| | Site |
|---|---|
| Python run | The `fn` wrapper in `foreach.py` (Step 16) applies `state.per_path_glue[param]` to the already-resolved path |
| MATLAB run, MATLAB glue | The `_input_transforms` option of `+scifor/for_each.m`: a per-input handle applied right after `prepare_value`, inside the per-combo try/catch |
| MATLAB run, Python glue | The same `_input_transforms` hook. The handle calls `scimatlab.bridge.apply_path_glue(handle, param, path)`, which owns the cache and returns the glued value for `scidb.internal.from_python` |

A glue error therefore fails **that combo only**, the same as a missing file.

**Identity: the PathInput-head twin of the constant hop.**

```
_record __pathinput__  prid (one per PathInput NAME)   ← declared_name = the PathInput, on THIS edge
   │ (glue_inv, 'input')
_invocation  <glue names>   function_hash = chain hash
   │ output
_record __pathinput_glue__   vrid = compute_glue_record_id(chain_hash, prid, "pathinput")
   │ (fn_inv, <argument>)
_invocation  <the function>
```

- The function's edge binds `vrid`, so an edited glue body moves the binding, `skip_computed` sees it (`binding '<p>' changed`), and the result goes stale.
- The version key is `__pathinput_glue = {param: {"chain": chain_hash}}`. It is not a call-site key; glue *names* are already in `__glue`.
- The third slot of the rid is a fixed token, so **a file edited behind an unchanged path does not recompute**. That matches a plain PathInput today ([[feedback_defer_content_staleness]]). Glued content cannot be hashed in prepare, because the glue runs in the loop.
- `__pathinput_glue__` is in `GLUE_RECORD_TYPES` and `NON_VARIABLE_INPUT_TYPES`. The readers (`invocation_edges_batch`, `invocation_call_ids_batch`, `stored_invocation_signature`, `function_variant_configs`, `pipeline_variants`, `_build_upstream_closure`) put the param back among the call's **path_inputs** with its spec, plus a `pathinput_glue` detail beside it.
- On the canvas, `graph_builder.build_edges` leaves out the direct history `PathInput → fn` edge when the drawn glue chain matches the recorded one, the same `history_glue_on_canvas` rule as for the other heads.
- A `Fixed(PathInput)` has no PathInput record (its `__inputs` key is `Fixed(...)`). Its glue runs, but its identity cannot be recorded, and a WARNING says so, as for a Merge (§2).

**Single owners:**

| Concept | Owner |
|---|---|
| Is this param PathInput-fed? | `glue.is_pathinput_input` |
| Which head a chain has (constant / PathInput / table) | `glue.split_chains` |
| Whether a chain can execute in this run | `glue.check_glue_executable` |
| A PathInput-glue record's id | `glue.pathinput_glue_rid`, beside `constant_glue_rid` and `virtual_rid_map` |
| The record a PathInput edge binds | `provenance.save.pathinput_edge_rid`, beside `constant_edge_rid`. Used by `_pathinput_bindings` (save identity and `record_run`), the skip gate (through `_glue_ref`) and `_predict_config_invocations` (which replays the recorded rid) |
| Running a chain once per path | `glue.PerPathGlue` (Python); `+scidb/for_each.m:path_glue_transform` (MATLAB glue) |

**A multi-valued Parameter needs no special handling.** The fan-out and the glue
compose without either knowing about the other: Step 1 makes one recursive call
per value, and each call glues its own. That recursion did **not** forward
`glue=` until 2026-09-10, so any glue on a function with a multi-valued
Parameter (or a multi-type variable input) was silently dropped in every
alternative — reshaping nothing, writing no virtual record, and reporting
success.

**Per-iteration glue (the D4 default since 2026-12-10)** uses a different site
again: the existing `PerComboLoader` function wrapper (Step 16), applied to the
already-sliced value just before `fn` is called. Same code, different hook.
`fuse_glue` splits each chain (`bulk_chain` / `per_combo_chain`), applies the
whole-table part here, and leaves the rest in `GlueFusion.per_combo`.

What a per-iteration glue receives is **what the consumer receives**: for an
input without `as_table`, the unwrapped value (an array or a scalar), not a
DataFrame, and schema-key columns only when the consumer would see them.
Several struct records arrive as a list of dicts (a struct array in MATLAB);
the glue must return as many records as it was given.
Glue written against the whole-table shape (e.g. `df["RawSignal"]` on the
loaded table) breaks or behaves differently per iteration.

A chain may mix modes, but whole-table nodes must come first
(`GlueChainOrderError`): they run before slicing and the rest after it.

---

## 2. The central trap: there are TWO identity systems

**This is the thing to read this document for.** Folding a glue's hash into
`version_keys` looks sufficient, is easy to do, and is wrong on its own.

`scidb` decides "has this already been computed?" in two independent places:

| | `version_keys` | The provenance graph |
|---|---|---|
| Where | `_record_metadata.version_keys`, built by `ForEachConfig.to_config_keys()` | `_invocation`, `_invocation_input`, `_record` |
| Drives | `load(version="latest")` partitioning; which variant group a record belongs to | **`skip_computed` and node state** |
| Key | `__fn`, `__fn_hash`, `__inputs`, `__constants`, … | `invocation_id = sha16(fn_hash \| as_table \| distribute \| sorted(bindings))` |

`skip_computed` compares `stored_invocation_signature` to the current inputs
**binding by binding** — function hash, each input `record_id` + selector,
constant content hashes. It never reads `version_keys`.

So if glue only enters `version_keys`, then editing your column-rename produces:
the same `fn_hash`, the same input `record_id`, therefore the same
`invocation_id`, therefore **`skip_computed` skips and every downstream record
stays green and stale.** The user's edit silently does nothing. This is the
single highest-consequence failure mode in the feature.

### The resolution: the data is not saved, but the provenance node is

For each input record flowing through a glue chain, write a **virtual record**:
a `_record` row with `type = '__glue__'` and the same `schema_id`, plus one
`_invocation` for the glue and its two edge rows.

```
virtual_rid = sha16(glue_chain_hash | input_record_id | set_signature)
```

`glue_chain_hash` covers each node's name, body hash, extras and, since
2026-12-10, its mode (`:whole` on a whole-table node), so flipping `whole_table`
recomputes.

#### Which set signature (since 2026-12-10)

`set_signature` comes from one owner, `glue.glue_set_signature(rids,
whole_table)`, where `whole_table` is `glue.chain_whole_table(chain)` (any node
whole-table):

| Chain | `set_signature` | Why |
|---|---|---|
| Any whole-table node | `input_set_signature`: `sha16` of the sorted full input rid set | A whole-table glue may read across rows, so its result depends on the whole input set. A *growing* set must recompute every row, the same hole that was closed for aggregation `skip_computed` |
| All per-iteration (the default) | The constant `PER_ITERATION_SIGNATURE` | The glue reads only its own slice. When that slice changes, the consumer's own bindings change, so nothing else needs to. **Adding a trial computes only that trial** |

Until 2026-12-10 every chain signed the whole set, so adding one trial gave
every glued record a new id and recomputed everything downstream.

The save path calls it through `virtual_rid_map`. Node-state prediction
(`query._glue_virtualize`) has no specs, only the stored chain hash, so it reads
the mode from the config's `glue_whole_table` entry: the hop's stored
`_invocation.glue_whole_table` for a config read from history
(`call_site_cfg`), `chain_whole_table` for one built from live specs
(`config_from_inputs`). The mode is deliberately **not** in the `call_id`: like
an edited body, it is a new version at the same call site.

There is **no `_record_metadata` row and no data-table row.** The virtual record
is not loadable, never appears in `scidb report`, and must be excluded from the
`"latest"` collapse and from `_current_records_by_schema`.

The consuming function's `__graph_var_bindings` then point at the virtual rid
instead of the raw one. Every existing mechanism works through **one extra graph
hop with no special-casing**: `invocation_id` changes when the glue changes,
`skip_computed` staleness detects it, `upstream_provenance`'s BFS traverses it,
and the pipeline reads honestly as `RawEMG → glue_drop_baseline → analyze_emg`.

Cost: ~4 metadata rows per (glue, input record), and zero data bytes. That is
what lets "the output is not saved" coexist with the project's audit story.

`version_keys` still gets a `__glue` entry (`{param: [(name, hash), …]}`), and
it follows the existing `__fn`/`__fn_hash` split exactly: glue **names**
contribute to `call_id`, glue **hashes** do not. A different glue chain is a
different call site; an edited glue body is a new version at the same call site.

### Where the virtual record cannot be written

Two input shapes have **no record id at the fusion point**, so no virtual glue
record can be written for them. The glue still reshapes the data correctly;
what is lost is the invalidation — editing its body will not make downstream
results recompute.

| Input | Why |
|---|---|
| `Merge` | Structural. A Merge stays a set of *constituent* frames until scifor joins them per combo, and the constituent loader strips every `__`-prefixed column on the way in — so there is neither a single table nor a rid here |
| `PerComboLoader` | The data is not loaded yet; there is nothing to reshape or identify until the loop |

Both are applied **per combo** instead (on the already-sliced value, where the
merged frame does exist), and both log a WARNING naming the reason. That
warning is asserted by a test — this is precisely the silent-staleness failure
the virtual record exists to prevent, so it must not quietly become silent.

If this matters for a real pipeline, the fix is to make the Merge itself a
saved step, or to glue the constituents individually before merging.

### The risk this leaves

`expected_invocations_for_function` predicts invocation ids live, and is "safe
because it shares the one hash fn." Virtual rids must be *predicted* exactly as
the save path *computes* them, or nodes go falsely red. This is the highest-risk
part of the implementation.

Before 2026-12-10 the prediction called `input_set_signature` itself while its
docstring claimed it shared `virtual_rid_map`. Now both go through
`glue_set_signature`, and `TestNodeState` (`scidb/tests/test_glue_identity.py`)
runs every prediction test in both modes.

---

## 3. The row-preservation contract

**A glue node may change the column space. It may not change the row set.**

Add, drop, rename, retype columns; restructure cell values — all fine. Filter
rows, aggregate, explode, re-index — refused, with `GlueRowsChangedError` /
`scidb:glue:rowsChanged` naming the glue, the param and the before/after counts.

This is a design line, not a limitation to apologise for:

- it is exactly the use case (rename/retype/drop/append);
- it makes re-attaching the hidden `__record_id` column **provably** safe, so
  per-row provenance survives glue without the user ever knowing it exists;
- anything that changes the row set is a real computation with a real result —
  which is what an ordinary function node with a saved output is for.

### Column visibility rules

| Columns | Treatment | Why |
|---|---|---|
| `__record_id`, `__branch_params` | **Hidden** from the glue, re-attached by index afterwards | Internal bookkeeping; the user must never have to think about it |
| Schema keys (`subject`, …) | **Visible but protected** — verified present and value-identical after the call | Visible because whole-table glue may need `df.groupby("subject")`; protected because altering one silently breaks slicing. A per-iteration glue sees them only if the consumer's slice has them |

Per iteration, a row-contract breach fails **that iteration** (reported like any
function error, nothing saved) rather than raising out of the run, because the
check runs inside the per-combo wrapper.

The protection matters more than it looks. Step 5 stringifies schema values so
they match the loaded table's stringified columns; an int/str change on a schema
column therefore makes *every* combo filter miss, and the run "succeeds" having
produced nothing — the documented `succeeds while doing no work` failure mode.
Violations raise `scidb:glue:schemaKeysAltered` naming the key.

Scalar (non-DataFrame) inputs skip the row check; there are no rows.

---

## 4. What the glue actually receives

All glue is a **function definition** — never a bare statement body with magic
variable names. It is a real file found by the ordinary scanner, and a
node wired by edges needs named parameters for edges to target.

```python
def glue_drop_baseline(emg):
    return emg.drop(columns=["baseline"])
```

```matlab
function out = glue_drop_baseline(emg)
    out = removevars(emg, "baseline");
end
```

**Parameter names are irrelevant to binding.** Edges bind inputs
(`function-input-resolution.md`, the rule since 2026-08-25), so a param called
`emg` can be fed by any variable dropped on its `in__emg` handle. N edges → N
params. Exactly **one** return value: glue feeds a single parameter of a single
consumer, so a second output would have nothing to bind to.

### 4a. What may feed a glue node

The head of a chain may be **any bindable source**, and which one it is decides
where scidb applies the chain:

| Head | Applied | Identity |
|---|---|---|
| Variable | Per iteration at Step 16 (default), or the Step-10/11 fusion point when `whole_table=True` (§1) | Virtual glue record (§2), written at the fusion point in both modes |
| Parameter / plain constant | `apply_constant_glue`, before the version keys | Raw value in `__constants` + `__constant_glue__` hop (§1) |
| PathInput | Once per distinct resolved path, in the loop (§1) | `__pathinput_glue__` hop from the `__pathinput__` record (§1) |

`edge_resolver.resolve_source_binding` is the single place that decides which,
shared with the direct-edge path so the two cannot disagree. **They did.** Until
2026-09-10 `resolve_glue_chain` resolved its head with `node_id_to_var_label`,
which returns `None` for anything that is not a `variableNode` — so a
`Parameter → glue → fn` chain resolved to nothing, `resolve_function_edges`
skipped the binding, and the parameter **vanished from the function's inputs
entirely**. In a MATLAB run the remaining arguments then bound by POSITION:
`filterDelsys(loaded_data, config, Fs)` ran as `filterDelsys(loaded_data, Fs)`.

The GUI now binds the head honestly and lets **scidb** decide what is runnable.
That is the important half: a refusal names the problem, whereas a dropped
binding is indistinguishable from a forgotten edge.

**The column names are the genuinely non-obvious part**, because they depend on
how the variable stores its data (`_load_var_type_all` assembly modes):

| Variable's stored data | Columns the glue sees |
|---|---|
| A DataFrame | **The user's own DataFrame columns, under their own names.** There is no column named after the class |
| A scalar or array | Schema keys plus **one data column named after the class** — `df["RawEMG"]`, from `view_name()` |

Since this is not visible from the canvas, the **editing panel** shows the wired
input's real column list beside the editor, read from `_variables.dtype` (`mode:
single_column | multi_column | dataframe` plus column types). Deliberately not
scaffolded into the file as a comment: a comment goes stale on rewire, the panel
re-reads on every open.

### 4a-bis. A glue with no source, and a PathOutput head (2026-12-22)

- **No source:** a glue drawn into an argument, with nothing connected to its
  piped input, stops the step before it runs (`execution_service._glue_blocker`,
  part of `_wiring_blocker`). It used to be a WARN only. On a `plot_` step the
  argument then looked unfilled, and a stated output path goes to the one
  unfilled argument (`pathoutput_inputs.figure_output`), so the glue body got
  the `PathOutput`. A glued argument now always counts as filled there.
- **How the source went missing:** a line drawn into a glue node dropped
  moments before was stored with `targetHandle` null, because the node drew an
  unnamed handle until the next graph refetch (50 s on that project). The
  resolver ignores such a line. Now the drop fetches the arguments
  (`get_function_params`), `GlueNode.tsx` draws only named handles, and
  `layout_service._refuse_portless_input` refuses the line, as for functions.
  Lines stored before this stay ignored: delete and redraw them.
- **PathOutput head:** `glue.split_chains` raises `GlueOutputPathError`. A
  `PathOutput` names a file to write. It used to pass for a constant.

### 4b. Extra inputs (since 2026-12-08; scidb only so far)

A glue may take more than one parameter. One is the **piped** input (the
table, constant or path flowing to the consumer; `pipe_param`, default the
first parameter). The others are **extra inputs**, `GlueSpec.extra_inputs`,
passed by keyword:

```python
GlueSpec(name="glue_shift", fn=glue_shift, extra_inputs={"offset": Parameter(10)})
```

- **Extras are constants only:** a literal or a single-valued Parameter,
  unwrapped by `parameter.single_value`. `GlueExtraInputError` refuses, on
  construction, a multi-valued Parameter (a glue extra does not fan the run
  out), a variable class and a PathInput.
- **Identity:** `GlueSpec.hash` is the body hash, plus `extras_hash`
  (`canonical_hash` of the extras) when there are any. Everything glue
  identity reads goes through `hash`: `chain_hash` (the virtual record id of
  every kind of head, and the glue invocation's `function_hash`) and the
  `__glue_hashes` version key. So a changed extra recomputes, on every head.
  A glue with **no** extras keeps exactly its body hash, so existing results
  did not go stale when this shipped.
- **Bindings are checked before the run:** `check_glue_bindings`, called in
  prepare, raises `GlueUnboundParameterError` when a required parameter of a
  Python glue body has no input, or an extra names no parameter. This used to
  be a `TypeError` from inside the loop. It is deliberately not in
  `normalize_glue`, because node-state prediction calls that too.
- **MATLAB glue with extras is refused** (`check_glue_executable`):
  `+scidb/for_each.m` calls glue handles with one positional argument.
- **Call site and history:** the extras are also a call-site key,
  `__glue_extras = {param: {glue: {argument: value}}}`
  (`glue.chain_extras`, emitted only when present). Like `__constants`, a
  changed value is a different call site, so it shows up as a sibling variant.
  `pipeline_variants` reports it as `glue_extras`. The glue hop records each
  extra as an ordinary `__constant__` record on an `extra:<glue>:<argument>`
  edge (`graph.glue_extra_param`, written by `save._add_glue_hop`). The
  backward readers rebuild it from there through `query.call_site_cfg`. The
  hop's **source** is read from the `input` edge only (`glue_source`,
  `glue_source_batch`); before that filter, the lowest-rid tie-break could
  have picked a constant extra as the thing being reshaped.
- **One backward mapping:** `query.call_site_cfg` is the only place history
  becomes call-site fields, for all three backward readers
  (`pipeline_variants`, `function_variant_configs`,
  `invocation_call_ids_batch`). Until 2026-12-08 each built its own, and the
  trace-tree reader returned wrong call ids for `AcrossVariants` calls
  (pinned in `test_identity_parity.py`).
- **On the canvas (since 2026-12-08):** a glue node draws one `in__<arg>`
  handle per parameter, piped first. `edge_resolver.resolve_glue_links`
  chooses the piped edge **by parameter** (the glue's first, from
  `domain/glue_extras.piped_param`), never by edge order, and resolves every
  other edge on a parameter handle as an extra. An edge on a handle that is no
  parameter of the glue is reported and ignored. `ResolvedEdges` stores the
  links; `glue_chains` and `glue_extras` are views of them. Targets carry
  `glue_extras` (`{param: {glue: {arg: binding}}}`).
  `domain/glue_extras.py` is the GUI's one owner of the piped-parameter rule and
  of binding → value. `build_run_glue` always states `pipe_param`, and
  `variant_resolver.compute_call_id` hashes the same values scidb does.
  `glueHandles.ts` draws extra handles hollow and shows "+N extra inputs".
- **Export and MATLAB:** the Python export writes a glue with extras as
  `GlueSpec(name=..., fn=..., pipe_param=..., extra_inputs={...})` (same hash
  as the run). The MATLAB export refuses one by name (a handle takes one
  argument). The MATLAB run command sends Python glue's extras as
  `'pipe_param'` / `'extra_inputs'` struct fields, which
  `+scidb/for_each.m:build_glue_chains` forwards and `scimatlab.bridge.wire`
  puts on the `GlueSpec`. MATLAB glue with extras is refused when the command
  is generated (`MatlabBindingError`).
- **What may feed an extra** is scidb's rule. The GUI passes a variable class
  or a PathInput through as the object it is, so `GlueExtraInputError` names
  it.
- **Variable extras are deferred.** See that plan's last section for the
  traps: identity belongs in the graph, variants, filters, and the MATLAB
  PathInput path.

---

**Which value a Parameter-fed extra gets in the GUI (since 2026-12-16).** The
same one a function argument fed by that Parameter gets: its declared value, and
nothing else (`domain/parameter_values.py`, read by `glue_extras.extra_input`,
which the run, the call id and the MATLAB command all go through). An undeclared
Parameter, or one with no value, stops the run with a message naming it
(`execution_service._parameter_blocker`). Several values are still
refused: an extra takes one.

### 4c. A column selection applies before the glue (since 2026-12-10)

An input with a column selection (`RawEMG[["signal"]]`, the canvas's column
picker, `excl_columns`, `for_columns`) is selected **first**, and the glue gets
the result. This is true in both modes:

| Mode | What the glue receives | What the consumer receives |
|---|---|---|
| Per iteration (the default, either runtime) | One location's selected value (one column: its array) | The glue's return value |
| Whole table (`whole_table=True`, Python glue only) | The loaded table with only the schema keys, the selected columns and the hidden `__` columns | Every data column the glue returned, per location |

**Before 2026-12-10** a whole-table glue saw every column, and the selection was
applied to the glue's *output*. One glue got different input depending on its
consumer's language, and a glue that renamed the selected column broke the run.

**Where:** `scidb.run.glue._select_before_glue` restricts the frame, using
scifor's one resolver `scifor.resolve_selected_columns` (explicit list, or all
data columns, minus `excl_columns`; `for_columns` uses the same one).
`_deliver_glue_output` then sets the loaded wrapper's `columns=[]` ("all data
columns"), so the consumer, and in a MATLAB run the MATLAB loop
(`for_each_describe_loaded_input`), gets what the glue returned.

**Limits:**
- Column groups (`for_columns` with groups) are kept after the glue, so the glue
  must keep those column names.
- In whole-table mode a one-column selection reaches the glue as a table, not as
  an array. It needs the schema keys to be sliced afterwards.
- A glue that reads an unselected column now fails, because that column is
  gone. Select it too, or read it from its own input.

**MATLAB glue** is per iteration (2026-12-12), so prepare leaves its input's
selection alone: the MATLAB loop selects per combo, then calls the glue, which
gets the selected column's values as the function would. Tests:
`scimatlab/tests/test_bridge_glue.py` `TestColumnSelectionWithMatlabGlue`, and
`tests/matlab/scidb/TestGlueColumnSelection.m` (MATLAB, run by hand).

Log line: `[glue] '<param>': column selection [...] applied before the
whole-table glue (N -> M cols)`. Tests: `scidb/tests/test_glue.py`
`TestColumnSelectionBeforeGlue`, and `scimatlab/tests/test_bridge_glue.py`
`TestColumnSelectionBeforePythonGlueInAMatlabRun`.

**The warning (since 2026-12-14).** A per-iteration glue behind a selection of
**one** column receives that column's *value* (a dict, an array, a number), not
a table. A glue written as `df['seconds']` then fails on every combination with
a bare `KeyError: 'seconds'` (run=c94d0f1b). `fuse_glue` now says so once per
run, before the loop:
`WARN [glue] '<param>': per-iteration glue [<names>] receives the VALUE of the
one selected column '<col>' (e.g. a dict), not a table. ...`. Several selected
columns log an INFO naming the sub-table's columns. Iterate selections, column
groups and whole-table glue are not warned about. Owner:
`scidb.run.glue._note_selection_before_glue` (columns from
`scifor.resolve_selected_columns`). Tests: `scidb/tests/test_glue.py`
`TestSelectionBeforePerIterationGlueWarns`.

**A glue's own error names the glue (since 2026-12-14).** `_call_glue` re-raises
the glue body's exception unchanged (type and traceback), with a note
(`exc.add_note`): `in glue '<name>' on input '<param>', given a dict with keys
[...]`. `scifor.failures.exception_message` puts notes in the failure record's
message, so the note reaches the journal and the GUI. In a MATLAB run the
record of a Python exception is built by Python (see
error-surfacing.md §4), so the blame is `user_code` with the glue's line as the
user frame, and the MATLAB loop's context reads `glue on <param> failed`, not
`failed to filter <param>`. Tests: `TestGlueErrorsNameTheGlue`,
`tests/matlab/scifor/TestSciforPythonFailures.m`.

**The warning (since 2026-12-14).** A per-iteration glue behind a selection of
**one** column receives that column's *value* (a dict, an array, a number), not
a table. A glue written as `df['seconds']` then fails on every combination with
a bare `KeyError: 'seconds'` (run=c94d0f1b). `fuse_glue` now says so once per
run, before the loop:
`WARN [glue] '<param>': per-iteration glue [<names>] receives the VALUE of the
one selected column '<col>' (e.g. a dict), not a table. ...`. Several selected
columns log an INFO naming the sub-table's columns. Iterate selections, column
groups and whole-table glue are not warned about. Owner:
`scidb.run.glue._note_selection_before_glue` (columns from
`scifor.resolve_selected_columns`). Tests: `scidb/tests/test_glue.py`
`TestSelectionBeforePerIterationGlueWarns`.

**A glue's own error names the glue (since 2026-12-14).** `_call_glue` re-raises
the glue body's exception unchanged (type and traceback), with a note
(`exc.add_note`): `in glue '<name>' on input '<param>', given a dict with keys
[...]`. `scifor.failures.exception_message` puts notes in the failure record's
message, so the note reaches the journal and the GUI. In a MATLAB run the
record of a Python exception is built by Python (see
error-surfacing.md §4), so the blame is `user_code` with the glue's line as the
user frame, and the MATLAB loop's context reads `glue on <param> failed`, not
`failed to filter <param>`. Tests: `TestGlueErrorsNameTheGlue`,
`tests/matlab/scifor/TestSciforPythonFailures.m`.

## 5. A glue node is not a step

Glue has no run button and no run state (D5). It is transient by construction,
so a standalone run would produce nothing and a state badge would describe
nothing.

The rule that must be enforced in code: **`build_backend_pipeline` must never
emit a `StepSpec` for a glue node.** Glue is a property of the consuming step's
*input binding* — a `glue_chains` entry in the target dict alongside
`path_input_params` / `parameter_params` — not a node in the compiled pipeline.

```
Run analyze_emg (per-iteration glue, the default):
    load RawEMG                     (Step 10, bulk)
    virtual glue rids               (fusion: identity only)
    for each iteration:
        x = glue_drop_baseline(x)   (Step 16, in-memory, not saved)
        analyze_emg(x)              (saved as normal)

With whole_table=True the glue call moves up to the fusion point and runs once
on the loaded table.
```

Whole-pipeline runs topologically order **function nodes only**; each glue node
collapses into the binding of whatever it feeds. A glue node feeding nothing is
never executed — that is not an error and must not red the canvas.

Two places currently assume "a node on the canvas is a step," and both need to
learn otherwise: `execution_service.build_backend_pipeline` /
`derive_fn_targets`, and `services/run_service.py`'s per-node Run route (which must *refuse*
a glue node id rather than compiling an empty pipeline and reporting a
successful run that did nothing).

### 5a. Testing glue on its own ("🧪 Test glue", 2026-12-10)

**Why it exists.** In a MATLAB run, Python glue runs inside MATLAB's embedded
Python (prepare, or `scimatlab.bridge.apply_path_glue` for a PathInput). The
GUI's debugpy session is attached to the GUI server only, so a breakpoint in
the glue never stopped, while MATLAB breakpoints did. Attaching a second
debugger inside MATLAB was planned and deferred (it needs a MATLAB-side spike).

**What it does.** Right-click a glue node → *Test glue* (one item per consumer
when it feeds several; a glue chain is followed to its function,
`frontend/src/components/DAG/glueConsumers.ts`). This sends an ordinary
`start_run` for the **consumer** with `run_options.glue_test = true`, and:

| Piece | Where |
|---|---|
| The flag's one reader | `run_service.is_glue_test` |
| Stays in Python, even for a MATLAB consumer | `run_service.start_run` skips `route_matlab_single_run` |
| A Try: save off, skip_computed off, nothing recorded, no dispatch wiring | `_resolve_run_options`, `_resolve_variants` |
| The consumer is replaced, outputs are `[]` | `scidb.run.try_step.GlueProbe`, `run_service._glue_test_call` |
| Same input as the real run | The chain as built (per iteration), for a consumer in either language |
| The report | `GlueProbe.describe` → `run_done.try_results`, shown by `TryPopup` (no picker: every location) |

Because the run happens in the GUI server, the extension attaches debugpy as for
any Python run (`TryPopup` sends `language: 'python'` for that reason), so
breakpoints and stop-on-error work in the glue.

**Container types can differ for a MATLAB consumer.** The test runs in a
Python loop, so the glue gets the value a Python consumer would get. The real
MATLAB run hands it `to_python` of MATLAB's value: the same data, but for
example a struct's fields as numpy arrays where the stored value had lists. A
glue that passes the test and fails in the run is usually this; the run's
failure names the iteration.

**Not covered:** bugs in the MATLAB↔Python conversion itself (the test never
crosses the bridge), and MATLAB glue (refused in a Python run, as always).

**Log lines:** `[glue-test]` in the server log (`testing the glue feeding …`,
`target N: consumer=… chains=[name (whole_table=…)]`), per location at DEBUG
from scidb (`[glue-test] {location}: param=shape`), and the summary
`[glue-test] glue into …: N location(s)`. Browser console:
`[glue-test] menu on <id>: N consumer(s)`.

Tests: `scidb/tests/test_glue_probe.py`, `scistack-gui/tests/test_glue_test_run.py`,
`frontend/src/components/DAG/glueConsumers.test.ts`.

---

## 6. Diagnostics

The predicted confusing failure is **"I edited my glue and nothing recomputed."**
The log trail is designed to make that a two-minute read:

1. `[glue] '<param>': chain = [glue_a, glue_b] (hashes …)` — INFO, every run.
2. `[glue] '<param>': applied <name> (+col, -col, dtype changes) in Ns` — DEBUG.
3. `[glue] virtual record <rid> for input <rid> (chain <hash>)` — DEBUG.
4. `[skip] '<fn>': binding '<param>' changed (<old rid> → <new rid>)` — the line
   that proves a glue edit propagated into the invocation graph.
5. `[glue] '<param>': no glue chain` — DEBUG, when wiring was expected to carry
   one; catches an edge drawn to the wrong handle.
6. `[edge_resolver] parameter '<p>' is fed through glue [<chain>] from <kind>
   '<ref>'` — INFO, at graph build and before every run. The **kind** is the
   thing to read: it decides which of §4a's three application sites applies.
7. `[glue] '<param>': applied N node(s) to the constant value` — INFO, the
   constant-fed path, stating that the glued value is what gets recorded.
8. `[edge_resolver] glue node '<g>' has N incoming edges [<id>:<handle>…]` —
   WARNING listing the **handles**, because the usual cause is a renamed glue
   parameter leaving a stale edge that is still the one followed.
9. `[glue] '<param>': fed by a PathInput — chain applied once per distinct
   resolved path, in the loop` — INFO in prepare, the PathInput head.
10. `[glue] '<param>': path <p> glued (miss)` / `(cached)` — DEBUG per combo.
    Ends with an INFO summary: `[glue] '<param>': N distinct path(s) glued for
    M combo(s)`. If N equals M on a coarse PathInput, the cache is not working.
11. `[skip] <fn>: '<p>' is a PathInput-fed glue; skip_computed compares its
    virtual glue record <vrid>` — INFO, the PathInput twin of line 7's skip
    counterpart.
12. `[glue] '<param>': MATLAB glue applied to the constant before prepare` —
    MATLAB INFO, the constant head in a MATLAB run.
13. `[glue] '<param>': <name> (<language>) runs once per iteration, on the
    slice the function receives` / `... runs once, on the whole loaded table (N
    rows)` — INFO in `fuse_glue`, one per node, every run in either runtime
    (`glue.site_line`). The first line to read when a glue sees more or fewer
    rows than its author expected. After the loop: `[glue] '<param>': <names>
    ran per iteration: N call(s), T s` (`glue.iteration_summary_line`, logged
    by the Python loop, the bridge and `+scidb/for_each.m`). N should equal
    the iterations that ran.
14. `[glue] '<param>': hop chain_hash=<h> whole_table=<b> set_signature=<s>` —
    DEBUG on save. Compare with
15. `glue prediction: param=<p> chain_hash=<h> whole_table=<b>
    set_signature=<s>` — DEBUG in `_glue_virtualize`. If a glued node is falsely
    red, these two lines disagree on the mode or the signature.

---

## 7. Deliberately out of scope

- **Row-changing glue** — use a function node with a saved output.
- **Mixed-language chains** on one param (§1, "Which language runs where").
- **MATLAB glue in a Python run**: refused (§1). Revisit with `matlab.engine` if
  someone needs it.
- **File-content staleness behind a glued PathInput**: same as a plain
  PathInput (§1).
- *(Removed 2026-11-17.)* Glue on a PathInput-fed param used to be refused,
  because no table exists at the fusion point. It does not need one: it runs
  per path (§1).
- *(Removed 2026-11-17.)* MATLAB glue on a constant-fed param used to be
  refused. It now runs in MATLAB before prepare (§1).
- **Glue → variable node wiring** — there is no saved output to land.
- **Persisting glue data** in any form. Only the provenance node is written.
- **Two storage forms** (a one-liner in GUI state *plus* files for multi-line
  glue). Two constructs for one concept is exactly the Constant/Sweep split that
  D6 deleted; it would fork the hashing and MATLAB paths permanently.

## A note on the writable surface

`glue_dir` **widens the GUI's writable surface** from `entities_file` alone to
`entities_file + glue_dir` — a deliberate amendment to
`entity-editability-model.md`'s confinement rule, which said GUI writes are
confined to the entities file so the GUI never edits a hand-written module. The
spirit is preserved: still one designated, GUI-owned location, still never a
user's own module. But it is a change to a stated contract, not an oversight.

`glue_dir` must be threaded through **all four `_render_scistack_toml` call
sites** or it is silently dropped on the next Paths-popup save — the documented
trap in `code-discovery-categories.md`.

## See also

- `.claude/plan-free-code-glue-nodes-26-09-03.md` — the plan, with stages,
  tests and open risks.
- `archive/scidb-for-each-internals.md` — Steps 10/11/12/16/19, the fusion point and
  everything it must not disturb.
- `database-model.md` — the canonical provenance schema (`archive/bipartite-provenance.md`
  is the older as-built note and is partly stale).
- `function-input-resolution.md` — the edges-only binding rule glue inherits.
- `entity-editability-model.md` — the confinement rule this feature amends.
- `code-discovery-categories.md` — how the six existing kinds are discovered;
  glue would be a seventh, classified by name prefix in `scidb.project.discover`.
- `matlab-run-database-ownership.md`, `matlab-path-resolution.md` — the MATLAB
  execution constraints behind the language rule in §1.
