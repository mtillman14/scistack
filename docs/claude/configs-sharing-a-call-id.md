# Configs sharing a call id, and superseded glue versions

*Written 2026-12-11 after a scistack-debug.log triage: `filterDelsys`, the last
step of a submodule, stayed red after every clean run, so the placement stayed
red too. Read with [function-node-colour.md](function-node-colour.md) (who
decides green/red) and [free-code-glue-nodes.md](free-code-glue-nodes.md)
(glue identity).*

## The symptom in the log

```
expected_invocations(filterDelsys): call_id=a0493e07c36ff853 matched 2/2 config(s)
node filterDelsys: red — 14 expected invocation(s) not present, ...
state(filterDelsys call_id=a0493e07c36ff853): red (up_to_date=14, stale=0, missing=14)
[status] filterDelsys call_id=-: ✅ Succeeded · 14 of 14 present (needs_running=False)
```

Present equals missing, and the step verdict (`scidb.provenance.status`, counts
locations) says succeeded while node state (`scidb.provenance.state`, counts
invocations) says red. The submodule is not the cause: identity is the same
with or without one ([submodule-ports.md](submodule-ports.md), "Identity").

## Why one call site can have several configs

`function_variant_configs` returns one config per distinct recorded call
shape. `expected_invocations_for_function` predicts **each** config over the
current input records, and the node is green only when every predicted
invocation is present.

A call id (`CallSite`) names the call site. It deliberately ignores some things
a config still carries, so several configs can match one call id:

| Field the call id ignores | Meaning of two configs differing in it |
|---|---|
| glue body hash (`glue_chains` hash, `constant_glue`, `pathinput_glue`) | Two **versions** of one wiring. Only the newest is expected (below) |
| `selectors` | Different column selections. Both expected |
| `display` | Display-only constants. Both predicted as recorded |
| `iteration_level` | Ran at two levels. Both expected |
| `selection` | A narrowed run. Both expected |

Not on this list: a different constant value, PathInput name, glue chain
(names), `as_table`, `distribute`, `across_variants` or named PathOutput gives
a different call id. A PathInput's template or root folder changes neither the
call id nor the predicted ids (identity is the name).

## The rule for glue versions

An edited glue body is a new version at the same call site, like an edited
function body. The function's version arrives live (`fn_hash`), so an old one
is never predicted. A glue's version is read from history, so every version
ever run stayed its own config and was predicted forever. Once an input was
saved again, the old version's invocations over the new records could never be
written: red after every run.

Owner: `query.drop_superseded_glue_versions`, called by
`expected_invocations_for_function`.

- `function_variant_configs` splits its dedupe key into `wiring_key`
  (everything except the glue version, with glue **names**) and the glue
  version. `wiring_key` is stored on each config. The key is spelled once.
- Configs with equal `wiring_key` are versions of one wiring. The one whose
  outputs were saved last (`_record_save.timestamp`) is kept; the rest are
  dropped from the expected set. Save time, not `_run`: a terminal MATLAB run
  leaves no `_run` row.
- No query runs unless some wiring has two versions.

A glue hash can change without the user editing the glue body:

- a Python glue is AST-hashed with the helpers it calls, so an edited helper
  changes it;
- a Python glue whose callable could not be loaded falls back to a hash of its
  source text, a different number for the same body (`_compute_glue_hash`);
- a recipe change, e.g. `:whole` added for whole-table chains on 2026-12-10.

## Limits

- **A glue edited and not yet re-run still reads green.** The newest recorded
  version is the old one. `skip_computed` sees the edit at run time. This was
  already so before the rule.
- **Other fields are not superseded.** Two configs differing by selector or
  level are both expected. If one can no longer be written, the node is red;
  the diagnostic below names it.
- **Not confirmed on the user's database** as of writing: the log did not say
  how the two `filterDelsys` configs differed. Ruled out from the log: level,
  selection, display (same level, 3 bindings each), constants and PathInput
  spec (see above). Left: glue hash or a selector. A Dec 6 copy of the
  database had glue chain `3c8d176ab785440b` where the 2026-12-11 run used
  `57939a2a8d2c0ca0`. Update this note when the diagnostic line settles it.

## Diagnosing it

- `expected_invocations(<fn>): call_id=<id> has N recorded config(s) ([n, ...]
  invocation(s) each); they differ in {field: [values]}` (INFO,
  `query.log_configs_sharing_a_call_id`): printed whenever a call id has more
  than one config, before anything is dropped.
- `expected_invocations(<fn>): N superseded glue version(s) of one wiring left
  out of the expected set (glue chains ..., last saved ...); the current one
  is ...` (INFO): the rule fired.
- `state(<fn> call_id=...): red (up_to_date=N, stale=0, missing=N)` with the two
  counts equal is the signature of a second config that cannot be written.

Test: `scidb/tests/test_pathinput_glue.py::TestEditedGlueNodeState` (run, save
the inputs again, edit the glue, run: green, 4 expected, both lines logged).
