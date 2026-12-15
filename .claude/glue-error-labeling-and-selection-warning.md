# Plan: label glue errors correctly + warn when a column selection feeds a per-iteration glue

## Trigger

Run `kxtseva1` / `run=c94d0f1b` (2026-12-14). `splitTrialsByGaitCycle_NoMatching_IgnoreExtraGaitEvents`
failed 10/10 combos with `KeyError: 'seconds'`. That error was raised inside the user's Python glue
`glue_convert_gait_events_seconds_to_samples`, which received the bare value of
`ColumnSelection(LoadedGAITRite, ['seconds'])`, a single column, so scifor delivers its value and not a table.
Three things made it hard to diagnose:

1. Journal said **"SciStack internal error, not caused by your code"**.
   `failure_from_mexception.m` sees a `MATLAB:Python:PyException` whose MATLAB stack has no user
   frame, so `classify_blame.m` says `internal`. The Python traceback, which *does* hold the user's
   glue frame, is dropped at the language boundary.
2. Context said **"failed to filter gaitEventsStruct"**. In `+scifor/for_each.m` (~L843–866) the
   glue transform runs inside the same `try` as `prepare_value`, so a glue failure is reported as a
   filtering failure. Neither the glue's name nor the Python traceback appears anywhere.
3. **Nothing said** that a per-iteration glue behind a single-column selection receives the
   column's *value* (here a dict), not a DataFrame.

## Changes

### 1. Python exceptions are classified by Python (one owner: `scifor.failures`)
- New `scifor.matlab_loop.failure_json(exc, fn_name, combo, stage) -> str`: runs
  `failure_from_exception` on the Python exception object and returns `ComboFailure.to_dict()` JSON
  (the shape MATLAB already emits; see `test_matlab_failure_record_shape.py`).
- `+scifor/failure_from_mexception.m`: if `err` is a `matlab.exception.PyException` with an
  `ExceptionObject`, it delegates to `failure_json` and decodes the result. If that call fails, it
  falls back to the current native path and logs a WARN. A DEBUG line records the delegation and the
  blame/rule. `classify_blame.m` is unchanged.
- Result for this run: blame `user_code`, and `user_frame` = the glue file:line.

### 2. Glue failures name the glue (owner: `scidb.run.glue.apply_glue_chain`)
- Wrap both `spec.call` sites (frame and non-frame). On a non-`GlueError` exception, call
  `exc.add_note(f"in glue '{spec.name}' on input '{param}', given a <type summary>")` and re-raise
  the same exception, so its type and traceback are kept. Also log a DEBUG line with the traceback.
- `scifor.failures.failure_from_exception`: append `exc.__notes__` to `message`. This covers Python
  runs as well.
- `+scifor/for_each.m`: give the transform its own `try` with the context `glue on <param> failed`
  (at both the prepare site and `call_group`), so it is never reported as "failed to filter".

### 3. Warn when a column selection changes what a per-iteration glue receives (owner: `fuse_glue`)
- In the `per_key` branch of `fuse_glue`, when `data` is a non-iterate, group-free `ColumnSelection`:
  - **one** resolved column → WARN, once per run: `'<param>': per-iteration glue [<names>] receives the
    VALUE of column '<col>' (a <type of first cell>), not a table. A glue that indexes df['<col>']
    will fail. Drop the column selection, or write the glue for the bare value.`
  - several columns → INFO naming the sub-table's columns.
- Use `scifor.resolve_selected_columns` to resolve the columns. It is the single resolver; the
  selection rule is not re-implemented.

## Tests
- `scidb/tests/test_glue.py`:
  - single-column selection + per-iteration glue logs the WARN, naming the column, the glue and the
    value type; a multi-column selection does not.
  - a glue that raises `KeyError` comes out of `apply_glue_chain` with the note naming the glue and
    param, and keeps its type.
- `scifor/tests`: `failure_from_exception` puts `__notes__` in `message`; an exception from a
  user-file glue has blame `user_code` and its `user_frame` points to that file.
- `scimatlab/tests`: `matlab_loop.failure_json` returns exactly the `ComboFailure.to_dict` keys; a
  source guard (as in `test_matlab_loop_source.py`) checks that `failure_from_mexception.m`
  delegates PyExceptions.
- `scimatlab/tests/matlab/scifor`: a for_each with a Python transform that raises gives a record with
  `blame=user_code` and the context `glue on <param> failed` (run in MATLAB by the user).

## Docs
- `docs/claude/error-surfacing.md`: Python exceptions crossing into MATLAB are classified by Python.
- `docs/claude/free-code-glue-nodes.md` §4c: what a per-iteration glue receives behind a
  ColumnSelection (1 column → value; more than 1 → sub-table), and the new warning.

## Out of scope
- Changing what a per-iteration glue receives (e.g. always a table). That would be a semantic
  change for existing glues; the warning makes the current rule visible instead.
- The user's glue itself (`aging-well-abilitylab/src/scistack_glue/...`).
