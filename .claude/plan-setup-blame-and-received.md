# Plan: say when a failure is your setup, and show what your function received

*Approved 2026-12-20: D1 (a), D2 (a), as recommended. Status: IMPLEMENTED 2026-12-20 (uncommitted; GUI bundles not rebuilt yet: they must be built from committed source).*

Deviations found while implementing:
- `MissingSchemaKeyError` became a `UserValueError` ("Fixable in your function"), not setup: it is about blank keys in the table the function RETURNED.
- `glue.py:182` (GlueSpec language) left alone: the GUI builds GlueSpecs, so a bad language is a SciStack bug, not the user's setup.
- Added, same family: `foreach.py:1088` (distribute to an iterated key), `foreach.py:2872` (no data columns), `distribute.py:101` (target is not a schema key).

You asked for items 1 and 2 of `.claude/next-work-2026-12-20-errors.md` together.
- Item 1: when SciStack itself stops a run because of something you configured, the error should be labelled as setup, not as a SciStack internal error.
- Item 2: every failure should show what your function was handed, so you can tell your logic from your setup.
- Out of scope: MATLAB's own refusals, where each input came from, and items 5 and 6.

## What you'll see (before → after)
- Example: a column selection names a column the table doesn't have. Column names below are illustrative.
- Before: "SciStack internal error, not caused by your code. KeyError: "Column(s) ['heel_strike'] not found. Available columns: [...]"".
- After: "Problem with your setup or data. Column(s) ['heel_strike'] not found. Available columns: [...]". The label changes, and the stray quotes go.
- Example: your function raises `IndexError` on line 42.
- Before: "Error in your function F", then the traceback.
- After: the same, plus a line "It received: events=DataFrame 0x5 (subject, trial, …), fs=float".
- An empty table, or a value of the wrong type, shows the setup fed it wrong data. Inputs that look right point at the function's logic.

## Stage 1 (scifor, scidb): SciStack's own checks of your settings get the setup label
- Some errors are raised by SciStack on purpose: it checks what you configured and stops. Examples: you select a column the table doesn't have, or `distribute=` names a key that isn't in your schema. This plan calls them "checks of your settings".
- Today these are plain `ValueError`/`KeyError`/`TypeError`.
- `classify_blame` (`scifor/src/scifor/failures.py:473`) calls any exception "internal" unless it is an `ActionableError` (SciStack's marker for "you can fix this").
- Add three classes to `scifor.failures`, next to `ActionableError`:
  - `SetupError(ActionableError, ValueError)`;
  - `SetupKeyError(ActionableError, KeyError)`, whose `__str__` returns the message without quotes;
  - `SetupTypeError(ActionableError, TypeError)`.
- `DistributeError` and `MissingSchemaKeyError` gain the `ActionableError` base. They keep `ValueError` and `scifor_fatal`.
- Rule for changing a raise site: its message names something you wrote or set, such as an argument, a column, a schema key, `ColName`, a template or `Fixed`. A site where that isn't clear stays as it is.
- Known sites, each re-read before changing it:
  - scifor `foreach.py`: 822, 987, 1051, 1066, 1083, 1193, 1205, 1250, 1263, 2866, 2922.
  - scidb `run/`: `foreach.py:574`, `foreach_common.py:470`, `foreach_common.py:667`, `foreach_load.py:318`, `foreach_load.py:654`, `foreach_call.py:56`, `glue.py:182`.

## Stage 2 (scifor, scistacklog, GUI): the failure record carries what the function received
- `describe_received` (`failures.py:535`) stays the only wording (types, sizes and column names, never values). Cap it at 500 characters.
- Changes to the record:
  - `ComboFailure` gains `received: str = ""`, carried by `to_dict`/`from_dict`;
  - `failure_from_exception` takes `received=`;
  - `received` is never part of `reason`, so grouping doesn't change.
- `_record_iteration_failure` (`scifor/foreach.py:126`) puts the text on the record. The existing WARN reads it from there.
- It is filled when your function itself raised, for the first failing location of each error (as the WARN is today). Otherwise it is `""`.
- Readers, all reading `example.received`:
  - the journal's `_failure_block` (`scistacklog/journal.py:160`);
  - the GUI run console, `_console_block` (`run_failures.py:49`);
  - `FailuresPanel.tsx`, under the blame label.
- MATLAB: `+scifor/failure_from_mexception.m` adds `'received', ''` so the shape test stays equal.

## Risks
- Two owners: none added. Before this, the WARN built its own `received` string. After it, the WARN and all three readers use the record's.
- History in live state: not applicable. A rerun replaces the failure list per node (error-surfacing.md §2).
- Simplest version: one rule ("anything raised while preparing inputs is setup") was rejected. That step also runs your `select_rows` hook, so your own bugs would read as setup.
- Database or Python: not applicable.
- New bug classes:
  - A site wrongly marked as setup hides a real SciStack bug. Mitigation: the rule above, and ambiguous sites are left alone.
  - An `ActionableError` passes through `as_user_value_error` unwrapped (`failures.py:776`), and `scidb/model/exceptions.py:173` sorts by it; check both at each site.
- Deleted: the WARN's private `got` string in `foreach.py:161`. No functionality is lost.
- Layer: classification stays in scifor, wording in scistacklog, and the GUI only renders.

## Logging
- The existing DEBUG `failure_from_exception: … -> blame=setup via <Class> is an ActionableError` shows each new label. The scifor WARN keeps "received: …".

## Tests (targeted)
- `scifor/tests/test_blame.py`:
  - real `for_each` runs give blame=setup for a missing column, a `distribute=` that names no schema key, and `ColName()` without an iterate input;
  - `str(SetupKeyError("m")) == "m"`.
- `scifor/tests/test_failures.py`: `received` names the inputs, is capped, and isn't in `reason`.
- `scistacklog/tests/test_journal.py`, `scistack-gui/tests/test_run_failures.py`: the "It received" line is rendered.
- Existing tests that pin a converted site's message: grep each message and run those files.

## CI tripwires
- `scimatlab/tests/test_matlab_failure_record_shape.py`: needs the `.m` key.
- Bundle freshness (BUILD_SOURCE.json): rebuild the committed GUI bundles after the `FailuresPanel.tsx` edit.
- The scidb boundary is safe: scidb already imports `scifor.failures`.

## Docs
- `docs/claude/error-surfacing.md`: add `received` to §1, and the Setup* rule to §7.
- `docs/guide/reading-your-log.md`: explain the "It received" line.

## Not in this plan
- MATLAB-native refusals, which need an identifier convention.
- Where each input came from (variable, variant).
- Wrong-node attribution (item 5).
- The two user-frame renderers (item 6).

## Decisions
- D1: how to mark SciStack's checks of your settings (the ~18 places listed in Stage 1) so they are labelled as setup.
  - Options: (a) three general error types (`SetupError`, `SetupKeyError`, `SetupTypeError`), reused at every check, or (b) a new named error type for each check (e.g. `ColumnNotFoundError`).
  - Recommended: (a). There are fewer names, and each message already says what's wrong.
- D2: where `received` is shown.
  - Options: (a) the journal, run console and Failures panel, or (b) also the Problems panel.
  - Recommended: (a). A Problems entry has room for one line, and the message comes first.
