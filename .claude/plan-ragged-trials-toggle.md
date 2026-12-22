# Plan: choose whether a trial found in one variable is expected in all

*Approved 2026-12-21 (D1a, D2a, D3a); built 2026-12-21. Rule today: `docs/claude/planning-keys.md`.*

## The request

Trials that exist only in GAITRite count as missing EMG. You want a toggle: some
projects want that, about as many don't. Runs, plots and statistics don't change;
only what is counted as missing does.

## What you will see

In the Schema Keys dialog, under a key set to **Ragged**, one checkbox:

> ☑ A value found in any variable is expected in every variable

**Ticked** is today's behaviour. **Unticked**, each variable is only expected at
trials of its own. Measured with a prototype on your Dec 13 database (PLT005 has
15 GAITRite trials and 3 EMG trials):

| Variable | Ticked | Unticked |
|---|---|---|
| LoadedGAITRite | 25/25 | 25/25 |
| RawEMG, FilteredEMG | 14/26 | **14/14** |
| SegmentedEMG (reads both) | 44/59 | **44/47** (PLT005 trials 1-3, not run yet) |
| SegmentedEMG_TimeNormalized | 44/45 | 44/45 |

The Data view, location picker, step chips and `scidb` status all change
together, because they read one function.

## The rule when unticked

A trial is expected for a variable under a condition (subject, session, task) when:

1. the variable already has data there, or
2. the step reads variables, and **every** one of them has data there (a function
   used twice with different inputs: at least one use has all of its own), or
3. the step's last attempt there failed, or
4. for a step that loads files, there is a file there not loaded yet (already
   works this way: shown as ＋ new).

A condition with no expected trial stays one `(all)` row, so a subject with no EMG
at all still shows as missing. An input saved above the trial level (one value per
session) counts as present at each trial. Crossed and planning keys are untouched.

## Stages

1. **scidb.** `store/key_roles.py` (owner of the roles) gains `ragged_shared(db)`
   and `set_ragged_shared(db, value)`, stored in a small append-only table, like the
   roles. `status.planned_locations`, the one owner of the rule, reads it; its three
   callers in `status.py` pass the variable and the step's inputs separately, plus
   the failed locations. The table is declared for project bundles.
2. **GUI.** The checkbox, saved by the dialog's existing Save (`set_key_roles` and
   `save_schema_drawing` pass it on). Rebuild both bundles.
3. **Docs.** `planning-keys.md`, its cases file, the manual-testing list.

**Logging:** `[key_roles] ragged values shared across variables: on -> off
(source=gui)`; the `planned_locations` line gains `ragged_shared=` and how many
trials were left out, with one example.

**Tests:** `test_planning_keys_cases.py` (both settings), `test_pipeline_status.py`
(uneven trials; a step with two inputs; a failed trial stays ✕; a new file is ＋; a
subject with no EMG still shows), `test_picker_agrees_with_data_view.py` (both
settings), `test_bundle.py`, `test_table_registry.py`, GUI
`test_step_status_service.py`. With the box ticked, every existing test must pass
unchanged.

**CI tripwires:** `tools/guard_tests.py`, table registry, scidb boundary, bundle
freshness, browser journeys, and `tools/check_gui_against_db.py` on the AFL copy.

## Risks

- **Unticked hides real gaps.** If EMG trial 4 should exist but its file was lost,
  nothing says so. That is the trade you are choosing, so the checkbox says it.
- **A failed load must stay visible.** It saved no data, so rule 3 is needed. The
  prototype did not have it.
- **A failure upstream shows once**, at the step that failed. Steps after it don't
  list that trial.
- **An exclusion at a trial no longer expected** isn't listed (your PLT003 trial 4).
  It stays stored and returns when the box is ticked.
- **Two owners?** The hidden Expected Locations feature has a similar idea
  (`per_parent`). It is not read here, and stays hidden.
- **Nothing is removed**, and no saved data changes.

## Not in this plan

A choice per variable, "expected" lists, changes to runs.

## Decisions

- **D1. One setting for the project, or one per ragged key?** a) **project-wide
  (recommended)**: one box, simplest to explain. b) per key: trial and cycle could
  differ, but they are counted together, so the rule gets hard to predict.
- **D2. A step that reads two variables:** a) **expect a trial only where both have
  it (recommended)**: that is where the step can run. b) where either has it:
  SegmentedEMG stays 44/59, showing 12 trials that can never run.
- **D3. Default:** a) **ticked (recommended)**: no project's counts change until
  someone chooses. b) unticked for new projects.
