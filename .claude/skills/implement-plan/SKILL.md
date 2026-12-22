---
name: implement-plan
description: Implement an approved SciStack plan stage by stage - targeted tests after each stage, logging and regression tests, CI tripwires checked, then hand off to /release if asked. Use when the user approves a plan and asks to implement it ("approved, implement all stages", "start the plan", "implement this plan").
argument-hint: "[path to .claude/plan-*.md]  (default: the plan approved last)"
---

# Implement an approved plan

CLAUDE.md owns the project rules, and `/release` owns tagging and publishing.
This skill is the order of work between "approved" and "done".

## 0. Before starting

- Re-read the plan file and every decision the user made after it was
  written. Their latest answers override the plan text. Update the plan file to
  match before writing code.
- Run `git status`. Uncommitted changes that aren't yours usually come from
  another Claude session. Don't stash, copy or revert them, and don't commit
  them unless asked.
- Tests run with `/workspace/.venv-linux/bin/python -m pytest`.

## 1. Each stage

1. Implement it in the layer the plan names.
2. Add the logging the plan lists (NOTE 2).
3. Add the regression tests the plan lists.
4. Remove the UI, code and arguments the stage makes obsolete.
5. Check LSP diagnostics on the files you touched.
6. Run **only the test files that cover the change**. Never run a whole
   package suite, `tests/` directory or the browser set "to be safe". CI does
   that. If you aren't sure which files cover it, grep the tests for the
   changed functions.

### Replacing a check, rule or reader: compare old and new before deleting

When a stage swaps the code that answers a question (is this up to date, which
record is current, what is drawn), the old code's tests only cover what someone
thought to pin. Before deleting it:

1. Write down every situation the old code answers, from its code and
   docstring, not only from its tests or a list of known differences.
2. Write one test that sets up each situation and asserts old == new. Every
   difference is either a decision the user made or a bug.
3. Change the state and ask again: **run, change one thing, check, run again,
   check.** Change each of: a Parameter value (replaced, and *added* beside the
   old one), an input's data, an upstream step two levels up, the wiring, the
   code. Assert the step *below* the change too, not only the changed step.
4. Then delete the old code. Keep the situations as tests of the new one.
5. Don't tag until the test files that read the answer have finished. If the
   user says not to wait, name the files still running and what they cover.

Situations that tests built on tidy data miss, each with the test in
`test_pipeline_status.py` that shows how to set it up:

- *Wrong green:* a new Parameter value adds a version and replaces nothing, so
  the step below must still be asked to re-run
  (`test_an_input_that_gained_a_version`).
- *Wrong red:* one subject has a trial another lacks, so not every combination
  is expected (`test_loader_with_uneven_files`).
- *Wrong red after every run:* a hand save over a middle result, then a re-run.
  Judge a place by its newest result (`test_a_hand_save_upstream_then_a_rerun`).

Use **uneven data** in these tests (a subject with fewer trials, a missing
file, a value run at some locations only), and cover **both kinds of step**:
one that reads files and one that reads variables. Test wrong green first; it
hides stale results. `TestAfterOneChange` is the step-3 test to copy.

### Browser tests

- When a stage changes what a node shows (colour, chip, edges), run the
  journeys that read it before tagging: `grep -ln "run_state\|node_state"
  scistack-gui/tests/e2e/*.py`. The unit tests of a colour rule all passed
  while a five-node pipeline a user would draw was red.
- No fixed delays in browser tests, either to stage a race or to wait for
  something that may appear. Wait for the event that causes it: hold a reply
  until the clicks are done (`test_gui_tab_switch_journey.py`); look for the
  canvas notice only once the canvas has stopped refreshing
  (`gui_e2e.wait_canvas_settled`). v0.4.71 failed CI on both: a change that
  makes a build slower turns every fixed wait into a failure.
- Before calling a CI failure flaky, find the line in its log that shows the
  app did the right thing. If there is none, treat it as a bug.

If a test outside the stage fails, check whether it fails on `main` before
"fixing" it.

## 2. Before saying done: CI tripwires

These have failed CI after a release before. Check the ones the change
touches, cheaply:

- **Guards, always, whatever changed:** `/workspace/.venv-linux/bin/python
  tools/guard_tests.py`. These scan the whole source tree ("raw lineage SQL
  lives in these modules"), so no choice of tests by changed module picks them.
  A guard that fails is usually right about the code: read the rule it names
  before adding a module to its allowlist.
- **scidb boundary:** a new `scidb.store.*` (or other non-public) import in
  scistack-gui or scistackplotdb means either import from a supported module or
  update `scidb.SUPPORTED_MODULES` on purpose. Run the `test_scidb_boundary.py`
  of each package you touched.
- **Import smoke:** `/workspace/.venv-linux/bin/python -c "import scidb, scistackplot, scistackplotdb,
  scistack_gui"`. This catches removed names that are still imported, and table
  declarations that fail at import time (LogTable NOT NULL without DEFAULT).
- **Frontend:** if `frontend/` changed, type-check and rebuild both bundles,
  then run the bundle-freshness test.
- **Snapshots/budgets:** if resolution or `get_pipeline` changed, run the
  golden-snapshot and statement-budget tests.
- **Ordering:** if ordering changed, grep the tests for literal ordered
  expectations.

## 3. Report

- A short summary: what changed per stage, and what was removed.
- Tests: exactly what ran and what passed. Say what didn't run.
- Read the report back once for contradictions (e.g. "v1/v2 are gone"
  alongside "v1/v2 still shown"), and for claims about the user's data that you
  haven't checked.
- Offer a `docs/claude` note if a concept was missing (CLAUDE.md).

## 4. Commit / release

Only when asked, or when the user is stepping away (below). When the user says to cut, tag, push or move a tag, use
`/release`. If they say "don't wait for the tests", stop waiting: commit and
hand off, and say which tests were still running.

If the user is stepping away ("I'm leaving this running"), the approval covers
every stage, the frontend rebuild, the commit, the push and the release. Don't
stop to ask about anything the plan or its decisions already settle.
