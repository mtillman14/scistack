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

If a test outside the stage fails, check whether it fails on `main` before
"fixing" it.

## 2. Before saying done: CI tripwires

These have failed CI after a release before. Check the ones the change
touches, cheaply:

- **scidb boundary:** a new `scidb.store.*` (or other non-public) import in
  scistack-gui or scistackplotdb means either import from a supported module or
  update `scidb.SUPPORTED_MODULES` on purpose. Run the `test_scidb_boundary.py`
  of each package you touched.
- **Import smoke:** `python -c "import scidb, scistackplot, scistackplotdb,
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

Only when asked. When the user says to cut, tag, push or move a tag, use
`/release`. If they say "don't wait for the tests", stop waiting: commit and
hand off, and say which tests were still running.

If the user is stepping away ("I'm leaving this running"), the approval covers
every stage, the frontend rebuild, the commit, the push and the release. Don't
stop to ask about anything the plan or its decisions already settle.
