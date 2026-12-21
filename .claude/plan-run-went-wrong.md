# Plan: a run that went wrong says so, and says why (starting with zero combinations)

*Decisions answered 2026-12-21: D1 (a), D2 (a), as recommended. Status: all four stages built 2026-12-21, uncommitted.*

*Changed while building:*
- *The owner is `scidb/provenance/narrowing.py`, not `scidb/run/`: the run report and recorder read it, and `run` already imports `provenance`.*
- *The "database has" list uses `distinct_schema_values` (one query per key, zero runs only) instead of data in memory, because that call owns the level order.*
- *When no key was passed as `[]` (the scope supplies the only key), the existing-data filter never runs. The missing key is then looked up at a new step, "no input data at these combinations".*
- *MATLAB never enters its loop with 0 combinations and stored no run at all; the bridge now records it.*
- *`shouldAutoOpen` became `tabsToOpen`: with "Open after every run" off, only the steps where nothing ran get a tab; with it on, they come first.*

You asked that any run that doesn't do what was expected tell you it went wrong and help you find out why. The first case to build: a run with **zero combinations** always opens a popup that has everything needed to diagnose it. Agreed defaults: a multi-step run shows one window at the end, with every step that went wrong; a run that was all "already up to date" is fine (no popup); scripts and MATLAB print the same explanation, because scidb owns it. Scope call: only zero combinations is built now. Other "went wrong" cases are listed under "Not in this plan" for later.

## The motivating case (scistack-debug.log, 10:07:41 and 10:09:31)

`plot_smmi_norms` on the tab scoped `task = bioimpedance`, level subject / session / task. The database has no `task = bioimpedance` (its tasks are ROM, MMT, Grip, Pinch), so the existing-data filter removed both combinations (2 → 0). The only warning was a GUI log line telling you to check the wiring and PathInputs, which was wrong.

**Before:** no window opens. The node stays red, the console's last line is `0 completed, 0 failed, 0 no data`, and the reason is buried in the log as "filtered 2 non-existent schema combinations".

**After this plan**, the run report window (the one you open today by double-clicking a run in the Runs tab) opens by itself with this at the top, marked as a problem:

> **Nothing ran: 0 combinations.**
> - Level: subject, session, task.
> - subject: PLT003, PLT005 (from the database). session: E01 (from the database).
> - task: bioimpedance (from this tab's scope). **The database has no data at task = bioimpedance.** It has ROM, MMT, Grip, Pinch.
> - 2 combinations were built; the existing-data filter removed both (2 → 0).

The same lines print in the run console, in a Python script and in MATLAB.

## How it works (one owner: scidb)

Terms used below: the **existing-data filter** is the step that keeps only the combinations some saved data already has. A run's **verdict** is the one-word outcome on its card in the Runs tab (OK, Partial, Failed, Nothing ran, …); scidb already decides it.

- While it builds the combinations, scidb's run preparation (`foreach_prepare.py`) keeps a short **narrowing trail**: for each key, where its values came from (the caller, the tab scope, the database, files on disk) and how many there are; then for each step that removes combinations (PathInput discovery, the existing-data filter, exclusions), its count before and after. That's a handful of numbers per run, all already computed today, and nothing extra on the normal path.
- Only when the result is **zero**, scidb also works out the culprit key, from data that's already in memory: for each key, the values tried that no existing combination has, and the values the database does have (from the existing-combination set the filter already loaded; no new query). If no single key is to blame, it lists up to 6 of the combinations that were tried and don't exist.
- The trail goes into the run's stored summary (`_run_summary.notes["narrowing"]`, next to failures and save skips; no schema change). The Python path (`foreach.py`) and the MATLAB path (`scimatlab/bridge/entry.py`) both run the same preparation and both have a `RunRecorder`, so both store it.
- One new module, `scidb/run/narrowing.py`, owns the trail and **the wording** (`explain_zero(trail) -> lines`). The run report, the console and the log all print its lines, so they can't say different things.
- If zero combinations happened but no recorded step removed any (for example scifor's own loop filtered them), the explanation says so: "0 combinations, and no step SciStack records removed them", and logs it at WARN. That's how we find the next gap.

## Stages

**Stage 1 (scidb): the trail and the wording.**
- `scidb/run/narrowing.py`: the `Narrowing` record (key origins and counts, steps with before/after, the zero-case detail) and `explain_zero`. Values shown are capped like other run-summary settings (80 characters per value, at most 6 listed, then "+N more").
- `foreach_prepare.py` fills it where each of these already happens: the tab scope's values, keys filled from the database, keys filled from files on disk, the existing-data filter, and exclusions. The dry-run preview calls the same `_existing_combos`, so it prints the same explanation.
- `RunRecorder` stores it in `notes["narrowing"]`, only when something was removed or the total is zero.
- When a run ends with 0 combinations, `for_each` prints the `explain_zero` lines to the console (Python and MATLAB).

**Stage 2 (scidb): the run report shows it.**
- `run_report._summary_attention` adds one problem item, kind `zero_combinations`, whose text is the `explain_zero` lines.

**Stage 3 (GUI): the window opens, and the wrong warning goes.**
- `shouldAutoOpen` (`runReportTypes.ts`): open when any run in `run_done.reports` has the verdict "Nothing ran" (see D1, D2), whether or not "Open after every run" is ticked. For a multi-step run, the window already opens with one tab per node; it opens on the first tab that has a problem.
- Delete the `ran_nothing` WARN in `run_service.py` (lines ~1336–1351). scidb's own log line replaces it.
- Rebuild the GUI bundles from committed source.

**Stage 4 (docs).** `docs/claude/run-report.md` (the new note and the open rule), `docs/claude/tab-scope.md` (what a scope value the database lacks does to a run), and a short "Why did nothing run?" paragraph in `docs/getting-started/checking-your-pipeline.md` and its GUI version `checking-your-pipeline.ui.md`.

## Logging

- New INFO from scidb at the end of a zero run: `[narrowing] plot_smmi_norms: 0 combinations — task: tried ['bioimpedance'] (scope), database has ['ROM', 'MMT', 'Grip', 'Pinch']; existing-data filter 2 → 0`.
- New DEBUG per run: `[narrowing] keys: subject=2 (database), session=1 (database), task=1 (scope); steps: existing 2→0`.
- WARN when zero has no recorded cause (above).
- Kept as is: `filtered N non-existent schema combinations (from X to Y)`; `test_pathinput_ragged_existing_combos.py` asserts its wording.
- GUI: the existing `[run_report] part=summary run=… N attention item(s)` line gains the verdict (`verdict=nothing_ran`). The window fetches that summary to decide whether to open, so the log shows each decision's input. The existing `[run_thread] run recorded as …` line stays.

## Tests (targeted)

- New `scidb/tests/test_narrowing.py`: (1) scope value the database lacks → zero, task is the culprit, database values listed; (2) exclusions remove every combination → the exclusions step is named; (3) two keys each fine alone but never together → "no single key", the missing combinations listed; (4) a normal run stores no trail and costs no extra SQL statement.
- `scidb/tests/test_run_summary.py`: extend `test_a_run_that_saves_nothing_is_still_recorded` to assert `notes["narrowing"]`.
- `scidb/tests/test_run_report.py`: the `zero_combinations` problem item and its text.
- `scimatlab/tests/test_bridge_run_summary.py`: a MATLAB-path run with zero combinations stores the same note.
- `scistack-gui/frontend/src/components/RunReport/runReportTypes.test.ts`: `shouldAutoOpen` opens for "Nothing ran" with the option off, and still doesn't open for an "ok" run with the option off.
- `scistack-gui/tests/test_run_report_service.py`: a zero run's report carries the item.

## CI tripwires

- Query-count tests (`scidb/tests/test_invocation_edges_batched.py`, `test_variant_cards.py`) and `scistack-gui/tests/test_get_pipeline_statement_budget.py`: the trail adds no SQL, so these should not move (test 4 above pins it).
- scidb boundary imports / `SUPPORTED_MODULES`: the new `scidb/run/narrowing.py` module.
- No new table, so no table-declaration (LogTable) change.
- `scidb/tests/test_run_report.py` expectations of `attention` lists for runs that saved nothing.
- GUI bundle freshness (stage 3).

## Risks (adversarial pass)

1. **Two owners?** Today "nothing ran" is decided twice: scidb's verdict and the GUI's own `ran_nothing` sum. The plan deletes the GUI one. The wording has one owner (`explain_zero`).
2. **History leaking into live state?** The trail belongs to one run, is stored with that run, and is never read as a default. A later run writes its own.
3. **Simplest version?** You literally asked for "a popup". The plan reuses the run report window (it already has tabs per step and a problem list) instead of a new dialog. If you'd rather have a small separate dialog, say so.
4. **Database or Python?** The culprit search is set arithmetic over data already loaded. Moving it to SQL would add a query.
5. **New bug classes:** the trail could disagree with what scifor actually ran if a later step narrows further; the "no recorded step removed them" WARN catches that. With D2 (a), a first run where every location has no data yet will now open the window; that is intended (nothing was computed), but if it feels noisy, D2 (b) narrows it.
6. **What gets deleted:** the GUI WARN and its `ran_nothing` sum. Nothing you can see is lost: its advice (wiring, PathInputs) shows up only when those are the real cause.
7. **Layer:** the trail and wording are in scidb; the GUI only opens the window.

## Not in this plan (later "went wrong" cases, each detectable today)

- A step removed **almost** everything (for example 100 → 3): the same trail, with a threshold.
- Every saved output is empty or all NaN (`findings.py` already stores this per record; only the popup rule is missing).
- The run finished "ok" but expected locations are still missing (`run_report._expectation_attention`, hidden from the GUI since #28).
- Buttons in the popup that fix the cause (for example "Change the tab's scope").

## Ideas considered (Haiku swarm, 1 round, 7 angles)

- Architecture 1: record the narrowing in scidb, explain it as a run-report item. **Kept** (NOTE 3, 4).
- Architecture 2: delete the GUI WARN; read scidb's verdict. **Kept.**
- Architecture 3: no new popup component; reuse the run report window. **Kept.**
- Reuse 1: extend `RunRecorder.notes` + `_summary_attention`. **Kept** (merged with Architecture 1).
- Reuse 2: the auto-open rule follows the verdict. **Kept**, as D1/D2.
- Reuse 3: don't push zero combinations through the failure `remedy` (no exception owns it). **Kept.**
- Logging 1: store zero as a `findings.py` finding. **Dropped**: findings describe a saved record; a zero run has none. Merged into the notes trail instead.
- Logging 2: extend existing test files. **Kept** (Tests section).
- Logging 3: a test that greps log text. **Dropped**: brittle; the tests assert the stored trail instead.
- UX 1: "Nothing ran" popup laid out like RemedyDialog, with [Change scope] buttons. **Kept in part**: the text, in the run report window. Buttons moved to later.
- UX 2: store per-key values and the scope pin; build the sentence in scidb. **Kept.**
- UX 3: the WARN says the same sentence as the popup. **Kept**, as deletion: scidb's line replaces it.
- Simplicity 1: one problem item, no new UI. **Kept.**
- Simplicity 2: the GUI's `ran_nothing` sum duplicates the verdict. **Kept** (deleted).
- Simplicity 3: later cases (almost-all removed, all NaN, missing expected). **Kept** under "Not in this plan".
- Performance 1: the trail is a few ints in `notes`. **Kept.**
- Performance 2: culprit search only on the zero path, by per-key set intersection. **Kept.**
- Performance 3: collector stays empty on the normal path; dry run shares it. **Kept.**
- Performance (not recommended by the agent): moving the filter into SQL. **Dropped**, agreed.
- Security 1: show where= / locations= as plain text with the 80-character cap; no HTML rendering. **Kept** (the webview renders text nodes only; checked).
- Security 2: cap the number of lines and values. **Kept** (6 listed, "+N more").
- Security 3: make sure export redaction covers the stored trail. **Dropped**: `redact_tables` already makes one text pass over every table.

## Decisions (answered 2026-12-21: D1 a, D2 a)

- **D1. When does the window open for a zero run?** (a) Always, even with "Open after every run" off; (b) only when that option is ticked. **Recommend (a):** you asked for "always", and today the rule never opens it for a zero run, even when ticked.
- **D2. Which runs count as "went wrong" for opening it now?** (a) Verdict "Nothing ran": zero combinations, and also runs whose combinations all came back "no data"; (b) zero combinations only. **Recommend (a):** both computed nothing, and the report already explains the "no data" ones. Failed runs keep their existing surfaces (node badge, Failures panel), so there's no second failure popup.
