# Plan: refuse broken runs before they start, and run inside the tab's scope

You asked four things from the 16:05–16:21 log. The answers lead to four fixes. The keep-both-versions plan moved unchanged to `.claude/plan-keep-both-versions.md` (still waiting on D1–D3). The speed numbers are recorded in `.claude/plan-get-pipeline-pileup.md`: `main` 7–9 s (was 30–41 s), small tabs 4–6 s (was 15–20 s).

**1. Figure tables leave the data view (scidb + GUI).** Before: you opened `Figure_joint_rom` in the data view at 16:08:15. That made a plain variable class with the figure's name, and three seconds later `plot_joint_rom` was refused with "takes no outputs=". Reproduced locally. After:
- The data view's table list leaves out `Figure_*` types, and opening one by name is refused ("a figure: open it in Plot Studio").
- `figure_type` uses only a FigureRecord class. Finding any other class under a figure's name is an error, with a WARN naming where that class came from.
- The data preview finds a class through `BaseVariable.get_subclass_by_name`, the one owner of "class by name". Its own stand-in class goes.

**2. Check before every run that its inputs exist (GUI execution layer, both languages).** Before: `loadDelsysEMGOneFile` was wired to `emgPath_6MWT`. The GUI logged "no longer declared — left out", sent MATLAB a call with no input, and all 8 places failed with "Not enough input arguments". After: one check runs before any single-node or pipeline run, Python or MATLAB, and refuses with one message per problem:
- a PathInput, Parameter or Variable that is wired but not declared;
- an input Variable with no records in the run's scope ("RawEMG has no data within task=6MWT").

The existing Parameter refusal (`value_problem`) becomes one rule inside this check. The silent "left out" path is deleted.

**3. Why `emgPath_6MWT` isn't found: there are two entities files.** Your `scistack.toml` sets `entities_file` to `src\aging_well_abilitylab\scistack_entities.toml`. That file declares `Demographics`, `ROM_df`, `smmi_norms` and others, and no `emgPath_6MWT`. The file you sent declares `emgPath_6MWT`, `xsensPath_6MWT`, `GRpath_6MWT`, `runConfig`, `RawEMG` and the other EMG variables, and the GUI never reads it. It parses cleanly: 8 variables, 4 Parameters, 5 PathInputs, no errors. The canvas still draws `emgPath_6MWT` from the template saved with its last run, which hides the problem. The same cause explains `runConfig`, `xsensPath_6MWT`, `GRpath_6MWT` "not declared now", and "RawEMG has no entity declaration".
- Startup logs at INFO which entities file is read. It WARNs about any other `scistack_entities.toml` it finds under the project's `src` folder that is not read, and lists the names that file declares.
- A PathInput node drawn only from its saved template gets the chip "not declared in <the file that is read>".
- Your fix needs no code: move these entries into the file `scistack.toml` names (or point `entities_file` at a merged file). One project reads one entities file.
- Q3 follows from this: with no declared template, there was nothing to read the schema keys from, so the default was all 9 keys. Fix 2 refuses that run instead.

**4. Running a step inside a submodule uses the tab's "Within" (GUI key-scope).** Before: `node_values` reads the scope of the canvas the node sits on. That is the `preprocess_emg` canvas, which has none, so `task=6MWT` from the 6MWT tab never applied. The log has no `[key_scope]` line for these runs. The run covered ROM, MMT, Grip and Pinch because those are the only tasks with data. After: a step runs within the scopes of the tabs its submodule is placed on, at any depth. An INFO line names the scope and the tab it came from.

## Decisions
- D1 (answered: yes). A submodule placed on two tabs with different scopes, run from its own canvas, runs within the scope of the tab you opened it from.
- D2 (answered: yes). A stated schema key with no values (you set `trial`; the run dropped it and iterated 3 keys) refuses the run, naming the key. Exception: a loader whose PathInput template names the key finds its values from the files, so it is not refused.

Stages, in order, each tested alone: 1 (scidb, GUI data view), 3 (scifor parser, GUI chip), 2 (GUI execution; the "no records in scope" rule asks scidb), 4 (GUI key-scope).

## Risks
- Two owners: the Parameter check and the new check become one. Class by name has one owner.
- History leaking: a PathInput drawn from its last run's template is exactly this. It keeps being drawn, so the wire stays visible, but it is marked and can't run.
- Replacing a check: `value_problem` catches three cases (not declared, rejected by the entities file, declared with no value). The new check keeps all three, word for word. A test runs both on the same cases before the old call sites go.
- New refusals may stop a run that used to half-work. Each one names the fix.
- Layer: declared or not is a question about the GUI's wiring. Whether records exist within the scope is answered by scidb.

## Logging
- `[preflight] <fn>: refused — <reasons>` / `ok (N inputs checked)`.
- `[key_scope] <fn>: within {task: [6MWT]} from tab <name> via <placement>`.
- `[entities] reading <file>` (INFO) / `another entities file <file> is not read; it declares [...]` (WARN).
- `[figure] class <name> is not a FigureRecord (made by <module>)`.

## Tests
- Regression tests in scidb `test_figure_identity`, scidb `test_entities` (second file found), and GUI `test_key_scope`, `test_run_preflight` (new) and `test_matlab_command`.
- Browser journey: a MATLAB loader with an undeclared PathInput is refused before MATLAB starts.

## CI tripwires
- scidb boundary imports.
- Statement budget: the check adds reads before a run, not during a canvas build.
- Bundle freshness: the chip is a frontend change.

## Not in this plan
- The MATLAB lock clash at 16:18, where MATLAB and the GUI opened the file with different settings.
- The `group`, `joint` and `movement` Parameters refused for sharing names with schema keys (already reported to you in the log).

## Status (2026-12-21): all four stages built
- Changed from the text above, by the user: a loader in a scope with no data yet is never refused (Within task=6MWT, no 6MWT record); the D2 rule also skips keys the tab's scope states.
- Changed from the text above, on reading the code: a MATLAB Variable with no classdef stays a warning, not a refusal (`matlab_command_format._unresolvable_var_types` explains why: `startup.m` can add classes the GUI never sees). The refusals are PathInputs, Parameters, inputs with no data in the scope, and stated keys with no values.
- `figure_type` replaces a plain class under a figure's name (WARN) rather than raising, and `get_subclass_by_name` asks the figure type first. The preview's stand-in stays for the CLI but is never registered.
- The parser warning about ignored tables was dropped (not the cause); `unread_entities_files` warns about a second entities file instead.
- Step colours inside a submodule now use the tab's scope too (`step_status_service` goes through `node_scope`).
- `refuse_valueless_parameters` is now `refuse_unrunnable_steps`.
