# One `sheet_name` Parameter, with its own value in each tab

Status: IMPLEMENTED 2026-12-27 (uncommitted); D1 (a), D2 (a).

**Request.** One Parameter, `sheet_name`, used in many tabs. The ROM tab runs "ROM", the MMT tab runs "MMT". It is an `EachOf()` only when one tab has two or more values. This belongs to the tab, not to its "Within" setting.

## What you will see
- ROM tab: add `sheet_name`, type "ROM". MMT tab: place `sheet_name`, type "MMT". Each tab runs only its own value.
- Type "ROM_UE" in the ROM tab as well: that tab, and only that tab, loops over both.
- The node and its settings show this tab's values ticked. Values from other tabs are listed unticked, with the tab they are used in, so you can tick one instead of retyping it.
- Place `sheet_name` in a new Grip tab: the Step view says "`sheet_name` has no value in this tab yet".

## The rule
"Chosen" means you typed or ticked a value on the Parameter while in that tab.
1. A tab that has chosen values uses exactly those.
2. A tab that has not chosen uses the Parameter's value if it has only one in total. So `alpha_value` works in every tab without being set again.
3. If it has several values and some tab has chosen, a tab that has not chosen can't run until it does.
4. If no tab has ever chosen, every value is used everywhere, as today. Existing Parameters and ones written in code don't change.

**Choosing in one tab never changes another.** The first time a tab chooses, every other tab that already has the Parameter keeps the values it was using, saved as its own choice. So typing "MMT" in the MMT tab leaves the ROM tab on "ROM".

**Typing a second value:**
- The Parameter is only in this tab, or this tab has already chosen: the value is added, and the tab loops over both. Sweeps work as they do now.
- This tab was only sharing another tab's value: the typed value replaces it here. A line says "This tab now uses only MMT. Tick ROM to use both."

**Other cases:**
- Removing a value removes it from this tab. It leaves the entities file only when no other tab uses it.
- A Parameter inside a shared submodule uses the values of the tab it is run from, like its level, locations and filters.
- Duplicating a tab copies its choices. After that, the two are separate.

## What I found in your project
- You have no unticked values stored, so replacing that mechanism loses nothing.
- **One tab may not fit.** The Grip/Pinch tab has two `read_excel` steps wired to different Parameters: `sheet_name_grip_pinch` and `sheet_name_demographics`. One `sheet_name` there would give both steps both values. Keep `sheet_name_demographics` as its own Parameter (see D2).
- Results are matched by the value passed, not by the Parameter's name, so switching `sheet_name_ROM` to `sheet_name` should not make steps re-run. Stage 1 proves this with a test before anything else is built.

## Stages
1. **Safety test.** Run a step from `sheet_name_ROM`, rewire it to `sheet_name` with the same value, and check it is still up to date and a re-run skips. If it fails, I stop and tell you.
2. **Store and rule (GUI backend).** A tab's chosen values become one stored statement per Parameter and tab, replacing today's "unticked values" list. `domain/parameter_values.py` stays the only owner of "which values does this step run with", and now takes the tab's choice.
3. **Every reader asks that owner:** Python runs, MATLAB commands, exported scripts, step colours, the "not run yet" check, the Step view and custom plots.
4. **Editor.** Add, edit, remove, tick and "Replace values" act on this tab. The entities file still holds the full list of values, so code outside the GUI reads it as before.
5. **Docs, both bundles, browser test.**

## What is removed
- The unticked-values store, its hide/unhide calls, and the separate "every value is unchecked" error. An empty choice gives the "no value in this tab" message instead.
- Nothing is lost: unticking a value still works, and now means "not in this tab's choice".

## Risks
- **Wrong value used silently:** the worst case, so a tab never borrows another tab's value when there are several. It stops with a reason.
- **A value edited by hand in the entities file:** a choice that is no longer declared is ignored, and the step says which value is missing.
- **Two owners:** the entities file says which values exist, and the tab's choice says which it uses. A choice can only pick from the file's list, never add to it.
- **Old results:** past runs never choose a value. If a choice is empty, the step stops.
- **A run that names no canvas step:** it has no tab. If tabs have chosen differently it is refused instead of guessing.
- **Old and new rule disagreeing:** a test compares them for every existing case before the old code is deleted: nothing unticked, some, all, a Parameter fed through a submodule, a generated range, `6` against MATLAB's `6.0`, and one tab with more values than another. The same runs in every case, except that "all unticked" gives the new message.

## Logging
- `[parameter-values] read_excel: 'sheet_name' = ['ROM'] (chosen in tab ROM; 1 of 3 declared)`, or `(only value)`, `(no tab has chosen: all)`.
- One line for each choice written, naming the tab, and one for each refusal.

## Tests
- New: `test_parameter_values_per_tab.py`, with two tabs, a third that has not chosen, a first choice leaving other tabs unchanged, both ways of typing a second value, two values in one tab, a submodule on two tabs, a duplicated tab, and MATLAB.
- New browser test: one `sheet_name`, two tabs, run both, and check each saved its own sheet.
- Existing: `test_parameter_current_values`, `test_read_excel_parameters`, `test_visibility_cases`, `test_variant_resolver`, `test_two_instances`, and the parts of `test_matlab` that cover Parameters.
- Before finishing: `tools/guard_tests.py` (including the hide-owner guard), scidb boundary, generated API types, statement budget, bundle freshness.

## Not in this plan
- Renaming your existing Parameters for you: you would place `sheet_name` and rewire each tab.
- Choosing a value from the task's name, or sharing a name between a schema key and a derived key.

## Decisions for you
- **D1. Editing a value that several tabs share** (say `alpha_value` from 0.05 to 0.01). (a) It changes in every tab sharing it, and the editor says "used in 3 tabs". (b) It changes in this tab only. **I recommend (a):** that is how it works now, and typing a new value already covers "only here".
- **D2. Two steps in one tab that need different values.** (a) Use two Parameters, as now. (b) Let each connection choose its own value. **I recommend (a):** (b) adds a second place to look for a value, for one case in your project.
