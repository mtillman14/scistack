# Function nodes open the Step view, not the Data view (item 8)

**You asked:** stop showing Data views on function nodes. Step view is for functions, Data view is for Variables. This plan covers only that. Back/forward (7) and Show origin (6) are separate work; items 1–3 wait for your review.

## What you will see
- **Right-click a function node:** "▦ Data view" is gone; "📋 Step view…" stays. Variable nodes keep "▦ Data view".
- **Click a status chip on a function node.** Before: `✕ 2 failed` opens the Data view on that step's outputs. After: it opens the Step view with only the 2 failed rows showing. Clicking "2 failed" again in the Step view shows every row, as it does today.
- **`＋4 new` chip:** the same, showing the 4 new rows.
- **`⚠ 2 trials mixed` chip:** opens the Step view, which gets a line "⚠ 2 trials mixed" with **Delete leftovers…**. Today that button is only in the Data view.
- **Left panel, Steps tab:** clicking a step or its reason opens its Step view, first showing the pipeline it is on. Clicking an output variable listed under a step still opens the Data view, because that is a variable.
- Unchanged: the header's **▦ Data** button, the left panel's **Data** tab, and coloured nodes.

## Stages
1. **Mixed results in the Step view** (GUI). Move the Data view's "Delete leftovers…" into one shared component and show it in both. Nothing is removed until this works.
2. **Step view opens filtered** (GUI). `openStep` takes the states to show; the Step view's own filter applies them, so there is one filter.
3. **Chips and left panel switch over** (GUI and VS Code extension). `side_reveal_step` opens the Step view on the canvas.
4. **Remove** the menu item, the three chip calls, and the Data view's "opened from step X" title if nothing else uses it.

## Risks
- A chip can count a row the Step view lists differently. A test clicks each chip and compares its number with the rows shown.
- A step inside a submodule isn't on the open canvas. Navigation from item 7 opens its canvas first.
- Lost: seeing one step's outputs in the Data view in one click. "Show everything ▸" in the Step view still does it (see D2).

## Logging and tests
- `[StepView] open <node> from=chip states=failed`, and from=`steps tab`.
- New browser test: each chip opens the Step view with the right rows; leftovers deleted from there. Update `test_mixed_saves_journey`, `test_restore_code_journey`, `test_gui_smoke`.
- Also: `test_step_view_journey`, `runReportTypes.test.ts`, `pipelineTreeCore.test.ts`, extension tests, guards, bundle freshness.

## Decisions
- **D1. Where are mixed results cleaned up?** (a) **In the Step view too (recommended):** the chip is on a step, so its fix should be there. (b) Keep that one chip opening the Data view.
- **D2. The Step view's "Show everything ▸" link to the Data view:** (a) **Keep it (recommended):** it is about the variables, at every location. (b) Remove it.

## Not in this plan
Any change to the Data view itself, or to what the chips count.
