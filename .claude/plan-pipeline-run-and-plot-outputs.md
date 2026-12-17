# Plan: pipeline-run fixes, plot hooks UI, recorded cards, figure file types

On approval I copy this to `.claude/plan-pipeline-run-and-plot-outputs.md`, then do one commit per stage. You run the suites between stages.

## Stage 1: Show and pipeline runs stop checking combinations that don't exist
- **Correction:** the cause is in the GUI layer, not `scidb`. `compile_node` (`execution_service.py`) passes every key's full value list, which `scidb` treats as deliberate, so its "existing combinations only" filter is off. A node Run passes `[]`, and the filter works.
- Fix: `compile_node` passes `[]` for the keys it iterates, so `scidb` stays the only owner of which combinations exist. `parse_df_rom` should drop from 7,378 checks to about 52.
- Explicit lists in your own scripts keep their meaning.
- Tests: node Run and pipeline Run produce the same combinations; a step whose input is created earlier in the same run still works; use-edge `iterate` overrides still work.

## Stage 2: Cancel works in pipeline runs
- Cause: the GUI never passes a cancel check to pipeline runs (a known v1 gap), and the up-to-date check never asks for one.
- `Pipeline.run_*` and `show` accept the existing `LoopHooks`, and check for cancel between steps. `_apply_pre_combo_hook` also checks before each combination.
- Log where the cancel landed and how many combinations had been checked. Test a cancel during the check, between steps and inside a step.

## Stage 3: Log the full figure folder
- `scidb` logs the absolute folder once per run, and in the "created output folder" line. Stored paths don't change.

## Stage 4: Project-wide plot hooks UI
- **The engine already exists:** `[[figure_hooks]]` with `when = "before"` covers pipeline runs, Show and Plot Studio. Today its UI is only in Plot Studio → Appearance → Figure hooks.
- Move that list into one shared component. Show it in the **Paths** popup as "Plot hooks (all plots)", and link to it from each `plot_` node's sidebar. Plot Studio keeps its per-figure on/off switch.
- `set_default_font_and_text_color` should appear as a "before" candidate. It needs `font_dir` set once in its options.
- Adding or changing a hook marks every Python figure out of date, so the next run redraws them. Hooks don't run for MATLAB plots; the UI will say so.

## Stage 5: Collapsible "Recorded (N)"
- In `EndpointPanel.tsx`, collapsed is the default and shows the first card plus "Show all N". Clicking the header toggles it. `stat_` nodes get the same behavior.

## Stage 6: PNG, SVG and EPS in any combination
- Add `PathOutput(..., formats=["png", "svg", "eps"])`. The function draws once, and `scidb` saves one file per type with the same name.
- Formats are not part of a figure's identity. One helper in `figure_identity.py` lists a figure's files; saving, stamping, the missing-file check and the sidebar all use it.
- Adding a type redraws figures on the next run. Removing one leaves the old files on disk. The record keeps one main path, PNG when selected.
- UI: three checkboxes in the node's Output section, PNG by default. With none checked, the extension typed in the file path applies, so `.pdf` still works.
- Embed provenance in EPS too; today it would go to a separate sidecar file. MATLAB plots get the same types through `export_endpoint_figure`.
- Limits: EPS has no transparency. A function that saves its own file keeps only that file, with a log note. A plotly type that can't be exported fails with a clear message.
- Tests: every combination, a deleted SVG is redrawn, stamps in all three types, Python and MATLAB.

## Decisions (2026-12-17)
1. Plot hooks go in the Paths popup. No separate header button.
2. File types are set per plot only to start. No project-wide default.

## Status
- All six stages are done (2026-12-17), released as v0.4.59.
- Differences from the plan: a function that saves its own file now fails with a clear message when two or more types are chosen, instead of a log note (it would have been redrawn by every run). Pipeline runs also got a Cancel button on their card in the Runs tab; only Force existed.
- Not run: anything inside MATLAB, and the browser tests.

After the last stage I update `figure-hooks.md` and `plotting-leaf-nodes.md`, and rebuild the GUI bundles.
