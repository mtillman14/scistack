# Plan: keep both versions when two steps save one variable

You asked for a load to keep both results when two copies of a function save to the same variable from different inputs. Not in the release being prepared now. Nothing here is built.

**Before:** `bandpass_filter` reads `LeftEMG` in one copy and `RightEMG` in another, both with `low_hz = 20`, both saving `Filtered`. Loading `Filtered` returns only whichever ran last.
**After:** `Filtered` has two versions, "signal from LeftEMG" and "signal from RightEMG", just as 20 Hz and 30 Hz are two versions today. Re-running one copy replaces only its own older result.

This reverses a rule written on 2026-11-01: "swapping an input makes a newer version, not a second one". That rule was meant for a step you rewire, so stage 3 keeps it for that case.

## Stages
1. **Count first (scidb, changes nothing).** One log line per variable where the new rule would bring back a hidden result, naming the function and both inputs. You open your AFL project once and send me the log. We continue only if the list looks right.
2. **The rule (scidb).** Which variable fed each input becomes part of what makes a version, including inputs further upstream, so a `Summary` made from each `Filtered` also stays separate. It changes in one place, the SQL rule every load already reads (`scidb_record_variant`).
   - You can ask for one by name, the way you name a Parameter value now, in Python, MATLAB and Plot Studio.
   - Later steps run once per version, as they already do for two Parameter values.
3. **Rewiring still replaces (GUI, using scidb's existing exclude).** Before: you switch a step from `EMG_old` to `EMG_clean` and run it; the old results are replaced. After: the same. When the run succeeds and no step on any tab still draws the old input, the old results are excluded. They are not deleted, and wiring the old input back restores them.
4. **What you see (GUI).** The Variants popup, the Variable node and Plot Studio label the versions by input, only where the input is what differs.

## Removed
- The workaround that lets a step count as run after another copy saved over it (`replaced_by_another_site`), and its note on the step.
- The separate input rule for figures, which becomes the general rule.

## Logging
- `[variant_inputs] Filtered: 2 versions by input (signal=LeftEMG, signal=RightEMG) at 48 locations`
- `[rewired] bandpass_filter: excluded 48 records made from EMG_old; no step reads it any more`, and a matching line when they are restored.

## Tests (only these files)
- New `scidb/tests/test_versions_by_input.py`: both load; a re-run replaces only its own; naming one works; a step two levels down stays separate.
- Existing scidb: `test_one_variant_rule.py`, `test_current_record_view.py`, `test_variant_provenance.py`, `test_replaced_values.py`, `test_pipeline_status.py`.
- GUI: `test_two_instances.py` gains "run both, load both"; a new rewiring test covers replace and restore; `test_canvas_variants.py`.
- CI checks it could trip: canvas statement budget, canvas snapshot, web bundle freshness, browser journeys.

## Risks
- **Old results coming back.** The rule is worked out at read time, so it applies to existing data at once. Steps you rewired in the past could show a second version. Stage 1 counts these, and D2 decides what happens to them.
- **More runs and plot choices.** Steps after a two-version variable run twice, and a plot may ask which version you want.
- **Scripts have no canvas.** If a script swaps an input, both versions stay until you exclude one.
- **Restoring too much.** Wiring an old input back must not restore records you excluded yourself, so automatic exclusions carry their own reason and only those are restored.
- **Simplest version.** What you literally asked for is stages 1 and 2 alone. I added stage 3 because without it every rewired step would keep feeding its old results forward. Stages 2 and 3 ship together.
- **Speed.** Every load uses this rule, so I will time a canvas build before and after stage 2.

## Not in this plan
- Two file loaders saving one variable from different file paths. Stage 1 counts these too.
- Choosing a separate output variable for you.

## Decisions
- **D1: after a rewire, what happens to the old input's results?** (a) excluded automatically once no step draws that input; (b) kept as a second version until you exclude them. **Recommend (a):** old results should not flow into later steps unasked.
- **D2: steps you rewired before this change?** (a) apply D1 to them once, showing you the list first; (b) let the old versions appear. **Recommend (a):** your existing plots keep their current data.
- **D3: stop after stage 1 to read your counts?** **Recommend yes:** if nothing in your project does this, the rest can wait.
