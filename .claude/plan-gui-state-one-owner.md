# Plan: the GUI shows one answer per question about the database

You asked for a plan to implement all seven items from `.claude/next-work-2026-12-20-gui-state.md`: smoothing how the GUI shows the database's state, with no new features. Scope calls: retiring the Coverage popup and the canvas-intent work are out. Item 2 (one owner of "expected") gets its own `/design` pass before any code, because it changes an owner across scidb and three GUI surfaces.

One commit per stage. Each stage adds its log line and a targeted test, and runs only those tests with `.venv-linux/bin/python -m pytest`.

## Stage 1: small fixes (GUI and scidb, no decisions needed)
- Tooltips (GUI). Before: `'' is set to  here, but the last run …`. After: `'columns' is set to Age, Sex here, but the last run …`. Fill in the two strings at `FunctionNode.tsx:684, 691`.
- Lost settings (GUI). Settings saved on a node that was renamed by its first run before 2026-09-15 no longer apply. Today only the log says so. After: the canvas warnings popup says "N saved node settings from an older session no longer apply to any node: re-apply them on <node>". Settings of nodes in other tabs stay a DEBUG log line, because those are normal.
- Clean up outdated (scidb and GUI). Before: a variant you ticked is deleted even if it became current after you opened the dialog. After: the server re-checks each ticked variant and refuses, by name, any that are no longer outdated. Built in scidb as `Mutator.delete_outdated` + `variant_cards.no_longer_outdated`; no new request field was needed (each target names its variable), and the unused `fingerprint_all` preview field was removed.
- Docs: ~~fix the link `process.md` → `process.ui.md`~~ (dropped while building: not broken; the i18n plugin resolves `process.md` to the GUI page, as every other GUI link assumes); mark the three superseded docs in `docs/claude/README.md`; remove the dead `_migrate_column_selections` reference in `node-identity.md`.

## Stage 2: node colour follows the step verdict (item 1)
*Progress 2026-12-20: stage 1 and 2a built; AFL log read 2026-12-21 (D4): 5 nodes disagree, all red with the chip "succeeded". Four come from wiring removed on another tab (`plot_smmi_norms`, `plot_grip_strength`, `pandas.read_excel`, `load_json`); `plot_joint_mmt` has its own check at 38 missing. Found while building 2a: an 8th disagreement, a step whose code is not in the registry (colour red with every count 0, chip "succeeded"); pinned in `scistack-gui/tests/test_colour_vs_chip_log.py`, to be decided in 2b alongside the other two scidb cases.*
- 2a (GUI, diagnostics only). For each node where the colour and the verdict's "needs running" disagree, log one INFO line naming both values and the rule behind each. Then one GUI session on your AFL database counts the real cases.
- **The colour rules (user decisions 2026-12-21; they replace the earlier 2c/2d wording).** A colour answers "is this data up to date?". It never depends on which tab is asking.
  - *Variable:* the state of the step(s) that made its data, whichever tab they are on, so one colour on every tab. Nothing made it (raw, hand-saved): green once it has data. A never-run step drawn to write it does not redden it when another step made it.
  - *Function:* each node is judged only on its own runs: same function, inputs, outputs and Parameter values. Red if any of them still needs doing, or an input variable is red. Exact duplicates share one answer. Judged within its own tab's key scope.
  - *Wiring:* tabs are 100% independent; a line on one tab never affects another. A removed input shows "✂ input not connected" on that step and changes no colour, so an unconnected step with up-to-date results is green with the ✂ chip.
- 2b (scidb). The verdict judges one instance. Found 2026-12-21: `step_status` as the canvas calls it matches by function and output only, so an instance reading B reads "succeeded" from A's runs. Then the two known gaps: a Parameter value run at only some locations still needs running, and an unloaded file on disk reads as ＋ new. Also decide the step whose code is not in the registry.
  - **Built 2026-12-21.** scidb: `step_status(call_id=)` takes all of a node's call sites (empty = never ran); a failure is matched to its instance by the call site each run now stores in `_run_summary.settings` (older runs count for every instance); `_unfinished_sites` (partly run Parameter value), `_unloaded_files` (＋ new). GUI: `graph_service._own_call_ids` + `gb.own_call_ids` match by drawn inputs and Parameter VALUES. Unregistered code: the chip stays "succeeded".
  - Found while building: two instances with the same Parameter values and output are ONE variant to a load, so the newer save hides the other's. Each still counts as run (`query.replaced_by_another_site`), with a note on the verdict. Whether a load should keep both is open.
- 2c (GUI). The ✂ reason stays a chip and no longer sets `needs_running`; hidden nodes take no part. No tab's wiring is an input to the verdict.
  - **Built 2026-12-21.** `attach_step_verdicts` adds the ✂ reason and chip only. Until 2d the colour still turns red for it. Test: `scistack-gui/tests/test_one_variable_many_inputs.py`.
- 2d (GUI). The colour is the verdict's `needs_running`, plus red input variables per the Variable rule. The colour stops calling `check_multiple_nodes_state` (deleted if no other caller), and the wiring overrides (`disconnected_fkeys`, `unproduced_output_fkeys`) stop feeding colour.
  - **Built 2026-12-21.** `graph_service._colour_nodes` over the step verdicts; `check_multiple_nodes_state` and every wiring override deleted. The seven scidb disagreement cases stay pinned, now as differences between `check_node_state` (`Pipeline.plan`) and the verdict; none reaches the canvas. Test: `scistack-gui/tests/test_node_colour_rule.py`.
- Later, planned separately: "Made by `read_excel` in MMT" on a variable nothing on the tab feeds, then maybe an "Add its steps here" button.
- 2e (docs). `function-node-colour.md` and `pipeline-status.md` name one owner, and the "Known gaps" section is rewritten. **Done 2026-12-21.**

## Stage 3: one owner of "should data exist here?" (item 2, through /design)
- Outline for `/design`: Expected and Not-expected marks feed `planned_locations` as a SQL join in scidb, using active marks only. The DAG badges read the verdict. The location picker colours its locations from the same states, after parity tests.
- Example: marking `S03 / 6MWT` Not expected greys it in the Coverage popup today, but the data view still counts it missing. After this stage both views show it as not expected.

## Stage 4: one argument fed by two Parameters (item 6, scidb and GUI)
- Before: `read_excel`'s `sheet_name` shows only `sheet_name_ROM`, and that node also counts `sheet_name_demographics`'s values. After: two Parameter nodes, each with its own counts. In `aggregate_pipeline_variants`, `fn_parameter_names` becomes multi-valued, and the WARN becomes INFO.

## Stage 5: side panels keep the newest reply (item 7, GUI)
- One shared hook built on `latestOnly.ts`, used by the 7 listeners listed in the shortlist. When the hook drops a reply that arrived after a newer one, it logs that to the browser console.

## Stage 6: user docs (item 5, after stages 2 and 3)
- The Did It Work? page gets a "which view answers which question" list, the missing glyphs (∅, ✎, ↑) and a colour section rewritten for the single rule.

## Logging
- 2a's disagreement line is gone after 2d (one owner, nothing to compare); `[run_state] <node> is red: …` says why instead.
- `[data_view] cleanup_outdated refused N target(s): …`
- `[graph_builder] N settings from an older session …` (INFO; it was a WARN).
- One INFO line in `aggregate_pipeline_variants` per argument fed by several Parameters.
- `[timing] planned_locations` including the time spent reading marks.

## Tests (targeted)
- Stage 1: a new FunctionNode tooltip test; `scistack-gui/tests/test_graph_builder.py`; `scidb/tests/test_variant_delete.py`, plus a `cleanup_outdated` service test.
- Stage 2: `scidb/tests/test_pipeline_status.py` (every `TestNodeColourDivergesFromChip` case moves to `…AgreesWithChip`, and the class is deleted); `scistack-gui/tests/test_step_status_service.py`.
- Stage 3: per `/design`.
- Stage 4: `scidb/tests/test_aggregation_with_variants.py`, `scistack-gui/tests/test_parameter_identity_b1.py`.
- Stage 5: a frontend test of the hook.

## CI tripwires
- The generated wire schema (`api-types.ts`, `api-schema.json`) changes with the new cleanup request field.
- The webview and standalone bundles must be rebuilt for stages 1, 2, 4 and 5.
- The statement budget on a canvas build (stages 2 and 3 add reads).
- Golden canvas snapshots and browser journeys that read node colour (stage 2d).
- scidb's boundary imports, if the GUI starts calling new scidb names.

## Risks
- Two owners: this plan deletes the second owner in both cases (the colour's own check and its overrides; expectation-only readers). `check_multiple_nodes_state` stays only if another caller still needs it.
- History: marks and the cleanup re-check read live state only. A missing verdict is an error, never green.
- Simplest version: the colour simply follows "needs running", plus the red cascade from earlier steps.
- New bug classes: some nodes change colour on existing projects (intended, and noted in the release notes); the picker may slow down in stage 3 (timing line added).
- Lost on deletion: none of what the user sees. The 7 pinned disagreement cases become agreement cases.

## Not in this plan
- Retiring the Coverage popup. Canvas intent in plain text. This morning's shortlist items.

## Decisions (answered 2026-12-20: D1 a, D2 a, D3 a, D4 yes)
- **D1: who decides a node's colour?** (a) scidb's step verdict plus the red cascade; (b) keep both and document the differences. **Recommend (a):** it removes the 7 contradictions at their source.
- **D2: who decides "should data exist here?"** (a) the data view's planned locations, with marks feeding them; (b) keep three readers. **Recommend (a):** marking a location then changes every view.
- **D3: an argument fed by two Parameters across runs.** (a) draw both Parameter nodes; (b) one node marked "mixed". **Recommend (a):** the canvas shows what actually ran.
- **D4: stop after 2a for your AFL counts before 2b–2d?** **Recommend yes:** the counts show which cases you actually hit.
