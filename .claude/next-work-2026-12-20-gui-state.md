# Next work — 2026-12-20 (second run): the GUI showing the database's state

Focus, from you: "friction with the UX, especially with regard to the GUI properly representing the state of
the database at the abstraction level that the user cares about". Features are comprehensive; smooth the rough
areas. Ideas that add features were cut; items where the GUI says two different things about one fact went up.

Rounds: 2 (8 agents, then 4). Every claim below was checked against the code before keeping it.

**Read this first.** `scistack-debug.log` (2026-12-18 16:24–16:29) still predates the get_pipeline pile-up fix
(81365f7a: it has no `built in` / `shared a queued build` lines). `tmp.md` is a VS Code startup-timeout report
from the AFL project during the MATLAB scan, which the same commit fixed ("MATLAB scan reports progress"). No
performance idea rests on either. This morning's shortlist (`.claude/next-work-2026-12-20.md`) items 1, 3, 4, 5
and 6 are already in progress in the working tree (uncommitted), so they aren't repeated here.

## The pattern behind the friction

The GUI answers two questions a scientist asks first through more than one owner each, and the owners disagree:

- **"Does this step need running?"** The node colour (scidb `check_multiple_nodes_state` + GUI overrides +
  cascade) and the reason chip (scidb `step_status.needs_running`).
- **"What should exist here, and is it there?"** Three readers with three vocabularies: Coverage popup and DAG
  expectation badges (`provenance/expectation.py`), the location picker's four colours
  (`provenance/locations.location_states`), and the data view and chip's nine glyphs (`status.planned_locations`).

That is NOTE 4's failure mode, and it explains "the GUI doesn't show the state I care about" better than any
single bug. Items 1 and 2 fix the owners; 3–7 are smaller places where the GUI says something wrong or nothing.

## Shortlist

### 1. One owner for "does this step need running?" (node colour vs chip)
- **What:** Make the node colour follow scidb's step verdict, so a node can't be green with a "✕ failed" chip,
  or red with a chip that says nothing needs running.
- **Why now:** It's the most visible contradiction on the canvas, and the cases are already known and pinned.
- **Evidence:** `scidb/tests/test_pipeline_status.py:531` `TestNodeColourDivergesFromChip` ("which is right is
  the owner's decision") pins 7 cases:
  - red, but the chip says nothing to run: an input location excluded (`:540`), an input-scoped exclusion
    (`:548`), unscoped variants with one partial (`:554`), a loader with an unloaded file (`:592`);
  - green, but the chip says run: a failed rerun keeps the older record (`:562`, also
    `docs/claude/function-node-colour.md:114` "Known gaps (by decision)"), a grandparent input re-saved
    (`:575`), a hand save replaces one output (`:584`).
  Colour: `scistack-gui/scistack_gui/services/graph_service.py` ~614-690 (scidb state, then GUI overrides),
  `domain/run_state.py` (cascade). Chip: `scidb/provenance/status.py:1272`, patched by
  `services/step_status_service.py:94-102`. The verdict already runs on every canvas build with run states
  (`graph_service.py` ~2086), so moving the colour onto it adds no new read.
- **Decision for you (D1):** for 5 of the 7 cases, following the chip matches what a user would expect. Two do
  not: "unscoped variants, one partial" (a real unrun variant would go green) and "unloaded file on disk" (a new
  file would go green). Recommendation: the chip owns the answer; fix those two cases in `status.py` (they are
  verdict gaps, not colour rules); keep the GUI cascade (red downstream of a never-run producer) and the
  disconnected/hidden facts, passed in to the verdict rather than patched after it.
- **Value:** H. **Effort:** M (leaning L for the two scidb verdict cases). Risk: some nodes change colour on
  existing projects; that's the intended fix, but say so in the release notes.
- **Next:** a plan. Stage 0 is diagnostics: one INFO line per node where colour and `needs_running` disagree
  (node, both values, the deciding rule), run on the AFL database to count how often you actually hit each case.

### 2. One owner for "should data exist here?" (Expected marks vs the data view)
- **What:** Expected / Not expected marks change the Coverage popup, the DAG badges and the location picker, but
  the data view footer and the step chip never read them. Pick one store for "expected", and have every GUI
  surface read it.
- **Why now:** Marking a location in one view and seeing nothing change in another is exactly the
  "GUI doesn't represent the database" friction, and it's a NOTE 4 violation with three readers.
- **Evidence:** `scidb/src/scidb/provenance/status.py` has no reference to `expectation` or marks (grep);
  `planned_locations` (`status.py:414`) comes from key roles only. `locations.py:610-622` (`_expectation_locations`)
  and `coverage.py:211` read `expectation()`. GUI wiring: `App.tsx:569` (CoveragePopup), `PipelineDAG.tsx:1105`
  (ExpectationBadgesProvider), `PlotStudio/SchemaLocationPicker.tsx:169` (`node_location_tree` →
  `node_location_service.py:150-154`). `docs/claude/pipeline-status.md` says the data view superseded the other
  two "as GUI entry points" on 2026-11-20, but they're still wired.
- **Decision for you (D2):** the 80/20 is to make `status.planned_locations` the one denominator and have
  marks feed it (a Not-expected mark acts like the scoped exclusion `pipeline-status.md` already describes), then
  point the badges at the step verdict. The location picker stays: it's a selector for plotting, not a status
  view, but its colours should come from the same states. Retiring the Coverage popup (it has a cross-variable
  funnel the data view lacks) is a separate, later call.
- **Value:** H. **Effort:** L overall, M for "marks feed `planned_locations`" + badges. Risks: the picker's
  `intersect_location_states` was measured at 9.5 s (`locations.py:333`); parity tests are needed before
  re-pointing it.
- **Next:** `/design`: it changes a concept's owner across scidb and three GUI surfaces.

### 3. Tooltips with their names missing, and saved settings that silently stop applying
- **What:** (a) The column-selection chip tooltips render as `'' is set to  here, but the last run …` and
  `'' is restricted to .`: the parameter name and selection were never interpolated. (b) Settings saved on
  a node that graduated before 2026-09-15 never re-apply, and only the log says so.
- **Why now:** Both are the GUI failing to tell you state it has. (a) has been wrong since 2026-09-19 (1c9716d4).
- **Evidence:** (a) `scistack-gui/frontend/src/components/DAG/FunctionNode.tsx:684, :691`; `param` and `text` are
  in scope (`:693, :697`). The only two such strings in the frontend (grep). (b) `domain/graph_builder.py:4090-4122`
  logs `saved node config(s) match no node`, 19× in the 2026-12-18 log (`fn__pandas.read_excel__…`); the function
  returns only a count (`graph_service.py:1976`). Only the `stale_fresh` subset (`:4110-4120`) is a real problem:
  the rest are configs of nodes in other scopes, so a popup for all orphans would fire on normal use.
- **Value:** M. **Effort:** S. Surface `stale_fresh` only, through the existing identity-warnings popup
  (`graph_service.py` ~2199-2205).
- **Next:** a plan (small). Tests: a FunctionNode tooltip test; `scistack-gui/tests/test_graph_builder.py`.

### 4. "Clean up outdated…" deletes what it re-plans, not what you saw
- **What:** The cleanup dialog's guard compares the database with itself, so a variant that became current after
  the preview (e.g. a code edit reverted) is still deleted.
- **Why now:** A preview that doesn't bind the delete is the data-safety form of your complaint. Ctrl Z and the
  trash limit the damage.
- **Evidence:** `services/step_status_service.py:395-396` builds the fingerprint at delete time from the same
  targets `delete_variant` re-plans (`scidb/.../variant_delete.py:854`), so the check can't fail. The preview's
  `fingerprint_all` (`:294-300`) covers all candidates and is never sent back; `DataViewPopup.tsx:584` sends only
  `targets` and `reason`; `api/schema.py:224` has no fingerprint field. No GUI test covers `cleanup_outdated`.
- **Value:** M. **Effort:** S. Simplest correct guard: re-run `outdated_cleanup` server-side and refuse any ticked
  target no longer outdated (a subset fingerprint can't be taken at preview, since the ticks aren't known then).
- **Next:** a plan (small); test in `scidb/tests/test_variant_delete.py` style plus a service test.

### 5. User docs: which colour, chip or glyph to trust
- **What:** Add a short "which surface answers what" table to the Did It Work? page, complete its legend (it
  omits ∅ missing and the ✎ / ↑ reason glyphs), fix its broken link, and make `process.ui.md`'s colour table list
  every cause of red.
- **Why now:** Users can't resolve a contradiction they can't read. Best done right after 1 and 2, so it describes
  the single rule rather than today's two.
- **Evidence:** `docs/getting-started/checking-your-pipeline.ui.md:17` links `../gui/process.md` (the file is
  `docs/gui/process.ui.md`); no `∅` in that page (grep); glyphs in `scidb/provenance/status.py:111, :144-147`.
  `docs/claude/README.md` index lines for the superseded `schema-location-status.md`, `data-inventory.md`,
  `expected-locations.md` carry no "superseded" tag, unlike other entries.
- **Value:** M. **Effort:** S.
- **Next:** a plan (docs only), after 1 and 2. The broken link can go now.

### 6. A call fed by two different Parameters shows one, with both runs' values
- **What:** When one function argument was fed by `sheet_name_ROM` in one run and `sheet_name_demographics` in
  another, the canvas draws only the first Parameter and counts the second's values under it.
- **Why now:** It's in your real pipeline (`pandas.read_excel`), and the counts are wrong, not just the label.
- **Evidence:** `scidb/src/scidb/store/database.py:456-466` (`node = seen`, then `const_counts[node]`); WARN in
  `scistack-debug.log` (1×). `fn_parameter_names` is single-valued per function (`graph_builder.py:103, :132`).
- **Value:** M (rare, but silently wrong). **Effort:** M: drawing both nodes changes the canvas node set.
- **Next:** a plan; tests in `scidb/tests/test_aggregation_with_variants.py` and
  `scistack-gui/tests/test_parameter_identity_b1.py`.

### 7. Side panels can keep an older reply after a change
- **What:** Seven panels refetch on every `dag_updated` with no "latest reply wins" guard; only the canvas has one.
- **Why now:** A plausible cause of "the panel still shows the old state", though not yet observed.
- **Evidence:** unguarded: `HypothesisTabs.tsx:98`, `Sidebar/EditTab.tsx:380-388`,
  `context/ExpectationBadgesContext.tsx:63`, `Sidebar/LibrariesSection.tsx:96`, `Sidebar/EndpointPanel.tsx:104`,
  `DataView/DataViewPopup.tsx:165`, `Tunables/ProjectTunables.tsx:29`. Guarded: `PipelineDAG.tsx:384-396`
  (`latestOnly.ts`). `server.py:536` runs a thread per request, and the DuckDB lock doesn't order waiters, so
  replies can finish out of order. `requestCoalescer.ts:14, 32-38` stops sharing on any `dag_updated`, so it
  doesn't help.
- **Value:** M. **Effort:** S (one shared hook, 7 call sites).
- **Next:** a plan; or first, a console line when a stale reply is dropped, to see whether it happens.

## Already planned (not new)
- Canvas intent in plaintext ("the canvas intent gap"): `.claude/plan-live-view.md`, "Not in this plan", with
  open questions in `docs/claude/live-vs-history.md`.
- Submodule port → glue extra unbound, and port ids drifting: this morning's shortlist, item 2.
- A fresh debug log on current main: `.claude/plan-get-pipeline-pileup.md`.

## Ideas considered
| Angle | Idea | Kept/dropped | Reason |
| --- | --- | --- | --- |
| Maintainability | Node colour vs step verdict: two owners | Kept (#1) | Verified; 7 pinned cases. |
| Bugs | Failed run leaves node green | Merged into #1 | One of the 7 cases. |
| Tests/logging | Log which rule set each node's colour | Merged into #1 (stage 0) | Diagnostics before moving code. |
| Tests/logging | One test that canvas, verdict and data view agree | Merged into #1 | `TestNodeColourDivergesFromChip` is that test; #1 moves cases to `…AgreesWithChip`. |
| Tests/logging | WARN when colour and verdict disagree | Merged into #1 (stage 0) | Same line. |
| Maintainability | Three owners of "expected locations" | Kept (#2) | Verified; marks don't reach `status.py`. |
| Feature | Per-variable "last changed" line from `combo_changes` | Dropped | A new feature; the run report answers it today. |
| Feature | Show orphaned saved configs | Merged into #3 | Narrowed to `stale_fresh` (round 2: the rest are normal). |
| Fit | Orphaned configs via the warnings popup | Merged into #3 | Same. |
| Bugs | Orphaned configs: auto re-link old ones | Merged into #3 | Surfacing first; a migration is M and only for pre-2026-09-15 nodes. |
| Fit | Blank unused-intent tooltip | Kept (#3) | Verified with `cat -A`. |
| Security | Threat model | — | Local single-user tool; only accidental deletion is relevant. |
| Security | Cleanup-outdated guard is a no-op | Kept (#4) | Verified. |
| Docs | Legend, broken link, which-to-trust table | Kept (#5) | Verified. |
| Docs | Tag superseded docs in the docs/claude index | Merged into #5 | S. |
| Docs | Colour table lists every red cause | Merged into #5 | Rewrite after #1. |
| Bugs | Parameter folding in `aggregate_pipeline_variants` | Kept (#6) | Verified; counts are wrong, not just the name. |
| Performance | Unguarded refetchers on `dag_updated` | Kept (#7) | Verified 7 sites; impact not yet observed. |
| Performance | `put_node_config` sends no `dag_updated` | Dropped | Not shown that any panel reads node config; it would add another fan-out. |
| Performance | Key SidePanel fetches on a data revision | Dropped | L value, no visible stale state; folds into #7 if done. |
| Maintainability | `is_live_row` treats a missing count as live | Dropped | L value; scidb always sets the field. |
| Fit | Stale doc reference to `_migrate_column_selections` in `node-identity.md` | Dropped as an item | One-line doc fix; do it with #5. |

## Evidence pack
- Your words, verbatim, above.
- `scistack-debug.log`: 2026-12-18, predates 81365f7a. WARNs: 36× glue extra fed by a port (morning #2), 19× saved
  configs match no node (#3), 1× `sheet_name` fed by two Parameters (#6).
- `tmp.md`: AFL startup timeout during the MATLAB scan of 690 files; fixed by 81365f7a.
- Fix churn, 60 days: `execution_service.py` (6), `graph_service.py` (5), `PipelineDAG.tsx` (4),
  `provenance/status.py` (4), plus bundles and generated files.
- Recent state-display commits: e8eefaac, 55d17bb5, fb6ebf11, ffb8e161, 70c44b0f, 13590236, 9cd6f723, cf67ac86.
- Docs read: `pipeline-status.md`, `function-node-colour.md`, `intent-and-fact.md`, `live-vs-history.md`,
  `user-docs-gaps.md`. Plans checked: `plan-live-view.md`, `plan-get-pipeline-pileup.md` and others listed in the pack.
- Pack file: `/tmp/claude-1000/s/143146103697/scratchpad/pack.md`.
