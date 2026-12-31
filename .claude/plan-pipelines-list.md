# Plan: a Pipelines list, tabs that close, and "pipeline" instead of "hypothesis"

Design swarm: 1 round, 7 angles. D1 and D2 are decided (see the end). Nothing is built yet.

## The request

You often have more than eight pipelines, and some need no attention (simple ones, downloaded public ones). Tabs should be only what you have open, × should close rather than look like delete, and a searchable list in the left panel should hold everything. The visible word becomes "pipeline", because their use goes beyond hypotheses. The old internal names stay, with a note that they should be ported.

Settled with you: × only closes and nothing deletes; open/closed is saved with the project; every pipeline can be closed, which shows a start screen.

## What you will see

- **Tab strip:** open pipelines only, name and ×. No other buttons.
- **Left panel, new "Pipelines" tab** (VS Code and browser): search box, "+ New", "Import" with an "Open after import" tick box (D1), then a card per open pipeline, then "Closed (5)", collapsed. A card shows name and description. Click opens or switches to it. "⋯" has Copy, Rename, Export to share, Export as code, and Close or Open.
- **Search** matches name and description, and looks inside Closed too.
- **Start screen:** when nothing is open, or the project is brand new (D2), the canvas area shows the same list with New and Import on top. The step palette and settings sidebar are hidden, since there is no canvas to use them on.
- **Under the tabs:** "Research Question" becomes "Description", with your existing text kept. "Within: task = ROM" stays there.
- **Export project** and **Verify** move from the tab strip to the header's ⋯ menu.

**Before:** × on `ROM` is titled "Delete hypothesis", is refused if it is your only tab, and drops ROM from project exports.

**After:** × on `ROM` closes it. Its tab goes, its card moves to Closed, and its data, runs, status and "used in ROM" labels stay. A project export still includes it. Tomorrow it is still closed, in VS Code and in the browser.

## How closing is stored

Today × sets a "hidden" mark that also removes the pipeline from project exports, name lookups and Plot Studio's picker. Reusing it unchanged would silently leave closed pipelines out of an export.

The rule becomes: **for a top-level pipeline, hidden means closed, and only the tab strip and the lists care. For a submodule, hidden still means removed.** Both live in the one existing column, so there is no new table and no conversion, and pipelines you "deleted" before simply appear under Closed.

## Owners

- Open or closed, and what it means: `pipeline_store`.
- Top-level or submodule: `scope_service.is_hypothesis`, unchanged. It never looks at open/closed.
- The list the screen shows: one reply, `list_hypotheses`, which gains an `open` field.
- New, copy, rename, export, import, open and close in the browser code: one new module, `pipelineActions.ts`, used by the list and the start screen.
- Which canvas is showing: `ScopeContext`.

## Stages (one commit each)

1. **Store and service (scistack-gui backend).**
   - `list_pipelines` includes closed top-level pipelines. `list_hypotheses` includes them, with `open`.
   - New `set_pipeline_open(pipeline_id, open)` handler, undoable like today's ×. It has neither "still used by" nor "last remaining" refusal.
   - `get_hidden_pipelines` returns removed submodules only. Removing a submodule keeps its "still used by" refusal and loses "last remaining".
   - A project bundle carries `open`; a file without it imports as open.
   - After a change the server sends one small `pipelines_changed` message. It does not rebuild the canvas.
2. **Which canvas shows (frontend).**
   - `ScopeContext` allows nothing to be open, and asks for the list before building a canvas. Today it always builds `main` first, even if `main` is hidden.
   - Closing the tab you are on moves to its neighbour, or to the start screen. Opening a closed pipeline by any link opens its tab.
   - With nothing open, the left panel forgets the last canvas, so Runs and Data show everything.
3. **The list, strip and start screen.** `PipelinesList.tsx` is used in both places. In VS Code, a click goes through the extension to the canvas, as opening a run report does now, and opens the canvas if needed. The extension also passes `pipelines_changed` to the left panel.
4. **Words, docs and the note.**
   - Change visible text, undo labels and error messages. Update `docs/gui/process.ui.md`, the `docs/sharing` pages, `left-panel.md` and `linked-vs-independent-copies.md`.
   - **The naming note:** a `docs/claude/decisions.md` entry, with a pointer to it at the top of `pipeline_store.py`. It says each tab once stood for one research hypothesis, with a question, a statement and evidence; that tabs now hold any pipeline; and that the names should be ported in one pass. It lists them: the `_hypotheses` table and its `research_question` column, the `/api/hypotheses` routes and `*_hypothesis` handlers, `is_hypothesis`, `HypothesisTabs.tsx`, and the `hypothesis` field in exported files.
   - Rebuild both bundles. Copy this plan to `.claude/plan-pipelines-list.md`.

## What gets deleted

- The strip's per-tab buttons, "+ new hypothesis", "import" and "N hidden — show".
- `delete_hypothesis`, `hide_hypothesis` and their route, replaced by open/close.
- The "land on some other tab" fallback and the fixed `main` starting point.
- No function is lost. Hypothesis statement and evidence fields have no screen today; they stay stored.

What the two old refusals caught: "still used by" stopped a canvas pointing at a removed pipeline, which cannot happen when closing removes nothing. "Last remaining" stopped an empty screen, which is now the start screen.

## Logging

- `[pipelines] 'ROM' (pipe_…) closed (source=strip); 3 open, 6 closed`, and the same for opened, with source=list, start, new, copy, import or link.
- `[pipelines] import 'gait' arrives closed`.
- Browser console: `[scope] nothing open: start screen`, and `[scope] first canvas: <name> (N open)`.
- Extension log: `[side] open pipeline <name> → canvas`.

## Tests (targeted)

- `test_pipeline_scopes.py`: closing the last one works; closing one placed as a submodule works and its placement still resolves; a closed one stays in `list_pipelines`; a closed canvas is still top-level; removed submodules behave as before. The tests that pin the old hiding of tabs are rewritten, after one run comparing old and new answers for: open, closed, placed as a submodule, only one left, and `main`.
- `test_bundle_project.py`: a closed pipeline is exported and arrives closed; an old file arrives open.
- `test_portability.py`: re-importing an identical closed pipeline makes no duplicate.
- `test_submodule_tabs.py`: a closed tab still counts as holding its submodule.
- Also run: `test_pipeline_store_append_only.py`, `test_root_seed_memo.py`, `test_entity_delete.py`, `test_libraries.py`, `test_get_pipeline_statement_budget.py`.
- Frontend: a new `pipelinesList.test.ts` (search, grouping, neighbour after close), `survivingBreadcrumb.test.ts`, `rootGraphStore.test.ts`, `pickerCanvas.test.ts`.
- D1 and D2: an import with the box off arrives closed; a new project shows the start screen, and "+ New" there leaves one pipeline, not two; a `main` with a step or a run opens normally.
- One new browser journey: close all, see the start screen, open one, reload, same state. `test_gui_tab_switch_journey.py` finds tabs by visible text, which will now also match cards, so tabs get test ids.
- Before finishing: `tools/check_gui_against_db.py` on a copy of a real project, to see that every pipeline is listed and exported.
- CI tripwires: `tools/guard_tests.py`, generated API types, undo and portability table guards, statement budget, bundle freshness, browser journeys.

## Risks

- **Tabs you "deleted" before count again.** If a deleted tab holds a submodule you still use elsewhere, that submodule is again on two tabs, so requests that name no tab become ambiguous, and "used in" shows the old name. This follows from closing changing only the screen.
- **One mark, two meanings.** Someone could read "hidden" without knowing which. Only `pipeline_store` reads the column directly; others get `open` or a filtered list, and a test covers both kinds.
- **Two copies of the list on screen.** Strip, list and start screen each show it. All reload on `pipelines_changed`, and none keeps its own idea of what is open.
- **Old values coming back?** No. Open or closed is read from the newest stored row, and an unreadable list shows an error, not a guess.
- **Database or Python?** The open/closed rule is one condition in the existing SQL. Searching a few dozen names happens in the browser.
- **New kind of bug:** screens that assume some canvas is always open. The start screen does not load the palette, settings or step view, and the browser journey covers it.
- **Shared database.** Two people on one database file share open tabs, as you accepted.
- **Layer:** all of this is GUI state, so nothing changes in scidb.

## Not in this plan

- Porting the internal names, read-only pipelines, folders or tags, remembering the last tab viewed, back/forward and "show origin".
- **Found on the way, worth its own fix:** exporting one pipeline writes your local data folder paths into the file. The project export can redact them; this one never does. It matters if you publish pipelines.

## Ideas considered

Kept:
- Architecture: closed pipelines must stay in exports, lookups and pickers.
- Architecture: keep "top-level" separate from "open".
- Architecture: work out the start screen from the list, never store it.
- Reuse and simplicity: use the existing column. Kept with the changed rule above, which answers the export problem.
- Simplicity: drop both refusals and the fallback code for closing.
- User experience: one list component for the panel and the start screen.
- User experience: a link to a closed pipeline opens it.
- Performance: closing must not rebuild the canvas; build only the canvas shown.
- Logging: a line per open and close. Tests: rewrite the old-rule tests, add test ids and a journey.
- Security: show names and descriptions as plain text; test that nothing is left out of an export.

Dropped:
- A new column for "open" (architecture, security): existing databases are not upgraded, so it would break yours. The changed rule needs none.
- A single project-wide "start open" setting (user experience, reuse): decided in D1, imports only.
- Listing every pipeline, not only top-level ones (user experience): it would mix submodules in.
- Extending the Submodules list instead of a new one (reuse): it is in the right sidebar, and you asked for the left panel.
- One combined endpoint for everything (architecture): `list_hypotheses` with `open` is enough.
- A statement budget for the list (performance): it is one query whatever the number of pipelines.
- An import preview of what binds to local code (security): useful, but a separate feature.
- Redacting paths in single-pipeline exports (security): real, listed above as its own fix.

## Decisions (user, 2026-12-31)

- **D1 (a): "start open" is a choice for imports only.** New and copied pipelines always open. A tick box, "Open after import", sits beside Import and is remembered on your computer. Not chosen: one project setting for all three; no setting.
- **D2 (a): a brand-new project shows the start screen.** It shows while the project's only pipeline is `main` with no steps placed and no runs recorded. "+ New" then names and opens that one, so no stray `main` is left. Not chosen: the start screen only after closing everything.
