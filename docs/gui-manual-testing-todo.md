# GUI manual testing — running to-do list

Features that are built and pass their automated tests but have **not yet been
checked by eye in the running GUI**. Claude keeps this list updated. When you
have checked an item, tell Claude (or move it to **Done** yourself) and note
anything that looked wrong.

Newest first. Each item says what changed, the backend steps (anything outside
the webview: terminal, config files, restarts, `scistack.log`), the frontend
steps (clicks in the GUI), and what you should see.

---

## Back, Forward and Show origin (2026-12-31, unchecked)

Covered in the browser by `test_show_origin_journey.py`; VS Code is not.

1. VS Code, AbilityForLife project: right-click a variable another pipeline makes →
   **◎ Show origin**. Its tab opens with the step selected and in the middle.
2. **◂** left of the tabs: back to the variable, the view as you left it. **▸** goes forward.
3. Alt+Left and Alt+Right do the same while the canvas has focus. On a Mac: Option.
4. Close a tab you visited, then **◂**: it is skipped.

## The right panel hides (2026-12-31, unchecked)

Covered in the browser by `test_right_panel_journey.py`; VS Code is not.

1. VS Code: drag the right panel's left edge to the right. It stops at its narrowest,
   then, about half that further on, it hides and leaves a thin strip marked **«**.
2. Click a function node: the panel stays hidden. Click **«**: it opens at the width it
   had, showing that node's settings.
3. **»** at its top left hides it too. Reload the window: still hidden.

## Pipelines list, tabs that close, start screen (2026-12-31, unchecked)

The browser GUI is covered by `test_pipelines_list_journey.py`; VS Code is not.

1. VS Code: open the AbilityForLife project, then the SciStack icon in the Activity
   Bar, **Pipelines** tab. Tabs you deleted earlier are under **Closed**.
2. Click a closed one: the canvas comes forward and shows it, with a tab. **×** on its
   tab: it goes back under **Closed** without a refresh.
3. In the list: **⋯ → Rename…** a pipeline. The tab shows the new name.
4. Close every tab: start screen. The left panel's **Runs** lists every run. Close VS
   Code and open the project again: still the start screen. Open one again.
5. **⋯ → Export to share** and **Import** with the box ticked, then unticked.
6. The header's **⋯** menu: **Export project…** and **Verify reproduction…** open.
7. Create a new database: "Start your first pipeline". **+ New**, name it: one tab with
   that name, and no `main`.
8. Try the panel in a light theme.

---

## Ragged values: expected in every variable, or not (2026-12-21, unchecked)

1. AbilityForLife project: open the Schema Keys dialog and click `trial`. Under
   **Ragged** there is a ticked box, "A value found in any variable is expected
   in every variable (all ragged keys)".
2. Note the Data view's footers (RawEMG was 14/26 on the Dec 13 copy).
3. Untick it: a sentence says what is no longer reported. **Save**.
4. RawEMG reads 14/14 and its "missing input" chip is gone. PLT005 trials 1-3 of
   SegmentedEMG still show as not run. The location picker has the same totals.
5. Tick it again and save: the first footers are back.

---

## The location picker and the Data view agree (2026-12-21, unchecked)

What changed: the picker (Plot Studio, Try) lists the same locations as the Data
view and respects "Mark missing as expected". The Data view no longer says "not
run" where another function, or you by hand, saved data.

1. Restart the GUI on the AbilityForLife project. Open the Data view on one
   variable and note its footer, e.g. 48/50.
2. Plot the same variable and open the location picker: green plus "to run again"
   is 48, and the total is 50. Red rows are the Data view's locations without data.
3. In the Data view, mark a location missing as expected. Reopen the picker: that
   row is grey, "not counted".
4. In `scistack.log`, compare the `[timing] location_states(...)` total with an
   older log. Send me both if it is slower.

---

## One colour from every canvas, submodule status, position diagnostics (2026-11-19, unchecked)

What changed: a node's colour no longer depends on which canvas you look from; a
removed line inside a submodule no longer cuts the live route through its port; a
submodule placement shows the worst state of the steps inside it; the log says
where each node's position came from on every canvas refresh.

1. Restart the GUI on the AbilityForLife project. Open `load_filter_emg` and
   `load_filter_xsens`: no step is red (the data is up to date). The log has no
   `wiring(s) disconnected` for loadDelsysEMGOneFile, filterDelsys, renameFields or
   loadXSENSOneFile, and no `DAG propagation stalled`.
2. On main, both placements are green (double border in green, light green fill).
   Make a step inside one red (e.g. remove its input line): the placement turns red
   and its tooltip names the step. Put the line back: green again.
3. Go into a submodule and back out a few times. If main's nodes shift, search the
   log for `positions from screen` on the refresh with `scope=main`: it lists the
   nodes laid out fresh and the saved keys that matched no node. Send me that line.

---

## Hides belong to one canvas (visibility model, 2026-11-19, unchecked)

What changed: a hide applies only to the canvas it was made on
(`docs/claude/visibility-model.md`). A copy hidden inside a submodule no longer
cuts the parent's lines into its ports.

1. Restart the GUI on the AbilityForLife project. Click ▶ Run on the
   `load_filter_xsens` placement. The MATLAB script runs both steps. The log has
   no "no runnable MATLAB step"; `[execution] … no targets` does not appear for
   `loadXSENSOneFile` or `filterXSENS`.
2. On a hypothesis tab, remove a line that main also draws. Main still draws it and
   still runs.
3. Untick one value on a Parameter on main that feeds a submodule port. Run the
   submodule: that value does not run.
4. Remove the outer line into a submodule port and run the submodule. The error
   names the step and says the port has nothing connected; it does not say
   "likely a SciStack bug".
5. The line from `load_filter_xsens` to `FilteredXSENS` on main shows (no redraw
   needed). The log has, once, `[adoption] document view: stored edge manual__1yif0d …
   passed over for manual__axd8by`, and no `drawn edge manual__axd8by … lost at
   document_view`. The `xsens_sampling_frequency` line into the placement shows too.
6. Known follow-up: the EMG submodules' outer lines from `runConfig` point at the old
   port `in__glue_delsysEMG_config` (renamed in v0.4.10), so they bind nothing. Redraw
   them onto the renamed port.

---

## Extract leaves adapter glue outside (2026-11-19, unchecked)

What changed: a glue node goes into a new submodule only when what feeds it and
what it feeds both go in. Otherwise it stays on the canvas, feeding the new input
port, which is named after the argument.

1. On a scratch canvas, select `PathInput -> glue -> function -> variable -> function`
   and extract. The PathInput and the glue stay outside. The glue is wired to an input
   port named after the function's argument (e.g. `config`). The log has
   `kept outside as … glue ['glue_…']`.
2. Select `function -> variable -> glue -> function -> variable` and extract. The glue
   moves inside.
3. Run the pipeline. Results are unchanged, and nothing re-runs.

---

## A glue can feed a submodule placed in two tabs (2026-11-19, unchecked)

What changed: when a submodule is placed both on `main` and in a hypothesis tab, the
two placements must be wired the same way. Each tab has its own copy of a glue, and
copies of the same glue function now count as the same source.

1. On `main`, connect `glue_delsysEMG_config` to the `delsys_emg_config` port of
   `load_filter_emg`. It connects, with no "Another placement of this submodule…" error.
2. Connecting a glue that runs a different function into that port is still refused,
   with the ⎘ Duplicate advice.

---

## A PathInput -> glue line on `main` stays drawn (2026-11-19, unchecked)

What changed: a glue node is identified by its own id, not by its function. Before,
removing the line into a submodule whose glue ran the same function (for example
`glue_xsens_columnNames_config`) also hid every `runConfig -> glue_xsens_columnNames_config`
line on `main`. The line was stored but never drawn.

1. Restart the GUI server (backend only, no frontend rebuild).
2. On `main`, the `runConfig` lines into `glue_xsens_columnNames_config`,
   `glue_xsens_filter_config` and `glue_delsysEMG_config` show again, with no need to
   redraw them. If one is missing, draw it once.
3. Wait through a few refreshes, for example by dragging a node. The line stays.
   `scistack-debug.log` has no new `lost at build_edges` or `server_omitted` line for
   it, and no `shares its connection id … severed at a removed port` line.

---

## Removing an input/output node removes its outer lines (stage F, 2026-11-19, unchecked)

What changed: deleting an input or output node inside a submodule also removes
the lines connected to that port on the parent. Undo brings both back.

1. Inside a submodule, delete an input node that is connected on `main`.
   Back on `main`, its line into the submodule is gone, and
   `scistack-debug.log` has `removed port node … hid 1 outer edge(s)`.
2. Undo: the node and the line both come back.
3. Your old leftover (`runConfig -> load_filter_emg`, port
   `in__glue_delsysEMG_config`, removed before this fix) is not cleaned up
   automatically. Inside `load_filter_emg`, add an input node named exactly
   `glue_delsysEMG_config`, then delete it again. The `names a port that does
   not exist` WARN stops.

---

## ⚙ tunables on your own submodules (stage E, 2026-11-19, unchecked)

What changed: ⚙ on a submodule you extracted yourself (not from a library) now
opens its tunables instead of failing with `is not a library pipeline`. Both
bundles were rebuilt. Reload the VS Code window.

1. On `main`, click ⚙ on `load_filter_emg`. The panel lists its Parameters,
   PathInputs and step values (function arguments with a default that nothing
   feeds).
2. Change a step value and run the submodule from Python. The run uses the new
   value. (MATLAB runs still refuse a placement's own values, for both kinds.)
3. The project-wide tunables list shows your submodules too, without a library
   name in brackets.

---

## Sources and sinks stay on the parent when you extract (GitHub #22, stage G, 2026-11-19, unchecked)

What changed: when you extract, the selected data nodes that nothing feeds
(PathInputs, Parameters, raw variables) and the ones that feed nothing (final
results) stay on the parent. They are wired to new input/output ports for you.
Steps always move.

1. On a scratch canvas with `PathInput -> glue -> load -> RawEMG -> filter ->
   FilteredEMG`, plus two Parameters into `filter`, select everything and click
   Extract to submodule.
2. The PathInput, both Parameters and `FilteredEMG` stay on the parent, each
   connected to the new placement. Inside are the input nodes `runConfig` (named
   after the PathInput, not the glue), the Parameter names, and an output node
   `FilteredEMG`.
3. `scistack-debug.log` has `extract_to_submodule: kept outside as sources [...]
   / sinks [...]`.
4. Select only a PathInput and try to extract it: you get a message, and nothing
   moves.

---

## The canvas keeps what you just did (GitHub #23, stage H, 2026-11-18, unchecked)

What changed: a refresh that started before your add or delete was confirmed no
longer undoes it on screen. The `.duckdb` watcher no longer refreshes again for
the GUI's own writes (adds, deletes, drags). Both bundles were rebuilt
2026-11-18. Restart the GUI (reload the VS Code window) to pick them up.

1. Place a node and draw an edge right away, several times quickly. Nothing
   disappears and comes back.
2. Delete a node with edges. It stays gone (no brief reappearance).
3. Drag a node. The VS Code output channel says `own write, skipping the
   watcher refresh`, and `scistack-debug.log` has no `canvas refresh #…
   (dag_updated:db_watcher)` right after the drag.
4. In `scistack-debug.log`, `canvas refresh … kept N on screen, left out N
   just-deleted` lines may appear. Those are the overlay working. A WARN with
   `wiped the just-placed … -> server_omitted` or `the deleted … came back` is
   a real server bug: send it to Claude.
5. A MATLAB run or a script writing the DB still refreshes the canvas.

---

## PathInput → glue edge on main (GitHub #24, stage D, 2026-11-18, unchecked, needs your log)

What changed: diagnostics only, plus a redrawn identical edge is no longer
stored twice. The cause is not found yet: the test setup did not reproduce it.

1. Restart the GUI. On `main`, draw `runConfig` → `glue_delsysEMG_config` again
   (beside `load_filter_emg`). If it says it already exists but isn't drawn,
   remove the glue node, place a fresh one and draw the edge.
2. If the edge vanishes, send Claude the `scistack-debug.log` lines containing
   `lost at` and `identical edge … already stored`. They name the build step
   that drops it.

---

## Removed lines stay removed after extract (stage B, 2026-11-18, unchecked)

What changed: extract moves a removed line's hide into the submodule when both of
its ends move.

1. On a canvas whose steps have run, remove a recorded edge between two nodes
   (e.g. an old `RenamedEMG -> filterDelsys`) and draw the new wiring.
2. Select both nodes (and what's between them) and click Extract to submodule.
3. Open the submodule: the removed edge is not there, the steps are not red, and
   `scistack-debug.log` has `extract_to_submodule: … N removed line(s) kept
   removed inside` with N ≥ 1 and no `DAG propagation stalled`.
4. Your existing `load_filter_emg` was extracted before this fix, so its two
   stale edges are still there: remove them once inside (or Undo the extract and
   redo it).

---

## Submodule output to a variable on the parent (GitHub #24, part A, 2026-11-18, unchecked)

What changed: put_edge now traces through ports the same way the canvas does, so
a line removed inside a submodule no longer blocks a connection on the parent.

1. In `load_filter_emg`, the output node `Filtered_EMG` should be fed by the
   function `filterDelsys` (not by a `FilteredEMG` variable node inside).
2. On `main`, drag from the submodule's `Filtered_EMG` handle to a `FilteredEMG`
   variable node: the edge stays. `scistack-debug.log` has no `put_edge rejected
   … through ports`.
3. Inside the submodule, connect a variable node to the output node, then on
   `main` connect that output to a variable: refused, and the message ends with
   "Connect the step that makes the variable to the output port, or connect the
   port to the step that uses the variable."
4. Still expected until stage D is fixed: a PathInput → glue edge on `main` may
   still vanish (#24).

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz. Merge node (join variables, name= / how=) — added 2026-11-18

What changed: a **Merge** node joins two or more variables into one table that feeds a function argument (docs/claude/merge-node.md). Reinstall scistack-gui (both bundles are rebuilt) and restart the GUI first.

1. Sidebar → **Variables** tab: the first row is **⋈ Merge (drag onto the canvas)**. Drag it onto the canvas: a dialog asks **Name this Merge**. Enter `gait_force` → a teal node `⋈ gait_force`, `how=exact`, with two ports `1. (empty)` and `2. (empty)`.
2. Drop a second Merge and give it the same name: the node is taken back and a message says the name already exists. A name with a space is refused with a message.
3. Wire variable A into port 1: the node keeps two ports (`1. A`, `2. (empty)`). Wire variable B into port 2: a third empty port appears. Wire C into it: a fourth appears.
4. Remove the edge into port 2: the ports close up (`1. A`, `2. C`, `3. (empty)`); nothing else on the canvas changes.
5. Try to wire a Parameter, a PathInput or another Merge into a port: refused with a message ("only variables can be merged" / "cannot feed another Merge"). Wire a variable into an occupied port: refused.
6. Wire the Merge's output (right handle) into a function argument. Then try to wire a variable into that same argument: refused ("fed by a Merge").
7. Select the Merge node: the sidebar shows **Merge** with **Join (how)** = exact and a one-line description. Change it to `left`: the node shows `how=left`.
8. Run the function (Python): scistack.log has `[merge-node] '<arg>' <- Merge 'gait_force' how=left [...]` and `[execution] ... is Merge 'gait_force' how=left`. Where a variable lacks a location the other has, the log has a `[merge] ... how='left': NaN-padded ...` WARN and the function received NaN there. After the run the function node turns **green**.
9. Same with a MATLAB function: the generated command contains `scidb.Merge(A(), B(), name="gait_force", how="left")`.
10. From code: `for_each(fn, {"x": Merge(A, B, name="m2", how="outer")}, [Out], ...)`, then refresh: a `⋈ m2` node appears wired A → slot 1, B → slot 2, `m2` → fn.x, showing `how=outer`. Change it to `inner` in the panel: the node shows `how=inner (was outer)` and the panel says the next run is a new variant.
11. Export the pipeline to code (node menu): the script imports `Merge` and contains `Merge(A, B, name='gait_force', how='left')`.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz. In-app dialogs replace confirm/prompt/alert; Clear All Data — added 2026-11-17

What changed: the VS Code webview has no native dialogs, so every `window.confirm` / `prompt` / `alert` silently did nothing. All of them are now drawn in-app (`components/dialogs.tsx`). Also: Clear All Data's backup works on Windows and a clear removes the schema key combinations. Reinstall scistack-gui (bundles are rebuilt) first.

1. Variable → right-click → **✅ Expected locations…** → **Mark…** a row **Not expected** with a reason → **Save mark**; then **Unmark** on that row: a dialog asks "Take back the mark on …?" → **Unmark**: the row returns to its old status and the 🏷 badge drops.
2. Each of these shows an in-app dialog (Cancel does nothing; OK does the thing):
   - Entities file → stop targeting it.
   - Managed code paths → remove one.
   - Libraries → remove a library; **Make your own copy** asks for a name in a text box.
   - Drag a library pipeline whose schema lacks a key, or which uses undeclared Parameters/PathInputs: both questions appear.
   - Tunables → **P** (make a Parameter) asks for a name.
3. Messages that used to be alerts appear in-app with selectable text: export a pipeline (node menu), "Could not …" errors, the HTML report path. Enter = OK, Escape = Cancel.
4. **Clear All Data** with the backup box ticked: succeeds on Windows; `afl.duckdb.bak-<time>` exists beside the database; scistack.log has `clear_data: backed up … (N bytes, … ms)`. Afterwards no variable shows a red ✕ badge, and Expected locations… lists no rows (unless you declared key values or Expected marks). The dialog text says the schema key combinations are deleted.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz. "Schema keys…" header button; a rename reaches everything — added 2026-11-17

**What changed:** The pipeline header has a **Schema keys…** button (before **Clear data…**). It opens
**Change the schema keys** without a failed run: the right-hand list starts as the current keys; add,
delete, reorder or rename, then **Change keys** (an empty dataset) or **Add keys** (a dataset with
data: only new keys after the existing ones). Afterwards a **Schema keys changed** view shows
`old → new`, **Renamed everywhere it was named** (scistack.toml tables, entities-file PathInputs,
node settings, submodule bindings, saved plots/stats) and **Still to check by hand** (anything that
names a DELETED key, which is kept, never removed; PathInputs declared in code). **Done** closes it
and refreshes the canvas; the header's `schema: [...]` label updates at once (it used to keep the
startup keys after any change, the remedy route included). The remedy popup's route is unchanged but
shows the same result view. Owners: `scidb.project.key_rename` + `KeyMap` shapes; each bundle
section's `rename_keys`; docs/claude/changing-schema-keys.md.

**Backend steps:** Restart the Python process (backend changed); both bundles are rebuilt. Use an
EMPTY project with keys `[subject, session]` and, for the rename check, a scistack.toml with
`[schema_keys] session = ["BL", "FU"]` and an `[aliases.session]` entry.

**Frontend steps:**
1. Click **Schema keys…**. The list shows `subject`, `session`, each tagged **existing key**.
2. Click **Add key** twice, type `trial` and `cycle`, click **Change keys**.
3. Expected: **Schema keys changed** with `subject, session → subject, session, trial, cycle`, no
   "Renamed…" and no "Still to check…" section. **Done**: the header reads
   `schema: [subject, session, trial, cycle]`.
4. Open it again, rename `session` to `visit`, **Change keys**. Expected: "Renamed everywhere it was
   named" lists `scistack.toml: [schema_keys], [aliases]` (and Node settings / PathInputs if you
   had any). scistack.toml now says `visit`; a node's Schema Level ticks show `visit`.
5. Delete `visit` and **Change keys**: the scistack.toml entries stay, and "Still to check by hand"
   names each one.

`grep "\[key_rename\]\|\[schema_keys\]" scistack.log` shows the map and every place changed.

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz. Built-in bug reporter (issue #20) — added 2026-11-16

**What changed:** The pipeline header has a **🐞 Report bug** button (after Clear Data). It opens a
**Report a bug** popup: **Title**, **Description**, and **Save my project to attach to the issue**
(ticked), with the same checkboxes as Export project (history on, data off, **Logs** on). **Save
project & continue** asks where to save `<db>-bug-report.sciproject.zip` (a plain zip holding the
`.sciproject`, because GitHub refuses `.sciproject` attachments), then shows a second step: where the
file is, why attaching it helps, how to drag it in, with **Back**, **Show in folder** (VS Code),
**Close** and **Open on GitHub**. The issue body names the file ("drag `…` into this box") above an
**Environment** footer (GUI version, commit, build time, target) and gets the `bug` label.
Unticking the project box makes the button **Open on GitHub** directly.
Every project export now also carries the last 5,000 lines of `scistack.log` and
`scistack-debug.log` (`logs/` in the bundle; the **⇧ export project** popover shows a **Logs:**
checkbox; CLI `--no-logs`). Owners: link `frontend/src/components/bugReport.ts`; logs
`scidb.project.bundle` (`LOG_TAIL_LINES`, `_logs_section`) + `scistacklog.tail_lines`; zip
`zip_for_attachment`; VS Code opens links via `open_external` (GitHub https only,
`extension/src/openExternal.ts`).

**Backend steps:** Restart the Python process (backend changed), rebuild the webview bundle, reload
the extension. Run a pipeline once first so the logs have content.

**Frontend steps:**
1. Click **🐞 Report bug**. The main button is disabled until the title has text.
2. Type a title and description; leave **Save my project…** ticked; click **Save project & continue**.
3. Accept the suggested `…-bug-report.sciproject.zip` name in the save dialog.
4. On the second step, click **Show in folder**: the OS file manager opens on the file.
5. Click **Open on GitHub** (allow VS Code to open the site). Drag the file into the description box.
6. Unzip the file locally: it holds one `.sciproject`; unzip that and look in `logs/`.
7. The logs in it show `<PathInput RAW>` / `<project>` instead of folders.
8. Untick **Save my project…**: the button reads **Open on GitHub** and skips the file.
9. Paste a very long description (thousands of lines) and open again.
10. Open **⋯ → Export project…** (header): it has a **Logs:** checkbox, ticked.

**Expected:** Only the `.zip` appears in the chosen folder. GitHub accepts it as an attachment. The
body has the title/description, the "Project file: drag `…` into this box" line, and the Environment
footer. `scistack-debug.log` shows `[bundles] attachable export -> … (N bytes)` and `[bundle] logs
section: scistack.log (…), scistack-debug.log (…)`; the SciStack output channel shows
`reveal_in_os: …` and `open_external: https://github.com/mtillman14/scistack/issues/new (N chars)
opened=true`. A file over 25 MB shows a yellow warning on the second step. For the long description:
the page still loads (no 414) and the body ends with "_(Report shortened to fit in a link — please
paste the rest here.)_" above the footer.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzzzzz. Saved plots become pipeline nodes (issue #19) — added 2026-11-16

**What changed:** Plot Studio's Save row has an **Add to pipeline** checkbox (ticked by default).
Saving with it ticked writes the figure's `plot_` function into `scistack_plots.py` (between
`# scistack:generated plot id=…` markers) and places the node on the root canvas, wired from the
input variable to a new `<Name>Figure` variable. If the plot carries statistics settings, it also
places a `stat_` node writing `<Name>Stats`. Function nodes have a new **output path** field in their
Inputs section. The Paths popup has an **Output folder** row (`[outputs] folder` in scistack.toml):
every relative output path is written under it. Plan: `.claude/plan-saved-endpoints-on-dag.md`.
Doc: `docs/claude/saved-plots.md` § Saved plots on the DAG.

**Backend steps:**
1. Regenerate the committed API types (new `add_to_pipeline`/`pipeline_id` on `plot_saved_save`,
   new `set_output_folder`): `python scistack-gui/tools/gen_ts_types.py`. The JSON was edited by hand
   to match; if the script changes it, keep the script's version. Then rebuild the bundles
   (`npm run build:all` in `scistack-gui/extension`).
2. After a save with the box ticked, `scistack-debug.log` shows `[endpoint-node] wrote plot_<name> in …`,
   then `[endpoint-node] placed plot_<name> on scope 'main' as fn__…: N edge(s) drawn, level=…`.
3. After a run of the placed node: `[execution] '<fn>' (node …): output path(s) stated {…}` and
   `[outputs] relative output paths are written under …` (or "states no [outputs] folder").

**Frontend steps:**
- Open a variable in Plot Studio, set up a figure, **Save plot…** with *Add to pipeline* ticked.
  The rail says "Figure: plot_… added, placed on the canvas (writes …Figure)." The canvas shows the
  node wired `Var → plot_… → …Figure`; its `filename` port reads `→ plots/…png`.
- Run the node: one PNG per figure appears under `<project>/plots/` (or under the output folder).
  Compare with the preview.
- Save again with a change: the rail says "updated"; the canvas has still one node, no duplicate
  edges; `scistack_plots.py` has one `def` for it. The node turns red until it is run again.
- Rename the saved plot and save: the function name does NOT change.
- Untick the box and save: nothing is written to the pipeline and no note appears.
- A figure with two variant rows (or a pinned old version): the note says the function was written,
  not placed, and names the `Variant(...)` input.
- With Statistics settings on the figure: a second line for the `stat_` node (or why it was not exportable).
- Paths popup → **Output folder** → Set `outputs` → Save: the row shows the full path. Run the plot
  node with **force**: files now land in `<project>/outputs/plots/`. Clear it: back to the project root.
- A hand-written `plot_` node: its unwired `filename` row shows an **output path** field; type
  `figs/{subject}.png`, press Enter, run: the files are written there.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzzzz. Run report popup (issue #17) — added 2026-11-15

**What changed:** every run of a function is now recorded (`_run_summary`), and a **Run report**
window shows what it did: counts, what needs attention, settings used, exclusions in force, each
input and output (shapes, sizes, NaN / blank / constant cells) and one row per schema-key
combination. It opens from a Runs-tab card's double-click, a function node's right-click, and (only when **Open after every run** is ticked; off by default) by itself after a run. Python and
MATLAB runs. Never checked by eye. Rules: `docs/claude/run-report.md`.

**Backend steps:**
1. Regenerate the committed API types once (new `run_report` request): `python scistack-gui/tools/gen_ts_types.py`.
   If it changes `api-schema.json`, rebuild the bundles (`npm run build:all` in `scistack-gui/extension`).
2. After a run, `scistack-debug.log` should show `[run_summary] run=<id> ... fn=<function> total=...`
   and, once the window is open, `[run_report] part=summary ...` then `[run_report] part=data ...`.
3. In a terminal: `scidb run-report <function>` and `scidb run-report <function> --locations`
   should print the same counts and findings as the window.

**Frontend steps:**
1. Run a Python function node that succeeds. The **Run report** window should open at the top right
   without dimming the canvas. Check the status line ("N combinations: N computed."), **Needs
   attention**, **Settings used** (constants, run options, "Show the code as it ran"), **Inputs**,
   **Outputs** and **Combinations**. Clicking a variable name should open its Data preview.
2. Run it again with Skip computed on. The window should open and say "N already up to date".
3. Run a node whose input has NaNs. **Needs attention** should name the output and its NaN counts,
   and the row should show ⚠ in the `out:` column. Tick **⚠ With findings** to filter to it.
4. Run a node where every combination fails. The window should NOT open by itself (the failure
   notification does); right-click the node → **📋 Run report…** should still show the run, with
   failed rows and their reason.
5. Right-click a node that has run several times → **📋 Run report…**. The run picker should list
   the runs, newest first ("Latest: ..."), and picking an older one should show that run's own records.
6. Right-click a node that has never run → the window should say "No runs of <name> are recorded yet".
7. Use **▶ Run until here** on a node with upstream steps. One window, one tab per function, in
   run order; a tab shows ⚠ when it has a problem and ✓ when it has none.
8. With **Open after every run** unticked (the default), run a node: no window. Double-click its card in the Runs tab: the window opens on that run. Tick the box, run again: the window opens by itself. Untick it again.
9. Run a MATLAB function node. When MATLAB finishes the window should open with the same sections
   (`on_error` shows `?`: it is not known for MATLAB runs).
10. Restart VS Code, right-click a node → **📋 Run report…**: earlier runs are still listed.

**Expected:** the window never blocks the canvas, Esc closes it, and every number matches
`scidb run-report`.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzzz. Branched schema keys — added 2026-11-15

**What changed:** a dataset's schema keys can branch (`brand > category > item` beside
`brand > location > person`). The tree is a default; a record may still name any set of keys.
Declaration, storage, `distribute`, expected locations, the level checkboxes, Plot Studio / Stat
Studio joins, adding keys to a dataset that holds data, the VS Code prompts and the GUI wizard all
changed. Built stage by stage per `.claude/plan-branched-schema-keys.md`; pytest was green through
`tree_owner`, the rest is untested by eye. Rules: `docs/claude/branched-schema-keys.md`.

**Backend steps:**
1. Regenerate the committed API types once (the `change_schema_keys` request now takes branches):
   `python scistack-gui/tools/gen_ts_types.py`.
2. Rebuild the bundles: `npm run build:all` in `scistack-gui/extension` (the webview bundle changed).
3. `scistack.log` should show `schema tree set: keys=[...], parents=[...], branched` when a branched
   database opens, and `[schema-level] ... iterating the keys every input carries` for an item + person node.

**Frontend steps:**
1. Command Palette -> **SciStack: Open Pipeline** -> Create. Type
   `brand, category, item; brand, location, person` as the schema keys. The prompt's line should read
   "2 branches: brand → category → item  |  brand → location → person". Typing
   `brand, category, item; brand, location, item` should show the two-parents message instead.
2. Create variables at the item branch, the person branch and brand, plus one at all five keys, and
   save a few records each (script or MATLAB).
3. Wire an item-level variable and a person-level variable into one function node. Open its settings:
   Schema level should say "the keys every input carries" and offer only `brand`. Add the all-five
   variable as a third input: all five keys are offered and ticked.
4. Wire only a brand-level variable. Tick `category`: `location` and `person` should grey out with a
   tooltip naming the clash.
5. Force a duplicate-location failure on a dataset that already holds data: the popup should now offer
   **Add a schema key…**. Open it: the current branches show with "in use (N records)" / "unused", and a
   text box takes a new branch (`brand, size` etc.). Apply, and the node re-runs.
6. Plot Studio: plot the all-five variable, group by a person-level variable and by `category`
   together; the figure should build. Group an item-level measure by a person-level variable: it should
   be refused with "no record names both ... a variable saved at both would link them".
7. Open the schema location picker for a person-level variable: it must not show `category` or `item`.

**What you should see:** every step above as described. Anything where a person-branch variable
appears under `item`, or a tick is refused without a reason, is a bug worth recording.

## 0zzzzzzzzzzzzzzzzzzzzzzzzzzz. Runs and Plot Studio after the grug refactors — added 2026-11-10

**What changed:** no feature changed; code moved. `run_service._run_in_thread` was split into named
phases, and run threads now enter the database through `scidb.using_db`. `scidb.for_each`'s private
`_progress_fn=` / `_cancel_check=` became `hooks=LoopHooks(...)`. `PlotStudio.tsx` was split into
`plotStudioTypes.ts`, `PlotStudioControls.tsx` and `plotStudioStyles.ts`, and both bundles were rebuilt.
See `docs/claude/grugbrain-principles.md`.

**Backend steps:**
1. Rebuild the extension if you run it from source (`npm run build:all` in `scistack-gui/extension`).
2. Optional: `pip install playwright && playwright install chromium`, then
   `pytest scistack-gui/tests/e2e -v` runs the three automated smoke paths (canvas, ▶ Run, Plot Studio).

**Frontend steps:**
- [ ] ▶ Run on a Python function node: the progress bar moves, the run log fills, and the node turns
  green. `scistack.log` has `[run_thread] phase resolve_function done`, `phase prepare done` and
  `phase execute done`, each with a time in ms.
- [ ] Cancel a long run part-way: it stops between combinations, and the log shows `phase execute done`.
- [ ] Run a whole pipeline (▶ on the pipeline tab): every step's counts appear, as before.
- [ ] Browser GUI on a non-default port: `scistack-gui my.duckdb --port 9000`, open
  `http://localhost:9000`, ▶ Run a node. The run log fills and the run finishes; before 2026-11-10 the
  socket always went to 8765, so the run looked hung. The browser console shows
  `[ws] connected to ws://localhost:9000/ws`.
- [ ] Open Plot Studio on a variable. Every rail group opens. Change the figure size, units and a text
  size. Add a Combine bucket and a range filter. Save a figure; the dpi readout says 200 dpi.
- [ ] Plot Studio looks the same in light and dark mode (the styles moved files unchanged).
- [ ] **Plot Studio part 2 (rail groups + state hooks).** Each rail group renders and its controls take
  effect. Each line below exercises one of the new hooks:
  - **Data:** pick a variant row, open the location picker, add a filter.
  - **Chart:** switch plot type (bar → histogram → scatter); change a statistic.
  - **Structure:** move a factor between roles; add and rename a Combine bucket (`useCombines`).
  - **Statistics:** Show sample, difference bars (when offered).
  - **Appearance:** text sizes, X tick labels, colours.
  - **Step by step** view and back to **Advanced** (`useStepByStep`).
  - **Figure size** toolbar: width/height, unit, aspect lock (`useFigureSize`).
  - **Export:** save image, save data, copy image (`useExport`).
  - **Saved plots:** save one, reopen it (`useSavedPlots`). **Presets:** save and apply one (`usePresets`).
  - Opened from a canvas plot node, the pin notice still shows (`usePinReport`).
  - StatStudio's design rail (which mounts the Data and Structure groups) still works.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzzz. Export & Import Walkthrough: follow it, take its screenshots — added 2026-11-08

**What changed:** a new docs page, `docs/sharing/export-import-walkthrough.ui.md`, takes the Best Player
project through three hand-offs. No code changed. The page has six 📷 placeholders. Following the page
checks its steps and labels against the GUI. Each screenshot goes in
`docs/images/sharing__export-import-walkthrough/`, and once it exists the placeholder is replaced with
`![…](../images/sharing__export-import-walkthrough/<file>.png)`.

**Backend steps:**
1. Build the Best Player project from `docs/examples/best-player.ui.md` (saved plot `Points per game`,
   saved table `Scoring statistics`). It doesn't use an exclusion. For screenshot 6, also build
   `docs/examples/best-player-scidb.md` (it records Morgan's exclusion) and run `scistack export` in
   its folder.
2. For each import, make a new virtual environment with SciStack installed. Rebuild the extension
   (`npm run build:all` in `scistack-gui/extension`) if you run it from source.

**Frontend steps and screenshots:**

| # | Hand-off | Steps | Screenshot file |
| --- | --- | --- | --- |
| 1 | 1 | Click **⇧ export project**, tick **History** and **Data**, leave **Wheelhouse** off. Capture the popover before clicking **Export…**. | `export_popover_history_data.png` |
| 2 | 1 | **SciStack: Import Project Bundle…** on that file: keep `player, game`, **Decide later** for `game_stats_csv`, **Import history**. Capture the report with the Trust prompt over it. | `import_report_trust_prompt.png` |
| 3 | 1 | **Trust, Install and Open**. Open Plot Studio on `GameStats`, pick `Points per game` from **Saved plots**. Capture the canvas and Plot Studio side by side. | `imported_canvas_green_saved_plot.png` |
| 4 | 2 | Export with **History** only. Import into a folder holding `data/game_stats.csv`: **Choose my folder…**, **Import history**, **Trust and Open**. Click **▶ Run** on `read_csv`, then **✓ verify**. Capture the popover. | `verify_all_reproduced.png` |
| 5 | 3 | Import again with **Skip history**. Open `Points per game` in Plot Studio and open **Data > Schema keys**. | `next_season_schema_keys_morgan.png` |
| 6 | 3 | Import the Best Player - scidb bundle, keep the schema, **Import history**. Capture the question. | `same_data_other_data_picker.png` |

**You should see:**
- Every label the page names matches the GUI: **⇧ export project**, **Export project**, **History** /
  **Data** / **Wheelhouse**, the import questions (*Where should the new project go?*, the schema
  keys box, *PathInput "game_stats_csv": data/game_stats.csv*, *History (with data)* /
  *History (without data)*), **Trust, Install and Open** / **Trust and Open**, **Verify
  reproduction**.
- Hand-off 1: the report says *Loaded live, with its data.* under **History**, the canvas opens all
  green with nothing run, and the saved plot leaves Morgan out.
- Hand-off 2: the report says the history was *Archived to …*, the canvas opens red, and after the run
  **✓ verify** counts every step as reproduced.
- Hand-off 3: no "Same data / Other data" question for the GUI-built project (it has no exclusion),
  but the question does appear for the scidb-built one. Importing the scidb-built one with **Skip
  history** gives a report Warning: *dataset rules NOT applied: 1 schema exclusion(s), because the run
  history was declined at import*. The GUI-built one has no dataset rules, so skipping its history
  gives no such warning.
- Anything that differs from the page: note it, and Claude fixes the page.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzzz. "Not plotted" lists NaNs inside averaged vectors — added 2026-11-08

**What changed:** a bar, box, violin, strip or scatter of a variable that holds one vector per record
averages each vector first. Records whose vector was partly NaN are now listed under "Partly plotted",
with how many values the average skipped.

**Backend steps:** none (Python only). Use a variable whose cells are vectors with some NaNs inside
(`scidb nans <Variable>` lists them).

**Frontend steps:**
1. Open Plot Studio on that variable and pick **Bar** (or Violin).
2. Click the **Not plotted / Partly plotted** button in the toolbar.
3. Turn on "Show as a footnote on the figure", then **Save as CSV**.

**You should see:**
- One row per partly-NaN record, reason **NaN elements**, detail like "2 of 4 elements NaN; the mean of
  the other 2", at the record's full location (e.g. subject, session, trial). An all-NaN vector is
  listed as **No value**, once.
- The same locations as `scidb nans <Variable>` lists as "partly NaN".
- A Filter that removes a subject removes its rows from the list. The footnote and CSV include them.

---

## 0zzzzzzzzzzzzzzzzzzzzzzzz. Import asks "Same data / Other data" — added 2026-11-08

**What changed:** importing a bundle onto other data can leave out the exporter's rules that name
specific values (marks, exclusions, declared key values) instead of applying them to your subjects.

**Backend steps:** in a project with at least one Expected / Not expected mark or exclusion, export a
bundle with history (the default). Rebuild the extension (`npm run build:all` in
`scistack-gui/extension`) if you run it from source.

**Frontend steps:**
1. Run "SciStack: Import Project Bundle…", keep the schema keys, and choose **Import history**.
2. A question "Will this project run on the same data as the exporter's?" appears. Choose **Other data**.
3. Repeat into another new folder, choosing **Same data**.
4. Repeat once more, changing the schema keys: the question does not appear.

**You should see:**
- With **Other data**, the import report's Warnings say "rules naming the exporter's values NOT
  applied … kept, unapplied, in the archive at …". In the opened project, right-click a variable >
  Expected locations shows no marks, and the key strip keeps Shared / Per parent with no declared values.
- With **Same data**, the marks and declared values are there and no such warning appears.

---

## 0zzzzzzzzzzzzzzzzzzzzzzz. Expected locations, Coverage, badges, and NaNs inside cells — added 2026-11-07

**Automated (2026-11-10):** steps 1 and 6 run in `scistack-gui/tests/e2e/test_gui_backlog.py`
(`test_expected_locations_lists_every_location`, `test_coverage_has_a_row_per_subject`). The rest stays manual.

**What changed:** for any variable you can see which locations it should have and whether each
matches: present, missing unexpectedly, unexpectedly present, missing as expected, or excluded,
each with a one-line reason (including why the last run left it empty). You can mark locations
Expected or Not expected with a reason; variables downstream inherit the mark. Variable nodes get
badges, the header gets a Coverage view, the data preview shows NaNs inside vectors, and the
location picker uses the same expectation. Rules: `docs/claude/expected-locations.md`.

**Backend:**
- Restart the GUI (new handlers, new tables). Both bundles are rebuilt.
- `scistack.log`: `[expectation] <Variable> ... row(s) sent`, `[expectation] badges for N variable(s): X computed, Y cached`, and `[outcomes] <fn> -> [...]: stored N location(s)` after a run with failures.
- CLI to compare against: `scidb expected <Variable> --problems`, `scidb coverage --by subject`, `scidb follow subject=S07`, `scidb nans <Variable>`.

**Frontend:**
1. Right-click a Variable node and choose **✅ Expected locations…**. Check the counts line, the per-key strip (**Shared / Per parent / Auto**, declared values like `1..5`), and the table: icon, key columns, status, why. Hover a row: the tooltip repeats the status and why.
2. Click the status chips to filter; **Marked** shows the rows a mark decides.
3. On a row, **Mark…**: untick a key to widen the mark (e.g. the whole subject), choose **Expected** or **Not expected**, type a reason, **Save mark**. The row changes status. Open a downstream variable: it shows the same row as inherited ("marked … in <Variable>").
4. **Follow** on a row: the location at every variable, and "First missing although an input has it: …".
5. On the canvas, a variable with problems shows a red **✕ N** badge, and one with its own marks a **🏷 N** badge. Click each: the popup opens filtered. After **Unmark**, the badges update without a reload.
6. Header **✅ Coverage**: tick a key (subject). Rows are values, columns are variables in pipeline order, and the last row "with data" is the funnel. Click a cell: that variable's Expected locations, filtered to the value.
7. **🔎 Preview data…** on a variable whose cells are vectors with NaNs: the **Inside cells** column says e.g. "4 of 12 values are NaN (33.3%); cells: 1 all NaN, 1 partly NaN", highlighted.
8. **🗂 View Schema Locations**: a location marked Not expected is grey "not counted"; a subject with nothing below it is one red node.

**You should see:** the same statuses and sentences as the CLI. Note anything slow: badges and Coverage run one expectation per variable (cached until the database changes).

---

## 0zzzzzzzzzzzzzzzzzzzzzz. Node turns green after a run whose rows spread into many records — added 2026-11-05

A function that saves below the level it iterated (for example one call that returns
one row per location) used to stay red after every clean run.

**Backend:** restart the GUI so it picks up the `scidb` change. No re-run is needed,
because the run already recorded in the database now counts.

**Frontend:** open the C-Brace pipeline and look at `combine_groups`.

**You should see:**
- `combine_groups` is green, without running it again.
- Save another `CosmedData` record, or re-run `load_cbrace` so its data changes:
  `combine_groups` goes red, and goes green again after a re-run.

---

## 0zzzzzzzzzzzzzzzzzzzzz. A function with no arguments has no input port — added 2026-11-05

**What changed:** a function node only shows input ports for its real arguments. A function with no arguments shows none, so you can't draw an edge into it until the argument exists. This is what caused "Not enough input arguments" on `combine_groups`.

**Backend:**
- Reload the VS Code window so the new backend and bundle load.
- A refused connection logs `[layout_service] put_edge rejected: ... names no 'in__<argument>' port` in `scistack-debug.log`.

**Frontend:**
1. Create a `.m` function with no arguments and place it on the canvas. It should show no port on its left side, and dragging a variable onto it should connect nothing.
2. Add an argument to the function, save, and check how long the port takes to appear (click **Refresh Code** if it doesn't). Note anything slow: with no generic handle, there's nothing to connect to until then.
3. Drag a variable onto the new port and run. The function should receive the input.
4. **Your `combine_groups` node:** select the old `CosmedData` edge and delete it, then draw a new one onto `tableIn` and run. The log should no longer show `ignoring edge manual__owci0m` or `inputs bound positionally as []`.

**Expected:** a function's input edges always attach to a named port. Old edges saved with no port are not converted, so they still need redrawing.

---

## 0zzzzzzzzzzzzzzzzzzzz. Data preview, and the debugger stops on the failing line — added 2026-11-04

**What changed:** you can see a variable's column types and values from the canvas. With `scistack.debug` on, a run stops on the line where your function raises, showing which schema key it was on.

**Backend:**
- For the debugger: `scistack.debug` on, and `debugpy` installed. Restart the GUI. `scistack.debugStopOnError` is on by default.
- In the SciStack output channel, expect `[debugger] stop on error: userUnhandled set on ...`. In `scistack.log`, expect `[preview] <Variable>: N record(s)`.
- CLI: `scidb show <Variable> subject=X --types`.

**Frontend, preview:**
1. Right-click a Variable node and choose **🔎 Preview data…**.
2. Pick a value in a schema key dropdown.
3. Select a function node. In its Inputs section, click **Preview** beside an input that has a column selection.

**You should see:** a table of Column, Stored, Loaded, Non-blank and Samples, then the rows. A column holding more than one Python type shows its Loaded cell in amber. The Preview button shows only the picked columns.

**Frontend, debugger:**
1. Add `raise ValueError("test")` to a function, or use one that fails for one subject. Run its node.
2. Check the Call Stack panel, the Variables panel, and the notification.
3. Press Continue.
4. Set a normal breakpoint in the function and run again.

**You should see:** VS Code stops on the raising line with the full stack and live variables. The thread in Call Stack is named after the function and combination, such as `parse_data subject=2455369, __combo=7`. The notification names the combination. Continue moves to the next combination. A breakpoint in your code still stops. Please report whether it stops inside library code (it shouldn't), and what happens for `pandas.read_csv`, which has no user code to stop in.

---

## 0zzzzzzzzzzzzzzzzzzz. Distribute numbers repeated rows; Combine is gone — added 2026-11-04

**What changed:** a table with a repeated subject saves each row at its own address with Distribute on. `on_duplicate` no longer exists, and neither does Plot Studio's `Row` factor. The duplicate popup's third step is now **Number the rows at <key>**.

**Backend:** clear the affected variables, since their columns and levels change. In `scistack.log`, expect `resolve_distribute_target`, then `distribute: <output> carries [...]`, then `distribute: <output> {...} has 2 rows` for each repeated subject.

**Frontend:**
1. Load a CSV with one subject on two rows, under a schema with a key below `subject`, with Distribute off. Run it.
2. In the popup, click **Number the rows and run again**.
3. Open the node's settings and the variable's location picker.

**You should see:** the popup's third step names the lower key, the run saves one record per row, every subject has key value 1, the repeated subject also has 2, and the Distribute badge is on the node. With no lower key in the schema, the third step isn't offered.

---

## 0zzzzzzzzzzzzzzzzzz. Two-output function: one node, ports kept, each output at its own level — added 2026-11-04

**What changed:** a Python node with two outputs no longer grows a duplicate node after a run, saving node settings no longer resets its output ports, and each output saves at the level its own key columns say.

**Backend:** none beyond restarting the GUI. In `scistack.log`, expect `claims 1 wiring(s)` listing BOTH outputs, and `[batch_save] <Output>: N record(s) filed by its own schema key column(s) [...]`.

**Frontend:**
1. Drag a function with two return values onto the canvas. Connect its input, name two output ports, and connect each to a variable.
2. Run the node.
3. Change a run option on the node, such as On error, and re-open the node's Outputs section.
4. Run the node again.

**You should see:** one node after both runs, both output ports still named as you set them, and each variable's records at its own level in the location picker.

---

## 0zzzzzzzzzzzzzzzzz. Canvas: extract leaves nothing behind, and the breadcrumb can't repeat — added 2026-11-04

**What changed:** extracting a submodule now moves a variable or PathInput that has history, along with every node's saved settings, so nothing stays behind on the parent canvas. A slow refresh of the old canvas can no longer draw over the one you just opened, the canvas clears while the new one loads, and entering a submodule already on the path goes back to its crumb. Plan: `.claude/plan-submodule-extract-and-breadcrumb.md`.

**Backend**
1. Run the tests, one package at a time: `pytest scistack-gui/tests/test_submodule_ports.py scistack-gui/tests/test_history.py scistack-gui/tests/test_client_canvas.py scistack-gui/tests/test_api_handlers.py`
2. Restart the GUI.
3. An extract logs `[layout] move_node_to_canvas: … row(s) moved […], N statement(s) moved (main -> pipe_…)`.
4. Entering a submodule logs `[client] breadcrumb: into pipe_…, path […] -> […]`. A refresh that isn't drawn logs `[client] canvas refresh #N (…): DISCARDED, scope_changed`.

**Frontend: extract**
1. Use a project where a function, its PathInput and its output variable have already run. Give the function a schema level or run option.
2. Select the PathInput, function and variable, and make a submodule.
3. **Expect on the parent canvas:** the submodule and everything downstream, with the line from the submodule to the next function. The PathInput and variable aren't there.
4. Double-click the submodule. **Expect:** the PathInput, function, variable and an output node, connected. Click the function: its schema level and run options are as you set them.
5. Undo. **Expect:** the original canvas and settings, with the submodule gone.

**Frontend: moving between canvases**
1. Drag the submodule, then double-click it straight away, within about 2 seconds of the drag.
2. **Expect:** the canvas goes blank for about a second, then shows the submodule's contents and stays there. The breadcrumb reads `main ▸ <name>`.
3. Double-click several times quickly. **Expect:** still one crumb for the submodule.
4. A real nested submodule still goes one level deeper. Clicking `main` in the breadcrumb returns to main.

## 0zzzzzzzzzzzzzzzz. Sidebar: palette search, sort, delete; shared panel header; badges — added 2026-11-03

**Automated (2026-11-10):** palette search, delete + undo (steps 3–5) and node-panel steps 1–2 run in
`scistack-gui/tests/e2e/test_gui_backlog.py`. Sort, the canvas-placed delete refusal and **Open source**
(VS Code only) stay manual.

**What changed:** the palette gets a search box, a **Sort** choice (Functions: By file / A→Z; Variables: A→Z / Last saved), and a 🗑 Delete for Variables, Parameters and Path Inputs declared in the entities file. Every node panel now has the same header (kind, name, "declared in", **Open source**, **← Palette**), and the function panel shows chips for settings that aren't the default. Plan: `.claude/plan-palette-order-and-delete.md`.

**Backend**
1. Regenerate the API types with `python scistack-gui/tools/gen_ts_types.py` (new `delete_entity`, `preview_delete_entity`, `get_run_option_defaults`; `EntityRef.kind` gains `variable`).
2. Run the tests, one package at a time:
   - `pytest scifor/tests/test_project_entities_file.py`
   - `pytest scidb/tests/test_inspect_api.py`
   - `pytest scistack-gui/tests/test_entity_delete.py scistack-gui/tests/test_api_handlers.py scistack-gui/tests/test_path_input_rename.py scistack-gui/tests/test_history.py`
3. Restart the GUI.
4. `scistack.log` has `get_registry: function sources: N function(s) in M group(s) (… ms)` and `get_registry: … variable(s), … deletable`. A delete logs `[entity_delete] entity_placements: …` and `[target_file_service] remove_declaration: … removing '…'`.

**Frontend: palette**
1. Functions tab: **Sort: By file** (default) shows collapsible file headers with counts; library references are under **Library**. Switch to **A→Z**. Reopen the project: the choice is remembered.
2. Variables tab: **Sort: Last saved** puts the newest-saved first with "2 d ago" on each row; never-saved ones are last and say "never saved".
3. Type in **Search… (/)**: every tab label shows its match count, file headers expand, and typing a file name (e.g. `emg_utils`) lists that file's functions. Press Esc to clear. With the canvas focused, `/` jumps to the box. No match shows "No … match" with a **clear** link.
4. Hover a variable/parameter/path input declared in the entities file: a 🗑 appears (not for ones declared in `.py`/`.m`). Click it: the dialog shows the exact text to be removed. Click **Delete declaration**: the row disappears and `scistack_entities.toml` loses only that entry.
5. Press Cmd/Ctrl+Z: the entry is back, byte for byte.
6. Delete one that is on a canvas: the dialog lists the pipelines as links and has no Delete button. Clicking a link opens that pipeline.

**Frontend: node panels**
1. Select a function, variable, parameter, path input, glue node and submodule node in turn. Each shows the same header: a kind chip, the name, "declared in file:line", **Open source** (opens the file in VS Code; in the browser, shows the location), and **← Palette**.
2. **← Palette** returns to the palette and the node is no longer highlighted.
3. On a function, tick **Dry run** and add a filter: the header shows amber **Dry run** and grey **1 filter** chips, and the same chips appear beside the Run Options and Filters titles. Clicking a header chip scrolls to its section.
4. Untick everything back to the defaults: no chips.
5. A plot_/stat_ node shows its preview under the header.
6. A path input's name is still editable in the header (rename still works).

---

## 0zzzzzzzzzzzzzzz. Canvas: submodule ports — added 2026-11-03

**What changed:** a submodule connects through named input and output nodes. Extracting creates them, and you can add them by hand.

**Backend**
1. Run the tests with `pytest scistack-gui/tests/test_submodule_ports.py`.
2. Restart the GUI so the new handlers load.
3. `scistack.log` has `[edge_view] ports:` lines and `extract_to_submodule: ... port(s)`.

**Frontend**
1. With an already-run `A -> B -> C -> D -> E`, select A and B and extract them. The parent shows `[sub] -> C -> D -> E`, and the nodes stay green.
2. Double-click the submodule. It shows `A -> B -> out`.
3. Undo, then repeat for B-D. The submodule has both an input and an output port, and A's line is visible.
4. Repeat for B-E. The submodule has an input port and no output port.
5. Select B and D without C and try to extract. You get a message and nothing moves.
6. Delete the line between the submodule and C. D turns disconnected. Redraw it and D recovers.
7. Inside a submodule, click **⇥ Add input port** twice, rename one, and drag one above the other. Go back up: the parent node's ports follow that order.
8. Place the same submodule twice and connect the first. Connecting the second to something different gives a message pointing at **⎘ Duplicate**. Click **⎘ Duplicate** on that placement: it stays where it is with its connections, and you can now connect it differently.
9. On a hypothesis tab, adding a port gives you a message saying it belongs inside a submodule.
10. With MATLAB steps: extract some into a submodule and click Run on the parent. They all run, in order. Set a value on the placement (⚙) and run again: it stops with a message naming the placement.

---

## 0zzzzzzzzzzzzzz. Canvas: extract to submodule undoes cleanly — added 2026-11-03

**What changed:** if extract fails partway, nothing moves. If you undo while
inside the submodule that undo removes, the canvas goes back to its parent.

**Backend**
1. Run the tests with `pytest scistack-gui/tests/test_history.py -k TestExtractUndo`.
2. After a failed extract, `scistack.log` has `extract_to_submodule: rolled back`.

**Frontend**
1. Shift + drag over several nodes, including some with edges to nodes outside
   the box. Click **⧉ Extract N nodes to submodule** and name it.
2. Press Cmd/Ctrl+Z. All the nodes and edges return as they were, and the
   submodule node is gone.
3. Press Cmd/Ctrl+Shift+Z. The submodule is back.
4. Double-click the submodule to open it, then press Cmd/Ctrl+Z. The canvas
   returns to the parent with the nodes restored, and the breadcrumb no longer
   shows the submodule.

---

## 0zzzzzzzzzzzzz. Canvas: selected nodes get a violet highlight — added 2026-11-03

**What changed:** every node type now shows a faint violet ring on hover, a
solid violet ring with a glow when selected, and a lifted shadow while dragged.
Selected edges use the same violet. Selection also now survives a canvas
refresh; before, a refresh silently deselected the node.

**Backend**
1. Nothing to do beyond reloading the VS Code window to pick up the new bundle.

**Frontend**
1. Hover over a function, variable, constant, path input, glue and pipeline
   node. Each shows a faint ring, set slightly apart from its border.
2. Click each one. The ring turns solid and glows. On a function node (violet
   border) the ring is still clearly separate from the border.
3. Check a green, amber and red node. The run-state border and background stay
   as they were, with the ring around them.
4. Click an edge. It is the same violet as the node ring.
5. Drag a selected node and let go. It stays highlighted after the refresh, and
   **⧉ Copy 1** stays visible.
6. Click the empty canvas. The highlight goes away.
7. Switch VS Code to a light theme and repeat step 2. The ring is still easy to
   see.

---

## 0zzzzzzzzzzzz. Canvas: the hidden-edges pill is gone — added 2026-11-03

**What changed:** the red **N hidden edges — show** pill at the bottom left of
the canvas, and its restore list, no longer exist. Removing an edge still only
hides it. To get it back, press Cmd+Z or draw the edge again.

**Backend**
1. Nothing to do beyond reloading the VS Code window to pick up the new bundle.

**Frontend**
1. Select an edge and delete it. No pill appears at the bottom left, and the
   runs dock stays where it was.
2. Press Cmd+Z. The edge comes back.
3. Delete the edge again, then redraw it between the same two ports. The edge
   comes back and the step is runnable again.

---

## 0zzzzzzzzzzz. Plots and stats save when they run; finalized is gone — added 2026-11-03

**What changed:** the `finalized` option no longer exists anywhere. A `plot_` or
`stat_` step now saves its records whenever it runs, like every other step.
**👁 Show** is still a preview that saves nothing. An old call that passes
`finalized=` now stops with a clear error instead of running.

**Backend**
1. Reload the VS Code window to restart the server and pick up the new bundle.
2. In your project, delete any `finalized=` lines left in earlier Plot Studio
   or Stat Studio exports. Find them with
   `grep -rn "finalized=" <your project>`.
3. `scistack.log` shows `[draft] <function>: save=False` for a **👁 Show** run and
   no such line for a **▶ Run**.

**Frontend**
1. Pick a hand-written `plot_` or `stat_` node that has never recorded. The
   sidebar says **Nothing recorded yet. Run this step, or use 👁 Show for a draft
   preview.**
2. Click **▶ Run**. Its record appears under **Recorded** in the sidebar.
3. Click **👁 Show** on it. The draft appears, and the **Recorded** count doesn't
   change.
4. Click **📄 Report**. The figure or result from step 2 is in the report.
5. Add a new endpoint from Plot Studio or Stat Studio, run it, and check it
   records the same way.

---

## 0zzzzzzzzzz. Canvas controls: Run endpoints removed, Clear data moved — added 2026-11-03

**What changed:** the **finalized** checkbox and **▶ Run endpoints** button are
gone from the top right of the canvas. **Clear data…** moved to the header bar
above the canvas, after **📋 Inventory**.

**Backend**
1. Nothing to do beyond reloading the VS Code window to pick up the new bundle.

**Frontend**
1. Open the Process view. The top right of the canvas has no **finalized**
   checkbox and no **▶ Run endpoints** button.
2. Select a node. **⧉ Copy 1** appears in the top right and nothing covers it.
3. In the header bar, click **Clear data…**. The dialog opens centred over the
   whole window and reads normally. Close it without clearing.
4. Clear data for real on a throwaway project: type `clear` and click
   **Clear data**. After closing the dialog, the canvas refreshes and every node
   stays, with its data gone.

---

## 0zzzzzzzzz. Plot Studio: repeating a plot reuses its layout — added 2026-11-03

**What changed:** scistackplot now remembers the text-size and label layout of
a figure by its content. Before this, an identical request (same spec, same
data, same pane size) re-ran the whole auto text-size search: 22 s per
request on the C-Brace CosmedData bar chart with 105 x positions. New
`[timing] fit_x_labels` and `[timing] layout_report` lines break down where
one layout spends its time.

**Backend**
1. Restart the GUI server (reload the VS Code window).

**Frontend**
1. Open the CosmedData bar chart grouped by minute, session and group (the
   slow one), with **Fit pane** on. Wait for it to draw: still ~20 s the
   first time.
2. Change something that alters the figure (e.g. add a subject to the
   location filter), then change it back. The second draw of the original
   state should appear in about a second.
3. In `scistack-debug.log`, the fast draw shows `layout_decisions: reused the
   layout of an identical figure (content … at …in); no matplotlib layout`.
4. Resize the pane. That is a new size, so it lays out again (slow). That is
   expected.
5. Send me the `[timing] fit_x_labels` and `[timing] layout_report` lines
   from a slow draw: they decide what to speed up next.

---

## 0zzzzzzzz. GUI still opens and runs after the backend module reorg — added 2026-11-01

**What changed:** no behaviour change intended. The backend's Python modules
moved:
- logic out of `api/` into `services/` (`graph_service`, `run_service`,
  `project_service`, `variable_service`, `matlab_command_format`);
- the old top-level modules into `stores/`, `matlab/`, `project/` and
  `runtime/`;
- sciduckdb's connection methods were renamed.

A missed import shows up only when that code path runs.

**Backend**
1. Restart the GUI server (reload the VS Code window). `scistack.log` should
   show the server starting with no `ImportError` / `ModuleNotFoundError`.

**Frontend**
1. Open a project. The canvas should draw, with the usual node colours.
2. Run one Python node, then **Run** the whole pipeline. Output should stream
   and the nodes should turn green.
3. Open **📁 Paths** (the project panel) and the sidebar plot of one variable.
   Both should load.
4. If MATLAB is set up: generate and run a MATLAB node's command. It should run
   and report back as before.
5. Make an edit, then press **Undo**. The edit should be undone.

---

## 0zzzzzzz. A failed output save keeps nothing from the run — added 2026-11-01

**What changed:** a run's writes now go into the database together or not at
all: every output's records, their provenance (where each one came from) and
the function's source. Before, when one output failed, the other outputs were
kept, and when provenance failed to write, the run reported success. Now
either failure fails the run and saves nothing from it.
Decision: `docs/claude/decisions.md` D-2026-11-01-2.

Backend steps:
1. Restart the GUI so the Python change loads (no frontend change).
2. Use a two-output function whose SECOND output is set up to fail. The
   easiest way is the duplicate-location case from item 0zzzzzzp: make output
   2 a variable fed two different rows for one subject. Output 1 should save
   normally.
3. After the run, `scistack-debug.log` should contain
   `[batch_save] <fn>: rolled back — nothing from this call was saved (N
   record(s) discarded); the run fails: ...`.
4. A clean re-run should log
   `[batch_save] <fn>: committed N record(s) + graph in one transaction`.

Frontend steps and what you should see:
1. Click **▶ Run** on the function node. The node turns red, and the failure
   popup (or the failures panel) names output 2.
2. Output 1's variable node gains **no** new records: open its Data inventory
   and check that its counts are unchanged from before the run. Before this
   change, output 1 would have saved.
3. Fix the data and re-run. Both outputs save, and both nodes turn green.

## 0zzzzzzy. One studio flow: Process, Plot and Stats unified — added 2026-11-01

**What changed:** Plot Studio and Stat Studio now take the same steps with
the same words and the same controls, and a linked figure and table share
ONE design. Doc: `docs/claude/studio-unification.md`; plan
`.claude/plan-unify-process-plot-stats.md`.

**Backend**
- Restart the GUI (new RPCs: `design_update`, `design_apply`,
  `report_studio_open`, `stats_plot_guide`, `stats_export_code`,
  `stats_preset_rename`; `stats_sync` / `stats_divergence` are gone).
- Reload the VS Code window so the rebuilt extension (`dist/extension.js`)
  and webview bundle load.
- `scistack.log` gets one `[Studio] open kind=… from=…` line per studio
  opened; the extension's SciStack output channel gets the same.

**Frontend**
1. Role words: in Plot Studio > Structure > Factors the roles read
   **Separate figures / Separate panels / Average over**; in Stat Studio's
   Structure they read **Separate tables / Separate sections / Average
   over**. The step-by-step screens use the same words.
2. Canvas sidebar of a function: the sections read **Filters** and **Schema
   keys**; under **Schema Level** a line says "Ticked: Separate (one run per
   level). Unticked keys reach the function together."
3. Ways in to Stat Studio: the variable sidebar has **Open Stat Studio →**
   under Open Plot Studio →; right-click a variable shows **📊 Statistics**;
   the palette has **SciStack: Summarize Variable…**; right-click a `stat_`
   node made by Add to pipeline shows **📊 Open in Stat Studio**, which opens
   the settings it was generated with. A hand-written `stat_` says it holds
   no StatStudio settings.
4. Open Stat Studio on a variable and Plot Studio on the same variable: both
   start from the same roles.
5. Stat Studio, Advanced: the rail shows **Data** and **Structure** exactly
   as Plot Studio has them (variant rows with + Add, Schema keys picker,
   Filters, Group by…, Combine, Factors, Layout), with **Measures** between
   them, then **Statistics** and **Format**. Editing a role here recomputes
   the tables.
6. Stat Studio toolbar: Format, Save to file…, Copy, **Export code** (shows
   the stat_ function in an overlay), Add to pipeline. Right rail: **Saved
   tables** (Save table…, open, ✎ rename, ✕ remove) and **Presets**.
7. Shared design: save a plot, click **StatStudio** in its toolbar. Change
   a role in Plot Studio: within a second the Stat Studio tab shows the same
   role and recomputes ("Design updated from the linked figure."). Change a
   role in Stat Studio: the figure redraws with it. No banner, no Sync button.
   Change only the plot type or colours: Stat Studio does not change.
8. Close both, reopen the saved plot and the saved table: both open on the
   last shared design.
9. Plot Studio **Step by step | Advanced** switch at the top of the rail. A
   fresh figure opens Step by step the first time: Measure, Independent unit,
   What to compare (Compare / Separate figures / Average over), Your figure.
   The figure redraws beside the questions as you choose. Pick Advanced,
   close, plot another variable: it opens in Advanced. A saved plot always
   opens in Advanced.

---

## 0zzzzzzx. "Not plotted" button + popup — added 2026-11-01

**What changed:** the figure toolbar shows **Not plotted: N of M** (or
**Partly plotted: N**) when the figure leaves something out. Clicking it opens
a table of every left-out value. Doc: `docs/claude/not-plotted.md`.

**Frontend**
1. Plot a variable with some NaN values as a bar with trials collapsed. The
   button should appear. Its popup should list the subjects with "Partly
   averaged" ("3 of 4 records had a value") and any subject whose trials are
   all NaN as "No value".
2. Save another variable at a location the plotted one lacks. Reopen the plot:
   that location should be listed as "No record".
3. Exclude that location (Data inventory > Exclude…), or filter it out with
   the location picker. It should disappear from the list.
4. Histogram with the NaN bar ticked: no "No value" rows. Untick it: they
   appear. Type a To value below the maximum: "Outside the bin range" rows.
5. Tick "Show as a footnote on the figure": the sentence should appear under
   the figure. Save image: it should be in the PNG. Untick it: it should be gone.
6. Save as CSV: every row should be written, with variable, reason and detail
   as the last columns.
7. A plot with nothing left out shows no button.

---

## 0zzzzzzw. Show sample on a histogram / KDE = a crowding-shaded rug — added 2026-11-01

**What changed:** on a histogram or Density (KDE) plot, Statistics > Show
sample draws a rug: one tick per value along the bottom of each panel, one
row per colour, light to dark by crowding. Plan: `.claude/plan-histogram-rug.md`.

**Frontend**
1. On a histogram with two colours, tick the sample key under Show sample.
   Two rows of ticks should appear at the bottom, in the two colours. The note
   should read "light = 1 value, darkest = N (A), M (B)".
2. Join points, Colour points by, Show in legend and Appearance > Sample
   weight should NOT be shown.
3. Hovering over a tick should show its value and how many values share its
   slot.
4. Widen the bins: a bar covering values only at its two ends should show
   two clusters of ticks with a gap between them.
5. Add Own bar `0`: the zeros' ticks should sit under the `= 0` bar, dark.
6. Switch to Density (KDE): the same rug under the curves.
7. Export code and Save image: the same ticks and shades.

---

## 0zzzzzzv. Histogram single-value bars + NaN bar; Density (KDE) kind — added 2026-11-01

**What changed:** Chart > Histogram has an **Own bar** box (e.g. `0`) and a
**Show NaN bar (n)** checkbox. A new kind, **Density (KDE)**, has a Density
curve section. Plan: `.claude/plan-histogram-special-bins-and-kde.md`. Owners:
`scistackplot.bins.BARS_SOURCE` and `scistackplot.kde.KDE_SOURCE`.

**Frontend**
1. Open a histogram of a measure with zeros. Type `0` in **Own bar** and press
   Enter. A hatched bar ticked `= 0` should appear LEFT of the regular bins,
   after a one-bin gap. The bins next to it should no longer count the zeros.
   Hovering over it should say `= 0`, not a number.
2. On a measure with NaN values, the **Show NaN bar (n)** checkbox should
   appear, already ticked. A hatched `NaN` bar should sit right of the range.
   Untick it: the bar should go, and the summary should say `n NaN not drawn`.
3. Set Height to **Percent**. All the bars of one colour, the special ones
   included, should add up to 100%.
4. Set Height to **Density**. The special bars should disappear, with the
   note saying why.
5. Try **Stacked** and **Side by side** with two colours: the special bars
   should stack or split the same way the regular bars do.
6. Save the image and Export code. The special bars should be hatched in both,
   with the same ticks.
7. Pick **Density (KDE)** in the kind grid. There should be one curve per
   colour. Lowering **Smoothing** to `0.3` should make the curves wigglier.
   **Extend** `3` should run the curves past the data. **Shade under the
   curve** should fill them.
8. Pick an X variable while on Density (KDE): the kind should move to
   Regression.

---

## 0zzzzzzu. Text (categorical) measures in Plot Studio — added 2026-11-01

What changed: a variable holding text (or True/False) is plottable. It opens
on a **Count bar** (one bar per category, height = number of records); every
other plot type is a tile in **Plot type**. "Collapse" POOLS records for a
text measure. A wide variable with numeric AND text fields is two measures:
`Gait` (numeric fields) and `Gait (text)` (text fields) — no field is hidden.
Bars can be stacked (any measure), and a two-layer **heatmap** exists for any
scalar measure. Docs: `docs/claude/categorical-measures.md`; plan
`.claude/plan-categorical-measures.md`.

Backend steps:
1. Restart the GUI (both bundles rebuilt).
2. A project with a text variable (e.g. `Outcome.save("fall", subject=..., ...)`)
   and a wide variable with a text column (a dict with numbers and a string).
3. `scistack.log` on opening the text variable: `categorical 'Outcome' as
   count: 2 categor(ies) one-hot as factor 'Level'; N record(s) -> M row(s)`.
   On the wide variable: `variable 'Gait': 1 text field(s) ['Side'] ... are
   plotted as 'Gait (text)'` (INFO — no longer a WARN "not plottable ... dropped").

Frontend steps and what you should see:
1. Open Plot Studio on the text variable: no "holds text" message. A bar per
   category, coloured by category, y title **Count**.
2. **Plot type** lists **Count bar**, **Proportion bar + error**, the two
   horizontal ones, **Count heatmap**, **Proportion heatmap**, **Strip of
   categories**, **Spaghetti of categories**, **Spaghetti of % per unit**;
   box / violin / scatter are greyed with "A text measure is drawn as …".
3. Click **Proportion bar + error**: y title **% of records**, error bars;
   **Show sample** offers the collapsed keys and draws one point per subject.
   On **Count bar**, Show sample is greyed: "A count has no sample …".
4. **Chart > Categories > Show**: pick "Only fall" — one bar, y title "Count of
   Outcome = fall".
5. **Chart > Bars > Stack the colour levels** with a second grouping layer
   (e.g. session): the categories pile on each session tick; on a proportion
   the piles reach 100; no error bars, and the note says so.
6. **Strip of categories**: the y axis is the category names, one point per
   record.
7. Open the wide variable (`Gait`): at the top of **Data**, "Its text fields
   (Side) are plotted as **Gait (text)**" — click it: the panel switches to
   the text fields; the link there goes back to `Gait`.
8. **Export code** on a count bar: the generated function has a `# Outcome
   holds text` block and a `groupby(...).sum()` — run it: same bars.
9. **Save data**: the value column is headed `Outcome, Count` (or
   `Outcome, % of records`).

---

## 0zzzzzzt. Combine duplicate rows (`on_duplicate="combine"`) — added 2026-10-29

What changed: a table saved one record per row that has two rows for one
location (a CSV with a subject twice) can now be COMBINED instead of refused.
A column whose rows agree keeps one value; a column whose rows differ holds
the list of every row's value. Opt-in: a **Combine duplicate rows** run
option, and a third step **Combine the rows** in the duplicate-location
popup. Doc: `docs/claude/duplicate-location-vs-stale.md` §6.

Backend steps:
1. Restart the GUI (bundles rebuilt).
2. A CSV with columns `subject,days,ward` and rows `S1,5,A` / `S1,12,B` /
   `S2,7,A`, read by a function with one PathInput, saving to one variable.
3. `scistack.log` after the combined run: `[combine] combined 1 location(s)
   with more than one row into one row each: subject=S1: 2 rows, list
   ['days', 'ward'], one value []`; DEBUG `save_batch(<Var>): on_duplicate=
   combine row_list column(s) ['days', 'ward'] -> ...`. If the variable
   already held records: `[save] <Var>: column(s) days -> BIGINT[] ...
   converted to row lists in place`.

Frontend steps and what you should see:
1. Run the node with defaults: the run fails, the **More than one row for
   the same subject** popup opens. Under **How to fix it** there are now
   THREE steps; the third, **Combine the rows**, has a **Combine rows and
   run again** button.
2. Click it: the popup closes, the node runs again and succeeds. The node's
   settings now show **Combine duplicate rows** ticked (under Stop at first
   error).
3. The variable has 2 records; S1's `days` is `[5, 12]`, `ward` `["A", "B"]`;
   S2 reads `7` / `"A"` (not one-element lists).
4. Untick **Combine duplicate rows** and run: refused again (popup).
5. Plot Studio on the variable: `days` is offered as a 1-D measure; a violin /
   bar uses each subject's mean (S1 -> 8.5).
6. Export the pipeline (Python and MATLAB): the call carries
   `on_duplicate='combine'` / `'on_duplicate', 'combine'` while the box is ticked.

## 0zzzzzzs. Python output ports: Outputs section — added 2026-10-28

What changed: a Python function node's settings have an **Outputs**
section (not on MATLAB nodes, whose outputs come from the signature). Each
row is one return value, in order: rename it, ↑ ↓ to reorder, ✕ to remove,
**+ output** to add. Each port connects to the variable it saves to. Doc:
`docs/claude/output-order.md` "Python output ports".

Backend steps:
1. Restart the GUI (bundles rebuilt).
2. `scistack.log` on each edit: `[layout_service] set_output_ports (...) ->
   [...]; renames ... re-pointed N edge(s); variables before {...}; N edge(s)
   written, N removed`. On a canvas run: `[execution] <fn>: declared output
   ports [...] save to [...]`.

Frontend steps and what you should see:
1. A new Python function node: one output handle on the right, tooltip
   **output (rename or add outputs in the Outputs section)**. The Outputs
   section lists one row, **output**.
2. Rename it to `mean`, press Enter: the handle's tooltip reads `mean`.
   **+ output** adds `output_2`; connect each port to a variable.
3. ↑ ↓ swap the rows: the handles swap, and each port KEEPS its variable
   (hover the handles / check the edges).
4. A Python function with script history (outputs=[TenMWT, SixMWT]): the
   rows read TenMWT, SixMWT. Move SixMWT up: a yellow note says the last run
   listed them as [TenMWT, SixMWT] and a run from here uses the order shown.
5. Add a port and leave it unconnected, ▶ Run: the run refuses with
   "output port(s) ['output_3'] are not connected to a variable".
6. A bad name (`a b`) or a duplicate shows a red error under the rows and
   nothing changes.

---

## 0zzzzzzr. Output handles in outputs= order; canvas Run writes every output — added 2026-10-28

What changed: a function node's output handles are drawn in the order its
last run listed `outputs=` (was alphabetical for Python). A canvas ▶ Run of a
function whose runs write several outputs together now writes all of them in
one call (it used to write only one). A MATLAB for_columns split draws one
handle per output variable. Doc: `docs/claude/output-order.md`.

Backend steps:
1. Restart the GUI (Python change only; no bundle rebuild).
2. From a script, run a two-output function with `outputs=[TenMWT, SixMWT]`
   (deliberately not alphabetical). `scistack.log`:
   `run … of <fn> wrote outputs in order ['TenMWT', 'SixMWT']`.

Frontend steps and what you should see:
1. The function node's output handles read, top to bottom, **TenMWT** then
   **SixMWT** (hover them; with a for_columns split, the tooltip's column list
   matches what the script saved).
2. ▶ Run the node. `scistack.log` shows one line
   `[run_thread] target 0 writes output(s) ['TenMWT', 'SixMWT'] …`, and BOTH
   variables get new records (before, only one did).
3. A never-run Python function: draw its output edges to B, then A. Its
   handles read B, A (drawn order). Delete and redraw B: it moves last.
4. MATLAB (if available): a for_columns split function writing two variables
   shows two handles named after the variables, both edges attached; Run in
   MATLAB lists `{TenMWT(), SixMWT()}` in the recorded order in the script.

---

## 0zzzzzzq. for_columns column groups: Group columns picker — added 2026-10-28

What changed: a parameter that runs once per column can now pass several
columns together (a score with its date). One output: each group becomes a
named column of it (combine). Several outputs: each group saves to the
output in the same position (split), and a subject with no data in a group
gets no record for that output. Plan: `.claude/plan-for-columns-groups.md`.

Backend steps:
1. Restart the GUI so the Python change loads (both bundles are rebuilt).
2. Have a wide variable like the whiteboard example (`6MWT`, `6MWT_Date`,
   `10MWT`, `10MWT_Date`, two rows per subject, one subject blank for 6MWT),
   a function that takes one table argument, and either one output variable
   (combine) or two (split, e.g. `SixMWT`, `TenMWT`).
3. After a run, `scistack.log` should contain one line like
   `[for_columns] 'g' split into 2 output(s): SixMWT ← [6MWT, 6MWT_Date]; TenMWT ← [10MWT, 10MWT_Date]`
   and, for the blank subject, `output SixMWT: no data × 1 — subject=2`.

Frontend steps and what you should see:
1. Select the function node. In **Inputs**, open the parameter's column
   button and tick **Run once per column**. A new checkbox **Group columns**
   appears under it.
2. Tick **Group columns**. The column list is replaced by one row per group
   (**Group 1**, …) with a chip per column (× removes it), a **+ column**
   dropdown, ↑ ↓ ✕ buttons, and **+ Add group**.
3. With TWO outputs wired: each row ends in **→ SixMWT** / **→ TenMWT** (the
   output it saves to). ↑ ↓ swap the pairing. The line under the rows reads
   **Split: each group saves to its own output**.
4. With ONE output: each row has a name box instead (defaults to the group's
   first column). The line reads **Combine into <Output>: one column per group**.
5. Add a group with no column, or make the group count differ from the
   outputs: the line turns red with the reason, and nothing is saved until it
   is fixed (reselect the node: the last valid grouping is still there).
6. Put one column in two groups: a yellow line **Shared by more than one
   group — each still receives it: …**.
7. The node's chip reads **per group (2)**; **Run options** reads
   **Run once per group**.
8. ▶ Run (split): `SixMWT` has no record for the blank subject; `TenMWT`
   does. Check the pairing shown in step 3 matches what was saved: the
   picker pairs with the node's output handles in their drawn order.

9. Hover each output handle on the right of the function node. Split: the
   tooltip reads `SixMWT` then `from columns: 6MWT, 6MWT_Date`. Combine: the
   output's name, then one line per group (`6MWT ← 6MWT, 6MWT_Date`). A
   grouping the picker shows in red adds nothing to the tooltip.

---

## 0zzzzzzp. Duplicate rows at one location: save refused + "How to fix" popup — added 2026-10-27

What changed: a save that would put two DIFFERENT records at one schema
location in the same batch (e.g. a CSV with two rows for subject 2455369,
saved per subject) is now refused before anything is written
(`DuplicateLocationError`, wrapped in `OutputSaveError` by for_each). The run
fails, and the canvas opens a popup explaining it, with two steps.
Doc: `docs/claude/duplicate-location-vs-stale.md`.

Backend steps:
1. Restart the GUI so the Python change loads (the bundles are rebuilt).
2. Make a CSV with a duplicated subject, e.g. `subject,age\nS1,30\nS1,31\nS2,40`,
   and wire a read function (e.g. `pandas.read_csv` via a PathInput) into an
   output variable, with no schema-key iteration.
3. After the run, `scistack-debug.log` should contain
   `[batch_save] <Var>: 1 location(s) with more than one different record in
   one save; refusing the save: {'subject': 'S1'} x2 differ in ['age']` and
   `[run_failures] ... remedy=duplicate_location`.

Frontend steps and what you should see:
1. Click **▶ Run** on the function node. The node turns red as for any failure.
2. A popup opens: **More than one row for the same subject in <Var>**, an
   explanation, a table (Location `subject=S1`, Rows `2`, Columns that differ
   `age`), and **How to fix it** with two cards:
   **Change the dataset schema** (an empty dataset: a **Change the schema keys…** button; a dataset with data: text only) and **Change the data** with an **Open <fn>** button.
3. **Open <fn>** opens the function's source (for a library function like
   `pandas.read_csv` it may say it could not locate the source — that is
   expected; check it with a project function too).
4. **Show failures** closes the popup and opens the failures panel; the
   card there has a **How to fix…** link that reopens the popup.
5. MATLAB: the same with a MATLAB loader; the popup should appear too
   (`note_run_failure: run-level group recorded for <fn>` in the debug log).
6. Re-running after editing the CSV to one row per subject (no duplicates)
   should succeed, with no popup.

## 0zzzzzzo. Hidden node no longer "wired the same" as its replacement — added 2026-10-27

What changed: a hidden function node used to out-claim a visible node wired
the same way, once both had run. You got a **Two nodes are wired the same**
popup that named the hidden node, and the visible node stayed red after a
successful run. Hidden nodes now lose to visible ones.
Doc: `docs/claude/node-identity.md` §12.

Backend steps:
1. Restart the GUI so the Python change loads.
2. After the first graph build, `scistack-debug.log` should contain
   `[node_identity] wiring 19071db8003f5548 of 'pandas.read_csv': hidden
   node(s) ['fn__pandas.read_csv__f4ff19e9f5544592'] passed over (recorded
   claim) — remaining claimant(s) ['fn__pandas.read_csv__qsiu0z']`.

Frontend steps and what you should see (TSS data pull project):
1. Open the pipeline. No **Two nodes are wired the same** popup appears.
2. The `pandas.read_csv` node is no longer red (it ran on 2026-10-26).
3. Fresh repro: hide a function node that has run, drag in a new node of the
   same function, wire it the same way, and click **▶ Run**. Again, no popup,
   and the new node takes the run's state.

## 0zzzzzzn. Run journal (`scistack.log`) + who-can-fix-it labels — added 2026-10-26

What changed: the log beside the database is now two files. `scistack.log`
is a short journal for the scientist (one entry per run, each failure
labelled with who can fix it). `scistack-debug.log` has everything, at DEBUG,
with `run=<id>` on every line written during a run. Failures in the GUI carry
the same label. Docs: `docs/guide/reading-your-log.md`,
`docs/claude/logging-architecture.md`, `docs/claude/error-surfacing.md` §7.

Backend steps:
1. Reinstall/restart the GUI so the rebuilt bundles and Python load.
2. Make a Python function that raises on purpose for some subjects (e.g.
   `raise KeyError("chan")` when `subject == 2`), and one that refuses with a
   setup problem (e.g. a function that calls `scidb` load on a variable that
   does not exist).

Frontend steps and what you should see:
1. Run the raising function. The Problems panel entry starts with
   **Error in your function <name>.**; the error notification reads
   "… failed in <name>: Error in your function <name> — KeyError: …".
2. Click the red **✗ N combos failed** badge. The Failures panel card shows a
   yellow line **Error in your function <name>** above the exception type.
3. Click **Open log** in the notification. `scistack.log` opens with one block
   for the run: header `── <time>  <name>  (run=xxxxxxxx) ──`, counts, the
   failure with the file:line and code line, and NO `[db]`/`[pipeline]` lines.
4. Search `scistack-debug.log` for that `run=xxxxxxxx`. Every line of the run
   carries it, including `failure_from_exception: … -> blame=user_code via …`.
5. Drag an edge that would close a cycle. The GUI refuses as before; the
   journal gains a `put_edge failed` block headed **Problem with your setup or
   data** (not "internal").
6. Open a plot of a variable with text columns (e.g. LoadedData). The journal
   gains ONE `note:` line about columns that hold numbers in only some
   records; reopening the plot adds no second note.

MATLAB (if you run one): a MATLAB run also writes a block (`language` matlab).
A function returning tables whose columns differ in type between subjects
now fails with **Fixable in your function <name>**, naming the column and the
subjects on each side, instead of a bare `vertcat` error.

---

## 0zzzzzzm. Exclude / Include from the Data inventory — added 2026-10-26

What changed: every row in the 📋 Inventory table now has an **Exclude…**
button, or **Include…** on an excluded row. The button opens a panel under the
table. The panel spells out the exact keys, including the ones the row leaves
out (e.g. "— every trial"), and for Include it shows which exclusion applies
and its reason. A reason is required. The change goes through
`scidb.exclude_schema` / `include_schema`. Include… on a row that a coarser
exclusion covers now re-includes **only that row**: `include_schema` accepts a
keyset whose exclusion is on a coarser keyset (see
`.claude/plan-inventory-exclusion-actions.md`).

Backend: reload the VS Code window.

1. Open 📋 Inventory with "Missing only". Click **Exclude…** on a missing row.
   Expect: the row is highlighted, and the panel reads `Exclude subject=…,
   session=… — every <deeper key>`. The Exclude button stays disabled until
   you type a reason.
2. Type a reason and press Enter. Expect: a green "Excluded …" line, the table
   re-runs, the row is gone, and the counts line shows one more excluded.
3. Switch to "All, with status" (collapse on). Click **Exclude…** on a wholly
   present subject (session *(all)*). Expect: the panel says `subject=S… —
   every session, every …`. Confirm. Expect: that subject's row turns grey
   `excluded`.
4. Untick "Collapse uniform blocks". Click **Include…** on one of that
   subject's rows. Expect: the panel reads "Excluded by subject=S…: “<your
   reason>” (date). Only this row is re-included; the rest of that exclusion
   stays." Confirm. Expect: only that row turns back to present or missing.
5. Click **Include…** on the collapsed excluded subject row (collapse on).
   Expect: "This lifts that exclusion." Confirm. The whole subject is back,
   except rows you excluded more specifically.
6. Error path: Exclude a row, then Exclude the same row again before the
   re-run lands (or from Python with `scidb.exclude_schema(...)` on the same
   keys). Expect: a red "already excluded" message inside the panel, and
   nothing written.
7. After an exclude, re-open a plot that used that data. Expect: the excluded
   location is gone (the plot cache invalidates itself).

`scistack.log`: `[schema] inventory_row_override keys=… -> excluded (governed
by {…})`, `[schema] exclude_schema_combo keys=… reason=…`,
`[schema] include_schema_combo …`. At DEBUG, `row_keyset: … -> {…}` and
`[scidb] include_schema: keyset=… governed by …`.

---

## 0zzzzzzl. Run failures made visible + Stop at first error — added 2026-10-26

What changed (`.claude/plan-error-surfacing-26-10-26.md`, `docs/claude/error-surfacing.md`):
a combo that raises is still skipped by default, but its failure is now a record
with the line that raised. The node gets a red badge, the badge opens a failures
panel, each reason appears in VS Code's **Problems** panel, and a failed run pops
an error notification. A new **Stop at first error** run option stops the run at the
first failure and raises that error (completed combos are saved). All three bundles
are rebuilt; reload the VS Code window and restart the backend.

**Setup:** a Python function that raises for some combos, e.g. add
`if subject == 2: raise KeyError("missing_channel")` to a function's body.

**Backend**
1. Run it. `scistack.log` has `iteration failed: subject=2 — <fn> raised: 'missing_channel' [at <your file>:<line> in <fn>]`
   and the summary line `failed: N × "KeyError: 'missing_channel'" — ... [at <file>:<line> in <fn>]`.
2. `[run_failures] <fn>: 1 failure group(s) (N combo(s)) on node fn__… (run_id=…)`.
3. With **Stop at first error** ticked: `for_each(<fn>): on_error=stop — stopped at KeyError at <file>:<line> in <fn>; K combo(s) completed before it, re-raising the original exception`,
   then `for_each(<fn>): on_error=stop — saving K completed combo(s) before re-raising KeyError`,
   and the `[run_thread] Run options: ... on_error=stop` debug line.
4. Extension output channel: `[failures] run_done <id>: 1 node(s) covered, 1 Problems entry now shown`.

**Frontend**
1. Run the node. When it finishes, the node shows a red **✗ N combos failed** badge under its name.
2. The Runs-tab console shows `⚠ <fn>: N combo(s) failed (M completed)`, then
   `✗ KeyError: 'missing_channel' — N combo(s)`, `at <file>:<line> in <fn>`, and `e.g. subject=2`
   (no more "see log above").
3. Click the badge: a dialog titled `<fn>: N failed combo(s)` lists the reason, the
   combos, and the traceback with your frame underlined in blue and SciStack/library
   frames collapsed as `… K framework frames (show)`. Click your frame: the file opens
   at that line.
4. VS Code **Problems** panel: one error `<fn>: KeyError: 'missing_channel' — N combo(s) failed, e.g. subject=2`
   on the raising line (red squiggle in the editor).
5. A notification `SciStack: N combo(s) failed in <fn>: KeyError: ... (<file>.py:<line>)` with
   **Show failures** (opens the dialog) and **Open log** (opens `scistack.log` at its end).
6. Fix the function and run again: the badge, the Problems entry, and nothing pops up.
7. Sidebar → **Run Options** → tick **Stop at first error**, break the function again,
   Run: the badge says `(stopped)`, the console says `■ Stopped at the first failure (on_error=stop)`,
   and the combos before the failure are saved (their variable nodes turn green for those locations).
8. Pipeline run (Run until here / Run endpoints) of a canvas with the failing node:
   the badge lands on that node, not on another node of the same function.
9. Close the SciStack panel: its Problems entries disappear.

---

## 0zzzzzzk. ColName on a function's input — added 2026-10-26

What changed (`.claude/plan-colname-input-gui.md`, `docs/claude/column-selection.md`
§ColName from the GUI): with an input set to **Run once per column**, every
other `n/a` row on the node's **Inputs** section is a dropdown **n/a / ColName**.
**ColName** makes that argument receive the name of the column each per-column
call is on, as `ColName()` does in code. Both frontend bundles are rebuilt;
reload the VS Code window and restart the backend.

**Backend**
1. After choosing ColName (frontend step 2), `scistack.log` has
   `[intent_store] fn__…@main: ColName parameter(s) stated: ['<arg>']`.
2. On Run: `[execution] '<fn>' (node …): ColName stated for ['<arg>']; bound on N of N target(s)`
   and `[execution] '<fn>': input '<arg>' receives the current column name (ColName)`.
   The `[run_thread] Target …` line shows `'<arg>': 'ColName()'`.
3. Untick Run once per column but leave ColName in place (only possible from
   an older bundle): the run logs a WARN `no input runs once per column — ignored`
   and still runs.

**Frontend** (a function with a table input and a second argument that takes a string)
1. Inputs: open the table input's column picker, tick some columns and
   **Run once per column**. Every row that showed `n/a` is now a dropdown
   reading `n/a`.
2. Pick **ColName** on one of them. The dropdown turns blue; the node shows a
   `⟨ColName⟩` chip for that argument, and hovering its port shows `⟨ColName⟩`.
3. Click away and back (or trigger a refetch): the choice stays.
4. Run. The output table has one column per source column, and the values
   show the function received each column's name (e.g. return `len(label)`).
5. Untick **Run once per column**: the dropdowns go back to plain `n/a` and the
   chip disappears (the choice is cleared in the same save).
6. An argument with a default (behind **＋ argument**): reveal it, set it to
   ColName — its port stays drawn after a refetch.
7. **Export code**: the step has `"<arg>": ColName()` (Python) /
   `'<arg>', scidb.ColName()` (MATLAB). **Generate MATLAB command** shows the same.

---

## 0zzzzzzj. Horizontal bar plot kind — added 2026-10-26

What changed (`.claude/plan-horizontal-bar.md`, `docs/claude/horizontal-bar.md`):
a new built-in kind, **Horizontal bar + error** (`PlotKind.HBAR`). Same data
as the bar plot, drawn turned: categories down the left (first level at the
top), values along the bottom, nested layers as brackets at the left, faceted
panel names under each panel. Difference bars are not offered for it. Both
frontend bundles are rebuilt; reload the VS Code window and restart the backend.

**Backend**
1. After step 1 below, `scistack.log` should have
   `hbar: categories down the left (first level at the top), values along x`
   and an INFO line `y category labels: … -> font …`.

**Frontend** (Plot Studio on a scalar variable, e.g. aim2 StepLength)
1. Chart: pick **Horizontal bar + error**. One bar per level, growing to the
   right from 0, first level at the TOP, error bars horizontal. It should be
   offered exactly when **Bar + error** is.
2. Grouping: two layers (e.g. limb inside session). The innermost labels sit
   left of the bars; the outer layer is a grey vertical rule plus a label in a
   column further left. Click **Save**: the PNG matches the preview.
3. Factors: put a factor on **Separate panels**. Each panel's name is under
   it (the x title); the category labels are only on the left column.
4. Labels: the boxes read **X label (left)** and **Y label (bottom)**; the
   Y-axis section reads **Y axis (values, along the bottom)**. Typing a Y label
   changes the bottom title.
5. **Show sample** → subject: one point per subject inside its bar, joined
   vertically across sessions when it's a repeated measure.
6. Statistics > **Difference bars**: greyed, saying they're drawn on vertical marks.
7. **Export code** / Add to pipeline: the code has `orient="h"` and runs to the
   same figure.

---

## 0zzzzzzi. "＋ argument": inputs with a default stay hidden until wanted — added 2026-10-24

What changed (`.claude/plan-optional-argument-ports.md`): a function node now
draws only the inputs it needs and the ones something feeds. Inputs with a
default (most of `pandas.read_csv`'s ~50) are listed behind a **＋ argument**
control under the function's name. Both frontend bundles are rebuilt; reload
the VS Code window and restart the backend.

**Backend**
1. After step 1 below, `scistack.log` should have a line like
   `[graph_builder] fn__pandas.read_csv__… (pandas.read_csv): 1 port(s) shown, N optional hidden`.
2. After step 4: `[layout_service] set_shown_argument (… argument='header', shown=True)`.

**Frontend**
1. Add `pandas.read_csv` from the Functions tab and drop it on the canvas. It
   should show **one** input handle (`filepath_or_buffer`, on hover), not a
   striped strip of ~50, and a dashed **＋ argument** button under its name.
   The node shouldn't redraw its handles a moment after the drop.
2. Click **＋ argument**. A list opens with each input and its default
   (`sep = ','` …). Type `se`: `sep` comes first. **Esc** closes it. Typing
   and scrolling in the list mustn't move the node or the canvas.
3. Create a Parameter `SEP` with the value `,`, drag it onto the canvas, and
   drag from its handle onto **＋ argument** (not onto a handle). A list titled
   *Connect to which argument?* opens where you dropped. Choose `sep`. The
   edge appears, `sep` gets its own handle, and nothing else changes.
4. Click **＋ argument** → `header`. A `header` handle appears, unconnected.
   Close and reopen the project: it's still there. **Ctrl+Z** hides it again;
   **Ctrl+Shift+Z** brings it back.
5. Delete the `SEP → sep` edge. The `sep` handle goes back behind
   **＋ argument** (nothing feeds it any more).
6. A function of your own with no defaults, and any MATLAB function, should
   look exactly as before (every input shown, no **＋ argument**).
7. Select the node: the sidebar's **Inputs** section lists only the shown
   inputs.
8. Place a library pipeline and open its **⚙** panel: the step values listed
   should be exactly the defaulted inputs nothing feeds (same rule as the
   canvas).

---

## 0zzzzzzh. Libraries you author: share into libs/, publish, copy under a new name, tunables — added 2026-10-23

What changed (`.claude/plan-library-fork-chain.md`): ⇪ Share no longer asks
for a folder — the library is written to `<project>/libs/<name>/` and the
project switches to it (same pipeline, steps renamed `<name>.fn`, results
carried over when the code is unchanged). Libraries you made are marked
**yours** with ✏ rows and a ⇪ (publish) button; ✎ Make my own copy asks for a
new name. A placed library pipeline has a **⚙** tunables panel; the Libraries
group ends with **Tunables of placed libraries**. Supersedes §0zzzi/§0zzzj.
Both frontend bundles are rebuilt; reload the VS Code window.

**Backend**
1. Placing / ⇪ / ✎ log `[library_authoring] plan ...`, one
   `[library_authoring] share|publish|copy <lib>: old -> new` line per
   renamed function, `[rename_functions] ...: carried ..., not carried ...`,
   `[library_authoring] node <old id> ... -> <new id>` and
   `[library_authoring] switched to <lib>: {...}`.
2. `scistack.toml` `packages` gains the new library (and, for a copy, loses
   the original). No `copied_libraries` key any more.
3. Terminal: `scistack library create --from-submodule NAME --name LIB` and
   `scistack library copy LIB --as NEW` print the same report.

**Frontend**
1. **Share:** ⇪ on a submodule that has run. The popover shows the name and
   the `libs/<name>` folder. Press Share: the report lists `fn → lib.fn —
   results carried (N record(s), nothing re-run)` and the step values you
   left unwired. The submodule leaves **Submodules** and appears under
   **Libraries** as `📦 lib · yours` with a ✏ row; its node is still green.
2. **Edit + publish:** open the ✏ pipeline, add a node (allowed), close and
   reopen the project: the node is still there (not overwritten). Press ⇪ on
   the ✏ row: the popover says Publish; the report names any project code it
   carried. Publishing a project function whose name the library already has
   is refused and names both.
3. **Copy:** in another project, install the library and add it (🔒 row),
   place it and run it, then press ✎: type a new name. The original leaves
   the list, the copy is `· yours`, the node still green (`old.fn → new.fn —
   results carried`).
4. **Tunables:** ⚙ on a placed library pipeline: Parameters with
   `library default` / `project`, a PathInput marked *needs a root folder*,
   step values you can edit (Enter) and **P** (make a Parameter). Running
   with a PathInput lacking a root says which one.

---

## 0zzzzzzg. Histogram and Regression plot types, and the X variable picker — added 2026-10-22

What changed: two new kinds in **Chart > Plot type**. **Histogram** bins the
variable's values along x (auto / number of bins / bin width; height count,
percent or density; colours overlaid, stacked or side by side). It needs a
collapsed factor, like Box. **Regression (fit line)** plots one variable
against another and draws a least-squares line per colour level with
`R² = …, p = …, n = …` on the plot, plus an optional 95% band. A new
**Data > X variable** dropdown picks the x variable (numbers and datetimes).
Doc: `docs/claude/histogram-and-regression.md`.

**Backend**
1. `pip install -e /workspace/csv-stats` (0.5.0 adds `csvstats.regression`;
   scistackplot now requires `csv-stats>=0.5.0`). Reload the VS Code window.
2. `scistack.log` on a histogram: `histogram bins: auto: N bin(s) over [...]` and
   `histogram: 1 panel(s), one shared y range 0..X, stat=count, layer`.
3. On a regression: one `regression fit (...): n=… slope=… R²=… p=…` line per
   fit; a fit with < 3 points logs `regression fit skipped`.

**Frontend: histogram**
1. Open a scalar variable (the opening state groups its own level). Click
   **Histogram**: it should draw at once, the grouped level moved to Collapse.
2. **Chart > Histogram**: switch Bins to **Number of bins**, type 5, press
   Enter — 5 bars, the readout says "5 bins of …". Try **Bin width**.
3. Group by a factor with 2 levels: two translucent colours; try **Stacked**
   and **Side by side**; **Percent** (each colour sums to 100).
4. Separate panels by a factor: every panel uses the same bins and one count
   axis.
5. A datetime variable: the x axis shows dates; Bin width `1h` or `1D` (bins
   start on the hour / at midnight); `1 fortnight` shows the problem text.
6. **Save data**: the depth picker offers "The bars — one row per bin".
7. **Export code** and run it: the same bars, x range and y range.

**Frontend: regression**
1. **Data > X variable**: pick another variable (only joinable ones are
   listed). The kind becomes **Regression**; points + a line per colour, text
   at the top left in each line's colour.
2. **Chart > Regression**: untick the line / the text, tick the band, change
   Fit to "One line per panel", move the text to another corner.
3. A datetime X variable: date axis, the fit still drawn, the note says the
   slope is not shown.
4. Tick Log x / Log y: ignored, with the note under the figure.
5. Clear X variable: the kind returns to Scatter.
6. **Save data** → "The fitted lines"; **Export code** runs and draws the same
   lines and text (the function now takes `df_x`).

---

## 0zzzzzzf. Datetimes in Plot Studio: a time axis, datetime groupings, the Time zone control — added 2026-10-22

What changed: a datetime variable (or a datetime column) now plots like a
number: on a time axis as the measure, or as a grouping/colour/facet factor
with labels such as `2026-07-01 14:00 CEST`, ordered by time. A new
**Data > Time zone** section (only when a datetime is in play) chooses between
**Local time** (each value at its own clock time, the default) and **Convert
to <zone>**. Datetime measures offer no **Bar** (it would start at 1970). MATLAB
datetimes keep their TimeZone and NaT through save/load. Plans:
`.claude/plan-plot-datetimes.md`, `.claude/plan-datetime-roundtrip.md`.

**Backend**
1. Reload the VS Code window (backend + rebuilt webview bundle).
2. Save a datetime per session with zones, e.g. in Python
   `SessionStart.save(pd.Timestamp("2026-07-01 14:00", tz="Europe/Berlin"), subject="01", session="pre")`,
   another subject in `America/New_York`, one with no zone and one `pd.NaT`.
3. `scistack.log`: `temporal: SessionStart -> wall-clock ms in local time (... aware in [...], ... naive)`
   on each resolve; `load_variable(SessionStart): datetime column ... restored` at DEBUG.

**Frontend**
1. Open Plot Studio on `SessionStart`. The y axis shows dates/times and its
   title ends `(local time)`. Hover a point: the full date and time.
2. Plot type: **Bar** is greyed with "A bar is drawn from zero, which for a
   datetime is 1970…"; Box/Violin/Strip/Spaghetti work.
3. Data > **Time zone** appears. Pick **Convert to UTC**: the Berlin 14:00 and
   New York 08:00 points line up at 12:00, the title says `(UTC)`, and a note
   says how many values had no zone.
4. Pick **Other zone…**, type `Asia/Tokyo`, Enter: the axis converts. Type
   `Mars/Olympus`: an error naming the zone, no figure.
5. Appearance > Y axis: type `2026-07-01 00:00` into Min — the axis starts
   there; the applied-limits note reads in dates.
6. Turn on Log y: the figure stays linear and a note says why.
7. Structure > Compare, Difference from `pre`: the y axis becomes hours
   (`Δ SessionStart (h, from session pre)`); **% change** shows as not applied.
8. Group a numeric variable by a datetime grouping (Group by… a subject-level
   datetime variable): the ticks/legend read `2026-06-01 09:00 CEST`, in time
   order, with `(missing)` last. **Convert to UTC** relabels them; two values at
   the same instant read `… UTC (from Europe/Berlin)` / `(from America/New_York)`.
   A filter on one level keeps working across the switch.
9. Save data (CSV): the column is `SessionStart (local time)` holding ISO
   times. Export code: the generated function draws the same date ticks.
10. MATLAB: `ScalarVar().save(datetime(2026,7,1,14,0,0,'TimeZone','Europe/Berlin'), 'subject', 1)`
    then `.load` — same value, `TimeZone` `Europe/Berlin`; `NaT` comes back NaT.

---

## 0zzzzzze. Rewiring after removing an edge; a per-column failure fails one subject — added 2026-10-22

What changed: (1) drawing an edge is checked for a cycle against the edges you
can SEE: a removed (hidden) edge no longer refuses a rewiring. (2) With a
column selection set to **per column**, a function that raises on a subject's
column fails that subject only; the run carries on to the others.

**Backend**
1. Reload the VS Code window.
2. `scistack.log`: `[edge_view] put_edge cycle check: ... N drawn of M stored` on
   every drawn edge; a refused edge's WARN ends `(closed by drawn edge(s) [...])`.

**Frontend**
1. Wire `A → f`, then remove that edge. Draw `f → A`: it is accepted (before:
   "would create a dependency cycle").
2. Wire `A → f → A` with both edges visible: still refused, and the WARN names
   the edge that closed it.
3. Run a per-column function that raises for some subjects only: the run ends
   "N failed combo(s)", the other subjects have output, and the log has one
   `failed: N × "ColumnFunctionError: ..."` line per distinct reason (before:
   "failed with exception" on the first subject).
4. SRALab project: `parse_loaded_data_asia_per_session` with the 11 ASIA
   columns **per column**. Each call now gets the subject's cell as a `str`,
   so `value.split("|")` works. Subject 2204674 (2 rows) gets a numpy array,
   which is expected.

---

## 0zzzzzzd. New functions from the GUI; step names; undo after restart — added 2026-10-22

What changed: (1) the functions tab's **+** now offers **New function** (default),
**Python library** and **MATLAB library**; a new function is a file in
`src/scistack_functions/` with a **Code** editor under its settings. (2) Exported
scripts name every step (`step='...'`) and a script run of a named step that
changes its wiring rewires THAT node (no second node). (3) Undo/redo of canvas
edits works after reloading the window. (4) After **Clear data…**, a step that
ran with column selections or distribute/as_table/AcrossVariants runs the same
way.

**Backend**
1. Reload the VS Code window.
2. `scistack.log`: `[history] recent_changes surface=page: N to undo` on load;
   `[step_names] named runs claim wiring(s)` after a named script run;
   `[adoption] ... keeps its recorded settings` when a step is adopted.

**Frontend**
1. Functions tab → **+** → keep **New function**, type `my_step`, Enter. It
   appears under the process role; drag it onto the canvas, select it: the
   **Code** section shows `def my_step(data): return data`. Edit, **Save**.
   Type a syntax error and Save: an error says it was not saved, and the old
   body is still there.
2. **+** → **Python library**, `numpy.mean`: still added as before.
3. Move a node, reload the window, press undo: the node moves back.
4. Export the pipeline: each `for_each(...)` ends with `step='<name>'`. Edit the
   script so one step reads a different variable, run it, refresh the canvas:
   that node now has the new input edge, the old one is in the hidden-edges
   panel, and there is no second node.

---

---

## 0zzzzzzc. The canvas is a stored document; Clear data keeps it — added 2026-10-22

What changed (branch `canvas-as-document`, plan
`.claude/plan-canvas-as-document.md` Stages 1-6, walkthrough
`docs/claude/canvas-as-document-explained.md`): the first canvas build after a
script or MATLAB-terminal run STORES the steps it recorded (adoption), with a
notification. After that only stored nodes and edges are drawn. Removing an
edge or node hides it and it never comes back
from history. A hand-placed function node no longer folds into a same-named
history node. New toolbar button **Clear data…**.

**Backend**
1. Reload the VS Code window so the backend picks up the change.
2. In `scistack.log` after opening a project that ran from a script: one
   `[adoption] adopted step <fn> (...) into scope main with N edge(s)` per step,
   then `[pipeline] document view scope=main: {...}`. On the next refresh,
   `[adoption] plan:` adopts nothing.
3. Optional: `python -m scistack_gui.canvas_shape_cli combos <db>` lists steps
   whose constant combinations were not a full product.

**Frontend**
1. Open a project that has only ever run from a script. A dialog **"Added from
   recorded runs"** names the steps; the canvas looks exactly as before.
2. Close and reopen the tab: no dialog the second time.
3. Select an edge into a step and delete it. Refresh: it stays gone. With the
   edge removed, Run on the step says the input is disconnected. Redraw the edge
   and the step is runnable again.
4. Drag a second copy of a function that already has a node from the sidebar:
   both nodes stay on the canvas; the new one is red.
4b. Rewire a step's output: draw the new output edge, then remove the old one.
   Run: only the new output is written. (Drawing a second output edge without
   removing the first now makes the step write both.)
5. Run a script that changes a step's inputs (`python pipeline.py`), then
   refresh: a second node for that step appears, with the dialog (expected
   until step names, Q6).
6. Click **Clear data…**: the dialog lists record counts per variable. Type
   `clear` and click **Clear data**. Every node, edge and Parameter value stays;
   nodes turn red. Run a step: it runs with the same inputs and values as
   before.
7. MATLAB (Stage 6): run a pipeline from the MATLAB terminal on a fresh
   database, then open the GUI: the steps are added like a script run's.

---

## 0zzzzzzb. Node positions, palette and notes live inside the .duckdb — added 2026-10-21

What changed: node positions, the Parameter palette list and item notes are
now tables in the project's `.duckdb`. The `<name>.layout.json` file next to
it is no longer read or written (branch `canvas-as-document`, plan
`.claude/plan-canvas-as-document.md` Stage 0a). Clean break: positions saved
in an old `.layout.json` are lost once, so existing nodes are laid out again.

**Backend**
1. Reload the VS Code window so the backend picks up the change.
2. After using the GUI, the project folder should contain no new or updated
   `<name>.layout.json` (an old one may still be there; it is ignored and can
   be deleted).

**Frontend**
1. Open an existing project. Nodes appear in auto-layout positions (once).
2. Drag a few nodes, add a Parameter to the palette with "+", and write a note
   on a variable.
3. Reload the window. The positions, palette entry and note should all still
   be there.
4. Drag a node, then press undo. It should move back; redo moves it again.
5. Drop a new node from the sidebar. It should land where you dropped it and
   not vanish on the next refresh (the two-request drop race).

---

## 0zzzzzza. Schema Keys "Numeric" checkbox; a digit-only key pattern declares a key numeric — added 2026-10-21

What changed (GUI): each schema key in a PathInput panel's **Schema Keys**
section now has a **Numeric** checkbox. Ticking it declares the key numeric
for the whole project, so `"001"`, `"1"` and `1` are one value. The type is
stored in the database (`scidb.store.schema_types`), so MATLAB and Python runs see
it too. Saving a key pattern that only matches digits (e.g. `trial = '\d+'`)
for an undeclared key ticks the box for you. Doc:
`docs/claude/schema-key-types.md` ("Stored in the database").

**Backend**
1. Reload the VS Code window so the backend edits load.
2. Use a database where `trial` holds plain values (`1`, `2`, `3`) and
   `session` holds text (`BL`, `MT`).

**Frontend**
1. Select a PathInput whose template has `{trial}` and `{session}`. Each schema
   key pill has a **Numeric** checkbox; hovering it says "Project-wide". A
   placeholder that is not a schema key has no checkbox.
2. Tick **Numeric** for `trial`. It stays ticked. Select a different PathInput
   with `{trial}`: it is ticked there too. `scidb key-types` in a terminal
   shows `trial numeric`.
3. Tick **Numeric** for `session`. It is refused with a red "not numbers"
   message, and the box stays unticked.
4. Untick `trial`. Save one record with trial `001` (or run a loader on a
   zero-padded file), then tick `trial` again. A yellow box appears instead:
   "Declare 'trial' numeric? … '001' → '1' … re-run …". **Cancel** leaves it
   unticked; **Declare numeric** ticks it.
5. Untick `trial`, then add a key pattern `trial` = `\d+` and save. The box
   ticks itself and a grey note says "'trial' declared numeric: the pattern only
   matches digits". With zero-padded values stored, you get a hint telling you
   to tick it instead.
6. `scistack.log` should show `schema key types: 'trial' None -> 'numeric'
   (source=gui)` for each change (`source=gui:key_regex` for step 5).

## 0zzzzzz. Dict-valued Parameter on a rewired history node runs; a run that crashes early says so — added 2026-10-21

What changed (GUI): six GUI places that group targets by their constants
built their own key, which can't be hashed when a constant is a dict (an
inline table under `[parameters]`, such as `delsys_config = {...}`). Running a
history node with a drawn output edge raised
`TypeError: unhashable type: 'dict'` in `_apply_manual_output_types`. All six
now use `scidb.provenance.graph.constants_identity_key`. Separately, an exception
before the per-target loop used to kill the run thread without sending
`run_done`, so the run spun until you cancelled it. It now ends as a failed
run. Doc: `docs/claude/constants-are-not-scalars.md` §2a.

**Backend**
1. Use a project whose `scistack_entities.toml` declares an inline-table
   Parameter feeding a function that has already run.
2. Reload the VS Code window so the backend edits load.

**Frontend**
1. On that function's node, draw an output edge to a different variable, then
   click **Run**. It should run normally. Before the fix it spun with no output.
2. Click **Export code** / **Run in MATLAB** on the same node. Neither should
   error.
3. (Failure path, optional) Any run that crashes before its first target
   should now show a red failed state with `Error: <Type>: <message>` in the
   run console. `scistack.log` should contain
   `[run_thread] '<fn>' crashed outside the per-target loop` with a traceback.

---

## 0zzzzz. Parameter → glue → function: the Parameter keeps its value, the glue stays in the picture, the step skips — added 2026-10-21

What changed (scidb + GUI): a Parameter that feeds a function through a glue
node is now recorded in history as `Parameter (raw value) → glue →
function`. Before:
- the Parameter showed the glue's OUTPUT (e.g. a dict) as a value you never
  added;
- history drew `Parameter → function` straight past the glue node;
- the step never skipped (it recomputed every location on every run).

Plan: `.claude/plan-constant-glue-provenance-26-10-21.md`. Concept doc:
`docs/claude/free-code-glue-nodes.md` §1.

Backend: reload the VS Code window. The first run after this change
recomputes once (the history shape changed; no migration).

Frontend (the xsens case: `config` → `glue_xsens_config` →
`load_xsens_one_file.col_names`):
1. Un-hide anything you hid while working around this: the
   `config → load_xsens_one_file` edge and the dict value on `config`. Those
   are your hide statements, so they stay hidden until you un-hide them.
2. Run `load_xsens_one_file`. Afterwards:
   - `config` lists only the path value(s) you declared, with no dict;
   - the canvas shows `config → glue_xsens_config → load_xsens_one_file`, with
     no direct `config → load_xsens_one_file` edge;
   - scistack.log has `[provenance] fn=load_xsens_one_file: Parameter-fed glue
     recorded as a history hop` and `[graph_builder] 1 history edge(s) drawn
     through their glue node`.
3. Run it again with nothing changed: every location is skipped. scistack.log has
   `[skip] load_xsens_one_file: 'col_names' is a Parameter-fed glued constant`
   and `skipped=N (skip_computed, up to date)`.
4. Edit a value inside `config.json` (same path) and run: it recomputes.
5. Delete the glue node from the canvas: history's direct `config →
   load_xsens_one_file` edge comes back. scistack.log: `glued history input(s)
   have no matching glue chain on the canvas`.

---

## 0zzzzy. Function-node input dots follow the signature order — added 2026-10-21

**What changed:** a function node used to draw every variable-fed or unwired
input first and every Parameter-fed input after, so
`load_xsens_one_file(xsens_file_path, col_names, sheet_name)` drew
`col_names` third. Now the backend sends one ordered `input_ports` list (owner:
`graph_builder.input_port_order`), and the node draws it as is. Plan:
`.claude/plan-input-port-order-26-10-21.md`.

**Backend**
1. Reload the VS Code window so the backend edits load.
2. After the graph loads, `scistack.log` should contain
   `[pipeline] assigned input port order on N node(s)`. For a node whose order
   changed, it should also have an INFO line
   `... input ports in signature order [...] (variable-fed first would have drawn [...])`.

**Frontend**
1. Open the RERC pipeline. `load_xsens_one_file`'s left dots, top to bottom,
   should be `xsens_file_path`, `col_names`, `sheet_name`. Hover each dot to
   check its name.
2. The existing edges should still attach to the same dots.
3. Drag a fresh copy of a function with 3+ arguments onto the canvas. Its dots
   should follow the signature.
4. Open the Variants popup's graph for that node. Its dots should be in the same
   order as on the canvas.
5. In the sidebar Inputs list for a selected node, the arguments should be in
   signature order.

---

## 0zzzzx. Debugger attach: no "connection refused 127.0.0.1:5678" — added 2026-10-21

What changed: with `scistack.debug` on, every Python Run attached VS Code's
debugger to port 5678 even when the server's debugpy listener had failed
to start (e.g. debugpy was not installed), which gave "connection refused".
Now the server reports its listener status in the `ready` frame
(`server._start_debugger`), and the extension attaches only when that status
is `listening` (`extension/src/debuggerStatus.ts`). `debugpy` is now a
dependency of scistack-gui.

Backend: `pip install -e scistack-gui` (or `pip install debugpy`) into the
GUI's interpreter, then reload the VS Code window (extension bundle rebuilt).

Frontend:
1. `scistack.debug` on, debugpy installed: the SciStack output channel shows
   `debugger: listening on 127.0.0.1:5678`; scistack.log has `[startup]
   debugger: listening (port 5678)`. Run a Python function with a breakpoint
   in it: the breakpoint is hit, with no "connection refused".
2. `scistack.debug` on, debugpy NOT installed (`pip uninstall debugpy`):
   scistack.log has a WARN `[startup] debugger: scistack.debug is on but no
   debugpy listener is running ...`. Run: no "connection refused". A single
   warning popup appears saying to install debugpy, and only once per canvas
   (not on every Run). The run itself completes.
3. `scistack.debug` off: scistack.log has `[startup] debugger: off`. Run: no
   attach and no popup.

---

## 0zzzzw. Refresh Code finds files created after startup — added 2026-10-21

What changed: Refresh Code used to re-read only the files that existed when
the server started; a brand-new `.py`/`.m` file appeared only after Restart.
It now re-expands the configured folders/globs (or the folder scan) at the
same project root. One owner: `registry_reload_service.refresh_registries`.

Backend: reload the VS Code window once to load this change.

Frontend:
1. With the GUI open, create a new `.py` (and/or `.m`) file containing a
   function, inside a folder the project already scans.
2. Click **Refresh Code** (no Restart). The function appears in the Process
   list, in alphabetical position.
3. `scistack.log` has `[registry_reload] Python module files: N now (1 added, 0
   removed)` followed by `+ <path of the new file>`.
4. Delete that file and Refresh Code again: it disappears, and the log shows
   `- <path>`.

---

## 0zzzzv. Sidebar lists are alphabetical ignoring case, Python + MATLAB merged — added 2026-10-21

What changed: the right sidebar's Process (and every role filter) list used
to show the Python functions, then the MATLAB functions, each sorted with
capitals first. It is now one list, A–Z ignoring case. Variables, Parameters
and PathInputs use the same order (Parameters/PathInputs were previously in
load order). One owner: `scistack_gui/domain/display_order.py`.

Backend: reload the VS Code window (both bundles were rebuilt).

Frontend:
1. Open a project with both Python and MATLAB functions, some starting with
   a capital (e.g. `EmgActivationAnalysisTEST_NormData`).
2. Process list: `compute_vif_features`, then `EmgActivation…`, then
   `load_xsens_one_file` — MATLAB names interleave with Python ones.
3. Switch the role filter to All / Plot / Stat: same ordering rule.
4. Variables, Parameters and PathInputs sections: A–Z ignoring case.

---

## 0zzzzu. "SciStack: starting…" notification while the server loads — added 2026-10-21

**What changed:** while a SciStack server starts (Open Pipeline, Restart
Python Process, opening Plot Studio with no database), a progress notification
now shows in the bottom-right of VS Code. It shows the server's current step
and a running timer, and closes by itself once the GUI is ready. The extension
code is in `extension/src/session.ts` (`withStartupStatus`), and the text comes
from `extension/src/startupStatus.ts`.

**Backend**
1. Reload the VS Code window so the rebuilt `dist/extension.js` is loaded.

**Frontend**
1. Run **SciStack: Open Pipeline** on a project, preferably one on a network
   drive. A notification titled `SciStack: starting <db name>` should appear at
   once with the message `Starting Python… (0s)`. The timer should go up every
   second.
2. As discovery runs, the message should follow the server's steps:
   `Loading project config...`, `Importing 3/25: foo.py`, then
   `Opening database...`, each with the timer.
3. When the pipeline tab appears, the notification should close by itself.
   The **SciStack** output channel should show `Server ready in N.Ns — DB: ...`.
4. **Restart Python Process** should show the same notification.
5. Start again and click the notification's **Cancel** button. The server
   should stop and **no** "failed to start" error should appear. The output
   channel should show `Startup cancelled by user after N.Ns`.
6. To check a failed start, point `scistack.pythonPath` at a bad interpreter.
   The notification should close first, and then the usual failure message
   should appear. The output channel should show
   `Server failed to start after N.Ns`.

---

## 0zzzzt. PathInput key patterns (`key_regex`) in the sidebar — added 2026-10-21

**What changed:** a PathInput can now declare a **pattern per placeholder**
in the entities TOML, and you can edit the patterns from the sidebar. For
example, `subject = 'R2_\d{3}'` captures a subject like `R2_001` whole, even
though it contains the `_` separator. `speed = '[A-Za-z]+'` splits
`{speed}{trial}`. An aliased key matches its pattern **or** any declared
alias spelling, then stores the canonical value. Patterns reach MATLAB runs
and `scidb.entities()`. Plan: `.claude/plan-pathinput-key-regex-toml-gui.md`.
Doc: `docs/claude/pathinput-key-regex.md`.

Also in this round:
- Discovery matches a key that an earlier folder already captured as that
  exact value, so `SS01/Pre_Op/SS01_Pre_Op_x.xlsx` is no longer dropped.
- A walk that finds nothing logs a WARN naming the segment where it stopped
  and the entries it rejected.
- A stored edge into a glue port the glue no longer has (because its argument
  was renamed) is no longer drawn and no longer feeds anything.
- The false "`extracted_data` has no MATLAB classdef" warning is gone.

**Backend:** reload the VS Code window, and reinstall scifor, scidb and
scimatlab (MATLAB uses the site-packages copy). After a pattern edit,
`scistack.log` should show `[path_input_service] update_path_input: ...
key_regex={...}`. A MATLAB run should log `... emits 1 template(s) [... key_regex={...}]`,
and the generated script should contain `key_regex=struct('subject', 'R2_\d{3}')`.

**Frontend**
1. Select a PathInput. Under **Key Patterns**, pick `subject`, type
   `R2_\d{3}` and press **Set**. A row should appear (`subject ~ R2_\d{3}`).
2. `src/scistack_entities.toml` should now hold
   `key_regex = { subject = 'R2_\d{3}' }` on that entry, in single quotes.
3. Edit the template or add an alias. The pattern should still be in the file.
4. Set a pattern of `(R2)_1`. The save should be refused with "has a
   capturing group; write (?:...) instead", and the file should be unchanged.
5. With `session` aliased `01 ← Baseline` and the pattern `\d{2}`, run the
   downstream function in Python and in MATLAB. A `Baseline` folder or file
   should load as session `01`.
6. RERC: run `loadXSENSOneFile` again. If discovery still finds nothing,
   `scistack.log` should have a `pathinput_discover found nothing for
   'xsens_path'` WARN that names the failing segment and some file names.
7. The `glue_xsens_config` "2 incoming edges" WARN should be gone. It is
   replaced by one `[edge_view] stored edge manual__9jtr3v ... targets glue
   port 'in__value'` WARN.

---

## 0zzzzs. Every run starts from the project root folder — added 2026-10-21

**What changed:** GUI runs now start in the project root. Before, a MATLAB
terminal run started in the OS temp dir, and a Python run started wherever the
previous run's code had left the working directory. Generated MATLAB scripts
now begin with a guarded `cd('<root>')`, and each Python run thread calls
`scifor.enter_project_root()`.

**Backend**
1. Reload the VS Code window so the backend edits load.
2. Add a throwaway function that prints the working directory (MATLAB:
   `disp(pwd)`; Python: `print(os.getcwd())`), or opens a file by a path
   relative to the project root.

**Frontend**
1. Run a MATLAB node. The MATLAB terminal should print
   `[SciStack] working directory: <project root>` before the pyenv preamble,
   and `pwd` should still be the project root after the run.
2. Run a Python node. `scistack.log` should show
   `[pathinput] working directory ... (project root)`, and the printed cwd
   should be the project root.
3. In MATLAB, `cd` somewhere else and run again. It should start from the
   root again.
4. Run a whole MATLAB pipeline scope. It should show the same working-directory line.

---

## 0zzzzr. StatStudio unit screen names a real level; no identical-data WARN — added 2026-10-20

**What changed:** on the Step by step **Independent unit** screen, the sentence
for a unit nested below another key now names one of the unit's own levels.
It used to say *game "01" in two different players*. Separately, loading a
variable no longer logs "N group(s) of records hold IDENTICAL data".

**Frontend**
1. Open Best Player's `GameStats` in Plot Studio (group `player`, collapse
   `game`, `ColName` filtered to `points`), then click **StatStudio**.
2. On **Independent unit**, the facts should read *Each game is counted within
   its player: the same game name (such as G01) under two different players
   counts as two different games.* `G01` must be a game that's in the data.
3. In a study where the unit is the top key (Best Popcorn's `participant`),
   this sentence shouldn't appear at all.

**Log**
4. Open Best Popcorn's `Rating` in Plot Studio. `scistack.log` should have no
   `IDENTICAL data` WARN line, and no `identical_content` phase in the
   `load_variable` timing line.

---

## 0zzzzq. PathInput spelling aliases in the sidebar — added 2026-10-20

**What changed:** a PathInput can now declare **spelling aliases** in the
entities TOML and edit them from the sidebar. Use this when one value is
spelled differently on disk, e.g. `Baseline/Xsens/S01_BL.xlsx`, where the
folder says `Baseline` and the file name says `BL`. Aliases also reach MATLAB
runs and `scidb.entities()`. An aliased schema key no longer raises the
"zero-padded filenames" `SchemaKeyTypeError`. Plan:
`.claude/plan-pathinput-aliases-gui.md`. Doc:
`docs/claude/pathinput-folder-aliases.md`.

**Backend:** reload the VS Code window, and reinstall scifor, scidb and
scimatlab (MATLAB uses the site-packages copy). After an edit, `scistack.log`
should show `[path_input_service] update_path_input: ... aliases={...}`. A
MATLAB run should log `generate_matlab_command: ... emits 1 template(s) ['xsens: ... aliases=['session']']`,
and the generated script should contain `aliases='{"session": {...}}'`.

**Frontend**
1. Select a PathInput and set its template to
   `{session}/Xsens/{subject}_{session}.xlsx`.
2. Under **Spelling Aliases**, pick `session`, type `BL` as the stored value
   and `Baseline` as the spelling, then **Add**. A row should appear
   (`session BL ← Baseline`), and the canvas node should show `≈1 alias`.
3. `src/scistack_entities.toml` should now hold
   `aliases = { session = { BL = ["Baseline"] } }` on that entry.
4. Run the downstream function, Python and MATLAB. Files under `Baseline/`
   should load, and the saved rows should have `session = BL`.
5. Add an alias for a key that is not in the template (edit the template
   first so the key disappears). The write should be refused with PathInput's
   "not a placeholder" message, and the file should be unchanged.
6. Remove the alias with ×. The TOML entry should go back to a bare
   template string.
7. **Deep copy** a PathInput that has aliases or alternates. The copy should
   keep both (it used to keep the template and root only).

---

## 0zzzzp. Two PathInputs on one port run both (EachOf) — added 2026-10-20

**What changed:** drawing several PathInput nodes onto one function input
used to run only the last one drawn. Now every one runs, as an `EachOf`, and
each records under its own name. Plan:
`.claude/plan-multi-pathinput-eachof.md`. Doc:
`docs/claude/alternate-pathinput-templates.md` (last section).

**Backend:** reload the VS Code window, and reinstall scidb and scimatlab.
`scistack.log` should show
`[graph_builder] load_cbrace node …: 2 PathInputs drawn onto 'filePath' — an EachOf, every one runs`
and `generate_matlab_command: load_cbrace: PathInput ['cbrace_cosmed_path', 'cbrace_cosmed_path_controls'] bound to 'filePath' emits 2 template(s)`.
The old WARN `a history node binds ONE` should be gone.

**Frontend**
1. Connect both `cbrace_cosmed_path` and `cbrace_cosmed_path_controls` to
   `load_cbrace.filePath`, then Run.
2. MATLAB should log `EachOf expansion detected` and two `pathinput_discover`
   lines. `CosmedData` should gain rows from both files.
3. The canvas should still show ONE `load_cbrace` node, with both PathInput
   edges drawn.
4. If one file's iteration raises (as the controls file did), the run should
   end **failed** and name it (§0zzzzo).

---

## 0zzzzo. Red output under a rewired node; failed MATLAB iterations fail the run — added 2026-10-20

**What changed:**
1. A function node whose recorded call sites are all from an older wiring
   now passes its red state down its drawn output edges. Before, the output
   variable drew green.
2. A MATLAB run where any iteration raised is reported as **failed**, with
   the reason, not `done`. This matches the Python Run. Doc:
   `docs/claude/matlab-run-completion.md` (last section).

**Backend:** reload the VS Code window. MATLAB needs the updated scimatlab:
your venv has a non-editable copy in site-packages, so reinstall it.
`scistack.log` should show `run-state propagation follows N drawn output edge(s)`.
If a variable still loses its colour, it should show a WARN
`... will draw green: {...}`.

**Frontend**
1. In C-Brace, point `load_cbrace` at a PathInput your function rejects, then
   run it. The run should end **failed**, with
   `load_cbrace: 1 of 1 iteration(s) failed (first: ... Control data does not have data here)`.
2. Edit `load_cbrace.m`. Both `load_cbrace` and `CosmedData` should turn red.

---

## 0zzzzn. MATLAB run: alternate PathInput templates all run — added 2026-10-20

**What changed:** a MATLAB function bound to a PathInput with alternate
templates used to run only the primary template. Python runs already ran every
alternative. The generated MATLAB command now binds
`scifor.EachOf(scifor.PathInput(primary), scifor.PathInput(alt), ...)`. The
templates always come from the entities-file declaration, never from the one
template an earlier run recorded. Doc: `docs/claude/alternate-pathinput-templates.md`.

**Backend:** reload the VS Code window. When the command is generated,
`scistack.log` should show
`generate_matlab_command: load_cbrace: PathInput 'cbrace_cosmed_path' bound to 'filePath' emits 2 template(s) [...]`.

**Frontend**
1. In C-Brace, `cbrace_cosmed_path` already lists the CONTROLS ONLY file as an
   alternate. Run `load_cbrace`.
2. The MATLAB log should show `EachOf expansion detected` and two
   `pathinput_discover` lines, one per file.
3. `CosmedData` should gain the control subjects' rows. The Ottobock rows
   should be unchanged: the same name means the same identity, and different
   subjects mean different locations.

---

## 0zzzzm. StatStudio: step-by-step view with plain-language explanations — added 2026-10-20

**What changed:** a newly opened StatStudio table starts in a **Step by step**
view. It shows one decision per screen, explains each idea in plain words in a
"What does this mean?" panel, and pre-selects a recommended answer. The ten
steps are: Measure, Independent unit, What to compare, Same or different
people, Missing data, Main question, Test, Many comparisons, Size of the
difference, Results. **Advanced** is the previous rail; both edit the same
table. A saved table reopens in the view it was saved in. All the wording comes
from `scistackstats/explain.py`. Plan: `.claude/plan-statstudio-guided.md`.

Also fixed (from the 2026-10-20 C-Brace log): no overall test is recommended
when a combination of levels has no data. A pair with nothing to compare now
says "no rows for group = Traditional at session=…". `group` is no longer
called "the experimental unit".

**Backend:** reload the VS Code window. `scistack.log` should show
`[stats guide] 10 step(s)` and `[timing] stats_preview` lines as you move
through the steps, and `[stats guided] show step=…` / `choose step=…` for
every screen and click. It should also show `[timing] engine_import: csvstats`
the first time a step needs results.

**Frontend**
1. From the C-Brace `CosmedData` Dist_m figure, click **StatStudio**. It
   should open on "Step 1 of 10 — What did you measure?", with a step list on
   the left and a tinted "What does this mean?" panel on the right.
2. Only step 1 is clickable in the step list. **Next** goes to step 2. Each
   finished step gets a ✓ and stays clickable.
3. Independent unit: "Each subject counts once: 22 subjects in total" and "A
   subject is identified within its group…".
4. What to compare: one card per factor (group, session, minute, subject),
   each with Compare / Analyse separately / Average over. On `subject`, only
   Average over should be enabled. Set `minute` to **Analyse separately**.
5. Same or different people: `group` should be marked Recommended as
   "Different subjects in each level", and `session` as "Same subjects,
   measured repeatedly". Hovering a choice should move its explanation to the
   top of the right panel.
6. Missing data: a who-has-what table with the session=… / group=Traditional
   row highlighted. Facts should read "Nobody was measured in: …". There
   should be choices "Keep everything", "Analyse each session separately",
   "Leave out session = …", and "Use every measurement" (Recommended) vs
   "Only people with every measurement".
7. Test: "Running the tests on your data…" briefly, then the recommendation
   in plain words (e.g. "The values are not bell-shaped…"), "no overall test"
   for the empty cell, and a card of alternative tests (greyed ones say why).
8. Many comparisons: "You are making N comparisons…", with Holm Recommended
   and selected.
9. Results: the comparison tables, sentences, Copy / Save to file, and a
   Save box. Save as "guided test".
10. Click **Advanced** (top right): the familiar rail should show the same
    settings. Save again, reopen it from the saved list: it should open in
    Advanced. Switch back to Step by step: it should return to the step you
    left.
11. Go back to "What to compare" and set every factor to Analyse separately.
    Its step should turn amber ("Choose at least one thing to compare."),
    Next should be disabled, and the later steps should not be clickable.
12. Check the layout in a narrow editor pane: the explanation panel should
    wrap below the question rather than squeeze it.

---

## 0zzzzl. Windows: Plot Studio opens (no hang on its first import) — added 2026-10-20

**What changed:** on Windows the server no longer leaves a blocking read
waiting on its stdin pipe. That read stalled the first native import
(numpy/scipy) on any request thread, so Plot Studio's first `plot_describe`
hung forever at `import_plot_packages started`. The server now polls the pipe
(`scistack_gui/stdin_reader.py`).

**Backend:** install the release, reload the VS Code window, and confirm
`scistack.log` shows `[stdin] reader=windows-pipe-poll` right after `Server
ready`. On macOS it should say `reader=blocking`.

**Frontend**
1. On the Windows C-Brace project, right after a fresh window reload, open
   Plot Studio on `CosmedData`. It should open within a few seconds.
2. `scistack.log` should show `import_plot_packages done in` (about 4-6 s), then
   every later `plot_describe` phase, then one `TOTAL=` line.
3. Click around the canvas: requests should feel as responsive as before (the
   poll adds at most 10 ms per request).

---

## 0zzzzk. StatStudio: Model formula popup (covariates, random effects) — added 2026-10-20

**What changed:** each analysis in StatStudio's Comparisons rail shows its
mixed model as one line of lme4 formula, with a **Model formula…** button
that opens a popup. The text is the single source of truth. **Add
covariate…** (the grouping DAG picker, offering numeric variables), **Add
random term…** and **Reset to default** only edit the text. Changing the
fixed factors writes the table's design, which raises the existing
"design differs" banner. Plan: `.claude/plan-statstudio-model-formula.md`.

**Backend:** restart the GUI (reload the VS Code window) so the new
`stats_formula_*` RPCs and the rebuilt bundles load.

**Frontend**
1. Open StatStudio from a figure with a within factor (e.g. session) and a
   subject unit. Under Comparisons, the line should read
   `<measure> ~ session + (1 | subject)`.
2. Click **Model formula…**. The editor should open on that text, with a
   resolved-terms table (session: factor; subject: group).
3. Type `session * height + (1 | subject)`. `height` should be underlined in
   red, with "neither a factor of this design nor a picked covariate", and
   **Apply** should be disabled.
4. **Add covariate…**: the DAG picker should open, titled "Which variable is
   the covariate?". Numeric variables should be clickable; text ones should
   be greyed with "a covariate is numeric". Pick a per-subject numeric column
   (e.g. `Demographics.Age`) and apply. `* Age` should appear in the fixed
   part, and the terms table should show Age as a covariate.
5. Apply. The rail line should show the formula with a "custom" chip. The
   Comparisons tab should run the linear mixed model, with
   `Model: <measure> ~ … ` in the caption.
6. Reopen the popup, **Add random term…**, tick slope session, and Insert.
   If the rows are one mean per subject × session, the comparisons should
   be refused with "number of observations (…) <= number of random effects
   (…)" (lme4's reason), not a crash or a singular fit.
7. Type a formula adding a factor the figure averages over (e.g. `trial *
   session + (1 | subject)`, if trial is collapsed). The popup should say
   Apply adds it to the design. After Apply, a linked figure should show the
   "design differs" banner, and **Sync to PlotStudio** should be offered.
8. **Reset to default** should restore the plain formula and drop the
   covariates. Applying it should remove the "custom" chip.
9. Add to pipeline should be disabled while a covariate is picked, with
   "covariates (joined variables) are not exported as code yet".

---

## 0zzzzj. StatStudio: recommended tests, missing-data choice, mixed models, decision banner — added 2026-10-19

**What changed.**
- Each analysis defaults to "Recommended from the data". A Recommended box
  shows the tests and their evidence (Shapiro–Wilk, Levene, incomplete
  subjects).
- A **Missing data** choice: "use every observation" (the default) or
  "complete cases only".
- Linear mixed models (Wald tests) are offered for incomplete within data.
- A factor nested below the subject in the schema (session) is within-subject
  automatically.
- A factor that still needs a decision gets an amber banner with buttons.
- Every excluded subject is named, and n reads "15 of 17".

**Backend steps.**
1. Install csv-stats 0.4.0. From the clone: `pip install -e /path/to/csv-stats[full]`,
   or from PyPI once released.
2. Reload the window.

**What you should see** (Stroke Aim 2, GAITRiteLoaded, open StatStudio from the
"speed across sessions" figure):
1. The design chip says `session: within (schema)`. Hovering it explains that
   session is nested below subject. There is no "set within or between" refusal.
2. Analysis a1 shows "Recommended: Mixed-model contrast (Satterthwaite t)
   (pairwise), Linear mixed model (Satterthwaite F) (omnibus)". The first
   evidence line names the subjects lacking some sessions.
3. The Comparisons table is filled with t(df) statistics, and the omnibus with
   F(df1, df2), all with fractional Satterthwaite df (csv-stats 0.4). The caption
   ends "Missing data: every observation used where the test allows it (linear
   mixed model; Satterthwaite degrees of freedom)."
4. Set **Missing data** to "Complete cases only". The incomplete subjects are
   named in the notes, n reads "X of 17", the omnibus becomes ANOVA, and
   scistack.log has a `complete cases:` WARN.
5. Choose **Pairwise test → Paired t-test** under "use every observation". It
   runs (it is not greyed). The notes name the subjects it couldn't pair, and
   the Recommended box still shows the mixed model.
6. A grouping factor that is NOT a schema key with incomplete subjects (for
   example a `Demographics` column): an amber banner appears on both tabs,
   with buttons "<factor> is within-subject" / "between-subject". The
   Comparisons tab shows "!". Clicking a button re-runs with the choice.
7. Tests the data's shape can't run (for example Mann–Whitney on a within
   factor) are greyed in the menu, with the reason on hover.

---

## 0zzzzi. Machine roots: `{rto}/...` paths in scistack.toml — added 2026-10-19

**What changed.** A shared scistack.toml can write a machine-specific folder
as `{rto}/rest`. Each computer maps `rto` in `~/.scistack/machine.toml`
(Windows: `%USERPROFILE%\.scistack\machine.toml`). Paths that can't resolve
on this machine are skipped and listed once in a startup notice, instead of
appearing as "File does not exist" load errors.

**Backend steps.**
1. Start the GUI once. The file `~/.scistack/machine.toml` should now exist,
   and scistack.log should have `[machine] ... machine_id=...` and
   `[startup] machine paths: ...`.
2. Edit it on Windows: add `rto = "Y:/"` under `[roots]` (on the Linux box:
   `rto = "/home/mtillman/mnt/rto"`).
3. In scistack.toml, replace the data-analytics-code-libraries entry (both
   `modules` and `[matlab] sources`) with
   `"{rto}/LabMembers/MTillman/GitRepos/data-analytics-code-libraries"`.
4. Reload the window.

**What you should see.**
1. The library's functions are in the registry. The 8 "discovery load errors"
   drop to the MATLAB scripts only, with no `y:\home\...` entry.
2. Remove the `rto` line from machine.toml and reload. You should get ONE
   non-blocking startup notice naming `{rto}/...` and the machine.toml path,
   and no "File does not exist" error.
3. In 📁 Paths, add a folder under `Y:\`. scistack.toml should record it as
   `{rto}/...`, and adding the same folder again must not duplicate it.
4. 📁 Paths shows each `{rto}/...` entry as its FULL path on this machine, with
   the `{rto}/...` form in grey underneath (and as the hover title). An entry
   whose root is unmapped shows the reason in orange. Selecting either kind
   and clicking − removes it.
5. (Added later the same day.) The load-errors list no longer contains "No
   function declaration found" for MATLAB scripts such as
   main_entrypoint_aim2.m and main_overground.m, and scistack.log no longer
   WARNs "Could not parse MATLAB function" for them. Their entities still
   load (`Loaded N entities from ...`).

---

## 0zzzzh. All-NaN popup, quieter scistack.log, no false Plot Studio ERROR — added 2026-10-19

**What changed.** When every value of the plotted measure is NaN, Plot Studio
shows a VS Code warning popup, once per message per panel. Some-but-not-all NaN
cells no longer WARN in scistack.log. "y-limit scope ignores" is now DEBUG.
"Connection already closed!" ERRORs from overlapping plot requests are gone. A
`src/vars/*.m` classdef beside its TOML entry no longer WARNs "declared in more
than one place".

**Backend steps.** Reinstall/pull, then *Developer: Reload Window*. The three
bundles were rebuilt (static, webview, extension.js).

**Frontend steps / what you should see.**
1. Open Plot Studio on GAITRiteLoaded and click around for a minute (switch
   kinds, filters). scistack.log should show no `_fetchdf FAILED` ERROR, no
   "collapsed to NaN" WARN and no "y-limit scope ignores" WARN.
2. Plot a column that is entirely NaN (or filter down to rows that are). One
   popup should appear: "SciStack: Every value of '…' is NaN in the N row(s)
   being plotted…". Changing another control must NOT re-raise it. scistack.log
   has `all-NaN measure:` at WARN, and the SciStack output channel has
   `[plot] show_warning:`.
3. Plot a column with some NaN. There should be no popup.
4. Restart the GUI. scistack.log should have no "declared in more than one place"
   for variables with a `src/vars/*.m`.

---

## 0zzzzg. StatStudio: open from a figure, tables, sync, brackets, pipeline — added 2026-10-17

What changed (statistics plan Stages 9–13; control map
`docs/claude/stat-studio-controls.md`): StatStudio is its own tab
(Descriptives | Comparisons). It opens from Plot Studio, has a design banner
and two-way Sync, saved tables and presets, test brackets on the linked
figure, export (Word-pasteable HTML), Add to pipeline, the variant sweep and
SPM.

**Backend:** `.venv/bin/pip install -e ./scistackstats ./scistackstatsdb --no-deps`
(and `-e "./csv-stats[full]"` if not done), then reload the VS Code window.
For SPM also `pip install spm1d`.

**Frontend**
1. Open Plot Studio on a scalar variable (Better Popcorn ratings). Make a
   bar plot: brand grouped, subject collapsed, mean ± SD. **Save** the plot,
   then click **StatStudio** in the figure toolbar. A "Stats — Ratings" tab
   opens with a note "Set up from the figure: ± SD in the figure: mean (SD)".
2. **Descriptives** shows a table: one column per brand, a Mean (SD) row and
   an n row, and a caption saying one value per subject (trials averaged
   within subject first) and "SD uses n − 1."
3. **Comparisons** shows paired t-tests (brand is within-subject) with a
   Δ [95% CI] column, Holm-adjusted p, Cohen's d_z, an omnibus table with
   Generalized η², and sentences. The rail ▸ Design readout says
   "brand: within".
4. Change **Cell** to Median [Q1, Q3], and tick Skewness. The table updates.
   Change the Family to nonparametric: the tests become Wilcoxon and Friedman.
5. Rail ▸ Design: set brand to "Separate tables". A **banner** appears:
   "This table's design differs from the figure …". Click **Sync to
   PlotStudio**: the saved plot gets a new version, and the open Plot Studio
   tab (same plot) changes to the same roles.
6. Name the table, click **Save**. In Plot Studio (saved plot open), change a
   grouping. The toolbar shows "Stats table … differs" and **Sync to
   StatStudio**. Click it: StatStudio's design follows.
7. In StatStudio tick **Draw test brackets on the linked figure**, then
   **Save**. In Plot Studio the significant brand pairs get * / ** brackets.
   **Save figure** / **Export code**: the brackets are in the file too.
8. Format = html, **Copy**, paste into Word: a table with rules, a caption
   and notes. Try md / csv / latex with **Save to file…**.
9. **Add to pipeline**: writes `stat_ratings` to `scistack_stats.py` and
   declares `RatingsStats`; the message shows the `for_each` call.
10. A variable with variants: rail ▸ Variants = Sweep. Comparisons gains a
    "Variant sweep" table (one row per variant per pair).
11. (spm1d installed) a 1-D variable, Family = spm: comparisons list
    supra-threshold clusters ("nodes 34.0–58.0 (p = .003)") and t*.
12. `scistack.log`: `[stats rows]`, `[design]`, `[stats] … family statement`,
    `[timing] stats_run`, `[stats] compute … in …s`, `difference bars: N
    derived (test)`.

---

## 0zzzzf. 95% CI error bars are t-based, in the preview and in exported code — added 2026-10-17

What changed (statistics plan Stage 1, `.claude/plan-statistics.md`): the
preview drew `1.96·SEM`, and exported code drew seaborn's bootstrap
`("ci", 95)`. Both now draw `centre ± t(0.975, n−1)·SD/√n`. The one owner of
the formula is csv-stats (`csvstats.descriptive`); scistackplot's
`spread.py` only draws "no interval" (n < 2) as zero width. Bars at small n get **wider**: about 6.5× at n = 2
and 1.4× at n = 5. Saved CI95 plots change with no migration.

**Backend:** run `.venv/bin/pip install -e "./csv-stats[full]"` from the
scistack root (csv-stats 0.2.0 is now a scistackplot dependency), then reload
the VS Code window.

**Frontend**
1. Open Plot Studio on a bar plot with few subjects per bar (Better Popcorn
   works). Set Spread to **95% CI (t-based)**. Hovering the option shows the
   formula.
2. The bars should be visibly wider than before at small n.
3. Export the code. It should import `ci_interval` from
   `csvstats.descriptive`, bind `_ci95 = ci_interval` and pass
   `errorbar=_ci95`, not `("ci", 95)`. Its docstring says `error bars: ci95 (t-based) across …`.
4. Run the exported code. Its error bars should match the preview.
5. `scistack.log` at DEBUG shows `spread ci95: t-based (csvstats.descriptive), n …`.

---

## 0zzzze. scistack.log triage fixes: entities-file write, node colour, Plot Studio crash — added 2026-10-17

What changed (plan `.claude/scidb-log-triage-2026-10-17.md`):
- **Entities file:** adding a PathInput/Parameter to a `scistack_entities.toml`
  that does not end in a newline no longer glues the new entry onto the last
  line. Any GUI write that would leave invalid TOML is refused, and the file
  is left untouched.
- **Node colour:** a recorded function node drawn to a new output variable
  that it has never written is red until it runs. Doc
  `docs/claude/function-node-colour.md`.
- **Plot Studio:** a difference bar or panel missing its `match` no longer
  crashes the tab. It is reported to scistack.log instead.
- **scifor:** a DataFrame spread that still files several rows at one address
  logs a WARN that names the missing schema key.

**Backend:** reload the VS Code window. The frontend fix is in both rebuilt
bundles. An installed Marketplace extension (0.1.39) does not have it until
the next release.

**Frontend**
1. Delete the trailing newline from `scistack_entities.toml` by hand, then
   add a PathInput in the GUI. The new PathInput and every existing one
   should still be listed. scistack.log should show no `is not valid TOML`.
2. Take a function node that has run, hide its output variable, drag in a
   NEW variable and wire the function to it. The function node should turn
   red, and scistack.log should show `drawn output(s) ['<New>'] never recorded`.
   Run it: it should turn green.
3. In Plot Studio, add a difference bar, then do what you did on
   2026-10-17 at 00:16:30. The tab should not go blank. If the case
   reproduces, scistack.log shows `render error in Plot Studio difference bars:
   bar.match is missing` (or `panel.match`) with the object's contents.
   Report that line.
4. Load a CSV whose ID column is NOT named after a schema key (for example
   `participant` while the schema key is `person`). scistack.log should show a
   WARN `still files several rows at one address ... Schema key(s)
   ['person'] are not a column`.

---

## 0zzzzd. Difference bars: both legs always show and never touch the data — added 2026-10-16

What changed: before, the leg over the taller of a bar's two ticks was about
half a line width long, so the bar looked like it had no leg on that side.
Every leg is now at least 5 pt long, measured in points. That means it looks
the same whatever the y range is. The rule's owner is `diffbars._place_once`,
with the length set by `MIN_LEG_PT`.
Each leg's foot now also stops at least 6 pt above the data under it
(`FOOT_GAP_PT`). Before, the gap was 3 pt and the leg looked like it touched
the mark.

**Backend:** reload the VS Code window so the backend edit loads.

**Frontend**
1. In Plot Studio, add a difference bar between two ticks of different
   heights. Both legs should be visible, and the one over the taller tick
   should be short but clearly there. Neither foot should touch its bar,
   error bar, box, or sample points: there should be a clear gap of about
   6 pt, the same at any zoom or y range.
2. Change the y range a lot, for example by typing a much larger Max or
   switching the scale to log. The short leg should keep the same on-screen
   length.
3. Add a second bar that shares a tick with the first, so the two stack. The
   upper bar's legs should drop visibly toward the lower bar's label.
4. Save or export the figure. The exported legs should match the preview.
5. In `scistack.log`, the line `difference bars placed: ...` should end with
   `shortest leg 5.0 pt, lowest foot 6.0 pt above the data`, or larger
   numbers.

---

## 0zzzzc. Drag-resizable side panels — added 2026-10-16

What changed: four side panels now resize by click-and-drag on their inner
edge. They are the canvas sidebar, the Plot Studio controls rail, the Plot
Studio Saved-plots rail, and the sidebar of the DAG picker popups (variant and
grouping pickers). All four share one owner: the width rule is in
`frontend/src/panelResize.ts` and the drag wiring is in
`components/ResizeHandle.tsx`. Each panel's width is remembered per viewer in
browser storage.

**Backend:** none. Reload the VS Code window so the rebuilt webview bundle loads.

**Frontend**
1. Hover the canvas sidebar's left border. The cursor should change to ↔ and a
   faint blue strip should show. Drag it left and right. The sidebar should
   follow the pointer, stop at about 240 px, and always leave the canvas at
   least 320 px.
2. Drag fast across the React Flow canvas. The resize should keep tracking
   and nodes should not pan or select.
3. Double-click the border. The sidebar should snap back to its quarter-window
   default.
4. Close and reopen the GUI tab. The width you dragged to should come back.
5. In Plot Studio, drag the controls rail's right border wider than 300 px and
   then 420 px. The text-size rows should go from one column to two. Collapse
   the rail with ❮: it should shrink to the toggle and the handle should
   disappear. Expand it with ❯: the dragged width should come back.
6. Drag the Saved-plots rail's left border. Collapse it with ❯: there should be
   no handle on the vertical label.
7. Open a variant or grouping DAG picker and drag its sidebar's left border.
   Letting go outside the dialog should NOT close the popup.
8. Click a handle and press ←/→. Each press should move the panel by 16 px.
9. In the webview devtools console, each drag should log
   `[panel] resized {panel, why, from, to}`.

---

## 0zzzzb. Faster figure arrows (one layout per figure) + click-to-drawn timing in scistack.log — added 2026-10-16

What changed: each ◀ ▶ step used to lay the figure out twice in matplotlib
(once in the auto text size search, then again for the preview's decisions,
at the same size and text). The search's layout is now reused, which saves
~0.4 s of a ~0.85 s step. Each step's click-to-drawn time now goes to
`scistack.log` too.

**Backend**
1. Reload the VS Code window so the backend edits load.
2. Open a Plot Studio figure with several iterated figures and auto text
   size. Press ▶. `scistack.log` should show
   `layout_decisions (...): kept the 12pt auto-size trial's layout (1 trial(s)); no second matplotlib layout`.
   There should be NO INFO `render_mpl` / `x tick labels` lines for that
   step (those are now DEBUG, inside the trial), and `layout_decisions TOTAL`
   should be about half what it was (~0.45 s instead of ~0.85 s on the
   CosmedData bar plot).
3. After the backend lines, one line should read
   `[client] Plot Studio figure_step figure N (<label>): T ms click->drawn = queued Q + round trip R + draw D (1 click(s))`.
   Q should be about 180 (the debounce), and R should be about the backend's
   time.
4. Click ▶ three times fast: one line with `(3 click(s))`, for the last
   figure only.

**Frontend**
1. The arrows should feel noticeably quicker. Each figure should look
   exactly as before: same text sizes, tick fitting, legend, brackets.
2. Save the figure. The file should match the preview, as before.
3. A fixed text size (Text → a typed size) still works. Its log shows no
   "kept the ... trial" line, because no search runs.

---

## 0zzzza. Variable node shows the current variant's count and its V-number — added 2026-10-16

What changed: a Variable node used to show every record of its type, all
variants pooled. It now shows the variant the Variants popup marks
**current**, its number (V1 = first saved), and what sets it apart. The
popup's card headers and `scidb variants X --cards` show the same V-number in
place of the old [1]/[2] position.

**Backend**
1. Open a pipeline. `scistack.log` should show
   `[pipeline] canvas_variants: N variable(s) in X ms` and
   `current_variants: ... (slowest <Var> Y ms)`. Note X: is the canvas
   noticeably slower than before?

**Frontend**
1. A variable with ONE variant: the node shows just `48 records`, as before.
2. Run a step with a new parameter value (e.g. low_hz 20 → 30) so the
   variable has two variants. With no pin, both are current: the node shows
   `V2 of 2 · 4 records` + `low_hz (…) = 30` + `+1 more current`. The tooltip
   lists V1 and gives the pooled total.
3. Right-click → Variants. Card headers read `V2` (top) and `V1`, and both
   chips say "current".
4. **Make current** on V1. The node changes to `★ V1 of 2 · …` with no
   "+1 more". A node downstream shows `☆ …`, and its tooltip says
   "via the pin on …".
5. Release the pin. The node goes back to step 2's text.
6. Change a function's code and re-run it. The old code version is replaced,
   so only the new one is current: `V2 of 2`, with no "+1 more".

---

## 0zzzz. Which webview bundle is running (scistack.log + SciStack output) — added 2026-10-16

What changed: every panel now reports which frontend bundle it loaded, and
which copy of the extension loaded it. Before this, a stale hand-built 0.1.0
extension hid Copy PNG under scistack-gui 0.1.37 and no log said so.

**Backend**
1. Open the **SciStack** output channel (View → Output → SciStack). The first
   line should read `SciStack extension <version> (<mode>) loaded from <path>`.
   On a Marketplace install, `<mode>` should be `Production` and `<path>`
   should be the `...\.vscode\extensions\scistack.scistack-gui-<version>` folder.
2. Open a pipeline, then a Plot Studio tab. The output channel should show one
   `[webview] pipeline view: bundle ...` line and one `[webview] plot view: bundle ...`
   line, each with a commit, a build time, the path, and `— match` (or `— skipped`
   with a reason for a dev build).
3. `scistack.log` should have the matching `[client] <view> view runs bundle ...`
   INFO lines.
4. Mismatch check (optional): run a dev-built extension whose `package.json`
   version you set by hand to an older release (e.g. `0.1.30`) against
   scistack-gui 0.1.37. Expect one VS Code warning ("webview bundle from release
   0.1.30 …"), shown once only, and a `[client] stale webview bundle` WARNING
   in `scistack.log`.

**Frontend**
1. Open **Developer: Open Webview Developer Tools** on a Plot tab. Its console
   should show `[SciStack] webview bundle {version, commit, built_at, target, view}`.

---

## 0zzzy. Data inventory collapses uniform blocks to "(all)" — added 2026-10-15

What changed: the 📋 Inventory table now shows one row per block of
combinations that all have the same status, with *(all)* (italic, grey) in
the deeper key columns. For example, a session missing at every minute is one
row with `minute=(all)`, and a subject with no data is one row with
`session=(all), minute=(all)`. A new "Collapse uniform blocks" checkbox
(on by default) turns this off.

Backend: reload the VS Code window.

1. Open 📋 Inventory. Set group to Within, and subject, session and minute
   to Cross. Leave Show on "Missing only".
2. Expect: a wholly missing session is one row with minute *(all)*. A
   partly missing session lists each missing minute. The counts line still
   counts combinations, not rows.
3. Switch to "All, with status". Expect: wholly present subjects are one
   green `present` row with session/minute *(all)*. A fully present group is
   one row with every Cross column *(all)*.
4. Untick "Collapse uniform blocks". Expect: one row per combination, the
   same as before this change.
5. Export CSV… with the box ticked, then again with it unticked. Expect: the
   CSV matches the table each time (it contains the `(all)` text when
   collapsed).

`scistack.log`: `[schema] schema_inventory … collapse=True -> N/N row(s) sent`
and, at DEBUG, `inventory_table: collapse rows A -> B (blocks collapsed from
key: {…})`.

---

## 0zzzx. Multi-variable plots default to current code — added 2026-10-15

What changed: in a plot with rows over two variables ("+ Add series"), a row
that names no code version now draws that variable's CURRENT records only. It
used to pool every version. A row can still pin its own variable to an older
version.

Backend: reload the VS Code window.

1. Open Plot Studio on a variable whose producing function has two versions
   (e.g. CosmedData after the `load_cbrace.m` edit). Add a second series for
   another variable at the same schema level.
2. Expect: the first row has no "pools 2 versions" tag and no "mixes" banner.
   Its points match the single-variable plot of the current version, and the
   row count is half what it was before this change.
3. On the first row, click Select and pick the OLD version (v1). Expect: that
   row draws v1. The other row is unchanged.

`scistack.log`: `stacked [...]: one CodeIsLatest flag ({…: 'CodeIsLatest',
…: 'no flag: all current'}), so rows naming no code draw current code`, and
`variant rows' effective selections: '…': source default {'CodeIsLatest':
True} …`.

---

## 0zzzw. Saved plots keep their code version; "Newer data exists" prompt; no false "mixes" banner — added 2026-10-15

What changed: saving a plot now records which code version drew it (the
function hash), even when only one version exists. Reopening after the code
changed shows that version and asks whether to switch to the latest. An empty
variant row now means "current code" everywhere, so the "… mixes v1 | v2"
banner no longer appears over a figure that draws only v2. A single variant is
no longer named in the figure title. Opening a saved plot no longer overwrites
the variable's stored Variants rows.

Backend: reload the VS Code window (backend edits). Bundles were rebuilt.

1. **Old plots (saved before this change).** Open `bar graph excl 2 subjects`
   on CosmedData. Expect: **no** "mixes v1 | v2" banner, no prompt, and a
   title that does not contain `Code:load_cbrace=v2` or `Variant=…`. The
   figure shows v2 data. (These plots recorded no version, so they open on
   latest.)
2. **New freeze.** Re-save that plot under a new name, e.g. `freeze test`.
   Edit `load_cbrace.m` trivially (add a comment), re-run `load_cbrace`.
   Open `freeze test` again. Expect: the figure still shows the **v2** data
   (the version it was saved with), its Variants row is tagged **SAVED
   VERSION**, and a dialog "Newer data exists for 'freeze test'" names
   `load_cbrace: this plot shows v2; v3 exists (N locations).`
3. Click **Keep saved version**. Expect: the dialog closes, the figure is
   unchanged, nothing is written (the saved-plot version number does not go
   up in the rail).
4. Reopen it and click **Switch to latest**. Expect: the figure redraws on v3,
   the rail shows the plot's version increased by one, and the row is tagged
   **FOLLOWS LATEST**. Edit and re-run `load_cbrace` once more, then reopen:
   **no** dialog, and the newest version is drawn.
5. **Variants rows untouched by Open.** Open a fresh (unsaved) Plot Studio
   tab on CosmedData. Its Variants rows should be whatever you last edited by
   hand, not the saved plot's frozen row.
6. **Single variant, no title.** Pin one version in the Variants popup and
   set `Variant` to Separate figures: the title has no `Variant=…`. Add a
   second row: each figure's title is `Variant=<row name>`.

`scistack.log` should show: on save `[saved_plot] froze code for 1 row(s) over N
record(s): {'0': {'load_cbrace': ['<hash>']}}`; on open `[saved_plot] … frozen
code -> {0: {'Code:load_cbrace': ['v2']}}; newer: ['row 0 load_cbrace ['v2'] <
['v3']']`; on every resolve `variant rows' effective selections: … frozen …`
(or `source default {'CodeIsLatest': True}` for an unfrozen row); on Yes
`… now follows latest code (version a -> b)`; and **no**
`intent_store … variant pin(s) stored` line from just opening a saved plot.

---

## 0zzzv. Show sample overlay fast with a between-subject innermost tick; sparse-field WARN — added 2026-10-15

What changed: the overlay's lone points (every point, when the innermost x
tick is `group`) are one scatter/trace per colour instead of one per
subject×bracket. matplotlib renders are serialised (no rcParams races).
`load_variable` reports fields that are not a number in every record.

Backend: reload the VS Code window (backend edits).

Frontend:
1. Open the C-Brace CosmedData bar plot (`bar graph excl 2 subjects`), Show
   sample = subject, colour = minute. Reorder groups so `group` is the
   innermost tick (`minute, group, session`).
2. It should redraw in a few seconds, not ~45 s. Points sit in the same bars,
   in the same colours as before; hovering a point still names its subject.
3. Drag the pane wider and narrower a few times: the last size wins, and the
   text sizes stay right (no plot drawn at another plot's font sizes).
4. Switch the field to `Dist_m`.

`scistack.log` should show: `drew N artist(s) … sample overlay R run(s) as A
artist(s)` with A far smaller than R; `render_mpl` timing with phases
(`marks`, `sample_overlay`, `legend_and_layout`, `x_labels`, …);
`RPC << plot_resolve OK (…ms) — slow` for any plot call over 1 s; possibly
`… waited …s for another figure's matplotlib layout`. At the first load of
CosmedData: `field coverage of CosmedData: …` and a WARN
`CosmedData.Dist_m holds a number in only 6 of 714 record(s) — … at group ∈ …,
subject ∈ …` naming where the distances are.

---

## 0zzzu. Data inventory: Cross / Within / Off per key — added 2026-10-15

**What changed:** in the 📋 Inventory popup each schema key's checkbox is now a
3-way control: **Cross** (every value expected at every combination; the old
"checked"), **Within** (the inventory runs separately for each value, e.g. a
study arm, crossing only the values found in that arm), or **Off** (the old
"unchecked"). With a Within key, one line per stratum appears under the
counts line.

**Backend**
1. Reload the VS Code window so it picks up the backend edit.
2. Optional cross-check with the GUI closed: `scidb inventory --within group`
   should print the same total and per-group lines as the popup.

**Frontend**
1. Open **📋 Inventory**. Every key reads **Cross** (highlighted), and the
   result matches what the popup showed before this change.
2. Set `group` (or another design key) to **Within**. The counts drop: a
   subject of one arm is no longer missing at the other arm's sessions. One
   sub-line per group appears, e.g. `group=CBrace: N combination(s): …`.
3. The `group` column is still in the table, in schema position; rows are
   grouped by group.
4. Set a key to **Off**: it leaves the table, as unchecking did before.
5. Set every key to Within or Off: *Make at least one schema key Cross.*
   shows, and ↻ Run and Export CSV… are disabled.
6. **Export CSV…** with a Within key: the CSV has the Within column and the
   same rows as the popup (all of them).
7. `grep schema_inventory scistack.log` shows `within=['group'] strata=2`.

---

## 0zzzt. Data inventory popup (📋 Inventory) — added 2026-10-15

**What changed:** a new **📋 Inventory** button in the header, next to
📁 Paths, opens a popup that lists the schema-key combinations with no data.
You check which keys to cross (all by default) and choose *Missing only* or
*All, with status*. Each combination is **present** (some row in the database,
at any depth), **missing**, or **excluded** (an active `exclude_schema` matches
it; excluded wins over present). **Export CSV…** writes the whole table.

**Backend**
1. Reload the VS Code window so it picks up the backend edit.
2. Optional cross-check in a terminal, with the GUI closed (it holds the
   database lock): `scidb inventory --all` (and `--keys subject,session`)
   should print the same counts as the popup.

**Frontend**
1. Click **📋 Inventory**. With every key checked and *Missing only*, the
   counts line shows `N combination(s): a present, b missing, c excluded`, and
   the table lists only the missing combinations (no status column).
2. Switch to *All, with status*. Every combination appears, with a status
   column coloured green (present), red (missing) or grey (excluded).
3. Uncheck the deepest key (e.g. `trial`). The counts shrink, and
   combinations that only have deeper rows now read **present**.
4. Set every key to Off: the table goes, *Make at least one schema key Cross.* shows,
   and ↻ Run and Export CSV… are disabled.
5. If a key with many values makes the table longer than 5,000 rows, a note
   says *Showing the first 5,000 of N rows*.
6. Exclude a subject. The GUI holds the database, so close it first, run
   `scidb exclude subject=S02 --reason test`, and reopen. Every S02 row now
   reads **excluded**, including ones that have data. Undo it the same way
   afterwards (`scidb include subject=S02 --reason test`).
7. **Export CSV…**: pick a path; the message says how many rows were written.
   Open the file: one column per checked key, plus `status` only in *All* mode.
8. `grep schema_inventory scistack.log` shows the keys, per-key value counts and
   the present/missing/excluded counts for each run.

---

## 0zzzs. Show missing levels (empty x ticks) — added 2026-10-15

**What changed:** when a figure has no data for an x level that the rest of
the plot has (e.g. one subject never ran a session, under Separate figures),
the figure now keeps an EMPTY tick for it by default, so the gap reads as
missing data. A new checkbox in **X tick labels**, *Show missing levels
(n: …)*, turns that off. The box only appears when the figure on screen is
missing something. Levels you filtered out never come back as empty ticks.

**Backend**
1. Reload the VS Code window so it picks up the backend edit.

**Frontend**
1. Open a bar or box plot with `session` on x and `subject` set to
   **Separate figures**. Pick a subject who is missing a session.
2. That subject's figure should show an empty tick for the missing session,
   in its declared place. The checkbox should read *Show missing levels (1:
   …)* and be ticked.
3. Untick it. The empty tick goes and the remaining marks get wider. Tick it
   again and the empty tick comes back.
4. Switch to a subject with every session: the checkbox is gone.
5. Filter that session out (Filters or the location picker): no subject's
   figure shows it, and the checkbox is gone.
6. Nested axis (two grouping layers, e.g. side inside session): the missing
   session keeps its bracket with empty leaves under it.
7. Save the figure, and export the code. Both should draw the same ticks as
   the preview, ticked and unticked.
8. `grep "no data in this figure" scistack.log` shows the missing levels and
   which way they were drawn.

---

## 0zzzr. Legend follows the `[schema_keys]` level order — added 2026-10-15

**What changed:** both legends (the Plot Studio preview and the saved figure)
now list colour levels in the order `scistack.toml`'s `[schema_keys]`
declares. Before, they were listed in the order they first appeared, panel by
panel, so a level missing from the first facet panel was listed late.

**Backend**
1. Declare an order that is not alphabetical, e.g. `session = ["BL", "POST", "FU"]`.
2. Reload the VS Code window so it picks up the backend edit.

**Frontend**
1. Open a plot coloured by `session` and faceted by something whose FIRST
   panel has no `BL` rows (or filter `BL` out of one subject or group).
2. The legend should read `BL, POST, FU`, whichever panel each level first
   appears in.
3. Save the figure. The PNG's legend should have the same order.
4. `grep "legend order" scistack.log` (DEBUG) shows the `preview legend order:`
   and `export legend order:` lists.

---

## 0zzzq. Figure arrows under rapid clicking + figure files named for their values — added 2026-10-15

**What changed:**
- **Arrows:** clicking ◀ ▶ quickly could leave the preview alternating
  between two neighbouring figures forever. A resolve answer that arrived after
  you had clicked on dragged the cursor back to the figure it was sent for. That
  queued a resolve for the old figure, and its answer dragged the cursor forward
  again. An answer now moves the cursor only if you are still on the figure it
  was sent for (`PlotStudio/figureCursor.ts`).
- **Save all figures:** files are named for the ITERATE values that pick each
  figure, for example `CosmedData_subject=S01.png`, instead of
  `CosmedData_v1.png`. The value is used only when it makes a short name (96
  characters or fewer). A Variant that spells out a constants dict still falls
  back to `_v{n}`, which is the 2026-09-22 path-length fix in §0o. The names are
  stable: the same figure with the same settings re-saves over its own file.
  Changed settings give `CosmedData_subject=S01_v2.png`. The manifest is
  unchanged in purpose.

**Backend:** reload the VS Code window (backend edit in `plot_service.py`).
Both frontend bundles are rebuilt.

**Steps:**
1. Open a plot with many figures (subject = ITERATE). Click ▶ as fast as you
   can about ten times, then stop. The panel should settle on the figure the
   counter shows, with no flicker afterwards. Do the same with ◀ and with the
   keyboard arrows. `scistack.log` / the webview console may show
   `figure_answer_superseded` lines. Those are expected.
2. **Save all figures** into an empty folder. The files should be named
   `<variable>_subject=<value>.png`, plus `<variable>.figures.json`.
3. Save again without changes. The same files should be overwritten, and no
   `_v2` should appear.
4. Change a setting and save again. `…_subject=<value>_v2.png` should appear
   beside the originals, which must be untouched.
5. Save into a folder that already holds old `<variable>_v1.png` files from
   before this change. Those files should be left alone, and the new ones
   should get readable names.
6. If you have a plot that iterates over Variant, save it. Short variant
   labels should give named files. A variant whose label is a long config
   should still give `_v{n}`, with a `numbering it instead` INFO line in
   `scistack.log`.

---

## 0zzzp. Custom plot kinds: Plot Studio on a `plot_` node — added 2026-10-14

**What changed:** right-click a `plot_` function node ▸ **📈 Open in Plot
Studio**. Your own function draws the figure, and the node's input edges bind
its inputs. A function with an `ax` parameter draws one panel per call, so
every Plot Studio setting applies. Without `ax` it returns a whole matplotlib
or plotly figure, and only the data settings and the size apply. The Plot type
grid shows only the function. Below it are the call level, one "as table"
checkbox per input, the refusal reason if there is one, and notes (for
example "filename: not wired on the canvas; passed None"). Export code, Add to
pipeline, Save data, Show sample, Compare and Difference bars are off for
these figures, each with its reason. Docs: docs/claude/custom-plot-kinds.md.

**Backend**
1. Reload the VS Code window (backend edits). Both frontend bundles and the
   extension are already rebuilt.
2. In a project file, add for example:
   ```python
   def plot_two(steps, mass, filename, ax, context=None):
       for _, row in steps.iterrows():
           ax.plot([context.x(row)], [row["StepLength"]], "o")
   ```
   Wire a trial-level variable to `steps` and a subject-level one to `mass`.

**Frontend**
1. Right-click the `plot_two` node: **Open in Plot Studio** appears (not on
   other function nodes). A tab named `Plot — plot_two` opens.
2. The figure is a PNG of exactly what Save writes. `scistack.log`:
   `[custom] plot_two: panel-level, layout from steps …` and
   `[custom] preview: … PNG … (N call(s), …s in the function)`.
3. Facet by session: one call per panel, and the ticks, legend and text sizes
   behave as for a built-in kind. Fit pane / Export size redraw at that size.
4. Untick "as table" for `mass` with subject collapsed: the reason appears
   in the caution colour ("mass is passed as a value …"), and the figure shows
   that message. Make subject "Separate figures": it draws, and `mass` is a
   number.
5. Make the function raise: the figure area shows `plot_two raised …`, and
   the traceback is in scistack.log.
6. A function without `ax` that returns `plotly.graph_objects.Figure`: the
   preview is an interactive plotly figure. Save image needs kaleido
   (`pip install 'scistackplot[plotly-export]'`). Without it the save says so.
7. Save a plot in the Saved plots rail, close the tab, reopen from the node:
   it is listed under the function, not under the variable.

---

## 0zzzo. One-dial auto text size + Proportions grid — added 2026-10-14

**What changed:** auto text no longer sizes each element on its own. One
reference size is searched; every element is reference × its ratio (title
1.44, axis/legend titles 1.2, the rest 1.0), held inside its own floor and
ceiling. One failing rule anywhere steps ALL text down together. New rules:
numeric x/y tick labels must not collide, every panel keeps ≥ 3 y tick labels
(and numeric x), a y title may not be taller than its panel. The preview now
copies the export's numeric x ticks. A fixed Font uses the same ratios (so a
fixed-Font plot's titles are now 1.2× / 1.44×, not 1.0× / 1.2×). Text section
has a **Proportions** grid (Ratio / Floor / Ceiling / Drawn per element).

**Backend**
1. Reload the VS Code window (backend edits). Bundles already rebuilt.

**Frontend**
1. Plot Studio, one panel at 8 × 6 in, Font empty: under the size boxes the
   line should read `Reference 12 pt of 8–12 (the top)`. `scistack.log`:
   `auto text size: print at 8.00 x 6.00 in: reference 12pt … (at the top); … 1 layout(s)`.
2. A 2 × 3 grid of 5 panels (facet by a 5-level factor) at 8 × 6 in, then at
   13.06 × 8.89 in: the larger canvas never shows a smaller reference, and the
   line names the rule that failed one step up (e.g. `one step larger: panel
   (1,0) shows 2 y tick label(s)`). All text should shrink together: the axis
   titles stay visibly ~1.2× the tick labels.
3. Proportions: set Title Ratio to 2. The title grows; nothing else changes.
   Set X ticks Ceiling to 9: the Drawn cell shows `9 · ceiling` in the caution
   colour, the other elements keep their sizes. Clear it: back to the ratio.
4. Proportions Reset clears every ratio/floor/ceiling; the size-box Reset does
   not touch them.
5. Save the plot, reopen it: the proportions are still set and the plot does
   not read as modified. Make a preset from it and apply it to another
   variable: the proportions travel.
6. A scatter with wide x numbers (e.g. 250000) on a narrow figure: the
   preview's x tick numbers match the saved PNG's, and none overlap.

---

## 0zzzn. MATLAB node stays green after edit + run; preview y text; full-size y ticks — added 2026-10-14

**What changed:** (1) one owner for a MATLAB function's hash
(`scimatlab.source_hash`, SHA-256 of the file's raw bytes), used by MATLAB and
the GUI; the GUI re-checks the `.m` on disk at state check and when it builds a
run command (`matlab_registry.current_matlab_function`). (2) Auto text size
measures only drawn tick labels. (3) The preview copies the export's y tick
values and y title distance.

**Backend**
1. Reload the VS Code window (backend edits) and reinstall scimatlab in the
   venv MATLAB uses.

**Frontend**
1. On a MATLAB loader node (C-Brace `load_cbrace`) that has already run, edit
   the `.m` file (add a comment) and save. Do **not** press Refresh.
2. Run the node. When it finishes, the node and its output variable should be
   **green**. In `scistack.log`: `[source_hash] load_cbrace: building its MATLAB
   command from … a run should record hash X` and, from MATLAB,
   `[source_hash] load_cbrace: run hashes … -> X (…)` with the SAME X. Before
   the run, a line `changed on disk since the last scan` should appear.
3. Edit the file again without running: after the next canvas refresh the node
   should turn red with
   "the function's source has changed since it last ran".
4. Plot Studio, CosmedData, one panel (8 × 6 in): the auto text line in
   `scistack.log` should show `y_ticks=12` (no "runs …in off the canvas").
5. Facet by session with per-panel y scales (scope includes session), 2 × 3
   grid: no panel's y numbers or y title should touch the panel on its left
   in the preview, and the preview's y numbers should match the saved PNG's.

---

## 0zzzm. A graduated node without a saved position stays on its canvas — added 2026-10-09

Fix in `domain/scope_filter.resolve_scope_view`: an edge naming a placement
in this canvas places that node here. Reload the VS Code window.

1. In a project where `RawSignal` (or any variable) has already run, add a
   source-defined pipeline to your code:
   `Pipeline("edge check")` plus one `for_each` step reading that variable.
   Refresh. The new submodule **shows the variable node** wired into the
   step. It used to show only the step, with the edge pointing at nothing.
2. Drag that variable node somewhere and reload the window: it stays where
   you put it.
3. On the root canvas, a node that was already positioned keeps its position
   when a twin of it graduates.
4. `scistack.log`: `[scope_filter] <scope>: placed by their drawn edges ...` on
   the first view. `... edge(s) point at a node not on this canvas` should
   NOT appear; if it does, that line names the edge.

---

## 0zzzl. ✓ verify: your re-run vs the exporter — added 2026-10-09

New: **✓ verify** in the tab strip (beside ⇧ export project). Reload the
VS Code window.

1. **Exact (archive):** in project A run a small pipeline and export it
   (history, no data). Import it into B. Re-run the same pipeline in B on
   the same raw files. ✓ verify → Verify: "Everything reproduced", with a
   count of reproduced records and "exact comparison".
2. **A different raw file:** change one subject's raw file in B and re-run.
   Verify shows "Differences found", one first divergence naming that
   subject's raw variable, and the downstream records as differs
   downstream.
3. **Edited function:** change a function body in B (same result) and
   re-run. Verify lists "code changed: <fn>".
4. **Tolerance:** export A WITH data. Import into C with history declined.
   Re-run in C, then verify with the bundle path in "Against". It says
   "values compared within rtol=…". Identical inputs come back as
   reproduced; a tiny numeric change comes back as within tolerance.
5. **Nothing to compare:** in a project imported with data (history live),
   Verify with "Against" blank explains to verify against the bundle
   instead.
6. Terminal: `scidb verify --json` (or `scistack verify`). Exit code 0
   when everything reproduced, 2 otherwise.

---

## 0zzzk. Install on import; the wheelhouse — added 2026-10-09

New:
- the export popover has a third checkbox, **Wheelhouse** (off by default);
- the import's trust prompt offers **Trust, Install and Open**.

Reload the VS Code window. Test in a **virtual environment**; a system
Python is never installed into.

1. **Export with a wheelhouse** from a project that lists a library you
   installed from a folder (`pip install -e`). `scistack.log` shows
   `[environment] wheel for <lib>: building from its source`.
   `scistack bundle-info` lists a `wheelhouse` section.
2. **Import into a fresh venv** where the library and one dependency are
   missing. Choose **Trust, Install and Open**.
   - A progress notification, then "installed …" listing the library (from
     the wheelhouse) and the dependency.
   - The project opens and the library's functions are found.
3. **Conflict:** in a venv where a dependency is installed at a DIFFERENT
   version than a missing package needs, import again with install. The
   warning says "install stopped" and lists the conflict. `pip list` shows
   the environment unchanged, and the project still opens.
4. **Trust and Open** (without install) opens without installing.
   `scistack install <folder>` later does the same check and install from
   the terminal (it asks to trust; `--yes` skips the question).
5. Terminal: `scistack import X.sciproject --trust` installs after the
   import; `--trust --no-install` does not. `scistack library build DIR`
   writes `DIR/dist/*.whl`.

---

## 0zzzj. Make my own copy of a library — added 2026-10-08

New: a ✎ on each library in Submodules → Libraries. The read-only refusal
message now names it. Both frontend bundles are rebuilt; reload the VS Code
window.

1. With a library from §0zzzh/§0zzzi placed on your canvas, press **✎** on
   the library and confirm. The yellow line reports the files copied and
   which pipelines are editable now.
2. **Files:**
   - `src/<your package>/<lib>/` holds the library's Python, with its
     imports of `<lib>` now `<your package>.<lib>`;
   - `matlab/+<lib>/` holds its MATLAB files;
   - `scistack.toml` no longer lists it under `packages`, and has
     `copied_libraries = ["<lib>"]`.
3. **Names unchanged:** the canvas still shows `<lib>.fn`, and nodes that
   had run still show as run (history current).
4. **Editable:** inside the (former) library pipeline, add a node, change a
   setting, rename it. All work now.
5. The library row is gone from Libraries. Pressing ✎ again is impossible;
   `scistack library copy <lib>` says it is not a library of this project.
6. `scistack.log`: `[library_copy] <lib> copied into ...`.

---

## 0zzzi. Share a submodule as a library — added 2026-10-08

New: a ⇪ button on each submodule row, plus placing a library pipeline now
offers to declare the Parameters / PathInputs it needs. Both frontend
bundles are rebuilt; reload the VS Code window.

1. **Share:** on a submodule that uses one Python function, one MATLAB
   function (one that calls another of your MATLAB functions), a Parameter
   and a PathInput, press **⇪**.
   - The suggested name comes from the submodule's name; the folder is
     beside the project.
   - Press Share. The report lists the functions as `lib.fn`, the defaults
     shipped (your Parameter and PathInput), dependencies and warnings, and
     ends with a `pip install -e` command.
2. **Look at the folder:**
   - `src/<lib>/` holds your Python module(s) with imports of your package
     rewritten to `<lib>.`;
   - `matlab/+<lib>/` holds both `.m` files, with the helper call written
     `<lib>.helper(` and the `function` line unchanged;
   - `pipelines/<name>.json` and `scistack_entities.toml` (Parameter value,
     PathInput template WITHOUT your root folder, `[library] schema_keys`).
3. **Refusals:** sharing into a non-empty folder, or with a name like
   `json`, shows an error and writes nothing.
4. **Use it elsewhere:** in a second project, run the install command, then
   Libraries → **+** → the library name. Drag its pipeline onto the canvas.
   You are asked to declare the Parameter and PathInput from the library's
   defaults. Say yes: they appear in the sidebar, and the PathInput has no
   root folder yet (set yours).
5. Terminal: `scistack library create --from-submodule NAME --into DIR
   [--name LIB]` produces the same folder.
6. `scistack.log`: `[library_share] shared ...` with counts and
   `[library_service] placement_check ...`.

---

## 0zzzh. Libraries: list, place read-only, re-sync — added 2026-10-08

New: a **Libraries** group at the bottom of the Submodules category, and
MATLAB `+package` folders are now discovered (`+gait/lowpass.m` is
`gait.lowpass`). Both frontend bundles are rebuilt; reload the VS Code
window.

Backend setup (until Stage 10b can generate one):
- Make a test library by hand: a folder `libsrc/gaitlib/` containing
  `__init__.py`, `scistack_entities.toml` (`variables = [...]`, then
  `[library]` / `schema_keys = ["subject"]`), and
  `pipelines/preprocessing.json`.
- For the JSON, export a submodule with today's pipeline JSON export, or ask
  Claude for a snippet that writes one with `scidb.project.library.make_document`.
- Run `pip install -e libsrc` (or put `libsrc` on PYTHONPATH).

1. **Add:** Submodules → Libraries → **+** → `gaitlib`. The library
   appears with a 🔒 row per shipped pipeline. A name that is not installed
   shows the yellow install hint. `scistack.toml` gains
   `packages = ["gaitlib"]`.
2. **Place:** drag the 🔒 row onto the canvas. If the library's schema keys
   differ from yours, a confirm names the keys you do not have.
3. **Read-only:** click the row to look inside. Try adding a node there,
   changing a node's settings, deleting a node, drawing an edge, renaming
   the pipeline. Each is refused with "comes from the library 'gaitlib' and
   is read-only… Make my own copy". Moving nodes still works.
4. **Binding:** on the main canvas, editing the placed node's binding works.
5. **Upgrade:** add a node to the library's JSON, then press Refresh. The
   library's canvas shows it, and the placement on main is unchanged.
   `scistack.log`: `[library_service] re-synced gaitlib/preprocessing` with
   old → new hash.
6. **MATLAB:** put `matlab/+gaitlib/lowpass.m` in the library. After
   Refresh, the function palette lists `gaitlib.lowpass`. A run command
   shows `@gaitlib.lowpass` and the addpath block has the library's
   `matlab` folder.
7. **Remove:** the × on the library. Its pipelines stay on your canvases.
8. Terminal: `scistack library list`, `scistack library add NAME`,
   `scistack library remove NAME`.

---

## 0zzzg. Whole-project export + "Import Project Bundle…" — added 2026-10-08

New: an **⇧ export project** button in the tab strip (beside ⇩ import), and a
VS Code command **SciStack: Import Project Bundle…**. Both frontend bundles
and the extension are rebuilt; reload the VS Code window.

1. **Export dialog:** click ⇧ export project. Two checkboxes: *History*
   (ticked) and *Data* (unticked). These defaults come from Python
   (`ExportOptions`); `scistack export --help` shows the same two with the
   same defaults.
2. Click **Export…**: a save dialog filtered to `.sciproject`, suggesting
   `<database name>.sciproject`. Save. The popover shows the path and size.
   `scistack.log`: `[bundles] export_project_bundle -> ...` and `[bundle]
   export ...` lines.
3. Untick History and tick Data, then Export: an error says data needs its
   history (nothing written).
4. **Import:** Command Palette → *SciStack: Import Project Bundle…*. Pick the
   file, then a parent folder and a new folder name (the package name is
   suggested). Schema: the exporter's keys are pre-filled.
   - Keep them, and for each PathInput pick *Choose my folder…*, then
     *Import history*.
   - A progress notification appears, then a Markdown report opens. It shows
     the folder, the history outcome (archived, if the bundle had no data),
     the sections and anything to review.
5. **Trust prompt:** a modal says opening runs the bundle's code. *Trust and
   Open* adds the folder to the workspace and opens the new project in its
   own tab: same tabs, nodes, settings, notes. Cancel leaves it closed.
6. **Another schema:** import again into a new folder and rename a key
   (e.g. `subject` → `participant`). You are asked which of your keys each
   missing exporter key is, or to drop it. The report lists the renames and
   flagged settings. Node levels and exclusions use the new key.
7. **Refusals:** import into the folder from step 4 again: an error says
   import makes a NEW project. Open a non-bundle file: an error names the
   file.
8. Terminal (same code): `scistack bundle-info X.sciproject`, `scistack import
   X.sciproject --into /tmp/t --schema subject --path-root RAW=/data`, then
   `scistack import ... --check-code` (asks to trust; `--trust` skips the
   question) lists canvas nodes whose code is missing.
9. The SciStack output channel logs the exact `python -m
   scistack_gui.bundle_cli ...` command lines and exit codes.

---

## 0zzzf. Export/import carries settings, notes; duplicate unchanged — added 2026-10-08

Export/import and duplicate/paste now share one copy mechanism
(`services/canvas_snapshot.py`). Export documents are format 2; an old
(format 1) JSON file is refused with a message. No frontend change; reload
the VS Code window to load the backend.

1. **Duplicate still works:** duplicate a hypothesis tab that has RUN nodes
   with settings (a schema level, an excluded subject, run options). The copy
   shows the same nodes, positions (+40/+40), edges and the same settings
   on each node. Hidden edges stay hidden in the copy.
2. **Paste still works:** copy two connected nodes, paste elsewhere: they land
   at the paste point, keep their relative layout and the edge between them.
3. **Export → import into another project:** in project A, give a node that
   has already run a setting (e.g. exclude subject S02) and a sidebar note on
   its variable. Export the tab. In project B (different folder), import the
   JSON. The imported node has the same setting, the variable's note
   appears in B, and positions match A's.
4. **A note already in B is kept:** give B its own note on the same item
   before importing; after import B's note is unchanged.
5. **Old export file:** importing a JSON exported before today shows an error
   naming `format_version` (nothing is created).
6. `scistack.log`: lines `[canvas_snapshot] capture ...` and `[canvas_snapshot]
   apply -> ...` with counts of nodes, statements, edges.

---

## 0zzze. One config file (scistack.toml), project creation = `init` — added 2026-10-08

Config lives only in `scistack.toml`; `pyproject.toml` is packaging only.
Creating a database now makes the folder a SciStack project (package layout).
uv is gone. Both frontend bundles are rebuilt; reload the VS Code window.

Backend steps: none beyond the reload. Terminal checks are at the end.

1. **Create from VS Code** in an EMPTY folder `gait_test`: new database,
   schema keys `subject`. Expect in the folder: `pyproject.toml`,
   `scistack.toml`, `.gitignore`, `src/gait_test/__init__.py`,
   `src/gait_test/scistack_entities.toml`, the `.duckdb`. `scistack.log` has
   `[project] init_project: root=... package=gait_test` and `created ...` lines.
2. In that project, create a Variable and a PathInput from the sidebar "+".
   They land in `src/gait_test/scistack_entities.toml`.
3. **Packaged project is editable now:** open a project that has a
   `pyproject.toml`. The 📁 Paths popup shows the EDITABLE path list (no
   "Packaged project — edit by hand" text). Add a path; `scistack.toml`
   changes, and `pyproject.toml` is byte-for-byte unchanged (`git diff`).
4. **Unknown keys survive:** add `db = "x.duckdb"` and `my_flag = true` to
   `scistack.toml` by hand, then add/remove a path, set an alias and a colour
   in Plot Studio. Both keys are still in the file afterwards.
5. **Opening never scaffolds:** open an existing database in a folder of loose
   scripts with no `pyproject.toml`. No `pyproject.toml` or `src/<name>/` appears.
6. **Browser wizard** (`scistack-gui` standalone): the "Entities file" field
   starts blank; creating with it blank puts the file in `src/<folder>/`.
7. No startup dialog about `uv` or a lockfile appears anywhere.
8. Terminal: `scistack init` in a new folder lists `created ...` lines; run it
   again and every line is `kept ...`. `scistack init --schema-keys subject`
   also creates `<name>.duckdb`. `scistack project new` no longer exists.

---

## 0zzzd. No user identity anywhere — added 2026-10-08

SciStack no longer records who ran, saved, pinned, deleted or excluded
anything (D-2026-10-08-1). Both frontend bundles are rebuilt.

Backend: reload the VS Code window so the edited scidb is loaded. To prove
the old variable is ignored, set `SCIDB_USER_ID=alice` in the environment
VS Code starts from first.

1. Run a function, then open its output variable's **Variants** popup. Each
   run line reads `<run id> <timestamp>` with optional `· <run options>` /
   `· where ...`, and **no "by ..."**.
2. Pin a variant, then open the pin/deletion history in the popup. It reads
   `pinned <time>: <selection> — "<reason>"`, with no "by". The same goes for a
   deletion line (`deleted <time>: ...`).
3. Terminal: `scidb runs` has no `user` column; `scidb trace <Var>` shows
   `saved <time>` with no "by"; `scidb pins --history` and `scidb tombstones`
   have no `by` column; `scidb exclusions` has no `by` column.
4. On an OLD database (made before today), all of the above still works.
   The old columns are still in the file but are ignored.

---

## 0zzzc. Extension / scistack-gui version check on startup — added 2026-10-07

The extension now compares its own version with the installed `scistack-gui`
Python package's on every server start. A locally built extension is `0.0.0`
(never warns), so to see the warning, use a Marketplace build or temporarily
set `"version"` in `extension/package.json` to e.g. `0.1.29` and rebuild.

1. Open a database (**SciStack: Open Pipeline**). In the **SciStack** Output
   Channel, after "Server ready", there should be a line
   `Versions: extension X, scistack-gui Y — match|skipped (...)|mismatch`.
2. With an editable install (`scistack-gui` reports `0.1.30.devN`), it should
   say `skipped (scistack-gui ... is a dev build)` and show no notification.
3. With the extension version set to something else than the installed
   package: a yellow warning appears naming both versions and the
   `pip install scistack-gui==<extension version>` fix. Open a second
   database: the warning does NOT appear again (once per window).
4. **Plot CSV File** from the Explorer (plot-only server) should log the same
   Versions line.

---

## 0zzzb. Automatic text size: each element as big as it fits, Print / Slide band — added 2026-10-06

**What changed:** a new plot's text sizes itself (`docs/claude/plot-text-and-labels.md`,
"Automatic size"). With **Font (pt)** empty, every empty text box is chosen
by Python as large as the figure lays it out cleanly, element by element.
A long x title shrinks only the x title, never the y ticks. A new
**Print / Slide** select beside Font picks the band (8–12 pt / 14–28 pt at the
saved size). Typing a Font number brings back the old fixed behaviour.

**Backend:**
- Reload the VS Code window to load the backend. Both frontend bundles are
  rebuilt.
- scistack.log shows one INFO per figure:
  `auto text size: print band at W x H in: x_ticks=9.5 (x ticks rotate 45°), y_ticks=12, …; N layout(s) in M ms`.
  Note the ms: that is the extra cost per preview resize. Please report it.
- With `SCIDB_LOG_LEVEL=DEBUG`, every trial layout appears as
  `auto text size layout k: …`, and its own lines are prefixed
  `[auto-size trial …] WARN: …` at DEBUG. No trial WARN should appear at WARN.

**Frontend (Plot Studio, own tab):**
1. Open a **new** plot of a scalar variable with a nested x axis (e.g.
   session × group). Font shows `auto · N`. Every box below shows
   `auto · N`. Hover Font: it says how many layouts it took and what limited
   each element.
2. Drag the pane narrower (Fit pane), or set W to 3.5 in. The x tick sizes go
   down, but the y tick size stays put unless something on the y side limits
   it. Hover X ticks: "Auto: the next size up fails (x ticks rotate 45°)".
3. Give the plot a very long X label (Labels section). Only **X label**
   shrinks; Y ticks and X ticks keep their sizes.
4. Switch the select to **Slide** at 13.33 × 7.5 in. All text grows (to up
   to 28 pt). Switch back to **Print**: it returns.
5. Type 14 in Font. The select greys out and every placeholder becomes the
   old derived sizes (14, 16.8, 11.7…). Clear Font: auto again.
6. Save the figure and open the PNG: the text sizes match the preview's
   placeholders. Export code: the generated function starts with a
   `# text sizes: auto, chosen by scistackplot…` comment and its
   `rc_context` carries the same numbers.
7. A saved plot from before today opens at its stored 14 pt (fixed, not auto).
8. Save the auto plot as a preset (Slide selected) and apply it to another
   variable. Font stays empty (auto), the select still says Slide, and the
   chosen sizes are the ones that fit THIS variable's labels, not copies of
   the first plot's. A preset saved with Font = 12 applies Font = 12.

---

## 0zzz. Plot presets: save settings without the data, apply to another variable — added 2026-10-06

**What changed:** Plot Studio's right-hand column has a **Presets** section
under Saved plots (`docs/claude/plot-presets.md`). "Save settings as
preset…" keeps everything except the variable, its variants, the title, the
y label and the y limits. Clicking a preset applies it to the open plot.

**Backend:**
- Reload the VS Code window to load the backend. Both frontend bundles are
  rebuilt; no build is needed.
- scistack.log should show `[preset] template made from <var>: ...` on save,
  `[preset] applied '<name>' to <var>: N note(s), kind ...` on apply, and
  one `[apply_preset]`/`[reconcile]` WARN per note.

**Frontend (Plot Studio, own tab):**
1. Open a scalar variable (e.g. StepLength). Set roles, kind = box, a figure
   size, text sizes, a colour, a title "Length" and a y max. Click **Save
   settings as preset…**, name it "Session box". It lists as "made on
   StepLength (scalar)".
2. Open another scalar variable (e.g. StepWidth) and type a title "Width".
   Click "Session box". The figure takes the preset's kind, roles, size and
   colours. **The title stays "Width"** and the y axis autoscales (the y max
   was not carried). The banner says `Applied "Session box".`
3. Press Cmd/Ctrl+Z (outside a text field). The settings from before the
   apply come back in one step.
4. Open a 1-D variable. "Session box" shows ⚠ with a tooltip explaining the
   shape differs. Apply it: it still draws (box of per-cell values). Expand
   **Details** to see any notes.
5. Open a variable at a coarser level (e.g. subject-level). Apply the preset.
   The banner counts the settings "not in this variable's data". Details
   names `roles.session` etc. The figure still draws.
6. Save another preset under the name "Session box": you are asked whether
   to add a version to it. Rename and remove (✕) a preset. Remove says it is
   hidden, not deleted.
7. Open a saved plot, apply a preset, then click Save. The saved plot gets a
   new version with the preset's settings.
8. A CSV plot shows no Presets section (no database).

**You should see:** the Variants section unchanged by applying a preset
(the variant pins are the variable's own).

---

## 0zzy. Undo / redo on the canvas and in Plot Studio — added 2026-10-03

**What changed:** Cmd/Ctrl+Z, Cmd/Ctrl+Shift+Z and Ctrl+Y, plus ↶/↷ buttons,
undo and redo every document edit (`docs/claude/undo-redo.md`). The canvas page
has one stack. Each Plot Studio has its own.

**Backend:**
- Reload the VS Code window to load the backend. Both frontend bundles are
  rebuilt; no build is needed.
- scistack.log should show one `[history] history_record id=... method=... rows=N
  files=M snapshot_ms=a+b` line per edit, and `[history] undo id=... -> ok` per
  undo. **Note the `snapshot_ms` values on the Aim 2 project:** they are the
  per-edit cost of undo and have not been measured on real data.

**Frontend (canvas):**
1. **Keys reach the webview.** Drag a node, then press Cmd+Z with the canvas
   focused (click empty canvas first). The node goes back. Shift+Cmd+Z moves
   it again. *If nothing happens but the ↶ button works, the key never
   reached the webview: tell Claude (the fallback is a VS Code keybinding).*
2. **Drop = one step.** Drag a function from the sidebar onto the canvas.
   One Cmd+Z removes it completely; one redo brings it back at the same
   place, with the same node id (check its wiring survives a refresh).
3. **Connect / disconnect.** Draw an edge, undo, redo. Delete an edge, undo:
   it is back.
4. **Delete a node with edges.** Select a node with edges and press
   Backspace. One Cmd+Z restores the node AND its edges.
5. **Sidebar edits.** Untick a value on a Parameter node, rename a hypothesis tab,
   create a Parameter. Each one undoes, and the Parameter's line is removed
   from the entities file. Redo puts the line back.
6. **Text fields keep their own undo.** Type in a node's name field and press
   Cmd+Z: the TEXT is undone. The canvas is unchanged.
7. **Conflict.** Create a Parameter, then edit the entities file by hand in
   VS Code and save. Cmd+Z on the canvas shows "Cannot undo "add parameter"
   — it was changed since: …entities…" next to ↶/↷, and the file keeps your
   hand edit.
8. **Restart.** Make an edit, reload the window, then press ↶. Nothing is
   offered, because history does not survive a restart.

**Frontend (Plot Studio, own tab):**
1. Change the kind, a role and a colour. Cmd+Z undoes them one at a time, and
   the figure redraws after each one.
2. Type a title. One Cmd+Z, pressed outside the field, removes the whole
   title, not one letter at a time.
3. Edit a project alias (Labels → project). Cmd+Z restores `scistack.toml`
   and the figure redraws with the old label.
4. With the canvas's Plot Studio modal open (browser build), Cmd+Z undoes
   the PLOT, not the canvas.
5. Saving a plot is not undoable. The saved-plots rail is unchanged by
   Cmd+Z.

**You should see:** the ↶/↷ tooltips name the step ("Undo: connect (⌘Z)").
Nothing undoes a run, a variant Delete, or an export.

---

## 0zzx. Unified edge model (branch `refactor/unified-edge-model`) — added 2026-10-01

**What changed:** one edge id per connection, one view every reader uses, one port per argument
(`docs/claude/edge-model.md`). Merged to main on 2026-10-03 (a2bb8682).

**Backend:**
- On main: pull if testing from the Windows clone, then reload the VS Code window and restart MATLAB.
- Both frontend bundles are rebuilt; no build is needed.

**Frontend:**
1. **Your existing hides survive.** On the Aim 2 project, `calculateSymmetryOneVector`'s
   old `GAITRiteLoaded -> v` edge should still be hidden, and `v` fed only by `GaitRiteLoaded_UA`.
   (A hidden OUTPUT edge from before may reappear once: hide it again.)
2. **Parameter port.** `formulaNum` connects to an ordinary `formulaNum` port, the same kind as `v`.
   scistack.log shows `[edge_view] stored edge manual__a118jj ... targets the retired port 'param__formulaNum'`.
   That is expected; the connection stays visible through history.
3. **Delete and redraw.** Delete the `formulaNum` edge: the node shows disconnected and Run says why.
   Redraw it: `put_edge: reconnecting hidden DB-derived edge ... unhiding`, and the node runs.
4. **Hypothesis tab.** Duplicate `main`, delete an input edge on a node in the copy, then run that
   node from `main`. It runs normally.
5. **Run.** `calculateSymmetryOneVector` and `loadGaitRiteOneFile` run and save as before.

**You should see:** every run logs `[edge_view] <caller>: scope=..., N drawn of M stored manual
edge(s), K hidden edge id(s)`. The canvas build and the run report the same counts for `main`.

---

## 0zzw. A rewired node stops drawing its old PathInput; hiding a history edge never reddens it — added 2026-10-01

**What changed:** PathInput edges and the disconnected check follow a node's current
wiring (`group_call_sites_by_wiring`, `hidden_wirings(is_current=...)`).

**Backend:** restart the GUI.

**Frontend:**
1. On a PathInput-fed node that has run (e.g. `loadGaitRiteOneFile`), draw a
   different PathInput onto the same port and Run.
2. After the refresh, only the new PathInput edge goes into that port. The old
   PathInput node is still on the canvas, unconnected.
3. `calculateSymmetryOneVector`: its old `GAITRiteLoaded -> v` edge is hidden.
   Delete your drawn `GaitRiteLoaded_UA -> v` edge, then redraw it. The node should
   not turn red because of the hidden history edge alone.

**You should see:** in scistack.log, `PathInput edge(s) come only from a node's history
wiring and are not drawn: ['<old> -> fn__loadGaitRiteOneFile__....gaitRitePath']`.

---

## 0zzv. A run whose results cannot be saved is reported as failed — added 2026-10-01

**What changed:** `scidb.OutputSaveError` is raised when an output's save fails. Before,
the GaitRiteSymmetry run computed 420 results, saved 0, and was reported `done`.

**Backend:** restart the GUI and MATLAB.

**Frontend:** run `calculateSymmetryOneVector` again. Its save still fails because
GaitRiteSymmetry has no A_*/U_* columns.

**You should see:** the run marked failed in the Runs console, with a message naming
`GaitRiteSymmetry: 420 record(s) not saved (ColumnSetChangedError: GaitRiteSymmetry
already stores 450 record(s) with a different set of data columns ...)`, listing the
new A_*/U_* and missing L_*/R_* columns and the two fixes: a new variable, or delete
the existing records and run again. Also check that the message is readable in the
Runs console, not cut off.
In scistack.log: `[batch_save] calculateSymmetryOneVector: 1 output(s) NOT saved; the run fails`
and a `[matlab_watch] ... verdict=` other than `done`.

---

## 0zzu. A MATLAB run records a declared Parameter value as declared — added 2026-10-01

**What changed:** MATLAB passes a declared `formulaNum = 6` as `6.0`. scidb now
records the declared `6` (`scidb.project.entities.declared_spelling`). Before, history said
`6.0` and the node showed two "6" rows.

**Backend:** restart the GUI and MATLAB so the new scidb/scimatlab code loads.

**Frontend:**
1. On `formulaNum`, keep one declared value `6`. The old "6 · 450 rec history" row
   stays; it is the 09-29 `6.0` records, which are not migrated.
2. Run `calculateSymmetryOneVector`.

**You should see:** in `scistack.log`, `[parameter] formulaNum (argument 'formulaNum'):
recording the declared value 6 (int) for the passed 6.0 (float)`. After the run, the
new records are counted on the declared `6` row, not on a third row.
(This run currently fails to SAVE because of the GaitRiteSymmetry column mismatch,
which is a separate open issue, so check the log line first.)

---

## 0zzt. A disconnected input stays disconnected after reconnecting a different variable — added 2026-10-01

**What changed:** a stored hand-drawn edge whose history twin is hidden no longer binds or claims an output, in the canvas index AND in edge resolution (`visible_manual_edges`; the first fix missed edge resolution, so the run still failed)
its variable (`graph_builder.manual_edge_is_hidden`). Before, disconnecting
`GAITRiteLoaded -> calculateSymmetryOneVector.v` and drawing `GaitRiteLoaded_UA -> v`
bound `v` to both. The MATLAB Run then failed with "more than one candidate producer
type" and nothing ran.

**Backend:** restart the GUI so the new code loads.

**Frontend:**
1. Open the Aim 2 project. `calculateSymmetryOneVector.v` should show only the
   `GaitRiteLoaded_UA` edge.
2. Click Run on `calculateSymmetryOneVector`.

**You should see:** the MATLAB run starts. In `scistack.log`:
- one INFO line `stored manual edge(s) are hidden and bind nothing ... twin
  e__GAITRiteLoaded__calculateSymmetryOneVector__... hidden`
- `run-state propagation follows ... {'v': 'GaitRiteLoaded_UA'}`, a bare string, not a list
- no `generate_matlab_command FAILED`

Also: hide an input edge on a history node without drawing a replacement. The
node should show as disconnected (before, a stale twin could hide that).

Also (Parameter edge on a rewired node): the `formulaNum -> calculateSymmetryOneVector`
edge now stays on the canvas after you draw it. You have three stored copies from
earlier attempts (`manual__vdw6ip`, `manual__aitsva`, `manual__zg1466`); they draw
on top of each other. scistack.log shows `1 Parameter edge(s) come only from a node's
history wiring and are not drawn`.

---

## 0zzs. Two iteration levels are two variants; unnamed plots show only current data; per-location delete — added 2026-10-01

**What changed:** the schema keys a call iterates are now part of its identity
(`docs/claude/iteration-level-identity.md`). A loader run per subject and the same
loader run once are two variants instead of one. A plot with no variant rows draws only
current records. The Variants popup can delete the record(s) at one location. Both
bundles were rebuilt.

**Backend:** your existing database will NOT open for runs (there is no migration; the
`_invocation` table gained a column). Start a fresh database and re-run the pipeline.
`scistack.log`'s `configure_database` line now shows the interpreter path,
e.g. `python=3.11.9 (/path/to/venv/bin/python)`.

**Frontend**
1. Run the `pandas.read_csv` → `DemographicsTable` node once with the level set to
   **subject**, then once with **no level** (one call).
2. Right-click `DemographicsTable` → **🧬 Variants…**: two cards, told apart by
   `run options of pandas.read_csv = distribute=false, level=subject` vs
   `… level=(one call)`. The per-subject one reads "replaced by a newer run".
3. Plot one subject (e.g. SS23) of `DemographicsTable`: one value per column, not 17.
   `scistack.log` has `variant selection: no variant rows — the source default … keeps N of
   M row(s)`.
4. Expand the old card → **Locations** → open `subject SS02`, click 🗑 on its leaf →
   the dialog names "at subject SS02" and plans only that record → delete it.
5. Re-run the node at the SAME level with "skip computed" (Run all): it should skip.
6. After the one-call re-run, the `DemographicsTable` variable node turns **green**,
   even though the hidden phantom `pandas.read_csv` node (`…4b9cac03…`) is still in
   history. `scistack.log` has `[run_state] left 1 hidden call site(s) out of the cascade`.
7. Only ONE `GaitRiteLoaded_UA` node: the hand-placed one folded into the history node at
   the hand-placed position, and its edge to `calculateSymmetryOneVector` came with it.
   `scistack.log` has `merge_manual_nodes: graduating …__k7huza onto the already-placed …`.

**Expect:** each level a card, the NEWEST (most recently saved) card at the top and the
oldest at the bottom; superseded data never drawn by default; per-location
delete leaves the rest of the card.

---

## 0zzr. Variants popup: cards, Make current, Delete, before-run pin question — added 2026-09-30

**What changed:** right-click a Variable node → **🧬 Variants…** now opens one popup
of collapsible cards, one per full-chain variant. It replaces the 🔍 Provenance and
🧬 Variants header buttons and panels, which are gone. Plan:
`.claude/plan-variants-popup.md`; rules: `docs/claude/variant-pins-and-deletion.md`.
Both bundles were rebuilt.

**Backend:** none. To make something to look at, run a function under two settings
(e.g. a Parameter with two values) so its output variable has two variants, and
ideally a downstream step after it. Terminal checks: `scidb variants <Var> --cards`
prints the same cards; `scidb pins` and `scidb tombstones` show what the popup did.

**Frontend**
1. Right-click the output Variable → **🧬 Variants…**. You should see one card per
   variant, with only the settings that differ in each header (e.g. `low_hz (bandpass)
   = 20`), plus record/location counts and last saved.
2. Expand a card. **What defines it** lists every setting. **Upstream pipeline** is a
   small read-only graph from the raw inputs to this variable, with each step's
   settings (code version, constants and the Parameter they came from, run options).
   **Locations** is a tree (subject ▸ session …) with counts. **Runs** lists the runs.
3. **Make current** on one card → reason dialog → confirm. The card gets a gold
   **★ current (pinned)** badge and a gold border; the others read "not the default".
   Open a DOWNSTREAM variable's popup: the card built from the pinned variant reads
   **☆ current (via an upstream pin)**.
4. Check that nothing is hidden: in Plot Studio, a variant row naming the other
   variant still plots it.
5. **Release pin** → back to every current variant flowing. The **History** link at the
   bottom lists the pin, with its reason and release.
6. **Delete…** on a card: the dialog lists the records per variable ("computed from it"
   for downstream ones) and the locations where nothing would be left. The button
   stays disabled until you type a reason. If the card's setting came from a canvas
   Parameter that still lists it, an "Also remove <value> from the <Parameter>
   Parameter" checkbox appears. Ticking it re-plans, possibly including other variables.
7. Confirm the delete: the card disappears and History shows the deletion. With the
   checkbox ticked, the Parameter's value is also gone from its declaration.
8. With a pin in place, click **Run** on the function node that writes that variable.
   A "Pinned variable" dialog should appear with **Cancel**, **Move pin to the new
   output** and **Keep pin**. Try **Move**: after the run succeeds, the newest card is
   now the pinned one. Do the same through **Run all** (the plan dialog's ▶ Run).

**Expect:** no 🔍 Provenance / 🧬 Variants buttons in the header; Escape closes the
popup; refusals (e.g. a reason left empty, or a database that changed since the delete
plan) appear in red in place, not as a crash. `scistack.log` has `[variants]`, `[default]`,
`variant_pins:` and `delete_plan:` / `delete_variant:` lines for each action.

---

## 0zzq. Variable sidebar no longer lists per-record schema locations — added 2026-09-30

**What changed:** the **Records** table (one row per record, showing its schema key
values) has been removed from the sidebar that opens when you click a Variable node.
Only the frontend changed (`VariableSettingsPanel.tsx`). Both bundles were rebuilt.

**Frontend:** click any Variable node on the canvas.

**Expect:** the sidebar shows the variable name, **Plot** (quick plot + Open Plot
Studio) and **Variants** (variant / code / record count), and nothing below that.
There should be no table of subject/session/... values.

---

## 0zzp. A MATLAB run works in a freshly started MATLAB — added 2026-09-28

**What changed:** the generated script's start marker (`scidb.run_marker('begin', …)`)
now adds scimatlab's MATLAB dir to the path itself, and is wrapped in try/catch.
It used to fail on line 6 with `Unable to resolve the name 'scidb.run_marker'`
whenever MATLAB had not yet run a SciStack script this session.

**Backend:** quit MATLAB completely and start it again (or run `restoredefaultpath`).

**Frontend:** run a MATLAB function node (e.g. `calculateSymmetryOneVector`) from the GUI.

**Expect:** no "Unable to resolve" error; the script gets past the preamble; the node
resolves to success/failure (not "unknown"). `scistack.log` shows
`[run_marker] begin marker for <run_id>: adds its writer's dir first: …`.

---

## 0zzo. A rewired output keeps its node; multi-output nodes run — added 2026-09-29

**What changed:** a node's call site can hold several output types, either
after its output was rewired or because the function returns several values.
Before, the canvas and the Run button hashed that call site differently, so
the next canvas build created a phantom node whose Run found no targets. Now
one owner (`scidb.provenance.graph.split_call_site_outputs`) splits the outputs by
what each Run wrote together. Plan: `.claude/plan-multi-output-call-site-wiring.md`.

**Backend**
1. Stroke-R01-Aim-2 already has a phantom node,
   `fn__pandas.read_csv__4b9cac03…`. Hide it on the canvas. It will not be
   removed automatically.
2. Refresh the canvas. `scistack.log` should show
   `[graph_builder] call site pandas.read_csv/f64b61f0… split into 3 wiring(s)`
   (the third comes from the phantom's claim). It should not show
   `minted … for wiring`.

**Frontend**
3. The original `read_csv` node should draw `DemographicsTable` as its output.
   `Demographics` should appear only as a history row in its variants.
4. Click that node's Run. The log should show `claims 1 wiring(s)
   {'7ade34e9ef0a9bdf': ['DemographicsTable']}` and then a real run. There
   should be no `matches none of the … candidate variant(s)` line.
5. If you have a function that returns two values: run it from its node with
   two output edges drawn, then refresh. It should stay as one node, and its
   Run should find both outputs.

---

## 0zzn. A one-call loader re-runs as one call (recorded level narrowed) — added 2026-09-29

**What changed:** a function that ran as ONE call and whose returned table was
split into one record per `subject` used to re-run once per subject, with each
run reading the whole CSV. Now the level taken from history is never finer
than what the function's inputs carry. Plan:
`.claude/plan-recorded-level-from-iteration.md`.

**Backend**
1. Stroke-R01-Aim-2: `pandas.read_csv` ← `DemographicsPath` → `DemographicsTable`,
   with no Schema Level set on the node.
2. Run it. `scistack.log` should show
   `[schema-level] recorded level ['subject'] narrowed to nothing: one call`,
   then `for_each(pandas.read_csv) — 1 iteration`, then
   `discriminated by unpinned schema key(s) ['subject'] — spreading rows`.
   There should be no `schema key column(s) ['subject'] that the combination
   already pins` warning.

**Frontend**
3. Open the node's settings panel. The automatic level should read "one call",
   with the rule "the level it last ran at, narrowed to the keys its inputs carry".
4. Hide the 18 stale whole-table `DemographicsTable` records from run n1irqety.
5. In Plot Studio, group `GAITRiteLoaded` by `DemographicsTable.Intervention Group`.
   All three groups should appear, and the log should have no "taking the
   first" or "holds one level" warning.

---

## 0zzm. Hiding a node never changes other nodes; rewiring a run node runs as drawn — added 2026-09-28

**What changed:** deleting (hiding) a PathInput node used to allocate a
phantom copy of the function node it fed. The original dropped off the canvas,
edges drawn afterwards landed on the phantom, and Run said *"No pipeline
history or output connections found"*. Hiding any node now leaves every other
node alone. A PathInput edge or an output edge drawn onto a node that has
already run is now what its Run uses. Plan
`.claude/plan-hidden-pathinput-identity.md`, doc
`docs/claude/hidden-path-input-identity.md`.

**Backend**
1. Python only, no frontend rebuild. Pull in the GUI clone and restart the GUI.
2. Run `tests/test_hidden_path_input_identity.py` first.
3. **Your Stroke-R01-Aim-2 database:** the phantom `fn__pandas.read_csv__cdb48…`
   should disappear and `…rlw90w` should return. Redraw its edges on
   `rlw90w`. There's no migration.

**Frontend**
1. On a function node that has run from a PathInput (e.g. `pandas.read_csv`
   from `DemographicsPath`), delete the PathInput node. The function node
   stays where it was, keeps its position, and no second copy appears.
2. Create a new PathInput and drag it onto the same input handle. Draw an
   edge from the function node to a different output variable.
3. Press Run on the function node. It runs (it doesn't say "No pipeline
   history"), reads the new file, and saves into the new variable. Afterwards
   there is still ONE function node.
4. `scistack.log` should NOT contain `[node_identity] … match nothing in history`
   (that WARN means a hide leaked into identity again). It should contain
   `manual edge(s) override {'filepath_or_buffer': 'PathInput …'}` and
   `overriding DB output types … with manual wiring`.
5. Hide a Parameter, an input variable, an output variable and another
   function node in turn. No other node changes id or position, and nothing
   except the hidden node leaves the canvas.
6. (Added 2026-09-29) Drag a NEW function node in by hand, wire it, and run
   it. After the refresh, `scistack.log` shows `re-keyed function node
   fn__…__<6 chars> -> fn__…__<16 hex>`. The node stays exactly where it was,
   with its edges. Drawing a new output edge on it and pressing Run then runs
   (on Stroke-R01-Aim-2, `read_csv` → `DemographicsTable`).

---

## 0zzl. Appearance > Colours: pin mark colours per level (plot or project) — added 2026-09-27

**What changed:** there is a new **Colours** section under Labels, in the
Appearance group. It has one row per level of whatever colours the marks (the
colour layer, and the Show sample colour key when there is one). A figure with
no colour layer gets one **Marks** row instead. Each row has:

- a swatch that shows the colour actually drawn and opens the native colour
  picker;
- a text box for `#rrggbb`, `rgb(r, g, b)` or a colour name, applied on Enter
  or when you leave the box;
- **↑ project** / **✕ project** buttons, as in Labels.

Project colours go to `[colors]` in scistack.toml. Plan
`.claude/plan-custom-mark-colors.md`, doc `docs/claude/plot-colors.md`.

**Backend**
1. Python and frontend both changed. Both vite targets were rebuilt in the
   session. Pull in the GUI clone and restart the GUI (reload the VS Code
   window for the extension).
2. Run the pytest commands from the plan first.

**Frontend**
1. Open a bar plot coloured by session. Appearance > **Colours** lists
   *colour · session* with "▸ N levels". Expand it. Every swatch matches its
   bar, and each empty box's placeholder reads `#…… (palette)`.
2. Click the first level's swatch and drag in the picker. The swatch follows
   the drag, and the bar recolours about ¼ s after you stop, not on every
   step. **No other bar changes colour.**
3. Type `rgb(0, 0, 0)` in the second level's box and press Enter. That bar
   turns black. Type `nonsense` and press Enter. The bar keeps its previous
   colour, and scistack.log has a WARN `colours: the plot's session … is
   ignored`.
4. Click **↑ project** on the first level. The box empties, the placeholder
   reads `#…… (project)`, and scistack.toml now has
   `[colors.session]` with that level in `#rrggbb`. Open a second plot
   coloured by session: it has the same colour.
5. **✕ project** removes the entry from scistack.toml, and the bar goes back
   to its palette colour.
6. Remove the colour layer (Colour = none). The section shows one **Marks**
   row. Pick a colour: every bar takes it. **↑ project** writes
   `[colors] default = "#……"`.
7. Turn on Statistics > Show sample (subject) with "Colour points by"
   subject. A second block, *sample colour · subject*, appears. Pinning a
   subject recolours its points and lines.
8. Save the plot and reopen it: the plot's own pins come back, and the plot
   is not marked "● modified".
9. Export to Python (plot_ step) and run it. The exported figure has the same
   colours as the preview.
10. Light and dark studio: the swatches show the data colour in both.
11. A CSV plot has no project buttons.

---

## 0zzk. Copy PNG works in the webview (CSP `img-src blob:`) — added 2026-09-27

**What changed:** Copy PNG (§0zzb) failed in the VS Code webview with
`Could not copy: undefined` / scistack.log `render error in Plot Studio copy_png:
(no message)`. Plotly.toImage loads the figure's SVG into an `<img>` from a
`blob:` URL, and the webview CSP allowed only `data:` images, so the load was
refused and Plotly rejected with a bare Event. The CSP now has ONE owner,
`extension/src/webviewCsp.ts` (DAG and plot tabs both use it), with
`img-src … data: blob:`. A failed copy now names the step and what was thrown,
e.g. `render (Plotly.toImage) failed: Event "error" on <img> src=blob:…`.

**Backend**
1. Reload the VS Code window (or reinstall the extension) so the new
   `dist/extension.js` and webview bundle load. The CSP is set when a tab is
   created, so close and reopen any open plot tabs.

**Frontend**
1. Do the §0zzb steps, in both a plot tab and the DAG window's Plot Studio.
   The notice should say `Copied … px PNG (300 dpi)`.
2. If it still fails, the notice and scistack.log should now name the step
   (`render (Plotly.toImage)` or `clipboard write`). Send that line.

---

## 0zzj. Structure > Compare: difference / % change from a reference level — added 2026-09-27

**What changed:** a new **Compare** section under Structure, after
Grouping. Mode (Off / Difference / % change), Layer (a grouping layer), and
Reference (one of its levels). The reference level sits at 0. It is paired
(each subject against its own reference) when the sample recurs across the
layer, which is the same rule Show sample uses to join points. Otherwise each
value is compared with the reference's centre. The y title changes, and
dropped units are listed. Plan `.claude/plan-compare-to-reference.md`, doc
`docs/claude/compare-to-reference.md`.

**Backend**
1. Python and frontend both changed. Both vite targets were rebuilt in the
   session. Pull in the GUI clone and restart the GUI.
2. Run the pytest commands from the plan first:
   `pytest scistackplot/tests/test_compare.py scistackplot/tests/test_compare_export.py -q`.

**Frontend**
1. Open a bar plot: session grouped, subject collapsed (trial collapsed if you
   have trials). Structure > **Compare** shows Mode = Off.
2. Choose **Difference**. Layer = session and Reference = the first session
   appear. The first session's bar is at 0 with no error bar. The note says
   *Paired — each unit against its own reference. Each subject has a value
   at every session.* The y title reads *Δ <measure> (from session <level>)*.
   The Structure group's closed summary ends with *vs session <level> (Δ)*.
3. Choose **% change**. The bars become percentages and the y title reads
   *<measure>, % change from session <level>*.
4. Change Reference to another session. That session drops to 0 and the
   others are relative to it.
5. Turn on Statistics > Show sample (subject). Each subject's line starts at 0
   on the reference tick. With trials shown, the trials sit around their
   subject's point.
6. Add a difference bar that ends on the reference tick. It is placed like
   any other bar.
7. Mode = Off: the raw values come back. Mode = Difference again: the same
   layer and reference are restored.
8. Move subject from Collapse to Separate panels (trial now the sample). The
   note changes to *Per summary…*, and the reference bar has an error bar
   around 0.
9. Filter out one subject's reference session (Data > Schema keys). A line
   *Dropped 1 (no reference value): subject=…* appears, and scistack.log has
   a WARN `compare (sample): dropped 1 unit(s)…`.
10. Turn on Appearance > Y axis log (if offered). The section says *Not
    applied: A log y axis cannot show…*, and the raw values are drawn.
11. Save data (CSV): the depth picker's header and the file's value column read *Δ <measure> (from session <level>)* (or *<measure>, % change from …*), and the values are the compared ones. Mode = Off: the column is the plain measure name again. Export code: the
    exported figure has the same bars and the same y title.
12. A 1-D line plot with session as colour: each session's curve is its
    pointwise difference from the reference session.

## 0zzi. Statistics > Difference bars: mark two groups as different — added 2026-09-27

**What changed:** a new **Difference bars** section under Statistics (bar,
box, violin, strip, scatter and spaghetti plots). **+ Add difference bar**,
then click two marks in the preview: a bar, a box, or any of its "Show sample"
points picks that tick. A bar with a label ("*") is drawn over the pair,
above everything in between, and the y axis grows to hold it. Each bar in
the list has an editable label and ✕. Text size: Appearance > Text >
**Differences**. Plan `.claude/plan-difference-bars.md`, doc
`docs/claude/difference-bars.md`.

**Backend**
1. Python and frontend both changed. Rebuild both vite targets (done in the
   session), pull in the GUI clone, restart the GUI.

**Frontend**
1. Open Plot Studio on a bar plot with a Group factor of 3+ levels (e.g.
   session), one collapsed key (e.g. subject), and a Facet factor. Open
   Statistics: **Difference bars** is the last section, with a Panel dropdown.
2. Click **+ Add difference bar**. The prompt says *Click a mark: the first
   end…*. Hover over a bar: a light band covers that tick's whole column in
   that panel only. Turn on Show sample and hover a sample point: the same
   band (the point's tick).
3. Click the first bar: its band stays, stronger; the prompt names it. Click
   another tick's bar in the same panel: a bar with "*" appears over the two,
   clear of both marks AND any taller mark between them; the list shows
   *pre ↔ post* (the ticks' names). The band disappears.
4. Add two more bars that share a tick (pre–post, post–follow) and one that
   spans both (pre–follow). They stack on separate levels; the wide one arches
   over the short ones; no line, leg or "*" touches another or a mark; the
   top of the axis rose just enough (look at the Y axis readout).
5. Type "**" and "n.s." into labels: the preview redraws with them. Set
   Appearance > Text > Differences to 20: the labels grow and the bars
   re-stack to fit them.
6. Press Esc (or Cancel) during picking: picking stops, no bar added. Click a
   tick then a tick in a DIFFERENT panel: picking restarts from that panel.
7. Type Y axis Max below the top bar: that bar disappears and the list says
   *Does not fit under the Max you set*. Clear Max: it comes back.
8. Separate figures (◀ ▶) with "Same limits everywhere": add bars in one
   figure; step to a figure without bars — its axis top matches the first
   figure's (the ranges stay in sync). In the list's panel dropdown the other
   figure's bars are under *In other figures (N)*.
9. Switch the kind to box, violin and strip: the bars stay clear of whiskers,
   outlier points and jittered points. Log y: still clear.
10. Dark mode: bars and labels are drawn in the screen's text colour; a saved
   image (light) draws them black.
11. **Export code**, run it: the file has the same bars at the same places
   (the code says the positions were fitted to this data).
12. `scistack.log`: `difference bars [..]: N resolved`, `difference bars placed:`
   with the top before → after, and the `[Plot Studio] difference_bar_pick` /
   `difference_bar_added` console lines.

---

## 0zzh. Appearance > Panels: one panel's own y range and y title — added 2026-09-27

**What changed:** a new **Panels** section under Appearance, shown only when
the figure has two or more faceted panels. It has:
- **Y titles:** *every panel* / *first column only*. On a faceted figure the
  y title is the panel's name (its facet values).
- **Panel** dropdown. A dot marks panels that have their own settings.
  Settings for panels not in this figure are listed under *Not in this figure*.
- **Min / Max:** that panel's own range. An empty box shows the value drawn,
  greyed.
- **Y title:** replaces the facet text. An empty box means the facet text.
- **Show:** *follow Y titles* / *show* / *hide*. Text you typed is kept while
  the title is hidden.
- **Clear this panel.**

A setting names its panel by facet values, so it applies to that panel in
every separate figure (the ◀ ▶ fan-out). Hiding titles gives their room back to
the panels. Code export draws the same panels as the preview.

**Backend**
1. Python and frontend both changed. Rebuild both vite targets (done in the
   session), pull in the GUI clone, restart the GUI.

**Frontend**
1. Open Plot Studio on a figure with one Facet factor of 3+ levels (e.g. EMG
   muscles) and a separate-figures factor (e.g. subject). Open Appearance: the
   **Panels** section sits under **Y axis**.
2. Pick one panel and type Max = a value well above its data. Only that panel
   rescales. Every panel now shows its own tick numbers, and the note *Panels
   now have different scales…* appears. Step ◀ ▶ through the figures: the same
   panel keeps that Max in each.
3. Type only Min on another panel. Its top stays computed. The empty Max box
   shows the drawn value, greyed.
4. Type a Y title, e.g. `Soleus (µV)`. Only that panel's title changes. Set
   Show = hide: the title disappears. Set Show = follow: your text comes back.
5. Set **Y titles: first column only** in a 1-row grid (fixed shared range, no
   Min/Max). The inner titles disappear and the **gaps between columns
   shrink**. Switch back to *every panel*: the gaps return to exactly their
   old width. Set one inner panel's Show = show: its title returns even with
   the toggle on.
6. Hiding one inner title while another inner title still shows does NOT
   shrink the gap. This is expected: titles are rotated, so each one needs the
   same width.
7. Filter a panel's level out (Filters). Its setting moves to *Not in this
   figure*. Clear removes it; filtering the level back in restores it if not
   cleared.
8. Export code and run it: panel ranges and titles match the preview.
9. Save the plot, reopen it: the settings are restored.
10. `scistack.log`: INFO `panel overrides [subject=01]: N applied (…), N not in
    this figure` per figure. On export, INFO `export panel overrides: N
    limit(s), N title(s) baked in`. DEBUG `y titles hidden: …` next to
    `panel text reach`. Webview console: `[Plot Studio] panel_overrides_set`.

---

## 0zzg. Side-by-side panels: the right panel's y title clears the left panel — added 2026-09-27

**What changed:** the preview spaced its panels by fixed fractions of the
figure (6% of the width between columns, 9% of the height between rows). Text
has a fixed size in pixels, so on a narrow figure the right panel's y title and
tick numbers ran into the left panel. The overlap was worst when the panels have
different y scales, because then the right panel keeps its own numbers. The
saved file now measures how far every panel's text reaches outside its axes,
and the preview sizes its margins and gaps from that measurement. The saved file
also logs a WARN if one panel's text runs into its neighbour.

**Backend**
1. Python only. Restart the GUI.

**Frontend**
1. Open Plot Studio on a figure with two panels side by side (one Facet factor
   with two levels) whose y scales differ (y-limit scope includes the facet
   factor, so each panel has its own numbers).
2. Shrink the export width to about 4 in. The right panel's y title and
   numbers should sit in the gap between the panels, never over the left panel.
3. Try **Preview at: Fit pane** and drag the pane narrower. The result should
   be the same.
4. Wrapped grid (3 facet levels, 2 columns) with a nested x axis and ticks at
   90°: the top-right panel's labels and brackets should stay above the
   bottom-left panel.
5. `scistack.log` (DEBUG) should show `preview frame from the export's text reach
   (left …pt (margin) / …pt (between columns) …)`. A WARN `the column gap needs
   …px but only …px fits` means the figure is too small for its labels.

---

## 0zzf. Rotated x tick labels push the bracket rows down — added 2026-09-27

**What changed:** on a nested x axis (two or more Grouping layers), the preview
placed the bracket rows (the group labels and their grey rules under the ticks)
at a fixed fraction of the figure. When the tick labels were rotated to 45 or
90 degrees they got much taller, and the brackets were drawn on top of them.
The preview now hangs the brackets in pixels below the tick labels' measured
bottom, using the same measurement as the saved file. The bottom margin grows
to fit them. The saved file already measured this, so it should look unchanged.

**Backend**
1. Rebuild nothing (Python only). Restart the GUI so it picks up the
   `scistackplot` change.

**Frontend**
1. Open Plot Studio on a variable with two Grouping layers (e.g. session and
   group), so the x axis shows tick labels plus one bracket row.
2. Set the tick rotation to 0°, then 45°, then 90°. At each angle, the bracket
   labels and rules should sit just below the lowest point of the tick labels,
   never overlapping them, and nothing should be cut off at the bottom.
3. Repeat with **Preview at: Fit pane** and resize the pane.
4. Give the axis a stated x title. It should sit below the bracket rows at
   every angle.
5. Save the figure. The PNG's brackets should sit where the preview put them.
6. `scistack.log` (DEBUG) should show `preview x brackets from the export:
   tick labels reach …pt below the axes`, with a larger number at 90° than at 0°.

**Update:** the gap between panel rows is now sized from the measured labels too (see 0zzg).

---

## 0zze. Structure > Combine: a combined factor replaces its source — added 2026-09-26

**What changed:** "+ Group levels of…" left Structure > Grouping and became
its own section, **Structure > Combine**, above Grouping. A combine
(stim1–3 → STIM, sham → SHAM) now **replaces** its source everywhere a role
is chosen: in Grouping and Factors the row's name is a dropdown
(`condition` / `Stim (combined)`), and switching it moves the role, the
grouping position and the colour. The replaced source is always collapsed
(each combined level is the average of its source levels) and is visible
only in Statistics (Summary note, Show sample). Combine rows are one line
when collapsed and only one opens at a time. The editor is bucket-first:
pick a bucket, click levels, shift-click for a range. This also fixes the odd
x ticks (a bucket nested INSIDE its own source). Plan:
`.claude/plot-studio-combine-section.md`.

**Backend steps:** none. `scistack.log` shows `combine 'X' replaces 'Y' (depth
1 -> 0.5): N level(s) -> [...]` when a combine applies. The webview console
(Developer Tools) shows `[combine] add / slot / editor mount|unmount` lines.

**Frontend steps:**
1. Open a scalar variable with a condition-like key. Structure > Combine >
   **+ Combine levels of…** > the key. A row opens expanded, one bucket per
   level; the figure is unchanged.
2. **+ Add bucket**, rename it STIM (Enter), then click two levels: they move
   into STIM and their own one-level buckets disappear. Shift-click a third
   level after the first: the whole range joins STIM.
3. Clear a level (click it while STIM is the target): it turns dashed and the
   note says it is dropped. Tick **Keep the rest as** `other`: it reappears.
4. Click the row's header: it collapses to `▸ name ← source · N → M`. Edit
   something elsewhere (kind, a role): it stays collapsed. Open another combine:
   the first closes.
5. Grouping: the combined factor sits where the source was, its name a
   dropdown. The x ticks show only the combined levels — never the source's
   levels inside brackets. Tag it as the colour.
6. Switch the dropdown back to the source: the source returns with the same
   role, grouping position and colour, and every level (dropped ones too).
   The Combine row shows **use**; click it to switch back.
7. Add a second combine of the same source: the dropdown offers all three;
   only one is ever in use.
8. ✕ on the in-use combine: the source comes back in its slot.
9. Bar with subject collapsed: STIM's bar = the mean over subjects of each
   subject's mean over the STIM conditions (Summary note mentions the source).
10. Save plot data / export code: the exported figure matches the preview.

---

## 0zzd. Lock aspect checkbox; Custom is a readout — added 2026-09-26

**What changed:** a **Lock aspect** checkbox in the figure toolbar, after W/H.
Locked (the default, remembered per viewer): changing W moves H and changing H
moves W, keeping the current ratio, even a custom one. Unlocked: W and H move
independently. The Appearance > Size > Aspect dropdown now only SAYS what the
size is; "Custom" appears greyed when the size matches no preset and can no
longer be picked. Picking a ratio always keeps W and sets H.

**Backend steps:** none (frontend only; both bundles rebuilt).

**Frontend steps:**
1. Open a plot, Preview at Export size, Aspect 4:3, Lock aspect ticked.
   ▲ on W: H follows and Aspect stays 4:3. Type H = 3: W becomes 4.
2. Untick Lock aspect. Type H = 5 with W = 8: W stays 8, Aspect reads
   **Custom** (greyed).
3. Tick Lock aspect again. ▲ on W: H follows at 8:5 (1.6); Aspect stays Custom.
4. Untick Lock, make a custom size, then pick **16:9**: W stays the same and
   H becomes W × 9/16.
5. Open the Aspect dropdown: Custom cannot be selected.
6. Reload the panel: the checkbox keeps its state.
7. Webview devtools console: `[Plot Studio] figure_resized` on each W/H edit
   (with `locked`), `[Plot Studio] aspect_picked` on a ratio pick.

## 0zzc. Figure size in the toolbar, ▲▼ steppers, Fit pane default, 1 × 1 grid — added 2026-09-26

**What changed:** Width and Height moved from Appearance > Size to the figure
toolbar, beside **Preview at**, with a unit dropdown (in / mm / px; px = the
saved raster at 200 dpi). Switching the unit converts the boxes and changes
nothing in the plot. "saves as X × Y in" and "Use this size" are gone.
**Preview at** now defaults to **Fit pane**, and the boxes then show the pane's
size — which is also what Save / Export code / Add to pipeline write. Editing
W or H (or Aspect) in Fit pane fixes that size and switches to Export size.
Font, every text size, Line/Sample weight, W and H have ▲▼ arrows (also
ArrowUp/ArrowDown in the box): 1 pt; 0.1×; 0.1 in / 1 mm / 10 px. An empty
text-size box steps from the size it is drawn at. With one panel (no Separate
panels factor, or only one level between them) the grid is 1 × 1 whatever
N rows/cols say; the Layout boxes show a locked 1 and the slots are hidden.

**Backend steps:** `scistackplot/src/scistackplot/reduce.py` (`plan_layout`)
changed — restart the GUI backend. Run
`cd /workspace/scistackplot && pytest tests/test_render.py -k "one_panel or stale_pins"`.

**Frontend steps:**
1. Open a new plot. Preview at reads **Fit pane**; W and H show the pane's
   size. Resize the panel: the numbers follow.
2. Save image in Fit pane. The file's size matches the numbers shown (in px
   mode, the PNG's pixel size equals W × H exactly). The webview devtools console
   logs `[Plot Studio] save_size` with the mode and size.
3. Click ▲ on W in Fit pane. Preview at switches to **Export size**, W goes up
   by one step, H follows when Lock aspect is ticked (see 0zzd).
4. Switch the unit to mm, then px, then in: the boxes convert (8 in = 203.2 mm
   = 1600 px) and the figure does not re-render.
5. Appearance > Text: ▲ on an empty "auto · 11.7" box gives 12, not 1.
   ▲▼ on Font moves every empty size. ArrowUp in a focused box also steps.
6. Appearance > Marks: ▲▼ on Sample weight steps 0.1; landing on 1 clears it.
7. Appearance > Size shows only Aspect.
8. Structure: give one factor Separate panels, pin N rows = 2, N columns = 3.
   Then filter to one level of it: the boxes show a greyed, locked 1 × 1 and
   the figure is ONE plot (no empty cells). Remove the filter: 2 × 3 is back.
9. Set every factor off Separate panels with those pins still in the spec:
   one plot, no empty cells.

## 0zzb. Copy the figure to the clipboard as a PNG — added 2026-09-26

**What changed:** a **Copy PNG** button next to Save image in the Plot Studio
figure toolbar. It copies the PREVIEW (Plotly, in the webview, instant) in
light colours even in dark mode, at 300 dpi at the figure's export size
(1 pt = 1 px x 300/72), capped at 8192 px a side / 40 MP. A pane-filling
preview (no export size) is copied at its on-screen size x 300/72. The rule
lives in `PlotStudio/copyImage.ts`; the Plotly/clipboard call is in
`clipboardPng.ts`.

**Backend**
1. Nothing to run. A failed copy goes to `scistack.log` as a client error with
   `where = Plot Studio copy_png` and the figure index and size.

**Frontend**
1. Open any plot, click **Copy PNG**. The notice should say e.g.
   `Copied 2400 × 1800 px PNG (300 dpi)` for an 8 x 6 in figure.
2. Paste into Keynote/PowerPoint/Word/Preview (⌘V, or File > New from
   Clipboard in Preview). It should be sharp when zoomed in. Expect it to paste
   LARGE (Chromium drops the dpi tag, so apps read 72/96 dpi); scale it down.
3. In dark mode, the pasted figure should still have a white background with
   dark text, the same as the saved file.
4. On a figure with the "Showing a reduced view" note, the notice should end
   with `— reduced view, as previewed`.
5. If the notice says `Could not copy: ...`, send the message: the webview may
   refuse clipboard image writes, which the automated tests can't check.
6. Webview devtools console: `[Plot Studio] copy_png {…, ms, bytes}` shows the
   timing and size.

---

## 0zza. No bracket rule over hidden tick labels — added 2026-09-26

**What changed:** each nested-x bracket rule sits above its label and spans the
labels above it. When "hide ticks the legend gives" blanks the tick row (e.g.
Side A/U, coloured and in the legend), the innermost rules (above PRE/POST)
bracketed nothing, so they are no longer drawn. Rules for outer rows (above
SHAM, RMT30, …) stay, because PRE/POST sit above them. One owner:
`scistackplot.render.base.ruled_bracket_depths`, used by the export and the
preview. See `spec/images/bars_wrong_horz_lines.png`.

**Backend**
1. With `scistack.log` at DEBUG, look for `x bracket row ...: nothing shown above
   it, rules omitted` (export) and `preview: N bracket rule(s) dropped (blank
   label or nothing shown above)`.

**Frontend**
1. Open a bar plot with x = Side inside session inside group, coloured by Side,
   with the legend on and the legend-duplicate tick labels hidden.
2. There should be no grey line above PRE/POST. There should still be a line
   above each group name (SHAM, RMT30, …), spanning its PRE and POST.
3. Turn the tick hiding off. A/U should come back, and the PRE/POST lines with them.
4. Save the figure. The file should match the preview.

---

## 0zz. Nested x group labels follow zoom — added 2026-09-26

**What changed:** the group labels and bracket rules under a nested x axis
(e.g. `stim | sham` over `pre post`) are placed on the panel's own x axis
instead of fixed to the panel. Zooming or panning moves and clips them with
the tick labels, for every plot kind. Before, zooming onto one pair of bars
still showed every group's label below the plot.

**Backend steps:** none beyond the usual: commit and push, then pull in the
GUI runtime clone and restart it (the fix is in `scistackplot`, so no bundle
rebuild). With DEBUG logging, `scistack.log` shows
`x groups: N bracket(s) on x… in axis coordinates` once per bottom panel.

**Frontend steps:**
1. Open Plot Studio on a bar plot with two Grouping factors on x (about 12
   groups of 2 bars).
2. Box-zoom onto one pair of bars.
3. Double-click to reset, then pan sideways with the axis drag.
4. Repeat step 2 with a facet grid (Layout > 2 columns), and with Box and
   Violin kinds.

**Expected:** after step 2 you see only the 2 tick labels and the ONE group
label (with its rule) of that pair. Rules are cut off at the plot edge. A
label is hidden once its centre leaves the visible range, even if part of its
rule is still showing (plotly does this). After step 3 every label is back
under its own bars. Saved PNG/SVG files are unchanged.

---

## 0zy. Plot Studio controls regrouped; figure toolbar — added 2026-09-26

**What changed:** the left rail is now five collapsible groups: **Data**
(Variants, Schema keys, Filters), **Chart** (Plot type as a 2-column grid,
Per-record value), **Structure** (Grouping, Factors, Layout), **Statistics**
(Summary, Show sample), and **Appearance** (Size, Y axis, X tick labels,
Marks, Text, Labels). Appearance starts closed. A collapsed group's header
shows a one-line summary. Fixed explanations are hidden behind an ⓘ next to
each section title. Font moved from Figure size to Appearance > Text. Line
weight and the sample Weight both moved to Appearance > Marks. **Preview at**,
"Use this size", Format and every save/export button moved to a toolbar over
the figure. The rail is 280 px (was 260). Map:
`docs/claude/plot-studio-controls.md`.

**Backend steps:** none (frontend only; both bundles rebuilt). Commit and
push, then pull in the GUI runtime clone.

**Frontend steps:**
1. Open Plot Studio on a scalar variable. Check the order: DATA, CHART,
   STRUCTURE, STATISTICS (for a bar plot), APPEARANCE (closed, with a summary
   like `8×6 in · 14 pt · y auto`).
2. Collapse Data and Structure. Each header shows a summary. Close and
   reopen the plot tab: the same groups are still collapsed.
3. Click ⓘ next to "Filters". The explanation appears; click again to hide it.
4. Open Appearance > Text. The text sizes are ONE column of label + box, and
   nothing is cut off at the right edge. Font sits beside Reset.
5. Type a Width value, collapse Appearance mid-edit, and reopen it. The
   typed text is still there.
6. Pick a spaghetti plot with Show sample ticked. Appearance > Marks shows
   both Line weight and Sample weight.
7. Toolbar: switch Preview at to Fit pane. "saves as W × H in [Use this
   size]" appears. Click Save data (CSV): the depth chooser drops down over
   the figure without making the figure jump. Hide the controls (❮): the
   toolbar stays.
8. Save an image: the progress text appears in the toolbar between the
   preview controls and the buttons (hover it for the full text).

**What you should see:** no horizontal scroll in the rail; nothing
overlapping; the figure does not change size when the chooser opens or a
save notice appears.

---

## 0zx. Mark colours and fill opacity match the exported figure — added 2026-09-26

**What changed:** one owner for the marks' palette
(`render.base.mark_palette`) and fill opacity (`render.base.fill_alpha`).
The preview now honours a spec's named `palette` (it always drew the
default before). Plotly bars are now drawn at the style's alpha (0.85)
instead of opaque, and boxes/violins at 0.6/0.55 instead of plotly's own
half-transparent fill. The exported code now uses the preview's palette,
does not fade fills (`saturation=1`), and states the same opacity.

**Backend steps:** restart the GUI (Python changed; no frontend change).
Commit and push, then pull in the GUI runtime clone. With a bad palette
name in a spec, `scistack.log` shows `palette '<name>' is not a
seaborn/matplotlib palette … drawing the default palette`.

**Frontend steps:**
1. Plot Studio, a bar plot coloured by a grouping layer; then a box plot
   and a violin plot of the same variable.
2. Save / export each and open the saved figure next to the preview.

**What you should see:** bars slightly see-through (the gridless paper
background shows through a little); the exported figure's bars, boxes
and violins are the same colours and the same opacity as the preview —
not paler, not seaborn's blue/orange.

---

## 0zw. Show sample lines when the points take the marks' colour — added 2026-09-26

**What changed:** with "Colour points by" = *Mark's colour* and Join points
= *Auto (lines)* or *Lines*, the lines were missing whenever the coloured
grouping layer was the innermost tick (e.g. ticks `[session, timepoint]`,
colour = `timepoint`): the overlay was split per mark colour, so every run
was one point. Now each subject's line joins its points across the
coloured ticks; the line is neutral grey (`#808080`) and each point keeps
its own mark's colour. When the coloured layer is a bracket instead (the
line stays inside one colour), line and points are in that colour as before.
The exported figure draws the same.

**Backend steps:** restart the GUI (Python changed; no frontend change).
Commit and push, then pull in the GUI runtime clone. In `scistack.log`, look
for `sample overlay in the marks' colour ('timepoint'): each point its mark's
colour; a line crossing 'timepoint' levels is drawn in #808080` (INFO), and
at DEBUG `sample overlay: N of M run(s) cross the marks' colour`.

**Frontend steps:**
1. Plot Studio, bar plot grouped by `session` then `timepoint`, colour =
   `timepoint`, Show sample = `subject`.
2. Colour points by = *Mark's colour*, Join points = *Auto (lines)*; then
   *Lines*.
3. Switch Colour points by to `subject` and back.
4. Export / save the figure and open the generated code's output.

**What you should see:** in 2, one grey line per subject per session, from
its first timepoint to the last, each point in its bar's colour. In 3, the
lines take the subject colours; back on *Mark's colour* they are grey
again. In 4, the export matches the preview.

---

## 0zv. Group a figure by a column of the variable being plotted — added 2026-09-26

**What changed:** the Grouping picker's DAG canvas now lets you click the
PLOTTED variable itself, when it has more than one data column, and tick one
of its own non-schema columns (e.g. `Side` on a wide gait record). The label
comes from each row, so it is not joined on schema keys and there is no
variant step: the picker skips the variant graph for it. The exported
`plot_` endpoint takes no extra input for it, because the column is already
in `df`.

**Backend steps:** restart the GUI (Python changed). The frontend was rebuilt
(both bundles). Commit and push, then pull in the GUI runtime clone. In
`scistack.log`, look for `grouping <Var> by its own column(s) [...] — carried on
each row, not joined` and `carried 'Var.Side' as factor 'Side' on the
measure's own rows (N level(s))`.

**Frontend steps:**
1. Open Plot Studio on a wide variable that has a text column (e.g. `Side`).
2. Grouping → Group by… The plotted variable's node should say "N column(s)
   of the plotted data — click to choose". Click it.
3. The sidebar should list `Side` with its level count. The numeric fields
   should be listed as refused with the reason "a measured field of the
   plotted variable, not a label". The subtitle should say there is no version
   to choose.
4. Tick `Side` and Apply.

**What you should see:** `Side` appears as a grouping with its levels (L/R),
and the bars/boxes split by side within each field panel. Export the plot and
check that the exported figure matches the preview.

---

## 0zu. One function reading several files keeps its wiring; wide variables open on one field — added 2026-09-25

**What changed:** a PathInput is identified by its NAME, which is now a
required `name=` argument (Python `scidb.PathInput(tmpl, name="X")`, MATLAB
`scidb.PathInput(tmpl, 'name', 'X')`). The name is part of the invocation id,
so `pandas.read_csv` run on two differently named PathInputs makes two
invocations and two canvas nodes. Before, the two runs merged and the edges
were rewritten after the second run. The template and root folder are NOT
identity: moving the data or opening the project on another machine re-runs
nothing. A second node for a PathInput already on the canvas is refused.
Separately, Plot Studio opens a variable with more than 24 fields on its first
field only, and y limits are computed with one groupby.

**Backend steps:** restart the GUI (Python changed). Delete and recreate the
database: ids written under the old recipe will not match. Any `.py`/`.m`
file that declares a PathInput needs `name=` equal to its binding
(`GaitSpeed = scidb.PathInput(..., name="GaitSpeed")`); TOML entries need
nothing (the key is the name). The frontend was rebuilt (both bundles).
Commit and push, then pull in the GUI runtime clone.

**Frontend steps:**
1. Add PathInputs Symmetry, Unmatched and GaitSpeed. Add three
   `pandas.read_csv` nodes, one per PathInput, each wired to its own output
   variable.
2. Run them one at a time, in order.
3. Drag GaitSpeed from the sidebar onto the canvas a second time.
4. Move the Aim1 CSV folder, point the three PathInputs at the new folder in
   the sidebar, and run the three nodes again.
5. Open SymmetryTable in Plot Studio.

**Expect:**
- Step 3: an alert "PathInput 'GaitSpeed' is already on this canvas" and no
  second node; scistack.log has `Refusing to place PathInput 'GaitSpeed'`.
- Step 4: every node stays green and nothing new is saved (`0 new rows`);
  scistack.log has `PathInput 'GaitSpeed': location changed … nothing re-runs
  because of it`.
- After each run, every node keeps exactly its own PathInput edge and its own
  output edge. No node feeds two tables, and there is no "graduation
  collision" WARN in scistack.log.
- scistack.log shows `pipeline_variants: 3 invocation(s) -> 3 variant(s)` after
  the third run.
- The plot opens within a few seconds, showing ONE field (the first). The
  field filter shows only that field ticked. The log has `default_spec(...):
  80 field(s) in 'ColName' — opening on the first`.
- Ticking every field still works, and `build_plan ... y_limits=` is well
  under the old 18.7 s.

---

## 0zt. No canvas rebuild mid-save during a Python run; edge/state logging — added 2026-09-25

**What changed:** the extension's `.duckdb` file watcher no longer refreshes the
canvas while this session's own Python run is writing (it still waits for
MATLAB as before). The run's own `dag_updated` after `run_done` does the one
refresh. `scistack.log` now names DB-derived / hidden / superseded edges, call
sites that record several output types, and why each manual function node is
red or green. A first run of a new wiring logs INFO, not a "cannot run" WARN.

**Backend steps:** reload the VS Code window (the extension bundle
`dist/extension.js` was rebuilt). Use a large run, e.g. the
`pandas.read_csv` → UnmatchedTable node (15k records).

**Frontend steps:** run the node; watch the canvas during the save.

**You should see:**
- During the save: the Output channel says `DuckDB file changed during this
  session's own Python run — skipping the watcher refresh`, and `scistack.log`
  has **no** `Starting graph build orchestration` between `run_start` and
  `run_done`.
- After `run_done`: exactly one graph build, and the UnmatchedTable node shows
  its records.
- In `scistack.log`: a `build_edges detail:` line listing edges as
  `source->target`; a `call site pandas.read_csv/... records 2 output types`
  line; a `manual fn node ... state=` line per manual function node.

## 0zs. Rename a PathInput from its panel; the hint names the entities file — added 2026-09-25

**What changed:** the PathInput panel's name at the top is now an editable
field. A rename rewrites the key in the entities file and moves every canvas
placement, edge, hidden edge and note to the new name. Runs recorded under the
old name stay attached to the renamed node. The hint under Path Template now
names the file it writes (e.g. `scistack_entities.toml (not scistack.toml)`)
where it used to say `scidb.PathInput(...)`. Plan:
`.claude/plan-pathinput-rename.md`.

**Backend**
1. Reload the GUI (both bundles were rebuilt).
2. After the rename, `src/scistack_entities.toml` should show the new key with
   the same value and comment. `scistack.log` should have lines for
   `rename_declaration`, `recorded PathInput rename`, `rebase_node ... {counts}`
   and `rename_path_input ... done`.

**Frontend**
1. Select a PathInput that has already been run and is wired into a function.
   The hint should name `scistack_entities.toml`.
2. Click the name, type a new one, and press Enter. The panel should close, and
   the node should reappear in the same position under the new name, with its
   edges still attached.
3. Check that no second node with the old name appears. Open the downstream
   function. Its PathInput input should show the new name, and it should
   still be green.
4. If the PathInput was placed in two hypothesis tabs, check both.
5. Try renaming to an existing Parameter's name. You should get a red "already
   declared" error, and nothing should change.
6. Try a PathInput declared in a `.py`/`.m` file. The name field should be
   greyed out.
7. Type a new name and press Escape. The old name should come back and nothing
   should be written.

---

## 0zr. Startup names each file it imports; analysis scripts are refused — added 2026-09-25

**What changed:** during startup discovery, the server sends a progress line
for every file ("Importing 16/25: csv-stats-change-score.py"), so the 60 s
startup timeout applies to each file instead of all of them. Scripts that do
their work inside a top-level `for`/`with`/`if` block are now refused instead
of run. A new database's folder is only added to `scistack.toml` if it has
`.py`/`.m` files in it. Plan: `.claude/plan-discovery-import-timeout.md`.

**Backend**
1. Open `Stroke-R01-Aim1.duckdb` again (with the stats scripts unchanged).
2. The SciStack output channel should show `Importing i/25: ...` lines and the
   server should reach ready, not time out.
3. `src/stats/create_change_score_df.py` and `create_cohensd_df.py` should
   show `Refusing to import ... inside a top-level for loop at line N` (or
   `with`/`if` block), and no new "Saved ANOVA df ..." CSVs should appear.
4. In `scistack.log`, each "Loaded module file" line ends with `import X.XXs`,
   and there is one "Imported 25 module files in ..." line. Any file taking
   over 5 s logs a `Slow import` WARN naming it.
5. With a brand-new database in a folder with no code, the new
   `scistack.toml`'s `modules` and `[matlab] sources` should list only the
   project root, and there should be no "directory contains no .py/.m files"
   WARNs on the next start. (For the existing Stroke project, you can delete
   the `/Users/.../Documents/Aim1` entries from `scistack.toml` by hand.)

**Frontend**
1. Paths → Discovered Code lists the refused stats scripts with the new
   "inside a top-level ... at line N" reason.

---

## 0zq. Plot Studio light mode = the saved figure, exactly — added 2026-09-24

**What changed:** there is now a ☀ / ☾ button at the top right of the Plot
Studio's controls header. It switches the studio (controls, popups, saved-plots
rail) between dark and light. The choice is remembered and shared by every plot
tab. Studio colours come from a single palette,
`frontend/src/components/PlotStudio/plotTheme.ts`.

The figure itself now draws the export's "paper" (`scistackplot/paper.py`):
a white background, black text, a black frame round every panel, outward
ticks, no grid, no zero line, and black error bars with caps. **Light mode
shows the figure untouched, so it should be the saved PNG exactly.** Dark
mode recolours the text, frame, ticks and error bars to light grey on a
transparent background, for the screen only. Doc:
`docs/claude/preview-paper-parity.md`.

**Extension:** the "SciStack" output channel logs `plot theme: light (stored;
N other webview(s) told)` on each toggle.

**Backend:** `scistack.log`'s `figure size … in (…)` line (written on save) now
ends with `paper #ffffff bg, #000000 frame 0.8pt, ticks out 3.5pt, grid off`.

**Frontend:**
1. Open a plot tab (dark). The figure should now have a light-grey frame
   and ticks, and no grid lines.
2. Click **☀**. The whole studio turns light: the rail, inputs, dropdowns,
   checkboxes, scrollbars and the Saved plots rail. Look for any dark patch
   or any text you can't read (for example the amber notes, the yellow "no
   records" warning, or the cyan/violet tags).
2a. **The parity check.** In light mode, with the preview at the export size
   (not "Fit pane"), open a bar plot with error bars, faceted by one
   factor. Save it as PNG and open the file beside the tab. Background,
   frame, ticks, the absence of a grid, text colour and error-bar caps
   should match. Note any difference you see (legend, bracket lines,
   spacing) rather than fixing it here.
2b. Repeat 2a with a box plot, a line/band plot and a log-y axis. On the
   log axis, matplotlib's extra minor ticks are a known difference.
3. Open the variant, grouping and location popups. Their frames and
   sidebars should be light too. (The pipeline nodes drawn inside the
   variant/grouping canvas keep the canvas's own dark style, as expected.)
4. With a second plot tab already open, toggle in the first. The second
   should switch as well.
5. Close every plot tab and open a new one. It should open in light mode.
   Reload the window and check it again.
6. On the pipeline canvas, the 🗂 location picker and the Provenance panel's
   variant popup should still look as they did before (dark).
7. Browser build (`scistack-gui` CLI): the toggle works and survives a page
   reload.

---

## 0zp. No bracket lines when the bracket labels are hidden — added 2026-09-24

**What changed:** when **Hide labels the legend repeats** blanks a bracket
row's labels (that layer is also the colour), the horizontal lines under the
tick labels are no longer drawn either. Brackets that still show their labels
keep their lines. Applies to the preview and the saved figure.

**Backend:** `scistack.log` has `x bracket row 'InterventionGroup': no label
shown, rules omitted` for the export, and `preview: N bracket rule(s) dropped
with their blank labels` for the preview.

**Frontend:**
1. Open a bar plot with x grouped by `session` then `InterventionGroup`, and
   colour set to `InterventionGroup`. Bracket labels and lines appear under
   the session ticks.
2. Tick **Hide labels the legend repeats**. The group labels and the lines
   under them should both disappear, in the preview and in a saved figure.
3. Set the colour to `session` instead. The ticks are hidden, but the
   `InterventionGroup` brackets keep their labels **and** their lines.

## 0zo. Exported plot code has the preview's y range — added 2026-09-24

**What changed:** the exported `plot_` code used to work out its fixed y range
from the data *before* filters, so a filtered-out subject could move the
bottom of the axis. It now uses the same numbers the preview uses. An exported
bar chart that autoscales now also leaves the same small gap below zero as the
preview, instead of starting at exactly 0.

**Backend:** after exporting, `scistack.log` has one `export y limits: …` line
saying whether the range was baked in (and its numbers) or autoscaled.

**Frontend:**
1. Open a bar plot of GAITRiteSymmetry with `speed` iterating and a location
   filter that removes some subjects. Note the y-axis min and max in the
   preview.
2. Export the plot code and run it for the same figure. The saved figure's
   y-axis min and max should match the preview's.
3. Tick every iterate factor in the y-limit scope so that each figure scales
   to its own data, then export again. The exported bar axis should start a
   little below 0, as the preview does, not at exactly 0.
4. Now tick only `ColName` (the facet) in the y-limit scope, with `speed`
   still iterating. In the preview each GAITRite field has its own range,
   and that range is the same across speeds. Export and run it for both
   speeds: each field's panel should have the same y min/max as the preview.
   Small fields should no longer be flattened onto one axis shared with the
   large ones. The log line should say `export y limits: per panel over
   ['ColName']`.

## 0zn. Weight of the "Show sample" points and of spaghetti lines — added 2026-09-24

**What changed:** two new boxes scale point size and line thickness
together (a multiplier, empty = 1x = the old look). **Weight** in the Show
sample section sizes the overlay's points and joining lines; **Line weight**
under Plot type (only on a spaghetti) sizes the spaghetti's own points and
lines. The exported code also now draws the spaghetti at the preview's line
width, marker size and opacity (it used seaborn's defaults before).

**Backend**
1. Pull, then **Restart** the GUI (both bundles were rebuilt).

**Frontend**
1. Open a bar plot with a collapsed `subject`; in **Show sample** tick
   `subject`. Type `2` in **Weight**, then `0.5`.
2. Switch the kind to **Spaghetti**. A **Line weight** box appears under the
   kinds; type `2`. With Show sample still ticked, set Weight to `0.5`.
3. Clear both boxes. Save the plot, reopen it.
4. Export the plot code and run it (or save the figure).

**What you should see**
- Step 1: the overlay points and lines get visibly bigger/thicker, then
  thinner; the bars do not change. Hovering the box shows the resolved
  sizes in pt.
- Step 2: the spaghetti lines and points thicken; the overlay stays thin —
  the two are independent. Line weight is absent on any non-spaghetti kind.
- Step 3: cleared boxes show the `1×` placeholder; a reopened saved plot is
  not "● modified".
- Step 4: the saved/exported figure has the same weights as the preview.
  `scistack.log` INFO `figure size … marks lines 2x (…); sample 0.5x (…)`.

---

## 0zm. A Parameter named differently from its argument: staged and unchecked values work — added 2026-09-24

**What changed:** staged (pending) and unchecked values on a Parameter now
reach the function argument it feeds even when the names differ — e.g. the
`gaitrite_config` Parameter wired into `loadGaitRiteOneFile.gaitRiteConfig`
(cleanup-audit F20). Before, a staged value never ran and an unchecked value
ran anyway, for such a Parameter only. Backend only.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. On `gaitrite_config`, stage a new value and click **Run** on
   `loadGaitRiteOneFile`.
2. Untick one of `gaitrite_config`'s values and run again.

**What you should see**
- Step 1 runs the staged value: `scistack.log` shows `[execution] pending
  override on … target: {'gaitRiteConfig': …}`.
- Step 2 runs without the unticked value's combination.

---

## 0zl. PathInput nodes follow the recorded name — added 2026-09-24

**What changed:** a run now records WHICH declared PathInput fed it, and the
canvas uses that name before matching templates (cleanup-audit F38). Normally
nothing looks different. It matters when two PathInputs share a template, or
after a template edit. Backend only.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Run a PathInput-fed function from the canvas (Python or MATLAB).
2. Edit that PathInput's template in the sidebar and refresh.

**What you should see**
- The function node and its PathInput edge stay where they were; no second
  function node appears.
- `scistack.log`: `[provenance] fn=…: … PathInput edge(s) named by declared PathInput`.
- `scidb graph` in a terminal shows the same number of steps as the canvas.

---

## 0zk. Labels: titles and display aliases, for one plot or the whole project — added 2026-09-24

**What changed:** Plot Studio has a **Labels** section below Figure size:
- **Title, X label and Y label** boxes. Empty means automatic.
- One block per thing the figure draws as text: the measure, then each
  factor on the x axis, the colour, the panels, the figures and the dashes.
  Each block has a name box and a "▸ N levels" list with one box per level.
- **Two layers.** A box holds THIS plot's alias; it is saved with the plot
  and overrides the project. An empty box shows, greyed, what the figure
  draws without it: the project's alias (marked "(project)") or the raw
  text.
- **"↑ project"** writes a plot alias into `scistack.toml`'s `[aliases]` so
  that every plot reads it, and clears the plot's own copy.
- **"✕ project"** removes a project alias.
- A packaged (pyproject.toml) project refuses the project buttons with a
  message, because the GUI does not edit pyproject.toml. A CSV plot has no
  project buttons.

Aliases change TEXT only: filters, the location picker, facet layout rules
and the plot-data CSV still use raw levels. Two levels of one factor that
would read the same are refused with a message naming where each alias came
from. Exported code carries the aliases as a fixed copy, so re-export a step
after you change a project alias. Plan:
`.claude/plan-plot-text-sizes-and-aliases.md` (stages 3-6).

**Backend**
1. Pull, **reload the VS Code window** (webview bundle changed), then
   **Restart** the GUI.

**Frontend**
1. Plot a variable grouped by a schema key such as `session`, and coloured
   by it. The Labels section lists the measure, then `session` as "x axis"
   (the colour is the same factor, so it appears once).
2. Type `Visit` in session's name box. The x title and the legend title read
   "Visit" after the redraw.
3. Open "▸ N levels" and type `Baseline` for `BL`. The tick label and the
   legend entry both change. The block header says "· 1 aliased".
4. Click **↑ project** on that row. The box empties and now shows
   "Baseline (project)" greyed, and the figure still reads Baseline. Open
   `scistack.toml`: it has an `[aliases.session.levels]` table with
   `"BL" = "Baseline"`, and everything else in the file is unchanged.
5. Open ANOTHER variable's plot that also shows `session`. It reads
   Baseline with no edit.
6. Back in the first plot, type `Pre` in the BL box. This plot reads Pre and
   the other still reads Baseline. Clear the box, and it goes back to
   Baseline.
7. Click **✕ project** on the BL row. The figure reads `BL` again, and the
   entry is gone from `scistack.toml`.
8. Give two levels the same alias. The panel shows an error naming both
   levels and where each alias came from, and the figure is not drawn.
   Clear one of them and the figure returns.
9. With a faceted factor, alias a level. The panel's y title changes. A
   facet layout rule you wrote against the raw name still places the panel.
10. Save the plot in the Saved plots rail, reopen it, and check the aliases
    and titles come back and it is not "● modified".
11. Click **Export code**. The code has an `_aliases = {…}` literal, and the
    exported figure reads like the preview.
12. `scistack.log` has an `aliases: levels session 1/N (project 1, plot 0)…`
    line on each resolve, and `[config] set_project_alias: wrote …` for each
    project edit.

---

## 0zj. Set each text size separately — added 2026-09-24

**What changed:** The Figure size section has a **Text sizes (pt)** block,
with one box each for Title, X label, Y label, X ticks, Y ticks, Groups (the
bracket rows under a nested x axis), Legend and Legend title. An empty box
follows **Font (pt)**, and its grey placeholder shows the size it will be
drawn at (`auto · 14`). A typed size is fixed: automatic fitting may still
rotate, wrap or move that text, but never shrinks it. **Reset** clears them
all. The old "Tick font (pt)" box is now "X ticks". The preview's bracket
labels are now the same size as in the saved figure (previously slightly
smaller). A plot saved before today opens with default fonts and a yellow
note naming `font_size` / `tick_font_size`. Plan:
`.claude/plan-plot-text-sizes-and-aliases.md` (stages 1-2).

**Backend**
1. Pull, **reload the VS Code window** (webview bundle changed), then
   **Restart** the GUI.

**Frontend**
1. Plot a variable with a nested x axis (two grouping layers) and a colour
   legend. The eight boxes are empty, with placeholders like `auto · 14`,
   `auto · 16.8` (Title) and `auto · 11.7` (Groups). Legend title says
   `= legend`.
2. Set **Font (pt)** to 20. Every placeholder updates after the redraw
   (Title 24, Groups 16.7), and all preview text grows.
3. Type 30 in **Title**, then 9 in **Y ticks**. Only those change. A
   **Reset** button appears beside the heading.
4. Type 9 in **Groups** with X ticks empty. The bracket rows shrink and the
   tick labels do not. Clear Groups, then type 10 in **X ticks**. The
   bracket placeholder follows (`auto · 8.3`).
5. Narrow the figure (Width 4). Type 18 in **Legend**. The legend moves below
   the plot but stays at 18. If the x labels overlap, the yellow notice ends
   with "The x tick font is fixed at 10 pt."
6. Save the plot (Saved plots rail) and reopen it. Every size comes back, and
   it is not marked "● modified". Clear a box and set it again to the same
   value; the ● goes away when the value matches the saved one.
7. Save the figure. In `scistack.log` the `figure size … text …` line lists every
   size, and the fixed ones carry `*`.
8. Click **Reset**. Every box empties, and Font stays at 20.
9. Open a saved plot from before today. The yellow note names
   `style.font_size` (and `style.tick_font_size` if it was set), and the
   fonts are 14.

---

## 0zi. Saved plots: name a plot, reopen it exactly as it was — added 2026-09-24

**What changed:** Plot Studio has a **Saved plots** rail on the right. Save
the current plot under a name, and reopen it later from the list with every
setting restored: spec, preview mode, figure-size dropdown, and which figure
of a Separate-figures set was showing. Saving an existing name adds a new
version and keeps the old ones. Remove hides a plot and never deletes it.
A plot saved by an older build still opens; settings that no longer exist
are listed in a yellow note instead of failing. Not available when plotting
a CSV. Plan: `.claude/plan-saved-plots.md`.

**Backend**
1. Pull, **reload the VS Code window** (webview bundle changed), then
   **Restart** the GUI.

**Frontend**
1. Right-click a variable → Plot. The rail on the right says "Unsaved plot"
   and "No saved plots for this variable yet".
2. Change a few settings (kind, a role, the figure-size dropdown, Preview
   mode "Fit pane"). Click **Save plot…**, type `Fig A`, press Enter.
3. Change something. The name gets a yellow ● and "· modified".
4. Click **Save…**. The box is prefilled with `Fig A`; press Enter. The
   ● goes away and the row reads `v2`.
5. Save another plot as `Fig B`. Then click **Save…** while `Fig B` is open,
   type `Fig A`, press Enter. It asks: *"Fig A" is another saved plot. Save
   this as its next version?* Try Cancel (back to the name box), then accept.
6. Close the tab. Right-click the same variable → Plot again. Click `Fig A`
   in the list.
7. With unsaved changes, click another plot. It asks before discarding them.
8. ✎ renames a plot. Renaming onto another plot's name shows the reason in
   red. ✕ asks, then removes it from the list.
9. Collapse the rail with ❯. It shrinks to a vertical "Saved plots (N)" strip,
   still showing ● when there are unsaved changes.
10. A Separate-figures plot: step to figure 3, save, change figures, reopen.
    It returns on figure 3.

**What you should see**
- Reopening gives the same figure you saved: kind, roles, colours, size,
  preview mode, figure number.
- **Please check:** opening a fresh plot or a saved plot and touching
  nothing must NOT show ● modified. If it does, some setting is being
  adjusted automatically after opening. Send the `scistack.log` lines below and
  describe what you changed.
- `scistack.log`: `[saved_plot] saved <Var> / 'Fig A' as version N (… bytes,
  envelope format 1)`, `[saved_plot] opened <Var> / 'Fig A' version N …: 0
  note(s)`, `[restore] <Var>: K stored setting(s), 0 note(s)`.
- A CSV plot has no Saved plots rail.

---

## 0zh. Canvas and Plot Studio pickers load faster — added 2026-09-24

**What changed:** the graph build reads every function call's inputs and
outputs in two batched queries, not four queries per call (about 5 s of an
11 s build on your AIM 2 database). The Variant and Grouping pickers now load
their canvas WITHOUT run states, skipping the ~6 s state check. Their
variable nodes therefore have no green/red border any more. That is
intended: the picker is about selection, not freshness.

**Backend**
1. Pull, **reload the VS Code window** (webview bundle changed), then
   **Restart** the GUI.

**Frontend**
1. Open the main canvas. Note how long it takes to appear.
2. In Plot Studio, open the Variant selection popup, then the Grouping popup.

**What you should see**
- The canvas colours are unchanged, and it appears noticeably faster.
- Both popups open in about 1-2 s, and their nodes have no green/red border.
- In `scistack.log`: `[timing] pipeline_variants: … (invocation_edges=…, outputs=…, group=…, annotate=…)`,
  and `[timing] check_multiple_nodes_state` with `expected.variant_configs`,
  `expected.realized_inputless` and `expected.predict` — please send those lines.
- For each popup: `[pipeline] run states not requested — skipping the state check`.

---

## 0zg. Fix the tick settings yourself; exported code matches — added 2026-09-23

**What changed:** the Figure size section has new controls:
- **Tick rotation** (Auto / 0° / 45° / 90°)
- **Show tick labels** (Auto / every label / every 2nd…10th)
- **Tick font (pt)** (blank = auto)
- **Hide labels the legend repeats**

A fixed value is kept even where it overlaps; then a note says "The x labels
still overlap at this size (…)". **Export code** now replays the fitted labels
(prefix, wrapping, every k-th, rotation, font), and the exported script saves
at exactly the figure size. Both bundles rebuilt.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. On graph1, set Tick rotation = 45°, then 0°.
2. Set Show tick labels = Every 2nd on a plot with named ticks.
3. Tick **Hide labels the legend repeats** on graph1 (session is the colour).
4. On the 40-subject plot, click **Export code** and run the script.

**What you should see**
- 1: the preview (and a saved PNG) use exactly that rotation. At 0° on
  graph1 the overlap note appears.
- 2: every other name is blank, the first and last are shown.
- 3: the session tick labels disappear, the brackets and legend stay.
- 4: the script's `figure.png` has `01, 02, …` labels (no `SS`) and is
  exactly the figure size; the code has a
  `# x tick labels as scistackplot fitted them at …` block.

---

## 0zf. The preview shows the export's labels and legend — added 2026-09-23

**What changed:** the Plot Studio preview now draws the SAME label and legend
decisions Save makes (stripped IDs, wrapping, smaller font, rotation, every
k-th label, legend wrapped or below). The Figure size section has **Preview
at: Export size | Fit pane**:
- **Export size** (default): the preview is drawn at the saved size
  (Width x Height at 72 px per inch), so it can be smaller than the pane, or
  scroll if larger.
- **Fit pane**: fills the pane, with the decisions made at the pane's size.
  Below the setting: "This view would save as W × H in. [Use this size]".
Resizing the pane in Fit pane mode re-renders after ~0.3 s without
re-resolving. Both bundles rebuilt.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Open graph1 and graph2. Compare each preview with the PNG from 0ze.
2. Switch to **Fit pane**, then drag the pane wider and narrower.
3. Click **Use this size**.

**What you should see**
- Step 1: the preview matches the PNG — same tick text/rotation, same
  legend place and title wrapping.
- Step 2: the labels re-fit within about a second after you stop dragging,
  without the long "resolving" wait; the readout's inches change with the
  pane.
- Step 3: Width/Height take the readout's numbers, the mode goes back to
  Export size, and the preview looks the same as it did in Fit pane.
- `scistack.log`: `[plot] preview (export|pane) decided at W x H in: ticks …;
  legend …` and, on a resize, `re-rendered from the last resolve`.

---

## 0ze. Saved files are exactly the size you set — added 2026-09-23

**What changed:** Save no longer trims or grows the file around its content
(`bbox_inches="tight"` is gone). The file is exactly Width x Height at the
save dpi. The readout under the Figure size inputs now says "exactly". Both
bundles rebuilt.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Set Figure size to 7.2 in wide at 16:9 and note the readout (e.g.
   `1440 × 810 px at 200 dpi … exactly`).
2. Save graph1 and graph2 as PNG.
3. Open each PNG's properties / Get Info.

**What you should see**
- Both PNGs are exactly the readout's pixel size, whatever their labels
  and legend.
- Nothing is cut off at the edges. If something is, `scistack.log` has a
  `figure content reaches …in past the … canvas` WARN; send it to Claude.
- `scistack.log`: `[plot] saved figure …: … 7.20 x 4.05 in = 1440 x 810 px`.

---

## 0zd. Saved figures fit their legend — added 2026-09-23

**What changed:** in the SAVED figure, a legend at the right may take at most
30% of the width. Past that its title wraps at " / " ("InterventionGroup /" on
one line, "subject" on the next), the line samples shorten, and the text
shrinks (never below the tick-label minimum). If it's still too wide, or if
beside it the x labels can't fit, the legend moves **below** the panels, in as
many columns as fit. The preview is not changed yet (stage 4).

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Save the graph1 plot at its usual size.
2. Save the graph2 plot at 8 in wide, with Show in legend ticked.
3. Save graph2 again with Show in legend unticked.

**What you should see**
- graph1: the legend stays at the right, title on two lines ("session /",
  "subject"), and the panel is wider than before.
- graph2 (ticked): the legend sits below the panels in several columns; the
  panels use the full width, and the session labels are readable (or
  `scistack.log` WARNs that they still overlap).
- graph2 (unticked): a short legend (Digitimer / Onward / Sham), and still
  no overlap with the panels.
- `scistack.log`: `legend at the right: …` or `legend moved below the panels:
  <reason> …` per saved figure.

---

## 0zc. "Show in legend" checkbox for Show sample — added 2026-09-23

**What changed:** the Show sample pane has a **Show in legend** checkbox
(`PlotSpec.sample_in_legend`, default on). Unticked, the legend reads as
though nothing in the Show sample pane were ticked: no subject entries and no
"/ subject" in the legend title. The points keep their colours. The checkbox
is greyed out while the points take their mark's colour, because then nothing
of theirs is listed anyway. Both bundles rebuilt.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Open the graph2 plot (bars coloured by InterventionGroup, Show sample =
   subject, Colour points by = subject).
2. Untick **Show in legend**.
3. Set Colour points by = Mark's colour, and hover the checkbox.
4. Save the figure with the box unticked.

**What you should see**
- After step 2 the preview legend lists only Digitimer / Onward / Sham, titled
  "InterventionGroup"; the subject points and lines are still drawn, still in
  their own colours. Ticking it again brings SS01… back.
- In step 3 the checkbox is greyed out, and its tooltip says the points take
  their mark's colour.
- The saved PNG has the same short legend, and the panels are visibly wider.
- Reopening the saved figure keeps the box unticked.

---

## 0zb. Saved figures fit their x labels; nested axes lose the "a / b" title — added 2026-09-23

**What changed:** the SAVED figure (matplotlib) now measures its x tick
labels and, if they collide, drops a shared ID prefix (`SS01` → `01`, numbered
labels only), wraps, shrinks the font (never below 8pt or 70% of the font
size), rotates 45°/90°, and as a last resort shows every k-th label (numbered
labels only). Bracket rows sit a fixed distance below the tick labels. A
nested axis no longer has an x title ("session / InterventionGroup"). With
several facet columns, a single-layer axis title is drawn once under the
figure. The preview is NOT changed yet (stage 4).

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Open the plot from spec/images/graph1.png (bars: session ticks inside
   InterventionGroup brackets, Show sample = subject) and **Save**.
2. Open the plot from spec/images/graph2.png (same, two speed facets) and **Save**.
3. Plot a scalar by `subject` alone (many subjects) at a narrow width and **Save**.

**What you should see**
- Graph 1 / 2 PNGs: session labels readable, not overlapping; "Digitimer /
  Onward / Sham" on their own row below them, not on the tick labels; no
  "session / InterventionGroup" text anywhere.
- Subject plot: labels `01, 02, …` (no `SS`), rotated and/or every k-th, first
  and last always shown.
- `scistack.log`: an INFO line `x tick labels: … -> font …` (and `x bracket
  labels: …`) per saved figure; a WARN only if labels still overlap.
- Not yet: the preview may still overlap, and the saved file size may still
  differ from the requested size (stage 3).

---

## 0za. Edges and pending values read/write the session's own database — added 2026-09-23

**What changed:** drawing/deleting a manual edge, adding/removing a pending
Parameter value, the canvas build and both MATLAB command generators now use
the database of the request's session, instead of a global lookup beside it
(cleanup-audit F10). Backend only; nothing should look different.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Open two databases in two tabs.
2. In tab A: draw an edge, add a pending value to a Parameter, delete the edge.
3. In tab B: refresh.

**What you should see**
- Tab A's edge and pending value appear (and the edge disappears) in tab A only.
- Tab B shows none of them.
- "Copy MATLAB command" in tab A includes tab A's manual wiring.

---

## 0z. Saving a figure never times out in the save dialog — added 2026-09-23

The webview used to fail any request not answered within 30 s. That included
the Save dialog itself, so taking longer than 30 s to choose where to save gave
"Could not save: Request pick_save_path timed out". The webview now has no
timer. The extension's `scistack.rpcTimeoutMs` (default 300 s) is the only one,
and it applies only to requests that go to Python.

**Backend**
1. Pull, then **reload the VS Code window**. This change is in the extension
   bundle (`extension/dist/extension.js`) as well as the webview bundle, and
   a GUI Restart does not reload the extension.
2. Open the extension's SciStack output channel.

**Frontend**
1. Open a plot tab, click **Save figure**, and leave the Save dialog open for
   over a minute. Then pick a file.
   - Expect: the save starts ("Saving this figure at full resolution…") and
     completes. No "timed out" message.
2. Do the same with **Save all** (folder picker) and **Save data** (CSV).
3. Optional: set `scistack.rpcTimeoutMs` to `5000`, reload, and trigger a slow
   plot resolve.
   - Expect: the panel shows "no response from the Python server for
     'plot_resolve' after 5s". When the server does answer, the output channel
     shows `RPC late response: plot_resolve (id=…) answered after …ms, …ms
     after the timeout gave up on it`. Reset the setting afterwards.

## Before any session: common setup

**Backend**
1. Make sure the committed bundles are current. Items 0q and 0p (2026-09-22)
   are the newest; both vite targets were rebuilt for them before committing.
   If you have pulled frontend changes since, rebuild both targets:
   ```
   cd scistack-gui/frontend
   npm run build
   VITE_BUILD_TARGET=webview npm run build
   ```
2. Open the real project folder in VS Code (for example Stroke-R01-Aim-2) and
   open the database in the SciStack extension.
3. After pulling Python changes, click **Restart** in the GUI toolbar (or reload
   the VS Code window) so the Python server loads the new code.
4. Keep `scistack.log` open (`tail -f scistack.log` in the project folder). Most items
   below name a log line that confirms the backend did the right thing.

**Frontend**
- Plot Studio opens from a Variable node on the DAG canvas (**📈 Plot**).
- If a panel goes blank, the render error is reported to `scistack.log` by
  `ClientErrorBoundary`. Search for `report_client_error`.

---

## 0w. Schema location picker: every indeterminate box responds — added 2026-09-23

**What changed:** a checkbox in either pane of the location picker ignored
clicks when its gap was caused by the OTHER pane (e.g. untick `trial=1` on the
left → every subject on the right is indeterminate and could not be re-ticked;
or a subject on the left could not be re-ticked). One tick rule
(`withNodes` in `locationSelection.ts`) now repairs both halves. Frontend only —
both bundles rebuilt.

**Frontend** (Plot Studio → location picker)
- [ ] Right: untick `subject=1 / trial=1`. Left: `subject=1` goes indeterminate. Click it → every `subject=1` location on the right is ticked again.
- [ ] Left: untick `trial=1`. Right: each subject goes indeterminate. Click `subject=1` on the right → its whole subtree ticks, including `trial=1`; other subjects' `trial=1` stays unticked, and left `trial=1` turns indeterminate.
- [ ] Left: untick `subject=1`. Right: tick `subject=1` → it comes back fully; the footer shows no "−1 subject".
- [ ] Right: untick every location one by one. The LAST untick leaves every box unticked (it used to re-tick them all); the footer reads "All locations (−N subject)". Then tick one trial → only that trial is ticked.

## 0y. Schema Selection honoured by MATLAB runs and pipeline runs — added 2026-09-23

**What changed:** a node's Schema Selection (the location picker) now applies
exactly on MATLAB runs (it used to be squashed into per-key lists and could run
more than selected) and on pipeline runs, Python and MATLAB (they ignored it).
Backend + MATLAB only.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. On a MATLAB node, pick a RAGGED selection (all of one subject, plus one
   session of another) and click **Run**.
2. Run the whole pipeline containing that node (Python or MATLAB).

**What you should see**
- The generated command has a `'locations', '{"exclude_levels": …, "include": …}'`
  line, and MATLAB's `… N iterations` line counts only the selected locations.
- The pipeline run iterates the same locations as the node's own Run.

---

## 0x. MATLAB addpath breakdown in scistack.log — added 2026-09-23

**What changed:** the generated MATLAB script now times each `addpath`
directory (addpath was ~4.4 s of every run's ~4.7 s preamble). Backend only.

**Backend**
1. Pull, then **Restart** the GUI.

**Frontend**
1. Run any MATLAB function node.

**What you should see**
- In `scistack.log`, right after `[timing] matlab_preamble …`: one line
  `[timing] matlab_addpath: TOTAL=…s (dirs=N, already_on_path=K,
  path_entries=A->B, slowest=…s <dir>)`. Send it to Claude: it decides whether
  the fix is fewer folders, skipping folders already on the path, or one slow
  network folder.
- Set the log level to DEBUG to see one `addpath … already_on_path=… <dir>`
  line per folder.
- Also after that run (F35): `[provenance] captured 1 source unit(s) for
  fn=<name> @ <hash>` and NO `source NOT captured … recipes have drifted`
  warning. MATLAB functions now keep their code per version.

---

## 0w. Schema Level: automatic by default, same on every route — added 2026-09-23

**What changed:** an unset Schema Level is now "automatic" everywhere. Every
route (Python Run, Python pipeline, MATLAB Run, MATLAB pipeline script) and the
settings panel ask one owner: stated on the node, else where THIS node last
ran under its current wiring, else its inputs' level, else every key. MATLAB
used to run every populated key (`loadDemographics` ran 714 times on one file).
Unticking every box (`[]`) now means one call on every route (a Python Run used
to iterate EVERY key). Frontend rebuilt (both targets).

**Backend**
1. Pull, then **Restart** the GUI.
2. Keep `scistack.log` open; every run logs one `[schema-level] … -> iterating …
   (<rule>) via <route>` line.

**Frontend**
1. Select `loadDemographics`. If you set its level by hand earlier, click
   **Use automatic**.
2. Select a node that has never run, wired to a trial-level variable and a
   subject-level one.
3. On any node, untick one box, then click **Use automatic**.
4. Run `loadDemographics` (MATLAB).

**What you should see**
- Step 1: the Schema Level boxes are faded, the hint reads "Automatic — the
  finest level its inputs carry · one call over the whole dataset", no box ticked.
- Step 2: boxes subject…trial ticked (faded), hint "Automatic — the finest level
  its inputs carry".
- Step 3: after the untick the hint reads "Set on this node" and the rest of the
  boxes stay ticked (they start from the automatic level, not from "all").
  **Use automatic** returns to the faded state, and it survives a canvas refresh.
- `as_table` no longer implies one call (F32, 2026-09-23): a never-run Python
  node with `as_table` on and no level set now runs at its automatic level,
  one table per location. To aggregate, untick the keys to pool over (untick
  all for one call). Nodes that already ran as one call keep doing so.
- Step 4: the MATLAB log shows `1 iteration: no metadata`, and `scistack.log`
  shows `[schema-level] loadDemographics … -> iterating nothing: one call over
  the whole dataset (the finest level its inputs carry) via matlab run`.

---

## 0v. One Parameter node after a run; no false "not reflected" chip — added 2026-09-23

**What changed:** (B1) a Parameter whose declared name differs from the
argument it feeds (`gaitrite_config` → `gaitRiteConfig`) got a second node
after the function's first run, with only one of the two wired. Runs now
record the declared Parameter name and the canvas builds one node.
(B2) a node with "every column, one call each" selected showed "saved column
selection not reflected by its last run" after running. Backend + MATLAB only —
no frontend rebuild.

**Backend**
1. Pull, then **Restart** the GUI (the database gains a `declared_name`
   column on first open; the log says `added declared_name column`).
2. Keep `scistack.log` open.

**Frontend**
1. Unhide the two extra Parameter nodes you hid earlier today, if you want to
   see them go: they are history from the runs before this fix and will stay
   until those functions are re-run.
2. Re-run `loadGaitRiteOneFile` (MATLAB) from its node's **Run** button.
3. Create a new Parameter whose name differs from the argument it will feed,
   wire it into a never-run function, and **Run** it (MATLAB and, if you have
   one, a Python function).
4. Look at `calculateSymmetryOneVector` (input `v` set to every column).

**What you should see**
- The generated MATLAB command ends its `scidb.for_each` call with
  `'parameter_names', struct('gaitRiteConfig', 'gaitrite_config')`.
- `scistack.log`: `[provenance] fn=…: N constant edge(s) named by declared
  Parameter; argument->Parameter {'gaitRiteConfig': 'gaitrite_config'}`, then
  on the rebuild `[graph_builder] 1 Parameter edge(s) feed an argument of
  another name …`.
- Steps 2–3: after the run there is ONE Parameter node, still wired to the
  function. No new `param__gaitRiteConfig` node. If a history-only node does
  appear, the log names it: `build_parameter_nodes: … come from run history
  alone, not a declaration: […]`.
- Step 4: no "saved column selection not reflected by its last run" chip.

---

## 0u. Run a never-run MATLAB node from its own Run button — added 2026-09-23

**What changed:** a MATLAB node that has never run but is wired on the canvas
(grSides: `GAITRiteLoaded` → `grTableIn`, `Demographics["PareticSide"]` →
`side`) failed on Run with `unhashable type: 'list'`. Never-run targets now
use the same input-type shape as history. Backend only — no frontend rebuild.

**Backend**
1. Pull, then **Restart** the GUI.
2. Keep `scistack.log` open.

**Frontend**
1. On a function node that has never run (grSides, or a fresh node wired to
   one input and one output), click **Run**.
2. Optional: wire TWO variable nodes into the SAME input of a never-run MATLAB
   node, click **Run**.

**What you should see**
- Step 1: the MATLAB command is generated and runs; no `unhashable type`
  error. The log shows `scoped to node fn__grSides__… — 1 target(s)
  (inferred from edges, never run), 0 name-scoped history row(s)` (the old
  misleading `1 of 0 variant row(s)` line is gone).
- Step 2: the run is refused with `… have more than one candidate producer
  type … Wire exactly one variable type into each input.` — it must NOT run
  some other node's history.

## 0t. Source-declared entities are read-only in the sidebar — added 2026-09-23

Backend (`target_file_service.entity_editability`, RPC `get_entity_editability`) + frontend (`PathInputSettingsPanel`, `ParameterSettingsPanel`, `ReadOnlyDeclarationBanner`). **Rebuild both bundles.**

- [ ] Select a PathInput declared in a MATLAB script (e.g. `grPathTemplate`, `main_entrypoint_aim2.m`) → a grey "Read-only — declared in source" banner names `main_entrypoint_aim2.m:32` (file name only, not the full `Y:\…` path); Template, Root Folder, alternate input, Add and × are all greyed out and can't be typed into.
- [ ] Same for a Parameter declared in a `.m`/`.py` outside the entities file → banner shown; Add value, ×, and the Generate inputs/Replace values button are all disabled.
- [ ] Select a PathInput/Parameter declared in `scistack_entities.toml` → no banner, everything editable exactly as before.
- [ ] Edit the declaration in the `.m` file, hit 🔄 Refresh Code, reselect the node → the new values show.
- [ ] `scistack.log` shows `get_entity_editability: path_input '<name>' -> editable=False reason=read_only file=… line=…` on each selection.

---

## 0s. One project root; one load-errors list — added 2026-09-23

Backend only (`scifor.project_root`, `registry.all_load_errors`); no frontend rebuild needed.

- [ ] Open a project, then run a function fed by a PathInput with no `root_folder` → it resolves under the opened folder. `scistack.log` shows `[pathinput] project root override set to <that folder>` at load.
- [ ] A project whose `scistack.toml` has `[schema_keys]` → tables and plots still follow the declared level order.
- [ ] Break one Python entity and one MATLAB `.m` file → both errors still appear wherever load errors are shown (the registry panel and the project scan).
- [ ] MATLAB terminal run via the generated command → rootless PathInputs still resolve under the project.

---

## 0r. A new database opens on a blank canvas — added 2026-09-23

Backend only (`scope_filter.resolve_scope_view` + `declared_only` flag); no frontend rebuild needed.

- [ ] Create a new database in a project whose source declares Parameters and PathInputs → the root canvas is EMPTY; they are all listed in the sidebar.
- [ ] Drag a Parameter from the sidebar onto the canvas → it appears, showing its declared values; reload the window → it is still there.
- [ ] Same for a PathInput.
- [ ] Delete a placed, never-run Parameter/PathInput from the canvas → it leaves the canvas and does not come back on refresh (still in the sidebar).
- [ ] Open an existing database that has runs → every node with history is still on the canvas as before.
- [ ] An existing database where a never-run Parameter was wired to a function but never dragged → the Parameter and its edge are still shown.

---

## 0q. Variants panel — "why does this variable have more variants than I expected?" — added 2026-09-22 — SUPERSEDED 2026-09-30: the panel was replaced by the Variants popup; see 0zzr

**What changed:** `Inspector.topologies` (already in the Python API and behind
`scidb variants <name>`) now has a GUI surface. It is **bottom-up**, where the
existing Provenance panel is top-down: you cannot pin a variant you do not know
exists. The `load:` line is the reason it exists — it is the only place in the
GUI where "this variant is not what a run will read" is visible. Plan:
`.claude/plan-topologies-panel.md`.

**Backend:** `scistack_gui/services/variants_service.py`,
`api/provenance.py` (`variable_topologies`), plus `variant_verdict` /
`location_sample` moved into `scidb/inspect/api.py` so the terminal and the
panel share one owner. **Frontend:** `components/Variants/TopologiesPanel.tsx`
+ `topologies.ts`. Both bundles rebuilt.

**Steps:**

1. Open the Stroke-R01-Aim-2 database. Click **🧬 Variants** in the toolbar and
   pick `GAITRiteLoaded`.
2. You should see **one topology** — `loadGaitRiteOneFile(...) → GAITRiteLoaded`
   — with **two variants** under it, differing in their `run` chip
   (`distribute=false` / `distribute=true`).
3. **The check that matters:** the older one should read
   `load: SUPERSEDED (an older run-option set)`, greyed and struck through, and
   the newer one `load: CURRENT`. Two variants that look equally alive is the
   bug this panel exists for — *tell me if they read the same*.
4. Compare with the terminal: run the `scidb variants GAITRiteLoaded` line the
   panel prints. The two must agree, variant for variant.
5. Tick **Show every location** and confirm the location lines grow from a
   sample (`subject/session/speed — SS01/BL/SSV, … (+417)`) to the full set,
   and that the panel stays responsive with 450 of them.
6. Right-click a **variable node** on the canvas → **🧬 Variants…**. The panel
   should open already on that variable. Confirm this is a *separate* menu
   entry from Provenance — they answer opposite questions.
7. Pick a variable with no producing steps (a raw-saved one). It should say so
   in words, not show an error.
8. `scistack.log` should carry `[variants] <name>: N topology/ies, M variant(s),
   K not current`.

---

## 0p. A node that is rewired and run stays ONE node — added 2026-09-22, revised 2026-09-23

**What changed:** a canvas function node's id is no longer
`fn__{fn}__{wiring_id}` — a hash of its *recorded* input bindings. It is
allocated once (`fn__{fn}__{random}`) and remembered in a new `_node_wiring`
table, with `wiring_id` demoted from identity to attribute. Plan:
`.claude/plan-node-identity.md`; argument: `docs/claude/node-identity.md`.

This is the fix for the 2026-09-22 session where drawing
`Demographics → grSides.side` and running produced **two** `grSides` nodes, and
where `schemaLevel` silently stopped applying and had to be re-entered.

**Backend:** `scistack_gui/node_wiring.py`, `domain/node_identity.py`,
`api/pipeline.py`, `domain/graph_builder.py`, `services/execution_service.py`,
`services/matlab_command_service.py`.
**Frontend:** the ambiguity dialog in `components/DAG/PipelineDAG.tsx`.

**Read this first — this one is a CLEAN BREAK.** There is no migration. On the
first build of an existing database every function node gets a brand-new id,
so **saved positions, node settings, hides and hypothesis membership keyed by
the old ids stop resolving**. Expect the canvas to re-lay-out and expect to
re-set node settings, once. That is intended (D-2026-09-22-3/-4).

Do this on a **copy** of the real database first, or on a scratch project, so
you can see what the churn actually costs before paying it on Stroke-R01-Aim-2.

**Steps:**

1. **The first open.** Open a copy of the real project. `scistack.log` should show
   `[node_identity] allocated N node id(s)` once, then
   `[node_wiring] <node> now runs as wiring <W>` per wiring — and **nothing**
   on later refreshes. Nodes will be re-laid-out; note anything else that
   looks lost so we can decide whether it should have been.
2. **Ids do not churn.** Refresh, switch hypothesis tabs, come back. The node
   ids must be identical every time. *Any churn here is a bug, not the break.*
3. **The grSides shape.** Draw an edge onto an unbound parameter of a node that
   has already run (`Demographics → grSides.side`). Set something distinctive on
   that node first — a **schema level** and a **column selection**.
4. Run the node from the canvas.
5. **The check that matters:** afterwards there should be **ONE** node, in the
   same place, still carrying the schema level and the column selection you set.
   Not two. *Tell me if a second one appears.*
6. **Its handles show the NEW shape only.** The node should show `side` bound,
   and should NOT have grown an extra handle or edge for the shape it had
   before. `scistack.log` says `[pipeline] N wiring(s) are history rather than a
   node's current shape` when that has happened.
7. **Run it again.** It must run the shape it has now — not also re-run the
   records it produced before you drew the edge. Check the run's target count.
8. `scistack.log` should carry `[execution] run <id> on node <n> ('grSides') claims
   N wiring(s) … recorded at dispatch` before the run, and NOT
   `[pipeline] manual edge … moved onto …` (that repair path is deleted).
9. **The same, from the terminal.** Repeat on a MATLAB node run through the
   MathWorks terminal, and again by running the pipeline (not the single node).
   Same answer: one node.
10. **A script run.** Draw an edge, then run the equivalent `for_each` from a
    Python script instead of the GUI. On the next canvas refresh it must still
    be one node — this is the inference path rather than the dispatch record,
    and `[node_identity] wiring <W> of 'grSides' attributed to <node> — that
    node STATES it` is the line that proves it fired.
11. **A genuinely new node is still new.** Drag a fresh function node in, wire
    it to *different* inputs, run it. It must be its own node, not merged into
    anything.
12. **The ambiguity popup.** Drag a second copy of a node and wire it identically
    to the first. On the next build a dialog should say they are wired the same,
    name both, and say runs go to one of them until they differ — and that
    nothing was merged. Dismiss it; it must not come back on every refresh.
    *Tell me if it nags.*
13. **A previously-duplicated node.** If the real database still has the two
    `grSides` nodes from 2026-09-22, they stay two nodes — there is no absorb.
    Hide or rewire one. It must not come back.
14. **Failures are loud now.** If the identity machinery ever cannot answer,
    the build fails rather than drawing something unverified. If you see the
    canvas refuse to load with a `_node_wiring` traceback, that is the design
    working — send me the traceback.

---

## 0o. Saved figures are numbered, with a manifest — added 2026-09-22

**What changed:** saving a fanned-out plot used to name each file after its
figure label. A Variant label spells out the constants that define it, so one
`gaitRiteConfig` dict produced a 630-character path — over Windows' 260 — and
three saves failed with `FileNotFoundError`, which reads like a missing
folder. Files are now `<name>_v1.svg`, `<name>_v2.svg`, … and a sidecar
`<name>.figures.json` records what each number holds. Plan: Problem 7 in
`.claude/plan-run-state-and-duplicate-nodes.md`.

**Backend:** `scistack_gui/services/plot_service.py`. **No frontend change.**

**Steps:**

1. Open a plot that fans out over more than one figure (a Variant or an
   ITERATE role). **Save all figures** into a folder. You should get
   `<name>_v1`, `<name>_v2`, … — short names — plus `<name>.figures.json`.
2. Open that JSON. Each entry should name its file, the figure it holds, and
   the full plot settings. *This is the thing that has to make sense to you in
   six months — tell me if it does not.*
3. **Save again without changing anything.** The same files should be
   overwritten; no `_v3` should appear.
4. **Change a setting** (y-limits, grouping, kind) and save again. This time
   new numbers *should* appear, and the old files must be untouched.
5. Save a **single** figure to an explicit filename. It should keep exactly
   the name you gave it, with no number and no manifest.
6. Try saving into a deeply nested folder with a long path. You should get a
   clear "path is N characters, over Windows' 260-character limit" message
   rather than a file-not-found error.

**Judgement call to confirm:** `emg_v1.png` is less self-describing than the
old `emg_subject_1.png`. Short was chosen because the label is unbounded, and
the manifest carries more than a filename could. If the numbering feels worse
in practice for short labels, say so — a hybrid is possible but makes the
numbers unstable, which is why I did not do it.

---

## 0n. Node colours: correct, cascading, and refreshed — added 2026-09-22

**What changed:** three separate defects that together made the canvas
colours untrustworthy. Found by reading `scistack.log` from the 2026-09-22
session. Plan: `.claude/plan-run-state-and-duplicate-nodes.md` (Problems 1, 2
and 4). Docs: `run-option-variants.md` §"The third consumer",
`manual-edges-on-history-nodes.md` §Colour, `matlab-run-completion.md` §5.

1. **A finished step could be red forever.** If a function had ever been run
   under different `distribute`/`as_table` settings, the colour check kept
   counting work against records no run would ever load. `grSides` sat at
   `red — 130 expected invocation(s) not present` through four clean re-runs.
2. **Red did not spread across an edge you drew.** Colours were computed from
   the recorded wiring only, so a step fed by a hand-drawn edge had no
   upstream to inherit from. `loadGaitRiteOneFile` red, everything downstream
   of it green.
3. **Terminal MATLAB runs never asked the canvas to repaint.** 4 refresh
   messages in a 55-minute session against 9 runs, none after a run.

**Backend:** `scidb/provenance/query.py`, `scidb/store/database.py`,
`scistack_gui/domain/graph_builder.py`, `domain/run_state.py`,
`api/pipeline.py`, `api/run.py`, `matlab_run_watch.py`. Pull and reload the
VS Code window. **No frontend change — no rebuild needed.**

**Steps:**

1. Open the Stroke-R01-Aim-2 database. Look at `grSides`. It should now be
   **green** if its work is complete. In `scistack.log`, the line
   `node grSides: red — 130 expected invocation(s) not present` should be
   gone. *(If it is red with a different, smaller number, that is a real
   shortfall — tell me the number.)*
2. Run a MATLAB node from the canvas and **do not touch anything**. When
   MATLAB finishes, the canvas should repaint on its own — the node's colour
   should update without you clicking Refresh or switching tabs. In
   `scistack.log` look for `[notify] Emitting dag_updated` immediately after the
   run's verdict.
3. Open a plot of a variable the run just wrote. It should show the **new**
   data without you reopening the tab (the plot cache is dropped by the same
   announcement).
4. Make something upstream go red on purpose — the easiest is to add a new
   subject folder on disk that a loader has not loaded yet. The loader should
   go red, **and so should every step downstream of it**, including ones
   connected by edges you drew by hand. Before this change red stopped at the
   first drawn edge.
5. Check the location picker on a loader node still lists what you expect. It
   now uses the same "which records count" rule as loading, so it may show
   slightly fewer entries than before if your database has mixed-run records.
   *(This one is a behaviour change with no automated test — worth a look.)*

**What is NOT fixed yet:** the duplicated `grSides` node is still there
(Problem 3), so grSides still runs twice per click and still blocks the
database while it does. Expect that to look wrong; it is next.

---

## 0m. MATLAB runs report when they actually end — added 2026-09-22

**What changed:** the big one. A MATLAB run dispatched to the MathWorks
terminal used to report **success the instant the script was sent** — before
MATLAB had run a line, and whether or not it then failed. It now reports
what actually happened, via two signals: markers the script writes
(`<db stem>.runs/`), and who holds the DuckDB file. Doc:
`docs/claude/matlab-run-completion.md`; plan:
`.claude/plan-matlab-run-completion.md`.

**Expect this to feel slower, and that is the fix:** the node stays on
"⏳ Running in MATLAB…" for the real duration instead of flicking green.

**Backend:** new `scidb/run_markers.py`, new
`scimatlab/.../+scidb/run_marker.m`, new `scistack_gui/matlab_run_watch.py`,
plus `api/matlab_command.py`, `api/run.py`, `db.py`, `server.py`. Pull,
**reinstall/refresh so MATLAB sees the new `+scidb/run_marker.m`** (it is on
the addpath the generated script sets, so a normal pull is enough), and
reload the VS Code window.

**Frontend:** both bundles rebuilt — new `unknown` run status, and a
✕ stop-waiting control on running MATLAB nodes.

**Steps — the happy path:**

1. Run a MATLAB node. While it runs, check `<your db stem>.runs/` next to
   the `.duckdb`: a `<run_id>.started` file should appear almost
   immediately, with MATLAB's PID in it.
2. The node should stay "⏳ Running in MATLAB…" for the whole run, then go
   green **when MATLAB finishes** — not before. The `.runs` folder should be
   empty again afterwards (reported markers are cleaned up).
3. While it is running, click around the GUI. Requests that need the
   database should now report "MATLAB has the database" in well under a
   second instead of hanging for five. *(This is the papercut; tell me if it
   still feels slow.)*
4. Also while it runs: the canvas should NOT keep refreshing. One refresh
   should land after the run finishes.

**Steps — the paths that used to lie:**

5. **A failing run.** Break a MATLAB function (a typo is fine) and run it.
   The node must go **red**, and the run's row should carry MATLAB's own
   error — e.g. `MATLAB:undefinedFunction: Unrecognized function...`.
   Previously this showed green.
6. **Ctrl-C mid-run** in the MATLAB Command Window. Within ~20 s the node
   should resolve to **`?` unknown** (amber), saying MATLAB stopped without
   reporting and that whatever it wrote is still in the database. It must
   NOT say success, and should not say a plain failure either.
7. **Close MATLAB entirely** mid-run. Same as 6, and the message should add
   "the MATLAB process is gone".
8. **A pyenv failure.** If you can, point `scistack.pythonPath` at a broken
   interpreter and run. After ~2 minutes the node should say **"MATLAB never
   started this run"** — distinguishable from 6/7, which is the reason
   `.started` is written before the preamble.
9. **Stop waiting.** Start a run, then close MATLAB, then click the ✕ on the
   node before the grace expires. The node should resolve immediately as
   cancelled. Confirm the tooltip is accurate: it stops the GUI waiting, it
   does not stop MATLAB.
10. **Clipboard tier.** If you have no MathWorks extension, run a node so
    the script goes to the clipboard, then paste it into MATLAB yourself.
    The node should still report properly when it finishes — previously this
    was a black hole.

**Diagnostics if anything sticks:** Command Palette ▸ **SciStack: Show
MATLAB Run State**. It prints the marker directory, whether each marker
exists, MATLAB's PID and the last lock probe for every run being watched.
Please paste that output if a node hangs.

---

## 0l. Every plot opens its own tab + MATLAB across databases — added 2026-09-22

**What changed:** two things, both from the same multi-session work
(`.claude/plan-multi-session-tabs.md` stages 4 and 5).

1. **Plot tabs no longer reuse one tab.** Plotting a second variable used to
   retarget the open Plot Studio, destroying the figure you were looking at.
   Every plot now opens its own tab, titled with its database.
2. **MATLAB is treated as the one shared resource it is.** Each database
   writes its own generated script file, and a Run is refused while another
   database's MATLAB run is being dispatched.

**Backend:** `extension/src/{plotPanel,dagPanel,matlabTerminal,
matlabConnectionGate,sessionCore,session}.ts`; bundles rebuilt. Pull and
**reload the VS Code window**.

**Frontend:** `PlotRoot.tsx` simplified (no retarget path);
`PlotStudio.tsx` badges its database beside the title.

**Steps — plot tabs:**

1. On one database, right-click a Variable ▸ **Plot**. Then plot a *second*
   variable. You should now have **two** plot tabs, both open, the first
   figure untouched. (Before: one tab, first figure gone.)
2. Each tab's title reads `Plot — <Variable> · <db>.duckdb`, and the
   studio's own header shows the database in grey after the shape badge.
3. With two databases open, plot from each. Start a **Save** in one — only
   that tab shows "Saving…", and only that tab returns to normal when it
   finishes. (The notification must not cross databases.)
4. Close a canvas tab — its plot tabs close with it; the other database's
   plot tabs stay.

**Steps — MATLAB (only if you use the MATLAB path):**

5. Run a MATLAB node. In the SciStack Output Channel, the dispatch line
   should name a per-database script:
   `wrote N-char script to …/scistack_run_<8 hex chars>.m`. Two databases
   must show two different filenames.
6. **Only the MathWorks terminal is shared.** If your MATLAB runs go through
   the *sidecar* (no MathWorks extension, or no MATLAB terminal open), each
   database has its OWN MATLAB process already — start a long run in A, then
   run in B: both should proceed in parallel, neither blocked. This is the
   case that matters most; an earlier version of the gate wrongly blocked it.
7. **If you do use the MathWorks terminal:** with a MATLAB run just
   dispatched from database A, immediately click Run on a MATLAB node in
   database B. You should get: *"MATLAB is running A.duckdb right now… wait
   for that run to finish"*, and B's node must return to idle rather than
   sticking on "running".
8. **Known limit, please confirm it behaves as described rather than
   worse:** that refusal covers the dispatch window only. Clicking Run in B
   well into a long MATLAB *terminal* run in A is NOT refused — nothing
   tells VS Code when a terminal run ends. If you hit this in practice, say
   so; the fix is run markers written by MATLAB itself
   (`.claude/plan-matlab-terminal-run-tracking.md` Stage 2).

---

## 0k. Several databases open at once — added 2026-09-22

**What changed:** the extension now opens **one tab per database**. Each open
`.duckdb` gets its own Python server, its own canvas tab, its own plot tabs
and its own file watcher. Before, opening a second database killed the first
one's server and reused its canvas — the graph changed but the header kept
the **old** filename (this is the bug you reported). Doc:
`docs/claude/gui-multi-session.md`; plan:
`.claude/plan-multi-session-tabs.md` (Stages 0-2).

**Backend:** `extension/src/{session,sessionCore,extension,dagPanel,plotPanel,
pythonProcess,serverArgs,panelRegistry}.ts`; both vite bundles and
`dist/extension.js` rebuilt. Pull, then **reload the VS Code window** (not
just Restart Python — the extension host itself changed).

**Frontend:** the canvas header reads the database name injected into the
webview instead of fetching it once on mount.

**Steps:**

1. **Open Pipeline** on database A. Note the tab title: it should now read
   `SciStack — A.duckdb`, not `SciStack Pipeline`. The header inside the
   canvas should name A with no "loading…" flash.
2. **Open Pipeline** again, on a *different* database B. You should get a
   **second tab**, `SciStack — B.duckdb`, with A's tab still open and still
   showing A's graph and A's name. *(This is the reported bug: before, there
   was one tab and it showed B's graph under A's name.)*
3. Switch back to A's tab. Its graph, its Runs dock and its header must all
   still be A's. Run something small in A, then in B — neither run should
   appear in the other's console.
4. **Open Pipeline** on A a third time. No new tab and no new server: A's
   existing tab is revealed. The Output Channel says
   `[session] A.duckdb is already open — revealing its tab`.
5. Bottom-left status bar: one `$(database) SciStack: <name> (+1)` item that
   follows whichever tab you are looking at. Click it — you get a database
   picker. (Before, every open left a stale item behind.)
6. Command Palette ▸ **SciStack: Show Open Sessions**. The Output Channel
   lists both databases with their project roots, debug ports, and plot-tab
   counts, the focused one marked `*`.
7. Check the Output Channel generally: every line should be prefixed
   `[A.duckdb]` or `[B.duckdb]` so the two servers can be told apart.
8. Plot a variable from A's canvas and one from B's. Each plot tab's title
   ends with its database (`Plot — StepLength · A.duckdb`) and each talks to
   its own server. Save a figure from A's tab — only that tab leaves
   "Saving…".
9. Close A's canvas tab. A's server and A's plot tabs close with it; B is
   untouched. The status bar drops to B alone.
10. **If you use a multi-root workspace:** open a database from each folder
    and confirm in **Show Open Sessions** that each one's `project=` is its
    *own* folder. Previously both got the first folder, so the second
    discovered the wrong code.

**What to look for:** any place that still says the wrong database name —
that is the class of bug this change is about.

---

## 0j. Plot a CSV with no database open — added 2026-09-22

**What changed:** right-click ▸ **Plot CSV** no longer needs a pipeline open.
It starts a database-less `--plot-only` server (no project init, no code
discovery, no `configure_database`) shared by every CSV tab. Plan Stage 6.

**Backend:** `scistack_gui/server.py` (`--plot-only`, `--log-file`, `--db`
now optional), `api/handlers.py` (`Handler.db_optional`), `api/plot.py`.
Pull and reload the window.

**Frontend:** "Add to pipeline" is hidden on a CSV tab.

**Steps:**

1. With **no** pipeline open, right-click a `.csv` in the Explorer ▸
   **Plot CSV**. A plot tab opens and draws. (Before: "Open a pipeline
   first".) The Output Channel shows `[plot-only] Spawning: … --plot-only`
   and `No database — CSV plotting only`.
2. In that tab: picking axes, changing the plot kind, **Export code** and
   **Save** all work. **Add to pipeline** is absent — a CSV has no project to
   write an endpoint into.
3. Right-click a second `.csv`. It reuses the same plot-only server (no
   second `Spawning` line).
4. Now open a real pipeline as well, and check **Show Open Sessions**: the
   plot-only server is listed with `db=(none — plot only)` and is *not*
   offered by **SciStack: Switch Database**.
5. Command Palette ▸ **SciStack: Plot Variable…** with only CSV tabs open
   should say a database is needed, not fail obscurely.
6. The plot-only server's log goes to the extension's own storage folder, not
   next to your CSV. Check no stray `scistack.log` appears beside the data.

---

## 0i. Lines span the innermost grouping layer only — added 2026-09-21

**What changed:** a joined line — a "Show sample" line and a spaghetti's own
polyline alike — now runs along the **innermost** grouping layer only and
never crosses a bracket (the layers above it). Before, a subject's line ran
across every x position of the panel: bars grouped `[ColName, session]`
joined `pre·A → pre·B → post·A → post·B`. The auto-join rule now asks
"does the shown key recur across the innermost layer?" (`roles.
line_recurrence`), so a synthetic innermost layer (`ColName`, `Variant`)
joins where it used to refuse ("no grouping layer is a schema key").
Plan: `.claude/plan-sample-line-span.md`.

**Backend:** `scistackplot.roles` / `reduce` / `render.*` / `codegen` /
`capability`; pull and restart the GUI server.

**Frontend:** both bundles rebuilt (the Join tooltip names the span and the
brackets); pull, rebuild if you build locally.

**Steps (a table-valued variable, Plot Studio):**

1. Bar +/- Error, 2+ columns selected, Grouping `ColName` (first / innermost)
   then `session`; `subject` + `trial` collapsed. Tick `subject` under Show
   sample, Join = Auto. The Auto option reads "(lines)"; each subject's
   line joins its columns **inside one session bracket** and stops there —
   no line runs from the last column of `pre` to the first of `post`.
   Hover the Join points label: the tooltip names `ColName` as the layer a
   line spans and `session` as what it never crosses.
2. Move `session` above `ColName` in the Grouping list (session innermost).
   Lines now run `pre → post` inside each column bracket. The granularity
   sentence under the checkboxes reads "Lines join the points across
   session within each ColName."
3. Grouping `ColName` only: lines across the columns (this used to be
   points with "no grouping layer is a schema key").
4. Set **Colour by** on the OUTER layer (the bracket): lines unchanged, bars
   painted. Colour by the INNER layer: the runs split per colour, so with
   two colour levels each run is one point (known, unchanged; set "Colour
   points by" `subject` to get lines across the colours).
5. Save PNG: the export draws the same runs (one per subject per bracket).
6. Spaghetti kind, Grouping `subject` (lines), `session`, then a third
   layer every subject has at every level (a speed, a variant, `ColName`):
   each subject's polyline is drawn once per bracket, never across it.
   Save PNG: same (`units=_run` in the generated code).
7. scistack.log at DEBUG: `overlay join: shown=[…] span='ColName'
   brackets=['session'] … -> True (…)` and `sample overlay: N point(s) in
   panel …; R run(s) over S identity(ies), span=… brackets=…` with
   R = S × number of brackets.

---
## 0h. "Show sample" survives colouring by the ONLY grouping layer — added 2026-09-21

**What changed:** with one grouping layer (e.g. `ColName`) that is also the
**Colour by** layer, there is no tick layer left, so the marks sit at one
unlabelled x position. The figure carried no `x_order` for that position,
the axis read as numeric, and both renderers dropped the Show-sample overlay
silently (plotly still drew the bars off the empty-string category; the
matplotlib export placed them at NaN). `reduce` now lists the single
unlabelled level as `x_order`, and a shared renderer guard
(`render.base.sample_dropped_reason`) WARNs in scistack.log whenever an
overlay is built but not drawn.

**Backend:** `scistackplot.reduce` / `render.base` / `render.mpl` /
`render.plotly_`; pull and restart the GUI server.

**Frontend:** no rebuild needed.

**Steps (a table-valued variable, Plot Studio):**

1. Bar +/- Error, 2 columns selected, Grouping `ColName` only, Variant and
   one schema key on Separate figures, `subject` + `trial` collapsed. Tick
   `subject` under Show sample, Join = Lines. Points + lines appear.
2. Set **Colour by** to `ColName`. The two bars take two colours at one
   tick, and the points/lines are **still drawn** inside their bars (this
   used to make them vanish). Set "Colour points by" `subject`: same, with
   the overlay in the subject palette and a subject legend.
3. Set Colour by back to none: overlay unchanged.
4. Save PNG: the export shows both bars AND the overlay at the single tick.
5. scistack.log: no `sample overlay panel … NOT drawn` WARN line during any
   of the above.

---

## 0g. No on-mark labels under a "Show sample" overlay — added 2026-09-21

**What changed:** ticking any Show-sample key on a **Bar +/- Error** plot used
to label every bar with its level name (`pre`, `post`, `stim · pre`, …).
That text was the hover payload riding in the plotly trace's `text` field,
which plotly paints onto bars. Hover content now travels in `customdata`
(hover-only for every trace type), in the scistackplot renderer.

**Backend:** none — the fix is in `scistackplot.render.plotly_`; pull and
restart the GUI server.

**Frontend:** no rebuild needed.

**Steps (aim2 example, Plot Studio):**

1. Bar +/- Error, Grouping `session`, nothing ticked under Show sample. The
   bars carry no text. Hover a bar: the tooltip names the level and value.
2. Tick `subject` under Show sample. Points appear beside the bars and the
   bars still carry **no text**. Hover a bar: same tooltip as before. Hover a
   point: level, `subject=…`, value.
3. Switch the kind to Box, Violin, Strip, Spaghetti with `subject` still
   ticked: no level names drawn on or beside any mark in any kind; hover
   still names the level.
4. Save PNG (matplotlib path): the export shows no labels on the marks either.

---

## 0f. "Show sample" coloured by its own key — added 2026-09-21

**What changed:** the overlay points (and their lines) can be coloured by one
of the shown keys, independently of the Grouping colour: bars coloured by
intervention group, one colour per subject on top. With it, a joined line runs
ACROSS the marks' colours (pre → post inside one group) — which is what used
to make Lines / Auto (lines) draw nothing when `session` was the coloured
layer. Doc: `docs/claude/show-sample-overlay.md` ("The overlay's own colour").

**Backend:** none beyond the common setup. `scistack.log` gets
`sample overlay coloured by 'subject': N level(s) — joined across colour levels`
at INFO on every resolve.

**Frontend** (the assignment this was built for)
1. Plot Studio → a scalar variable → kind **Bar ± error**. Grouping:
   `session` and `Demographics.InterventionGroup`, `session` ticked as the
   colour. Factors: `subject` and `trial` **Collapse**, `speed` **Separate
   figures**, `ColName` **Separate panels**.
2. Show sample: tick `subject`. Join points: **Auto (lines)**. Before this
   change nothing was joined; now still nothing — each subject's pre and post
   points sit in different-coloured bars, and a line has no colour to be.
3. **Colour points by** → `subject`. Every subject now gets its own colour,
   the same in every panel, and a line joins its pre bar to its post bar
   inside each intervention-group tick. The bars keep the session colours.
4. The legend lists the sessions, then the subjects, titled
   `session / subject`. Click a subject in the legend: that subject's points
   and lines vanish in every panel; the bars stay.
5. Untick the colour on `session` and tick it on `InterventionGroup` instead.
   The lines now run across the session ticks inside one colour slot; the
   subjects keep their colours.
6. **Colour points by** → **Mark's colour**. Back to step 2's figure.
7. Tick `trial` in Show sample too. The dropdown now offers `trial` as well;
   pick it — one colour per trial.
8. **Export code**, save, compare with the preview: same colours per subject,
   same lines, same two-block legend.

---

## 0e. Every GUI method through the handler tables — added 2026-09-21

All ~95 GUI methods are now declared once (`scistack_gui/api/*.py` tables)
and both transports are derived from the rows. Behaviour is meant to be
identical, except where the two copies had drifted and the table settles
it the same way for both:

* the extension's single-node **Run** now passes the clicked node id to the
  run thread (it derived targets by NAME before) and refuses a glue node;
* the extension's canvas refreshes after **create / save / delete glue**
  (only the browser did before);
* the browser can now **cancel / force-cancel a run**, **restore a hidden
  hypothesis**, open the **Provenance panel** and the node **location
  tree** (all were "Unknown method" in the browser);
* the browser now sends the hypothesis scope with **delete Parameter /
  PathInput** and **hide / unhide a Parameter value** (it hid in root
  regardless before).

Backend: nothing to configure. Frontend: **rebuild both vite targets**
(`api.ts` changed; done in the commit, but rebuild if you pull source).

- [ ] VS Code extension: on a hypothesis canvas that has two placements of
      the same function wiring with different constants, click Run on ONE —
      only that node's variants run (the log names its node id).
- [ ] VS Code extension: create a glue node — the canvas shows it without a
      manual refresh; edit + save its body — the consumer turns red.
- [ ] Browser build: start a long run and Cancel it; Force cancel a stuck
      one — both buttons work (they threw "Unknown method" before).
- [ ] Browser build: delete a hypothesis tab, then restore it from the
      hidden list.
- [ ] Browser build: open 🔍 Provenance on a variable node; open View
      Schema Locations on a function node.
- [ ] Either: a bad request (e.g. Run with no function) is refused with a
      message, not "database locked".

## 0d. Hypothesis-scoped settings and hides — added 2026-09-20

A node's run options / schema level / column selections and a Parameter's
unchecked values are now statements made ON a canvas: root's apply on root,
a hypothesis's on that hypothesis; a duplicate copies what it was made from.
Before, every node-config write was global (two placements of one wiring
shared their run options) and a run saw every hypothesis's hidden values at
once. Settings saved before this build were global and still apply on every
canvas until that canvas changes them.

Backend: nothing to configure. Frontend: unchanged (the scope is read off the
node id the canvas already sends).

- [ ] Root canvas: set Distribute on a node, then Duplicate the hypothesis
      (root). The copy shows Distribute ticked (copied).
- [ ] In the copy, untick Distribute. Root still shows it ticked; the copy
      shows it unticked after a reload (its own statement).
- [ ] Run the node from the hypothesis — the log's run options say
      `distribute=False`; run from root — `distribute=True`.
- [ ] Duplicate the copy. The second copy shows the unticked state; ticking
      it back in the first copy leaves the second unticked.
- [ ] Hypothesis: uncheck one value of a Parameter. Run the consumer from
      root — the value still runs; from the hypothesis — it is excluded.
- [ ] Settings saved BEFORE this build (legacy `global` rows) still show on
      every canvas until you change them on one.

## 0c. Plot Studio over both transports (handler table) — added 2026-09-20

The plot family's JSON-RPC methods and HTTP routes are now built from ONE
table (`scistack_gui/api/plot.py`, `PLOT_HANDLERS`), and RPC params are
validated through the same pydantic model as the HTTP body. Behaviour is
meant to be identical; this is a regression check, plus one real fix: the
browser build had no route for **saving named variant sets**
(`plot_variant_sets_save` was missing from `frontend/src/api.ts`).

Backend: nothing to configure. Frontend: **rebuild both vite targets**
(`api.ts` changed).

- [ ] VS Code extension: open Plot Studio on any variable — the panel
      describes, resolves, and the location tree opens (four different
      RPC methods, all through the table).
- [ ] VS Code extension: Save figure (one) and Save data (CSV) — the job
      id comes back at once and progress notifications arrive.
- [ ] VS Code extension: with MATLAB attached and holding the DB, resolve a
      plot — it still renders (the self-managed hold policy came through
      the table).
- [ ] Browser build (`scistack-gui` CLI): name a variant set in the DAG
      popup and save it — before this it threw `Unknown method:
      plot_variant_sets_save` in the console; now it persists and survives
      a reload.
- [ ] Either transport: force a webview render error (or POST
      `/api/client-error` with `{"where":"x","message":"y"}`) — the line
      reaches `scistack.log` at ERROR, with no database needed.

## 0b. Run options reach the compiled pipeline and both code exports — added 2026-09-20

A step's saved **run options** (`distribute`, `as_table`) were honoured by the
single-node **Run** button and by the MATLAB command, but the **compiled
pipeline** (Run Pipeline / Run Scope) and **both code exports** hardcoded
`distribute=False, as_table=None`. So a node set to distribute ran
non-distributed from the pipeline button, and an exported script re-ran the
pipeline as a *different* call — writing a second record at every location.
All three now read the node's config (`scidb.run.foreach_config.RunOptions`).

**Backend**
1. Nothing special. Keep `scistack.log` open.

**Frontend**
1. Pick a function node whose output makes sense distributed (a loader that
   returns one row per trial). Open its settings panel and tick
   **distribute**.
2. Click **Run Pipeline** (not the node's own Run button).
3. In `scistack.log`, find the `resolve_distribute_target: '<key>'` line for that
   function — that is scifor confirming the option took effect. Before this
   fix the line was absent on this path.
4. Now export the pipeline to Python (**Export code**). The generated
   `for_each(...)` for that step must carry `distribute=True`.
5. Export to MATLAB. The generated `scidb.for_each(...)` must carry
   `'distribute', true`.
6. If the step instead uses `as_table`, the same two exports must carry
   `as_table=[...]` / `'as_table', ["..."]`.

**What you should see:** the same run options in all four places — the node
panel, the pipeline run's log, and both exported scripts. A step with no
options set emits neither argument (unchanged).

---

## 0a. Intent vs fact: run origin, "not reflected" marker, per-column run option — added 2026-09-19

Branch `refactor/intent-and-fact` (Stages 4–6 of `.claude/plan-intent-and-fact.md`;
model in `docs/claude/intent-and-fact.md`). Python + both bundles changed.

**Backend**
1. Open a project whose database has an already-run function with a
   column selection saved on its node (or make one: item 11 below).
2. In `scistack.log`, on the first GUI start after pulling, confirm the one-time
   import ran: `[intent_store] imported column selections from N node config(s)`.
   The selections still show on their nodes (Inputs section) — the storage moved
   from `_node_config` to `_intent`, the panel should look identical.
3. Run that node from the GUI. Confirm in `scistack.log`:
   - `[execution] '<fn>': bindings — value: <Type> ("col") · ...` — one line
     naming EVERY signature parameter (unbound ones say `(unbound)`).
   - no `[selector-lost]` and no `[selector-dropped]` line.
4. Run the SAME function from a Python script or the MATLAB prompt with a
   different (or no) column selection. Then click Restart / refresh the DAG.
   - `scistack.log`: `[graph_builder] fn__...: saved column selection not reflected
     by its last run — <param>: stated ..., last run (script) bound ... [script_run]`.
   - `[selector-dropped]` WARN at the start of that script run if it bound the
     whole variable where the GUI's last run had a selection.

**Frontend**
- [ ] After step 4, the node's column chip on the canvas turns amber with a `!`
      and its tooltip says the last run came from a script and did not use it.
- [ ] The Inputs section shows an amber **NOT REFLECTED** note under that
      parameter, wording: "Not used by the last run: it ran from a script, which
      reads source only, and bound ⟨…⟩. This selection (…) applies when <param>
      is run from here."
- [ ] Run the node from the GUI again → refresh → the amber marker is gone.
- [ ] Change a selection on a node that HAS run from the GUI, don't run →
      refresh → note reads "Changed since the last run … Run again to apply …".
- [ ] A node whose function has never run shows "Not run yet — … will apply on
      the first run from here."
- [ ] Run options section: for a node with a `for_columns` (per-column)
      selection, a read-only line **Run once per column** appears, naming the
      parameter(s) and pointing at the Inputs section. It is absent otherwise.
- [ ] Provenance / `scidb variants`: a per-column run's `run_options` reads
      `distribute=false, for_columns=[<param>]`; a whole-table run of the same
      function reads `distribute=false` — the two are distinguishable rows.
- [ ] Duplicate a hypothesis containing a node with a column selection: the copy
      shows the same selection; changing it on the copy leaves the original.
- [ ] MATLAB: generate a run command from the GUI. The script contains
      `py.scidb.provenance.intent.set_ambient_origin('gui');` after the pyenv preamble and
      `...('script');` at the end on both the success and the catch path. After
      running it, the node's last run shows as a GUI run (no amber marker).
- [ ] **Pins survive the panel.** In Plot Studio, add/rename a variant row,
      close the panel, reopen the same variable: the rows are back
      (`scistack.log`: `[plot] <Var>: N stored variant pin(s) replace the default`).
      Open a DIFFERENT variable: its own default, not the other's pins.
- [ ] **MATLAB parity.** For a node whose selection came from a Python
      `Var["col"]` run (no node config), generate the MATLAB command: it loads
      `Var("col")`, not `Var()`.
- [ ] **CLI.** `scidb --db <path> intent <fn>` prints the intent-vs-fact table;
      `--origin script` lists the GUI statements under "not read". `scidb trace
      <Var> <key=val> --intent` appends one block per function in the chain.
- [ ] **Hidden state and edges still work** after the storage move: hide a
      value on a Parameter node, hide/unhide an edge, draw a manual edge,
      stage a pending constant — each behaves as before, and `scistack.log`
      shows `[intent_store] import <name>: N row(s) carried over` once on
      the first start.

---

## 0. Colour is paint + "Show sample" on spaghetti — added 2026-09-21

Backend: `roles.grouping_layers` keeps the coloured layer in the ticks;
renderers no longer dodge (`render.base.MARK_SPAN`, plotly `offsetgroup`);
codegen emits `dodge=False`; `OVERLAY_KINDS` includes spaghetti and the
overlay is placed on each point's line (`SAMPLE_LINE`). Frontend: Grouping
hint / colour-radio wording only. Bundles rebuilt 2026-09-21.

- [ ] **Colour never moves a bar.** Bar plot, grouping `[ColName, session,
      subject]` (innermost first), trial collapsed, one figure per speed.
      Note the bar layout. Tick the colour on `session`, then on `subject`,
      then off. The bars, brackets and tick labels must not move at all —
      only the bar colours and the legend change. `scistack.log` shows the new
      `grouping: ticks=[...] ... colour=X paints only` line with the SAME
      `ticks=` on every one of those resolves.
- [ ] **Coloured innermost layer.** Colour the FIRST grouping entry: same
      layout as uncoloured, bars painted by that layer, legend added.
- [ ] **Save figure** (matplotlib export) and **Generate code** for the
      coloured figure: same layout as the preview (one bar per tick, full
      width). The generated call carries `dodge=False`.
- [ ] **Show sample on a spaghetti.** Spaghetti, lines = subject, ticks =
      session, trial + cycle collapsed. The "Show sample" section is now
      enabled. Tick `trial`: small points appear ON each subject's line
      (at that subject's sideways shift), not on the tick centre, and not
      joined (trial belongs to one session). Tick `cycle`: many more points,
      still on their subject's line.
- [ ] **Show sample on a spaghetti with subject collapsed** (the "every point
      is one subject" shape: lines = speed or group across sessions, subject
      collapsed and drawn one line each): trials land on their subject's own
      line inside the group.
- [ ] **Colour points by** still works on a spaghetti overlay (own colour per
      shown key, second legend block).
- [ ] **Four grouping layers with one coloured** now says "At most 3 labelled
      tick layers" (colouring no longer frees a layer) — expected.

---

## 1. Save data (CSV) — the rows a plot is drawn from — added 2026-09-19

**What changed:** a **Save data (CSV)** button in the Plot Studio writes the
long table the current plot is drawn from. Every figure of a
separate-figures fan-out goes into one file, with the figure key (for
example `speed`) as a column. By default it holds the **plotted sample**, so
the file is exactly what the bars / boxes / points are computed from. A depth
chooser can keep lower collapsed levels (for example trials, cycles)
unaveraged instead. Scalar plots only: a raw 1-D (line/band) or 2-D plot
greys the button out with the reason. Uncommitted. Doc:
`docs/claude/plot-data-export.md`.

**Backend**
1. Restart the GUI (**Restart**) so the new Python code is loaded. The
   bundles and `extension/dist/extension.js` were rebuilt 2026-09-19. If
   you pulled instead, rebuild all three (see the common setup, plus
   `npm run build` in `scistack-gui/extension`).
2. After a save, run `grep "plot-data\|saved data of" scistack.log`. Expect
   `[plot-data] <measure>: N figure(s), chain … -> subject (sample),
   depth=subject -> R row(s) x C column(s) [...]` and
   `[plot] saved data of <measure> to <path>: R row(s) …`.

**Frontend**
1. Open a scalar variable in the Plot Studio. Group `session`, set
   `speed` (or any key) to Separate figures, and collapse `subject`,
   `trial` and `cycle`. Choose Bar.
2. Click **Save data (CSV)**. A chooser should open, listing
   "subject — the plotted sample (cycle, trial averaged) (default)",
   "down to trial (cycle averaged)" and "down to cycle (raw — nothing
   averaged)". Each option shows the column header underneath.
3. Keep the default and click **Save CSV…**. The file dialog should filter on
   CSV. Save, and the notice should say
   `Saved <path> — N row(s) in …s`.
4. Open the file. Expect columns `subject, session, speed, <measure>`, one
   row per subject × session × speed, and subject IDs like `01` written as
   `01`. The mean of each session's rows should equal the bar height.
5. Save again with "down to trial". Expect a `trial` column and more rows.
6. With nothing collapsed, the button saves straight away with no chooser.
   With **Weight by N** ticked, there's also no chooser, and the file has
   every collapsed level.
7. Switch a 1-D variable to a line or band. The button should be greyed out,
   and hovering it should explain why (scalar plots only).
8. **Struct / table variable** (for example a per-muscle peak table). Open it
   with the fields as panels, then click **Save data (CSV)**. The chooser
   should show a **One column per field (ColName)** checkbox, checked by
   default, and the header preview should list the field names as columns.
   Save and open the file. Expect one column per field (`subject, session,
   RTA, RMG, …`). Uncheck the box and save again: expect a `ColName`
   column and one row per field instead. Set `ColName` to Collapse: the
   checkbox should disappear at the default depth and come back at the
   deepest ("raw") depth.
   In `scistack.log`, expect `[plot-data] one column per ColName: … field
   column(s) [...]`.

## 2. Every plot kind draws the sample (schema-level parity) — added 2026-09-19

**What changed:** scatter and strip no longer average the sample (for
example subjects) into one point. They draw one point per subject, the same
rows a bar summarises and a box draws. Line plots draw one line per subject.
Spaghetti plots draw one line per subject inside each line group when the
subject recurs across the x ticks. When it doesn't (for example trials
under a session tick), each line is the mean, and `scistack.log` says so.
Uncommitted. Doc: `docs/claude/grouping-and-collapse.md`.

**Backend**
1. Restart the GUI.
2. For the spaghetti fallback, run `grep "spaghetti draws the mean" scistack.log`.

**Frontend**
1. Scalar variable: group `session`, collapse `subject` (and `trial`),
   choose Scatter. Expect one point per subject at each session, not one
   point. Switch to Box: the box should be built from those same points.
2. 1-D variable: colour a group layer, collapse `subject` and `trial`,
   choose Line. Expect one thin line per subject in its group's colour.
   Subjects should not get dash styles, and the legend should not list them.
3. Spaghetti with an intervention group as the first grouping layer and
   session second, subject collapsed: expect one line per subject, inside the
   group's colour.

## 3. Declared schema level order (`[schema_keys]`) — added 2026-09-19

**What changed:** levels follow `[schema_keys]` in `scistack.toml` everywhere:
- loaded tables
- `for_each` iteration
- GUI level lists
- plot axes, legends and facets
- exported seaborn code

Edits to the file now apply **without a restart**. Commit `72a7b938`. Doc:
`docs/claude/config-file-formats.md` (`[schema_keys]` section).

**Backend**
1. Add or confirm a declaration that differs from alphabetical order, for
   example:
   ```toml
   [schema_keys]
   session = ["BL", "POST", "FU"]   # use your real levels
   ```
2. Restart once (**Restart** button) so the new code is loaded.
3. Run `grep schema_order scistack.log`. Expect
   `[schema_order] using <path>/scistack.toml (found from the working directory …)`
   and `declares level order for session (3)`. If you see
   `no project config found from …` instead, the server's working directory is
   not the project folder. Note the paths it lists.

**Frontend**
1. Open Plot Studio on a variable. Put `session` on the x axis (Grouping), then
   try it as the colour, then as **Separate panels** (Factors). Each time, the
   ticks, legend and panel order should read `BL, POST, FU`.
2. Open **Schema keys** (location picker) and check that the tree lists the
   levels in the declared order.
3. **Live edit:** without restarting, swap two levels in `scistack.toml`, save,
   and change any control in Plot Studio (or reopen it). The order should flip.
   The log should show
   `table cache: declared [schema_keys] level order changed — dropping N built table(s)`.
4. **Export:** click **Export code**. The generated function should contain
   `order=_x_order` / `hue_order=_hue_order` / `col_order=_col_order` lines,
   and the saved figure should match the preview's order.
5. **for_each:** run a step whose `session` input is "all levels". The run log
   and output rows should come out in the declared order.

---

## 4. "Show sample" overlay — added 2026-09-19

**What changed:** on bar, box, violin, scatter and strip plots, collapsed keys
can be drawn as points inside each mark. Points join into lines automatically
when they are repeated measures. Doc: `docs/claude/show-sample-overlay.md`.

**Backend:** none beyond the common setup.

**Frontend**
1. Plot Studio → a scalar variable → kind **Bar**. Put `session` in Grouping and
   set `subject` and `trial` to **Collapse** in Factors.
2. Open the **Show sample** section and tick `subject`. You should see one point
   per subject inside each bar. The points should be spread deterministically,
   not jittered randomly.
3. Tick `trial` as well. You should see one point per trial, and the subjects
   should still be implied.
4. Check the joining. With `subject` shown and `session` on x, lines should
   join each subject's points across sessions (repeated measures). Use the
   **Join points** control to switch lines off and on.
5. Add a colour group. The points should dodge with their bars, and each
   point's colour should match its bar.
6. Switch the kind to Box, then Violin, then Scatter. The overlay should follow.
   Kinds that can't show it should say why instead of drawing nothing.
7. Click **Export code**, save, and compare the saved figure with the preview.

---

## 5. Grouping + Collapse roles (new plot role model) — added 2026-09-19

**What changed:**
- The old X / COLOR / AGGREGATE / FREE roles are replaced. The **Grouping** list
  is ordered innermost first, and one entry can be the colour.
- In the **Factors** pane each key is **Separate figures**, **Separate panels**
  or **Collapse**.
- Collapse keys form a nested chain; the deepest collapsed key is the sample.

Doc: `docs/claude/grouping-and-collapse.md`.

**Backend:** none beyond the common setup. Old saved `plot_` endpoints that use
the old role strings now raise `LegacySpecError`. Re-open and re-save them.

**Frontend**
1. Open a scalar variable. Check the defaults:
   - the deepest schema key is in Grouping;
   - the other keys are **Separate figures**;
   - the kind is Scatter;
   - the ← / → buttons step through the figures.
2. Add a second key to Grouping and use **Move inward** / **Move outward**. The
   nested x brackets should reorder to match.
3. Tick **Label this layer by legend colour** on one layer. That layer should
   leave the ticks and become the colour.
4. Set a key to **Collapse**. With **Mean** / **Median** and **Spread** you get
   bars with error bars. Tick **Weight by N** and check that the values change
   the way pooled averaging would.
5. Box, violin and band need a sample key. Remove every collapsed key and check
   that the GUI explains why.
6. Pick **Spaghetti** with fewer than 2 groups. It should be refused with a
   reason.
7. Check the uncoloured series (line kinds). They should get dash styles, and a
   warning should appear in `scistack.log` when there are more than the dash
   cycle holds.

---

## 6. Spaghetti plot kind — added 2026-09-16

**What changed:** `PlotKind.SPAGHETTI` draws markers plus one line per subject
across a categorical (possibly nested) x. Each line is offset by a fixed amount
so it ends on its own markers. Doc: `docs/claude/spaghetti-plot.md`.

**Frontend**
1. Plot Studio → Grouping: Intervention (outer) > `session` (inner) on x, then
   kind **Spaghetti**. You should get one line per subject, and each line
   should stay inside its Intervention bracket.
2. Colour by Intervention. Each line should take its group's colour.
3. Zoom in. Every line should pass exactly through its own markers, with no
   random jitter.
4. **Export code**. The saved figure should have the same tick labels and line
   positions as the preview.

---

## 7. Variable-column factors (group by one column of a wide table) — added 2026-09-15

**What changed:** you can group, filter or scope by one column of a wide
variable, for example `Demographics.InterventionGroup`. Subjects missing from
the sheet show as `(missing)`, sorted last, never dropped. Plan:
`.claude/plan-variable-column-factors.md`.

**Backend:** re-tick any old generated `plot_` endpoint that grouped by a
variable. The old bare-string spelling now raises a `ValueError`.

**Frontend**
1. Plot Studio → Grouping → add a grouping variable. A wide variable should
   offer its **categorical** columns only. Numeric columns should appear as
   refused, with a reason, and array columns (EMG muscles) should not be listed
   at all.
2. Pick `InterventionGroup`. The factor should be named `InterventionGroup` (not
   `Demographics.InterventionGroup`), and the bars should split by group.
3. Take a subject that is not in the sheet. It should appear as `(missing)`
   last, and `scistack.log` should warn about it.
4. **Export code**. The generated code should group by the same column and give
   an identical figure.
5. In `scistack.log`, `groupable_columns(RawEMG)` should now be fast. It used to
   take 4–5 s on every panel open.

---

## 8. Grouping picker (DAG popup), step two — added 2026-09-15

**What changed:** you can pin grouping variables to a variant (default: latest)
through a DAG picker. Step one was checked on 2026-09-15; it blanked the tab,
and that was fixed. **Step two has never been checked.**

**Frontend**
1. Plot Studio → Grouping → add a grouping variable through the DAG popup.
2. Step one: the canvas should draw, not blank.
3. Step two: choose a specific variant of that grouping variable. The groups
   should change to match that variant. Switch back to latest and check that
   they revert.
4. If the tab blanks, search `scistack.log` for `report_client_error`.

---

## 9. Variant provenance panel (🔍 Provenance) — added 2026-09-15 — SUPERSEDED 2026-09-30: the panel was removed; see 0zzr

**What changed:** a toolbar panel shows which functions, versions and runs
produced a variable at a chosen variant. It gives the same answer as
`scidb trace --variant … --runs`. Doc:
`docs/claude/variant-provenance-introspection.md`.

**Backend:** for comparison, run in a terminal from the project folder:
```
scidb trace <Variable> --variant <label> --runs
```

**Frontend**
1. Click **🔍 Provenance** in the toolbar, then pick a variable and a variant.
2. You should see the chain of functions with their code versions and run
   records, and it should match the CLI output above.
3. Try a variable that was re-run with no data change. It should show a second
   run under the same invocation, not a separate producer.
4. Try a code-version pin (a function with two body versions). It should
   resolve, not come back empty.

---

## 10. Manual edges on already-run (history) nodes — added 2026-09-15

**What changed:** edges visible in the DAG are the ground truth for execution.
- A new edge drawn onto an already-run function input is used on the next run.
- A manual edge next to a still-visible history edge becomes `EachOf`: both
  run.
- A fresh node's config carries over into the history node when it graduates
  (fresh wins).

Doc: `docs/claude/archive/manual-edges-on-history-nodes.md`.

**Backend:** have a function that has already run (for example `grSides`). Add
a new parameter (for example `side`) to its signature, then click
**🔄 Refresh Code**.

**Frontend**
1. Draw an edge from `Demographics` to the new `side` input. The panel should
   not show `n/a`, and the node's id should not change.
2. Run the function. `scistack.log` should show the edge being used, and the new
   records should reflect it.
3. Draw a second source onto an input that still shows its history edge. Both
   sources should run (EachOf), and the panel should list both.
4. Hide the history edge. From then on only the manual edge should run.
5. After the run, the manual edge and any column selections should move onto
   the new node.

---

## 11. Column selection in the GUI — added 2026-09-15

**What changed:** per-input column picking on a function node: one column,
several columns, or iterate over columns (`for_columns`). It is stored per node.
Doc: `docs/claude/column-selection.md` (§From the GUI).

**Frontend**
1. Select a function node whose input is a wide variable. In the Node tab's
   settings, pick one column for that input. The node should show the column
   next to the input.
2. Run it. `scistack.log` should contain
   `[execution] '<fn>': '<param>' restricted to ...`. If that line is missing,
   the whole table was loaded.
3. Pick several columns, then switch to iterate (`for_columns`) and run again.
   You should get one run per column.
4. Check that the node's id and combo hiding are unchanged after selecting
   columns.
5. For a MATLAB function, repeat step 1 and check the generated MATLAB command
   (it should quote column names correctly, including ones with `'`).

---

## 12. Schema location picker (🗂 View Schema Locations) — added 2026-09-13

**What changed:** a nested, status-coloured tree of every schema location for
one variable and one variant:
- **green**: current;
- **amber**: an input was re-saved since;
- **red**: missing;
- **grey**: excluded.

It opens from the canvas and replaces Plot Studio's old per-key level pickers.
The canvas badge also turns red when PathInput discovery finds files that
haven't been processed. Doc: `docs/claude/schema-location-status.md`.
**Nothing here has been checked by eye.**

**Backend:** compare against the CLI:
```
scidb locations <Variable> --problems
```

**Frontend**
1. Right-click a Variable node and choose **🗂 View Schema Locations**. The tree
   should draw with counts, and the colours should match the CLI.
2. Click a row. The Plot panel should open already showing that location.
3. In Plot Studio, the **Schema keys** section should be one button. Use the
   per-row checkboxes (**Include this location in the figure**,
   **Include every level of this key**) to select a ragged set. The figure
   should show exactly those locations, and **Export code** should mask the
   same set.
4. Re-save an upstream input for one subject. Only that subject's rows should
   turn amber.
5. Add a raw file that PathInput would discover but that hasn't been processed.
   Within about 5 s the function's canvas badge should turn red.

---

## 13. Hypothesis tabs: duplicate an already-run hypothesis — added 2026-08-08

**What changed:** placement-qualified node ids let a pipeline that has already
been run be duplicated into a new hypothesis tab. Each copy can be edited on
its own, and skip-computed still checks globally. Plan:
`.claude/plan-placement-qualified-node-ids.md`.

**Frontend**
1. On a hypothesis tab whose pipeline has already run, click **Duplicate** (the
   hypothesis tab's duplicate action).
2. The new tab should contain the full graph. The original tab should keep all
   its nodes where they were (nothing moved or stolen).
3. Run the duplicate. Unchanged steps should be skipped as already computed,
   and both tabs should show independent green states.
4. Edit a node's config in the duplicate. The original should be unaffected.
5. Select a few nodes, then **Extract** them to a submodule. The boundary edges
   should still render and the submodule's ports should be correct.

---

## P3 homes: project runtime moved, scidb owns the DDL — added 2026-11-01

**What changed:** `scistack.toml` is now read only by `scifor.project.config`
(the GUI turns its typed sections into files); the entities file is parsed by
`scifor.project.entities_file` and materialized by `scidb.project.entities`;
every fixed table of the project database is declared in `scidb.store.tables`
(sciduckdb creates none; `_intent` is created by scidb on open). Plan:
`.claude/plan-tidy-p3-homes.md`.

**Discovery unchanged (aim2 example project)**
1. Reinstall first (`./dev-install.sh`), then open the aim2 example project.
2. The canvas, sidebar Variables/Parameters/PathInputs and MATLAB functions
   should be exactly what they were before the update. The log should show
   one `[config] read .../scistack.toml: N module entr(ies), ...` line per load.
3. Edit a Parameter value and a PathInput template in the GUI; both should
   write back to `scistack_entities.toml` and re-appear after a refresh.
4. Paths popup: add and remove a path; `scistack.toml` keeps every other key.

**An existing database opens as before**
1. Open a project database created before this update.
2. It should open with no error and no missing history. The debug log should
   show `[tables] ensured 21 tables from 1 owner(s) in N ms` (every statement
   is `IF NOT EXISTS`, so nothing changes in the file).
3. Save a plot, a plot preset and a stats table, then export and import the
   project bundle; all three should arrive in the new project.


### P4 stage 9 (2026-11-01): Plot Studio spec edits go through one reducer

Plain field edits now dispatch `plotSpecReducer` actions instead of inline
updaters. Nothing should look different. For each rail group, every control
below still changes the preview, and **Undo** reverts each change one step:

- **Data:** X variable (the kind follows), Time zone.
- **Chart:** Categories (count / % and one level), Bars stacked, Histogram
  bins, Density curve, Regression options.
- **Structure:** Colour layer, Facet grid rows / columns / share x, Compare to
  reference (set and clear).
- **Statistics:** Cell statistic, Aggregate (statistic, error, pooled), Show
  sample per key, Join sample, Sample colour, Sample in legend, Difference
  bars (add / remove).
- **Appearance:** Show missing levels, "Not plotted" footnote, Y axis scope /
  min / max, Style (size, tick rotation / every, legend ticks), Panels
  overrides, Labels (aliases), Colours.

---

## P5 cross-language: MATLAB option list, filters in exported plots — added 2026-11-02

- **MATLAB run with run options.** On a MATLAB function node, turn on
  Distribute and As table, set On error = stop, run. The generated script
  (Output panel) shows `'as_table', ...` before `'distribute', true` (order now
  follows the one option declaration) and the run behaves as before.
- **MATLAB misspelled option.** In a MATLAB terminal call
  `scidb.for_each(..., skipComputed=true, subject=[])`: scistack.log has a
  WARNING naming `skip_computed` (now from Python, for scifor.for_each too).
- **MATLAB failure frames.** Make a MATLAB function error; the failure popup
  still jumps to the user's line (frame classification now crosses to
  Python), and toolbox frames are not offered as "your code".
- **Exported plot with a filter.** In Plot Studio, pick only some subjects of
  an integer-keyed schema (e.g. trial 1) with the value filter, Export, run
  the exported function: it draws the same rows as the preview (before, a
  text selection on an integer column kept nothing in the export).

---

## P5 stage 5: generated StatsSpec / CustomPlot types — added 2026-11-02

Types only; nothing should look different. A smoke pass over the code that
now reads possibly-absent keys:

- **StatStudio, new table.** Open StatStudio from a plot: the Descriptives
  summary reads "mean_sd; 1 analysis(es)", Add analysis adds a second card,
  ✕ removes it, every select (family, missing data, correction, family
  scope, difference spread, variants, bracket pairs/label) still changes the
  result.
- **StatStudio, within/between prompt.** When the table asks whether a
  factor is within or between, both buttons set it.
- **Step by step.** Plot Studio's and StatStudio's step-by-step views step
  forward and back as before (Plot Studio's last step is "figure").
- **Custom plot as_table.** On a `plot_` node's figure, untick then tick an
  input's "as table" checkbox: the figure redraws each time.

### Specs validated at dispatch (step 4, same day)

Every request that carries a plot or stats spec is now checked against its
wire model before any service runs. A refusal is an error in the panel, and
a WARNING `[spec_params] PlotSpecWire refused: <field>: <why>` in
scistack.log. **Any such WARNING in normal use is a bug**: report the field.

- **Plot Studio, every control once.** Kind tiles (including a text
  measure's Count / Proportion), X variable, histogram bins (count, width,
  range, special values typed as "0, -1"), KDE, regression, facet rows/cols
  rules, y-axis limits (number and a date on a datetime axis), panel
  overrides, difference bars, compare, combine, location picker, Variants
  rows, labels and colours, text sizes and proportions, figure size. Then
  Export code, Save figure, Save plot, Add to pipeline.
- **StatStudio.** Open from a figure (the seed), compute, change a formula
  with a covariate, brackets on the figure, save and apply a preset, Add to
  pipeline.
- **Plot Studio step by step.** Each step forward and back (stats_plot_guide
  now has its own request type).
- **Location tree.** The picker on a plot and on a function node's inputs.
- **Import pipeline.** Import a valid export file; importing a JSON file
  that is not an object says so.

### Combines in exported code (P5 stage 6)

- **Export a figure with a combine and a filter on it.** In Plot Studio,
  combine a factor's levels (Structure > Combine), filter the combined
  factor to one bucket, Export, and run the code: it draws only that bucket,
  as the preview does (before, the export drew every bucket).

### Every reduction step in exported code (P5 stage 6, rest)

Export and run each of these; the figure should match the preview.

- **A 1-D measure as a violin or bar** (the cell collapse), including a
  variable with some empty trials.
- **A text measure:** a Count bar, a Proportion bar, a strip of categories,
  and one with a category filter.
- **Compare to reference** on a bar, difference and % change, with "Show
  sample" on.
- **A factor with a missing level** (a session not recorded for some rows),
  collapsed under another factor: the export keeps the "nan" group, as the
  preview does (before, those rows vanished from the export).
- **Show sample** with the subject averaged over trials, nested and pooled.

---

## Change the schema keys of an empty dataset (issue #10) — added 2026-11-15

Setup: a NEW project database with schema keys `subject` only, a PathInput `{subject}/{visit}/data.csv`-style loader (or a CSV with two rows for one subject) wired to a function node.

1. Run the node. The duplicate-location popup opens; the first card is **Change the dataset schema** with a **Change the schema keys…** button.
2. Click it. Left: current keys (`subject`). Right: proposed keys (PathInput keys tagged "from the PathInput", then data columns tagged "data column"). Delete the measure columns, add `visit` if missing, reorder with the arrows, rename a row inline.
3. **Change keys and run again**: the dialog closes and the node runs again; the canvas refreshes and the run now saves.
4. Run once more with data saved, then trigger a duplicate again (a new CSV): the first card says the dataset already holds data and has NO button.
5. Open the same project from a script with the OLD keys: the error shows both key lists.
6. Exclude a subject, then change keys while deleting nothing: the exclusion survives.

---

## Data folders: this computer's setting, not the project's — added 2026-12-26

None of this was checked in a running GUI when it was written (tests only).

- [ ] Open the project on a computer where its `root_folder` is another system's path: ONE startup notice lists each such folder once, with the PathInputs using it.
- [ ] Select one of them. **Root Folder** shows that path in a text box. Type this computer's folder and press Enter: the confirmation lists the others that move too. Save. The notice is gone after a reload, `scistack_entities.toml` says `root_folder = "{...}"`, and `~/.scistack/machine.toml` has the folder.
- [ ] Repeat with **Only this one** ticked: the others keep their folder.
- [ ] Without running anything, the loader's step view looks in the new folder (no "can't be read").
- [ ] A PathInput with data in the project folder: the **Root Folder** box is empty, no notice. Type `data`, then its full path: the box and the node's `root:` line both say `data`, the template does not change, and `machine.toml` gets nothing.
- [ ] A PathInput with `key_regex` task=6MWT, folder away, **Show everything**: ROM reads "not loaded by this step: … only covers task=6MWT".
- [ ] Run a loader: The Diff's input row says "read from <folder>". Not for data in the project folder.
- [ ] Ctrl Z after choosing a folder for a PathInput that already had a root: the folder stays (it is the computer's setting) and the edit before it is undone.
- [ ] Export: **Data folder locations** is unticked. Unzip and search for your folders: nothing. With `root_folder="/your/folder"` in a `.py` file, the export is refused and names the file and the checkbox.
- [ ] Import that bundle: one question per data folder, none for data in the project folder.

## Submodule "disconnected" badges (issue #27)

Setup: a submodule with at least two steps that have run, placed on main with its input and output ports connected.

1. On main, remove the line into one of the submodule's input ports. The submodule node shows a red **🔌 1 port(s) not connected**, and its tooltip names the port. Open the submodule: the step fed by that port has **no** 🔌 disconnected badge.
2. Run the submodule: the step is refused, and the message says its argument comes from an input port with nothing connected.
3. Redraw the line on main: the port badge goes away.
4. Inside the submodule, remove the line from the input port into a step. That step shows 🔌 disconnected. Back on main, the submodule shows **⚠ 1 step(s) disconnected inside** (amber) if another input→output route is still whole, or a red 🔌 badge if none is. The tooltip names the step.
5. With a submodule nested inside another, break the only route through the inner one: the outer placement's inside badge turns red.
6. In scistack.log, find `[ports] runnable_routes(...)` and `placement ... badges:`. They list the routes found and the disconnected steps.

## Library files: ⇧ Export / Import (.scimodule), and .sciproject — added 2026-12-02

Plan `.claude/plan-library-file-sharing.md`. Setup: a project with a submodule that has run (Python and, if you can, a MATLAB step), and a second, empty project.

1. **Export project** saves `<db>.sciproject` (not `.scistack`); **SciStack: Import Project Bundle…** offers only `.sciproject` files. The bug reporter writes `…-bug-report.sciproject.zip`.
2. Edit tab → Submodules: the row shows **⇧** (no ⇪). Click it, keep the name, **Export…**, save `emg.scimodule`. The report starts with `Saved emg 0.1.0 to …`, then the renames and `results carried`. The canvas stays green; the library appears under **Libraries** with ✏ and its row tooltip shows `folder: …/libs/emg`.
3. Change a step inside the library pipeline, click **⇧** on its row under Libraries: it exports again (publish) without asking for a name.
4. In the second project: **Libraries → ⇩ Import**. The file picker, then a folder picker, both start at the project folder. Pick a folder outside the project. The confirm says the folder will be added to the code folders and asks for trust. Confirm: the library appears with ✏, and the folder is now under `modules` in scistack.toml (and `[matlab] sources`).
5. Its pipeline drags onto the canvas and runs. MATLAB steps run (the `+emg` folder is on MATLAB's path).
6. Edit a `.py` file in the imported folder, **Refresh**: the library row says `changed since import: 1 file(s)` (tooltip names it).
7. **Import** the same file into the same folder again: refused, says the copy was changed since import; nothing is overwritten.
8. Open a third project whose `modules` include that same folder: the library is there with no Import, same pipelines.
9. Cut and paste: in the first project, move `libs/emg/` into a folder listed in its `modules`, **Refresh**: same library, same placements, steps still green. Copy it back into `libs/` too (two copies): the Libraries list shows `emg is in 2 folders: …` and neither is used.
10. **×** on a library folder's row: refused, saying to move the folder.
11. In scistack.log: `[library-export]` (share / pack timing, size, sha256), `[library-import]` (unpacked, used=, added_to_modules=), `[library-discovery]` (found at …, moved …, in 2 folders).

---

## Plot types and figure hooks — added 2026-12-02

Plan `.claude/plan-plot-types-first-class.md`. Setup: a project with a scalar variable (StepLength) and a 1-D one; your branding hook (`/workspace/apply_branding.py` converted to one `apply_branding(fig, …)` function, see docs/claude/figure-hooks.md).

1. Plot Studio on StepLength → Chart: **✚ New plot type…**, name `plot_mine`, a code folder → the file opens in the editor, the grid shows **This project → Mine**, selected, drawing dots and a mean line. The Edit-tab palette does NOT list `plot_mine`.
2. Change **marker_size**, **style** (menu), **show_mean** (checkbox): the preview re-draws each time; ↺ resets one to its default.
3. Click **Box** then **Mine** again: the options you set are kept for Mine while it's selected; Box draws normally.
4. Open the 1-D variable: **Mine** is greyed out ("draws scalar data; this measure is 1d").
5. Edit `plot_mine` (e.g. change the mean colour), **Refresh**: the preview shows the change.
6. Save the figure as a saved plot; edit the function again; reopen the saved plot: a note says the code changed, and it draws with today's code.
7. Save a preset from it; apply the preset to another scalar variable: it is drawn by Mine with the same options.
8. Move `plot_mine` into one of your libraries' `src/<lib>/` folders, Refresh, reopen the saved plot: it opens on `<lib>.plot_mine` with a note.
9. A two-slot type (`def plot_pair(y, x, ax)`): the grid lists it; choosing it shows an **x** picker and "choose a variable … under Data" until you pick one.
10. **Export code**: the function imports `plot_mine` and calls `render(...)`. **Add to pipeline**, run it: the PNGs match the preview.
11. Save data on a Mine figure: one CSV per slot.
12. Appearance → **Figure hooks**: **✚ New hook…** writes a template; or add your `apply_branding` from the menu, set its options. The preview turns into the saved-file image with the branding; **Save** writes the branded file; scistack.toml has a `[[figure_hooks]]` block.
13. Untick **Apply to this figure**: the preview is interactive again and unbranded.
14. Run a pipeline `plot_` step: its files are branded; the PNG's stamp (`scidb inspect`) lists the hooks. Change a hook option: the plot step shows stale; re-run re-draws only figures.
15. Rename the hook in scistack.toml to one that doesn't exist: the preview and the pipeline step fail naming it.
16. scistack.log: `[plot-kinds]`, `[plot-kind-resolve]`, `[custom]` (options), `[figure-hooks]` (each hook, purpose, time), `[plot-code]`.

---

## Done

(Move items here once checked, with the date and anything noticed.)

## Statistics on the figure / one Studio tab (2026-11-15, unchecked)

- Open a variable: the tab shows `Figure | Statistics`; switching keeps scroll, open rail groups and the last result.
- Figure > Statistics > Test results: tick Brackets; brackets appear with no save and no second tab. Change Pairs / Label (stars, adjusted p, effect size, mean difference): labels follow. A colour edit does not re-run the test (check scistack.log: no new `[timing] stats_marks`).
- Tick Omnibus (a line above each panel) and Caption (line under the figure); wrap on a long caption; export PNG matches the preview.
- Untick a listed test bracket: it hides; tick again: it returns.
- Statistics view: change the test or correction; return to Figure: brackets use it. Edit the grouping in either view: the other follows.
- Comparisons tab and the wizard results step: "Show on figure" lands on the Figure with brackets on.
- Refusals show a reason (compare-to-reference on, no significant comparison, a pending decision).
- A `plot_` node opens with Statistics disabled and says why.

## Plotting walkthrough and export of several-column variables — added 2026-12-03

- Follow docs/plotting/walkthrough.ui.md on the Best Player project end to end: ✚ New plot type… writes `plot_game_dots.py` and opens it; after saving the pasted code, **Game dots** is under **This project** and draws one dot per game with the mean bar; `dot_size` / `show_mean` re-draw the preview.
- After editing and saving the plot type's file, the next preview (change any setting) uses the new code.
- **Add to pipeline** on the Game dots figure (GameStats filtered to `points`): a `plot_` node appears; running it writes ONE PNG and does not fail with "'ColName' is not a schema column". The same for a built-in Bar figure of GameStats filtered to `points`.
- Filter `ColName` to two columns and click **Add to pipeline**: a message says one figure per ColName (naming both columns) cannot be one step; nothing is written.
- ✚ New hook… `apply_branding`, paste the page's code, pick it in **— add a hook —**, **Add**: options `font_family`, `text_color`, `footer` show; the preview has the footer.
- Re-run the pipeline unchanged: the `plot_` node is up to date (no re-draw). Change `footer`: the node goes stale and the re-run re-draws it.
- With a hook listed, run a MATLAB `plot_` step: the log has one "[figure-hooks] … is a MATLAB plot_ function … saved WITHOUT them" line.

## Glue runs per iteration in a MATLAB run — added 2026-12-12

- [ ] In MATLAB, `run_tests()`: `TestSciforInputTransforms`, `TestGlueIteration`, `TestGlueColumnSelection` and `TestGluePathInput` pass (none were run when this was written).
- [ ] afl project: rewrite `glue_convert_gait_events_seconds_to_samples` for ONE trial's value (dict in, dict out), then re-run the gait-cycle split step. It shows stale before the run. The log has `[glue] 'gaitEvents…': glue_convert_gait_events_seconds_to_samples (python) runs once per iteration`, and afterwards `ran per iteration: N call(s)` with N = the trials run.
- [ ] After that run, PLT003 6MWT trials 2 to 11 have cycles of about 1600 samples, not 1 sample. Re-run `timeNormalizeData`; the EMG plot shows lines, not single points.
- [ ] Right-click the glue node, **Test glue**, with the MATLAB consumer: one row per trial, each with its own converted events.
- [ ] A MATLAB glue (`.m`) feeding a MATLAB function on a variable input: it is called once per iteration with that iteration's value.

## Emptied variables: "no data", new types, undo — added 2026-12-16

- [ ] Data view of a variable with one variant, **Delete V1…**: "Data type" reads `no data (last saved as: …)`. The same after **Clear data…**, for every variable, also in the column headers' tooltips of the full view.
- [ ] Change the function to return another type (a number -> a vector) and re-run: it saves, and the Data type line shows the new type.
- [ ] Now Ctrl Z until the delete is reached: refused, saying the variable "was saved again with different columns since this delete"; the new data is untouched.

## The canvas shows the live database; history is opt-in; code versions named by hash — added 2026-12-17

None of this was checked in a running GUI when it was written (tests only).

- [ ] Run a loader node with `distribute` off, then again with `distribute=group`: the node shows ONE chip (the current run), not two.
- [ ] **Clear data…** on the whole dataset: every function node that had run shows a "not run" chip (its Parameter values as "… (not run)", or a bare "not run"); no chip names a past run.
- [ ] After that clear, select a Variable node: the Variants section does not say "more than one version of its function's source" and shows no Code column. Re-run once: still one version.
- [ ] Tick **Show history** (top centre of the canvas): the cleared runs appear on their function nodes, struck through and marked "(history)", with their run options. Untick: they go. Node colours and edges do not change either way.
- [ ] Reload the window: Show history is off again.
- [ ] Function node settings, Run Options: set `distribute` to something the last saved run did not use, without running. An amber "not reflected" note names the stated and the recorded value; it goes after a run.
- [ ] Edit a function's body and re-run so a variable holds two versions. The Variable sidebar's Code column reads like `3f9c2ab · 2026-12-17 · latest` (no `v1`/`v2`), full hash on hover; the function node's version picker (Plot Studio variant popup) lists `3f9c2ab — 2026-12-17`, oldest first, with "latest" on top.
- [ ] In Plot Studio, a slot naming no version draws the NEWEST version (by first run, not by the text of the hash); pick the older one from the picker and the figure changes.
- [ ] Open a plot saved before this release whose slot was frozen on an old version: it reopens on that version and offers the newer one. A saved plot whose slot was pinned by hand to `Code:fn = v2` shows "Not plotted" for that layer (numbered versions are gone; re-pick the version).
- [ ] Terminal: `scidb variants <Variable>` lists live variants; `--history` adds the cleared and superseded ones. `scidb status` reads `records  N current, M recorded`.
- [ ] Python: `Variant(X, code_version="v1")` raises and says numbered versions are gone; `Variant(X, code_version="<label>")` and the full hash both load that version.

## A submodule's bar, why it is red, and its Step view — added 2026-12-26

Checked in a browser on a small two-step project, not on real MATLAB steps.

- [ ] afl project, 6MWT tab: `segment_emg_joint_angles` has a bar and a line under it that names a step inside (not "not judged"); hover shows the whole sentence.
- [ ] Right-click it, **Step view…**: the steps are in the order you would run them, `preprocess_xsens` and `preprocess_emg` are one line each, and the two `splitTrials…` lines can be told apart by what they write.
- [ ] The bad cells of the segmented variables name the step to fix. The counts match the bar's hover text.
- [ ] Click a step's line, go back up, then **Open on the canvas**: the canvas goes into the submodule with that step selected.
- [ ] Run the first step named under "Starts at": the bar, the list and the table all move on to the next step.
- [ ] The same submodule on the 5x STS tab shows that tab's own bar.

## Level, locations and filters per tab — added 2026-12-26

Checked in a browser on a small project, not on real MATLAB steps.

- [ ] afl project, 5x STS, inside `preprocess_emg`: every step is Automatic, `renameFields` ticks subject, session and task, and the panel says the settings apply to the 5x STS tab only.
- [ ] The same steps on the 6MWT tab still tick trial.
- [ ] Before running it on 5x STS the submodule is red; after running it, green, and its Step view has no trial column.
- [ ] Pick locations on one tab: the other tab's step still says everything.
- [ ] Duplicate the 6MWT tab: the copy has its settings; changing one there leaves 6MWT's alone.
- [ ] MATLAB: a run over data where only some records have a trial saves blank trials as blank (`—`), never `[]`.

## Function nodes open the Step view — added 2026-12-31

Checked in a browser on small projects, not in VS Code.

- [ ] VS Code, left panel, **Steps**: clicking a step or its reason shows the canvas with that step selected and its Step view open on those rows; clicking an output variable under it opens the Data view.
- [ ] The same while the canvas is inside a submodule: it goes back up to the pipeline first.
- [ ] On the afl project, click a chip such as **✕ N failed**: the Step view has N rows with a failed cell.
- [ ] Re-run so that count goes to 0 while filtered: **Show every row** brings the rows back.

## Key roles drawn; ragged keys for the whole project — added 2026-12-31

- [ ] afl project, **Schema keys…**, click `trial`: the three small pictures make the roles' difference clear without other help.
- [ ] The two whole-project choices show without clicking a key (a key is ragged), and go away when no key is.
