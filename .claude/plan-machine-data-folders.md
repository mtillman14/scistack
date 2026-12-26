# Plan: data folder locations live on each computer, not in the project

**Request.** `~/.scistack/machine.toml` becomes the one place that says where a data folder is. The project says only which folder it needs, by name, or nothing when the data is in the project folder. Exports can optionally include the locations. Status uses today's PathInputs, and each run keeps the folder it read from. The wrong "can't tell" message for ROM is fixed too.

A **root** below is a named folder, written `{name}` in the project and mapped to a real folder in `machine.toml`. This syntax already works.

**One change to your proposal.** The entities file keeps the root's name. With nothing there, data elsewhere would look the same as data in the project folder, and SciStack would search the wrong place.

## What you will see

- **Data in the project folder (the default).** No `root_folder`, no root, no question, no notice. The PathInput panel says "Data location: in the project folder".
  - If you pick a folder inside the project, it goes into the template: `data/{subject}/gait.xlsx`. No root is created.
- **Data somewhere else.** You choose "Another folder" and pick it. The entities file gets `root_folder = "{aging_well_abilitylab_participants}"`; the real folder goes only into `machine.toml`.
  - The panel shows the real folder, with the root's name in grey.
- **Your project on the Mac.** `Y:\...` still loads, but a startup notice lists the PathInputs whose folder isn't on this computer. You pick the Mac folder once and every PathInput that shared the `Y:\...` folder switches to the root. An "Only this one" checkbox limits it.
  - Back on Windows, the notice asks once where that root is.
- **Status.** The new folder counts immediately, without a re-run.
- **ROM under "Show everything".** Before: "can't tell if there is a file here". After: "not loaded by this step: GRpath_6MWT only covers task=6MWT", even with the drive disconnected.
- **Run report.** Each input from outside the project shows "read from Y:/Spinal Stim_Stroke R01/...".

## Stages (each tested on its own)

1. **scifor: ruling out a location.** Add `PathInput.could_match(location)`, using the existing `key_regex` and alias rules. scidb `status.py` calls it before mentioning the folder.
2. **scidb: status uses today's declaration.** `pathinput_configs` takes the declared PathInput of the same name. The GUI already shares its declared Parameters through `scidb.project.entities.use_declared_parameters`; PathInputs go the same way. A PathInput written only in a script has no declaration, so its recorded one is used, and the log says so.
3. **scifor: saving roots.** `project/machine.py` gains `set_root(name, folder)` and a suggested name (project + folder). It keeps your comments and other entries, and writes forward slashes.
4. **GUI: panel and notice.** Build the two-choice panel. Extend `check_machine_config_paths` to cover PathInputs. All decisions about what gets written stay in the backend's `path_input_service`.
5. **scidb: the folder each run used.** New table `_run_path_folder (run_id, path_input, folder)`, for display only. It never affects identity, skipping or status. Nothing is stored for data in the project folder. MATLAB runs are included.
6. **scidb + GUI: export and import.**
   - "Hide PathInput folders" becomes "Include data folder locations", off by default.
   - Off: `{name}` stays, a literal folder is exported as a `{name}`, and `_run_path_folder` is left out. The real folder behind each root is also removed from any logs and error messages in the export.
   - On: the locations are included for reference, and never applied on the other computer.
   - Import asks once per root, not once per PathInput. The answer goes to `machine.toml`. It asks nothing for data in the project folder.
7. **Docs.** Update `config-file-formats.md`, `pathinput-discovery-state.md`, `run-report.md`, `export-import.md` and the manual testing list.

## Risks

- **Two owners?** Removed for the GUI: it no longer writes a location to the entities file. Literal folders in scripts and older files still work, because scripts need them.
- **Old values leaking in?** Stage 2 removes one such leak. `_run_path_folder` is read only by the run report.
- **Root names are shared by all projects on a computer.** The suggested name includes the project's name. Saving a name already mapped to another folder is refused, unless you are changing that root.
- **Changing a root moves every PathInput that uses it.** The panel lists them before saving.
- **Exports may be refused more often.** Hiding already refuses when a code file contains the folder, and hiding is now the default. The message will name the file and the checkbox.
- **What is removed:** the free-text Root Folder box, the "Hide PathInput folders" option (replaced by its opposite), and import's step that writes your folder into the entities file.
- **New kind of mistake:** a root mapped to the wrong folder finds no files. The panel shows the real folder, and the existing "Show where files will be saved" button lists what it finds there.
- **Lost:** import can no longer set a different folder for each PathInput sharing a root. The panel still can.

## Logging

- Every line that names a data folder shows both forms: `GRpath_6MWT: {aging_well_abilitylab_participants} -> Y:/Spinal Stim_Stroke R01/.../Participants`. An unmapped root shows `-> not set on this computer`.
- `[machine]` the full name -> folder list, when `machine.toml` is first read and whenever it changes (INFO, exists today).
- `[machine]` root saved: name, old folder and new folder.
- `[status]` per step: declared or recorded PathInput used, and its real folder.
- `[status]` count of locations ruled out, with one example.
- `[run]` folder recorded per PathInput; `[bundle]` roots included, hidden or mapped.

## Tests (targeted)

- **scifor:** `test_machine.py` (saving keeps comments, name clash, Windows paths); new `test_pathinput_could_match.py` (aliases, patterns).
- **scidb:** `test_old_failures_and_missing_folders.py` (ROM ruled out with no folder; 6MWT still "can't tell"), `test_pathinput_configs_spec.py` (new root counts without a re-run; alternate templates), `test_path_redaction.py`, `test_bundle.py`, `test_table_registry.py`, and a new test for the recorded folder.
- **GUI:** `test_machine_paths.py`, `test_bundle_cli.py`, `test_bundle_hide_locations.py`, panel tests. One test checks that a project-folder PathInput creates no root, notice or import question.
- **CI checks:** `tools/guard_tests.py`, scidb import boundaries, log table validation, table registry, browser journeys, statement budget, golden snapshots, rebuilt GUI bundles.

## Not in this plan

- Library folders in `scistack.toml`: they support roots already, and you would change that one line by hand.
- PathInputs whose template spells out the task, such as `emgPath_STS` (`Sit-to-Stand`): nothing says which task that is, so they can still show "can't tell".
- Finding the matching Mac folder automatically.

## Decisions (settled)

- **D1.** Exports leave locations out by default.
- **D2.** Picking a new folder moves every PathInput that shares it, with "Only this one" available.
- **D3.** A folder inside the project goes in the template.
