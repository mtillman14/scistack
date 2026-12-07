# Plan: one way to share a submodule (.scimodule), and export leaves the sender alone

*Drafted 2026-12-06. Status: implemented 2026-12-06. Q1 = (a) publish-then-pack; Q2 = keep `share` as `scistack library create`. Recorded as D-2026-12-06 in `docs/claude/decisions.md`.*

## Findings

| Object | Export button | File | Import button |
|---|---|---|---|
| Hypothesis tab | ⇧ on the tab (`HypothesisTabs.tsx:178`) | `.json` (`portability_service.export_pipeline`) | ⇩ import, tab strip (`HypothesisTabs.tsx:241`) |
| Submodule | ⇧ on the node (`DAG/PipelineNode.tsx:122`) | `.json` (same) | ⇩ import, tab strip |
| Submodule | ⇧ Export on its sidebar row (`Sidebar/ExportLibraryButton.tsx`) | `.scimodule` | Import, Libraries header (`LibrariesSection.tsx:151`) |
| Project | ⇧ export project | `.sciproject` | new project |

- **The receiver already gets an editable library.** `library_service.import_library_file`
  unpacks it to `<dir>/<name>/`, and the project finds it by its folder
  (`authored_library_dirs`). That makes it an authored library: ✏, not locked, and its
  canvas is the working copy (O12, `sync_libraries`).
- **Export changes the sender's project.** `library_authoring.export_library` =
  `share()` + `pack()`. `share` = `plan_library` -> `write_library(libs/<name>/)` ->
  `switch_project`, which adds the library to `packages`, owns the pipelines, renames history
  (`scidb.rename_functions`) and relabels the canvas `fn` -> `name.fn`.
- **The side effect is easy to remove.** `plan_library` writes nothing (refusals happen
  before any write). `pack` only needs a folder named `<name>`. So the export can write to
  a temp `<tmp>/<name>/`, pack it, and delete it, without calling `switch_project`.
- **What a submodule `.json` still does better:** a labmate with the SAME code keeps plain `fn`
  names, so their existing results still match. A `.scimodule` arrives as `name.fn`
  (`invocation_id` folds in the name), so those steps run again there. This is the 80/20 cost of dropping it.
- **Unchanged limitation:** `unpack` refuses an existing folder, so a v2 `.scimodule` cannot
  replace v1 on the receiver's side. This plan does not address it.

## Changes

### 1. Export writes only the file (scistack-gui service: `library_authoring.export_library`)
- New submodule (not owned by a library): `plan_library` -> `write_library` into
  `tempfile.mkdtemp()/<name>` -> `pack` -> remove the temp folder (also on failure).
  No `switch_project`. `report.action = "export"`.
- `check_new_name` is unchanged (as built): the valid-name and already-importable checks matter
  because the name becomes the receiver's package name, and the `libs/<name>/` check stops
  a name the project already uses for a library folder.
- A submodule already owned by a library the project authors: see **Q1**.
- Logging: one INFO line `[library-export] <name>: file only; project unchanged (packages,
  canvas labels, history untouched)`, plus the timing line that is already there.

### 2. One button meaning per object (GUI)
- `PipelineNode.tsx` ⇧ opens the same dialog as `ExportLibraryButton` (reuse the component,
  so there is one owner of the export dialog). Its `export_pipeline` call is removed.
- The ⇧ on a hypothesis tab stays `.json`, and ⇩ import stays as it is. `import_pipeline_document` is
  unchanged (it imports closures generically, and nested submodules still travel in a
  hypothesis's `.json`).
- Not done (80/20): routing either import button by file extension.

### 3. CLI
- `scistack library export` follows the service automatically (file only).
- `scistack library create` (= `share`, convert in place): see **Q2**.

### 4. Tests (`scistack-gui/tests/test_library_file.py`, integration)
- Rewrite `test_export_writes_the_library_then_the_file` as
  `test_export_writes_only_the_file`: the file has code, `.m`, entities and `pipelines/*.json`.
  The sender is unchanged: no `libs/<name>/`, `packages` unchanged, `library_owner(pid)` is None,
  canvas labels identical, `_record` function names identical, and no temp folder left behind.
- New `test_exported_submodule_imports_as_an_editable_library`: export from project A,
  import into project B. B lists it as authored (✏), an edit inside it is accepted
  (not `LibraryPipelineReadOnly`), and its functions resolve.
- `test_a_refused_export_writes_no_file`: also assert that no temp folder or `libs/` is left.
- `test_export_again_publishes_into_the_library_first` and
  `test_moving_the_library_folder_is_a_cut_and_paste`: adjust per Q1 and Q2 (the latter
  can set itself up with `share` or import instead of export).
- Front end: the node ⇧ calls `export_library`, not `export_pipeline`.

### 5. Docs
- `docs/sharing/overview.ui.md`, `pipelines.ui.md`, `libraries.ui.md`: a submodule is shared
  as a `.scimodule` from either ⇧, and exporting leaves your project alone. Update the
  "What travels" table.
- `docs/claude/linked-vs-independent-copies.md` (export row), `docs/claude/decisions.md`
  (new D-2026-12-06 entry that reverses "the file is exactly what this project now uses").

## Questions
- **Q1:** Export of a submodule that is ALREADY in a library folder this project uses (✏, e.g.
  one you imported and edited). Today export publishes the canvas into that folder first,
  and it is the only GUI action that does. (a) Keep publish-then-pack for this case only
  (the folder IS the library, and it updates for every project that sees it), or (b) file
  only here too, which leaves no GUI way to write canvas edits back to the folder.
  Recommendation: (a).
- **Q2:** Keep `share` (convert my submodule into a library in my own project) as the CLI's
  `scistack library create`, or remove it? Recommendation: keep it (it costs nothing: it shares
  `_run`/`switch_project` with ✎ Make my own copy, which stays either way).
