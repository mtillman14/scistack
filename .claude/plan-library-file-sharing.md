# Plan: `.scimodule` library files and `.sciproject`

Status: IMPLEMENTED 2026-12-02 (v3, approved). Deviations from the text below:
- Import has no `--as NEW_NAME`: a same-named library that is already importable
  makes the Make-my-own-copy machinery read the wrong package. On a clash,
  Import refuses and says to move or rename the existing folder.
- Added while testing: a library whose folder moved during a session is
  re-imported from the new place (`ensure_authored_libraries_importable` drops
  its old sys.path entry and cached modules). A library found in two folders
  is excluded from `packages` everywhere (names, config loader, Libraries list),
  not only from `authored_library_dirs`. The `[matlab] sources` walk leaves
  library folders to the library loader (no `.m` registered twice).
- The archive code was moved out of `bundle.py` into `scidb/project/archive.py`
  (one owner, two consumers).

## Goal

Sharing a library works like sharing a project: one **Export** button makes
one file, and one **Import** button opens it. An imported library is unzipped
into a folder you choose (typically the one folder where all your science
code lives). From then on it is an ordinary, editable library folder that any
number of projects can use, and it remembers where it came from.

## Decisions (user, 2026-12-02)

- `.scistack` → `.sciproject`, as a clean break (no alias, no fallback). The
  `.scistack/` FOLDER inside projects keeps its name.
- **One button, "Export"**, on a submodule. It writes `libs/<name>/` (the old
  ⇪ Share step) and then the file.
- **What the recipient gets is exactly what the sender exported.** Export
  first writes the current canvas into the library folder, then zips that
  folder. Import unzips the same bytes, and the manifest hashes prove it.
- **Import unzips and the result stays unzipped**, editable, and usable by
  several projects, with its origin recorded.

## Why the file is a zipped library FOLDER, not a wheel (replaces v1 option A)

A zip can't be edited in place, can't be used live by several projects, and
MATLAB can't run `.m` files from inside one. So import has to unzip. Unzipping
a wheel does NOT give back a library folder: a wheel has the package
(`<lib>/...`) and `*.dist-info/`, but no `pyproject.toml` and no `src/`
layout, so it can't be edited and re-shared as a library. The library folder
itself (`pyproject.toml` + `src/<lib>/`, the layout `write_library` already
produces) is the thing to zip.

`.scimodule` = a zip of:

    manifest.json          format version, library name + version, origin, per-file SHA-256
    pyproject.toml         \
    src/<lib>/...          / the library folder, byte for byte

The archive mechanics (zip, manifest, hash check, format-version refusal) are
already owned by `scidb/project/bundle.py`. Split them into a small
`scidb/project/archive.py` that both `.sciproject` and `.scimodule` use: one
owner of the zip-and-manifest format, two consumers.

Wheels don't go away: `scistack library build` and the `.sciproject`
wheelhouse still build them for people who only use pip.

## Part 1: rename `.scistack` → `.sciproject`

(Unchanged from v1.) `EXTENSION` in `bundle.py`. `bundleImport.ts:68`/`:103`
→ one TS constant plus a pytest guard against drift. Bug-report attachment
`.sciproject.zip`. Go through about 40 files, changing only the mentions that
mean the FILE. Rebuild the frontend and the extension `dist/`. Docs.

## Part 2: Export (`.scimodule`)

- `library_authoring.export_library(db, *, out_path, pipeline_id, name=None)`:
  - Submodule not yet a library: `share` (writes `libs/<name>/`, switches the
    project), then pack.
  - Already a library of yours: `publish` (canvas → folder), then pack.
  - Refusals from share/publish (name collisions) stop the export: nothing is
    written or packed.
- `scidb.project.library.pack(folder, out_path, origin) -> Path`: zips the
  folder through `archive.py`. Skips `dist/`, `__pycache__`, `*.egg-info`.
- One **Export** button on each submodule's row in the sidebar (Edit tab →
  Submodules, and your own libraries' pipelines under Libraries). It replaces
  ⇪ Share and ⇪ publish. Name prompt (first time only), then the same
  save-location flow as `ProjectExportButton`.
- CLI: `scistack library export (--from-submodule NAME --name LIB | LIB) --out FILE`.

## Part 3: libraries are found by their shape; Import only unzips (v3)

User, 2026-12-02: a library folder sitting inside the project's code folders
should simply appear, with no "use" step. So there is no `library_dirs` key
and no "Use a library folder" action. The project's existing `modules` list
stays the ONE way a project says where its code is.

**Library shape:** a folder holding `pyproject.toml` and
`src/<name>/scistack_entities.toml` with a `[library]` table (written by
`write_library`). Its name is `<name>`.

- **Discovery (the core change).** `authored_library_dirs` (scifor; THE owner
  of "where are this project's libraries?") becomes
  `library_dirs(project_root, modules)`, which returns `libs/*` plus every
  library-shaped folder found under a `modules` directory entry.
  - The `modules` walker (`scistack_gui/project/config.py`
    `_walk_source_files`) prunes library-shaped folders, so their `.py` files
    are never loaded as loose project code with bare names. Today they would
    be: a library under a `modules` folder shows up as bare-named functions,
    its pipelines aren't placed in the sidebar, and its `from emg_tools import`
    lines fail.
  - The pruning check asks `library_dirs`' shape test (one owner), and doesn't
    restate it.
  - The same library name in two folders is an error naming both paths. The
    first one is not silently kept.
  - Everything downstream already asks `authored_library_dirs`: names (`lib.fn`),
    `ensure_authored_libraries_importable` (sys.path; nothing installed), the
    MATLAB path, authoring (✏ editable). So a library found this way behaves
    exactly like one you made in `libs/`.
- **Import** = `scidb.project.library.unpack(file, into_dir)`: checks the format
  version and hashes, then writes `<into_dir>/<name>/` byte for byte, plus
  `.scimodule-origin.json` inside it (source name, version, exported_at,
  archive SHA-256, per-file hashes as imported).
  - The folder picker opens at the project root every time; nothing is
    remembered.
  - If `<into_dir>` isn't already in scope (`libs/`, or under a `modules`
    directory; the existing `_covered_by_modules` check), the GUI asks whether
    to add `<into_dir>` to `modules` (portable `{root}/...` form). That is the
    same thing you'd do by hand for any code folder, not a library feature.
  - If `<into_dir>/<name>/` already exists: refuse, say whether it was
    modified since import, and offer to import under a new name (that runs the
    existing Make-my-own-copy rename on the unpacked folder).
  - Trust: unpacking runs no code. The refresh after it does, so ask first,
    with the same wording as project import.
  - CLI: `scistack library import FILE.scimodule --into DIR [--as NEW_NAME]`.
- **Moving a library is cut and paste (user requirement).** Moving
  `<project>/libs/emg_tools/` to `~/code/emg_tools/` (with `~/code` in
  `modules`) must change nothing but where it's found. That holds because:
  - The project records a library by NAME only (`switch_project` →
    `add_package(name)`), and placements refer to the library's pipeline by
    name.
  - Results are keyed by function name + code hash, never by file path.
  - The folder holds no absolute paths: `write_library` writes relative paths
    only, and a new test checks this.
  - The origin file moves with the folder.
  - Required test: build a library in `libs/`, run it, move the folder to an
    outside folder that's listed in `modules`, refresh → same pipelines, same
    placements, results still current, nothing re-run. Also: a copy left in
    both places → the two-paths error.
- Linked, on purpose: projects that see the same folder see each other's edits
  to it. Code-hash staleness handles the results. Record this in
  `docs/claude/linked-vs-independent-copies.md` and in the user docs.
- "Modified since import": compare the current hashes with
  `.scimodule-origin.json`. Shown on the library's row.

## Logging (NOTE 2)

- `[library-export]`: each step with its timing, files packed, archive size
  and SHA-256.
- `[library-import]`: hash check, target folder, whether it was already in
  scope, and the `modules` entry added (raw and portable form), if any.
- `[library-discovery]`: every library-shaped folder found, under which
  `modules` entry, the folders pruned from the loose-code walk, and any
  duplicate names (with both paths).

## Tests

- `scidb/tests/test_scimodule.py`: pack → unpack round trip is byte-identical,
  including `.m` files, `scistack_entities.toml` and `pipelines/*.json`. A
  tampered file is refused. A wrong format version is refused. Origin is
  written. "Modified since import" is detected.
- `scifor/tests/test_discovery.py`: `library_dirs` finds `libs/*` and the
  library-shaped folders under a `modules` directory (including through a
  `{root}` entry); a duplicate name raises with both paths; a folder that is
  not library-shaped is not picked up.
- `scistack-gui/tests/test_library_file.py` (integration): project A exports a
  submodule → project B imports it into a folder that project C already has
  under `modules` → C sees it with no further step; B and C see the same
  pipelines and editable rows; an edit through B shows in C; the library's
  `.py` files are NOT loaded as bare-named project code; cut and paste from
  `libs/` to an outside folder keeps everything current; export refuses on a
  share collision; import refuses when the folder already exists.
- CLI parity tests for `library export|import`.

## Docs

`docs/sharing/libraries*.md` (rewritten around Export/Import), `overview*.md`,
`export-import*.md` (rename), `docs/concepts/glossary.md`,
`docs/getting-started/project-files.md` (a library folder under `modules` is found automatically),
`docs/claude/portability.md`, `docs/claude/linked-vs-independent-copies.md`,
`gui-manual-testing-todo.md`.

## Answered (user, 2026-12-02)

1. Export still writes `<project>/libs/<name>/`. Moving it elsewhere is a
   manual cut and paste, and the design must keep that the only step (see
   "Moving a library").
2. A folder that already exists → refuse and offer a new name. Never replace.
3. No remembered default. The picker starts at the project root and asks
   every time.
