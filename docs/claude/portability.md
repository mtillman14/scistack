# Portability: exporting and importing whole projects

Status: **design, 2026-10-08** (revised the same day with the user's
decisions). Implementation plan: `.claude/plan-portability.md`. Supersedes the
uv-based snapshot/scaffold parts of `project-library-structure.md` (the
project/library wall in that doc still stands).

## Goal

Someone clicks **Export** (or runs `scistack export`) on a ready-to-share
project. Someone else clicks **Import** (or runs `scistack import`) and the
project appears in front of them exactly as it was.

Two use cases, in priority order:

1. **Reuse a pipeline on new data.** Structure, layout, settings and code come
   across. The recipient may use a completely different schema. Nodes show as
   not run.
2. **Hand off a finished study.** The same, with the exporter's schema kept,
   plus run history and (opt-in) the derived data, so nodes that have run
   reappear in their run state.

Live collaboration (two people merging back and forth) is **out of scope**.

## Ground rules

- **The GUI is optional at both ends.** Every step works from the CLI with no
  GUI process, and entirely from the GUI. Both are thin wrappers over **one**
  `export_project(options)` / `import_project(bundle, options)` pair in scidb.
- **Raw input files are never touched.** The files PathInputs read are never
  exported, imported, copied, moved or hashed into a bundle. They're valuable
  scientific data and are never managed automatically. An import only asks
  where the recipient's own copy lives.
- **Derived data is opt-in.** The default export holds no variable data. Run
  history is included by default.
- **One owner for the export defaults.** `ExportOptions` in `scidb` sets the
  defaults; the GUI checkboxes and the CLI flags both read from it.
- **No user identity anywhere.** SciStack records what ran and when, never
  who (decision 2026-10-08).
- **Schemas don't have to match.** Import suggests the exporter's schema but
  lets the user enter their own (see "Schema on import").
- **Standard Python packaging.** Code travels as a wheel built from
  `pyproject.toml`, which is packaging only. Project configuration lives
  only in `scistack.toml`, which the GUI owns (decision 2026-10-08, see
  `config-file-formats.md`). Neither file is in the wheel, so installing one
  project into another never brings a second configuration. No uv.
- **Layering.** The bundle format, options, manifest, code packaging, schema
  choice, history/data sections and verification live in **scidb**. The GUI
  state section lives in **scistack-gui** and plugs into scidb's bundle as a
  section provider. scidb never imports the GUI.
- **Beta rules apply.** A format-version mismatch refuses with a clear
  message. No migration code.

## What a project is made of

| Layer | Lives in | In the export |
|---|---|---|
| Code | `src/<pkg>/`, glue functions, `.m` files | always, as SOURCE (a bundle import is a copy into the new project; see "Reusing code"). Wheels are for libraries (Stage 10) |
| Entity declarations (Variables, Parameters, PathInputs) | `scistack_entities.toml` | always. **Moves into the package** (`src/<pkg>/scistack_entities.toml`) so it is package data and travels with installed code |
| Dependencies | `pyproject.toml` `[project]` | always (the file travels with the code) + record of exact resolved versions |
| Environment | not recorded today | always: Python version, platform, MATLAB release and toolboxes |
| Project config | `scistack.toml` (the only config file) | always |
| GUI state | `_pipeline_*`, `_node_config`, `_intent`, `_node_wiring`, `_hypotheses`, `_pipeline_node_positions` / `_pipeline_palette_parameters` / `_pipeline_notes` (the `<db>.layout.json` sidecar until 2026-10-21), `_variant_pin`, scistackplotdb saved plots and presets | always, when the project has any |
| Run history | `_record`, `_invocation*`, `_run`, `_run_invocation`, `_function_source`, `_constant`, `_schema` | default on |
| Derived variable data | the variable tables + `_record_save` | opt-in |
| Raw input files | wherever the user keeps them | **never** |

### Why entities stay a separate file inside the package

`scistack.toml` holds **project** configuration: it should *not* travel when
the project is installed into another project, and it isn't in the wheel. Entity
declarations are part of the **code**: an installed project's Variables and
Parameters must travel with its functions, or its functions refer to things
the importer doesn't know about. So the two have opposite needs. Entities stay
a separate TOML file, but inside the package so they're package data.

Where a PathInput's files are is a fact of one machine, so the entities file
holds a root's NAME (`root_folder = "{gait_data}"`) and `~/.scistack/machine.toml`
holds the folder. Data in the project folder needs neither.

## Bundle

A `.sciproject` file. It is an ordinary zip with a different extension.

```
manifest.json   format_version, scistack version, export options used,
                sections present, content hashes, exporter's schema
env/            resolved-versions record, Python/platform/MATLAB info
code/           the project's source tree (pyproject.toml, src/<pkg>/, other
                code files under the root that discovery loads)
                wheelhouse/                    (opt-in, Stage 10)
config/         scistack.toml
gui/gui.json    every visible pipeline's canvas + global GUI state (GuiSection)
plots/          saved_plots.json, presets.json (PlotsSection), when any exist
history/        provenance tables (Parquet)    (default on)
logs/           last LOG_TAIL_LINES of scistack.log + scistack-debug.log (default on;
                issue #20). Import keeps them in .scistack/imported/logs/, never loads them
data/           variable tables (Parquet)      (opt-in)
```

Open formats (Parquet, JSON, TOML) throughout, so a bundle can be read
without SciStack.

Built in Stage 4 (`scidb/project/bundle.py`): manifest, config, gui, plots. Sections
are providers the front end passes in (`headless.bundle_providers()`); the
manifest lists only the sections actually written. env, code, history and
data come in Stages 5 and 7.

## Schema on import

Import proposes the exporter's schema. The user can accept it, or decline and
enter their own, in which case the exporter's schema is ignored.

Code is never schema-bound: functions don't see the schema (the scifor
principle). Everything else that names a schema key gets handled through
**one key map** (exporter key → recipient key, or none). Names that exist in
both schemas are matched automatically; the user edits the rest.

| Thing in the bundle | Refers to schema by | Schema kept | Recipient's own schema |
|---|---|---|---|
| Run history, derived data | `schema_id`; iteration level is part of the invocation ID | imported verbatim | **not imported**: it describes a dataset with a different shape |
| Node iteration level, schema selection | key names | as-is | remapped; unmapped keys cleared, falling back to the schema-level default rule (node > last run > inputs union > all keys) |
| Where filters | key names + values | as-is | key remapped; values are dataset-specific, so each filter is kept and flagged for review in the import report |
| PathInput templates (`{subject}/{trial}.csv`) | placeholder names | as-is | placeholders renamed through the map; unmapped placeholders flagged |
| Saved plots / presets (grouping, facets, collapse by key) | key names | as-is | remapped; roles on unmapped keys removed and flagged |
| `[schema_keys]` types | key names | as-is | the recipient's own |

Each store's portable declaration (plan Stage 2) carries its own schema-key
remap function next to its ID remap, so one walker applies the map and there
is no second list of "places that mention schema keys".

With the recipient's own schema, no history comes across. Function nodes start
as never-run nodes, and the recipient's first run gives them new identities.
That's correct: it's a different dataset.

## Data folders on import

Raw files stay where they are. Import asks once per data FOLDER (a root's
name), however many PathInputs use it, and asks nothing about data in the
project folder. The answer (`--path-root ROOT=/path`, or the dialog) goes to
this machine's `machine.toml` through `machine.set_root`, never into the new
project's files (`bundle._rewrite_path_inputs`).

- `bundle.preview(...)["roots"]`: `name`, `path_inputs`, `templates`, `was` (the
  exporter's folder, when the bundle says), `here` (this computer's folder
  under that name already).
- A folder the exporter wrote out in full becomes a root on import
  (`_placed_arms`, shared by preview and import), so it is never taken for a
  folder of this machine.
- The name already means another folder here: the answer gets a new name
  (`study_2`) and the other project is untouched. No answer and the name is
  mapped: that folder is used. No answer, no mapping: flagged in the report and
  in the GUI's startup notice.
- An answer inside the new project is written from it (`root_folder = "data"`); no named root.
- PathInputs declared in Python source cannot be rewritten by an import.

PathInput identity is the **name only** (`to_key`), so none of this forks
anything, and the imported history (which records the exporter's spec) stays
valid.

## Leaving out where the data is (issue #16; the default since 2026-12-26)

Unless `ExportOptions.include_path_locations` is on (CLI
`--include-path-locations`, a checkbox in the export dialog), a bundle keeps
WHICH files a PathInput names (name, template shape, aliases, key_regex, its
root's name) but not WHERE they are. `PathRedaction.place` is the rule:

| Declared | In the bundle |
|---|---|
| in the project folder | as it is; an absolute path into the project is written from it (`root_folder = "data"`) |
| `root_folder = "{study}"` | `{study}`; its real folder is removed from logs and error messages |
| a full folder, or `{lab}/deep/raw` | `{<package>_data}`, one name per folder |
| an absolute template | its leading folders move behind such a name |

Also left out: `_run_path_folder` (emptied), the project's own folder, every
root of this computer in the logs (`log_text`: the `[machine]` line lists other
projects' too), and the undo log's copies of project files
(`bundle_section._hide_undo_files`: they are base64, so no search would find a
folder in them). With the option on, all of it travels for reference
(`manifest["data_folders"]`), and an import still never uses it.

Identity is the name alone, so no id changes and `scistack verify` is
unaffected. Not hidden, by design: schema key VALUES (anonymizing was dropped
2026-10-08).

One owner: `scidb/project/path_redaction.py`. `ExportContext.redaction` is the
`PathRedaction` (or `None`); each section applies it to its own data and every
folder it removes becomes a *needle*. After ALL providers ran, `bundle._hide_locations`
rewrites the code section's entities TOML, then every table dump (`tables.json`
anywhere but the data section) in a scratch in-memory DuckDB: structural rules
(`_constant` PathInput specs; the GUI's `_pipeline_path_input_history`, registered
by `GuiSection`), then one textual replace over every VARCHAR column. The live
database is never touched.

Where a location can sit, and what happens (the scope of "hide"):

| | Place | Treatment |
|---|---|---|
| L1 | entities TOML `[path_inputs]` | rewritten (`bundle._map_path_inputs`, shared with import) |
| L2 | `.py` / `.m` declaring a PathInput with a root | **never edited**: leftover refuses the export |
| L3 | `gui/gui.json` `path_inputs` | `PathRedaction.display` (every registered PathInput is a needle, not only canvas ones) |
| L4 | `gui/verbatim` `_pipeline_path_input_history` | table rule: roots emptied, rows de-duplicated |
| L5 | `_constant` PathInput specs | structural rule |
| L6 | history free text (failure reasons, notes, source) | textual replace by `<PathInput NAME>` / `<project>` |
| L7 | manifest `project.root` | omitted |
| L8 | `scistack.toml` absolute in-project paths | made relative at export (`bundle._config_paths_relative`, the transform import uses) |
| L9 | external code folders | not rewritten; refused only if they contain a needle |
| L10 | saved data (`data` section) | exported as it is; the report says so |

**Leftovers refuse.** After every section is built, every text member (and every
table cell) is searched for the needles. Any hit raises `BundleError` naming the
place and the PathInput (never the folder) and writes no bundle: a public-release
export must not scroll a warning past. Import of a hidden bundle flags each
PathInput that has no root (`--path-root NAME=FOLDER`); `preview()` reports
`paths_hidden`. Tests: `scidb/tests/test_path_redaction.py`.

## History import

History and data are imported **only into a new, empty project with the
exporter's schema kept**. That makes the import a verbatim copy: every record,
invocation and run row arrives exactly as exported, and nothing has to be
deduplicated or skipped. Importing history into an existing project would be
merging, which is live collaboration and out of scope. Into an existing
project, only code, config and GUI state are imported.

History is also a choice at import time (default on when present). For reuse
on new data with the same schema, the recipient can decline it so their
database holds only their own results.

**The live database only ever holds history together with its data**
(decided 2026-10-08). History whose data is not there would say records
exist that cannot be loaded, and some views would show nodes as done. So:

| Bundle carries | Schema | Result |
|---|---|---|
| history + data | kept | both loaded LIVE, verbatim; the GUI tables and layout file are copied verbatim too, so the canvas is identical down to node ids |
| history only (the default) | kept | history KEPT AS FILES, read-only, in `.scistack/imported/run-history/` (the bundle's Parquet files + README; layout owner `scidb.project.imported`) for audit and `scistack verify`; exclusions and schema key types go live (they govern a re-run); the canvas starts "not run" |
| history (+ data) | changed | history kept as files; data not imported; nothing schema-keyed goes live |

Data without history is refused at export. A re-run never skips because of
run history kept as files: the skip gate requires a save event, which is data.

## Reusing code: copies, libraries, and names

Decided with the user 2026-10-08.

### What people reuse is a submodule

A scientist reuses lab A's `preprocessing` submodule in projects B, C and D,
not all of project A. Depending on a whole project would bring its other
pipelines, its data layout (PathInputs), its config and its history, and
every later change to A would ripple into B, C and D. So projects still
depend only on libraries (`project-library-structure.md`), and SciStack makes
a library out of a submodule in one click instead of asking scientists to
restructure code by hand.

### Two ways code arrives, chosen at the natural moment

| | How | When | Names |
|---|---|---|---|
| **Copy** | Source written into the project: a whole-project bundle into `src/<pkg>/`; a library submodule the user chose to edit into `src/<pkg>/<lib>/` | Importing a `.sciproject` (handoff, reuse on new data): always a copy. "Make my own copy" on a library submodule. | The project's own top-level code is bare; a copied subpackage's functions are qualified by it (`preprocessing.filter_emg`), so two copies' `filter` cannot clash. |
| **Use** | An installed library; its submodule is placed read-only | Placing a library submodule (the default) | Functions qualified by the library (`preprocessing.filter_emg`), like library functions (`pandas.read_csv`, `library-function-name-identity.md`). |

Nobody is asked "dependency or copy?" in the abstract: they get **use** by
default and **copy** when they try to change something.

### "Share as library" (portability Stage 10)

> **Superseded in the GUI 2026-12-02** (`D-2026-12-02`): ⇪ Share became
> **⇧ Export**, which shares (or publishes) and then writes a `.scimodule`;
> **Import** unzips one into a folder, and a library folder is found where it
> lies (`libs/`, or in/directly inside a `modules` folder). See
> `.claude/plan-library-file-sharing.md`. **Changed again 2026-12-06**
> (`D-2026-12-06`): export of a project submodule writes only the file and
> leaves the project alone; in-place sharing is `scistack library create`.

On a submodule tab: generate a package from it — the functions it uses,
their declarations, and the submodule itself as a source-defined pipeline
(`scidb.Pipeline` + `for_each`, which `pipeline_discovery.py` already seeds
onto a canvas as a submodule, written by the existing code export). The
source project can then switch to the library, so there is one copy.

### Names when code from several places meets

- **Functions** from an installed library or a copied subpackage are
  qualified by it. Only the project's own top-level code is bare.
- **Variables are not namespaced.** The name is the database table, the
  record `type` and the MATLAB class name, and `.` already means
  `Variable.Column`. Instead: the same name declared the same way is ONE
  type (a project's `variables = ["RawEMG"]` and a library's `RawEMG` merge
  silently); only genuinely different definitions (a different
  `schema_version`, a custom `to_db`/`from_db`) are an error naming both
  sources and which to remove.
- **A library's Parameters and PathInputs stay out of the project's names.**
  They are the library's internals (defaults its own functions use); a
  PathInput is one project's data layout. A project that wants one on its
  canvas declares its own.
- **Chaining submodules from several libraries:** matching variable names
  connect by themselves; differing names are wired to the placed
  submodule's ports (`submodule-ports.md`) or through a glue node.
- **Different schemas:** placing a library submodule into a project with
  other schema keys goes through the same key map as a bundle import
  ("Schema on import").

## Export steps

Key: ✅ exists · 🔧 exists but needs fixing or has more than one owner · ❌ missing.
Status as of 2026-10-08.

| # | Step | Status | Notes |
|---|---|---|---|
| E0 | Open the project without the GUI | ✅ | `headless.open_for_export`: bootstrap WITH discovery (the canvas needs the registry; the code is the exporter's own) (Stage 3). |
| E1 | GUI button + CLI command | ✅ | `scistack export` and the GUI's ⇧ export project button, both through `headless.export_open_project`; options from `bundle_cli.export_choices` (Stage 8). Single pipeline: the GUI's JSON export. |
| E2 | Pre-export checks | ❌ | Nothing running; disconnected edges settled at export time (`gui-export-to-plain-python.md`). |
| E3 | One list of what is exported | ✅ | Every GUI table classified canvas / global / history in its owner's `PORTABILITY`; guard `test_every_gui_table_is_classified` (Stage 2). |
| E4 | Nodes, edges, sub-pipelines, hidden ports, hypothesis | ✅ | `services/canvas_snapshot.capture`, shared with duplicate/paste (Stage 2). |
| E5 | Node settings | ✅ | Every intent statement, resolved in the source scope, for run and never-run nodes alike (Stage 2). |
| E6 | Other GUI state | 🔧 | Notes, built-in function references, parameter value groups: ✅ (Stage 2). `_node_wiring`, PathInput rename history: history-only (Stage 7). `_variant_pin`, saved plots/presets: Stage 4. |
| E7 | Hidden nodes/edges/combos | ✅ | Snapshot path: captured, applied only with live history. Verbatim path (history + data live): every GUI table copied exactly (Stage 7). |
| E8 | Positions | ✅ | In the snapshot. |
| E9 | Parameters / Sweeps / PathInput values | 🔧 | Bundled by registry lookup. Replace with the entities file travelling in the wheel; the palette (`_pipeline_palette_parameters`, formerly `layout.json`) holds only names and order, so it is not an owner of values. |
| E10 | Project config | 🔧 | `scistack.toml` is the bundle's `config` section (scidb). Copied verbatim; absolute first-write seeds still need Stage 6. |
| E11 | Code + entities file | ✅ | `bundle_section.CodeSection`: the files discovery loads (the config loader's list), `pyproject.toml`, the own package with its data; code from outside the root is listed, not copied (Stage 5). |
| E12 | Wheel + resolved versions + environment | 🔧 | Environment ✅ (`scidb.project.bundle` env section: Python, platform, every distribution's version, MATLAB if already loaded; Stage 5). Wheels: Stage 10 (libraries only). |
| E13 | Run history | ✅ | `history` section (default on): provenance tables + `_schema` + dataset intent (exclusions, schema key types; `scidb.store.tables` `BUNDLE_INTENT`), variant pins, tombstones, via `scidb.project.table_copy` (DDL + Parquet) (Stage 7). |
| E14 | Derived variable data | ✅ | `data` section (opt-in, requires history): every variable table with its DDL and view, `_record_save`, variable metadata (Stage 7). |
| E15 | Subset of locations | ❌ | Stage 9b: `ExportOptions.locations` (a `LocationFilter`), owner `scidb.subset`. Anonymizing was DROPPED (user, 2026-10-08): subject codes are normally pseudonyms already, real identifiers belong upstream of the raw files, data content would not be covered, and pseudonyms would defeat `verify`. |
| E16 | Manifest, format version, `.sciproject` archive | ✅ | `scidb/project/bundle.py`: manifest with per-file SHA-256, plain zip, `ExportOptions` as the one owner of defaults (Stage 4). |
| E17 | Plain-script export | ✅ | `code_export_service.py`. |
| E18 | Data folder locations left out | ✅ (GUI unchecked) | default; `ExportOptions.include_path_locations` keeps them. `scidb/project/path_redaction.py`; see "Leaving out where the data is". |

## Import steps

| # | Step | Status | Notes |
|---|---|---|---|
| I0 | Run without the GUI | ✅ | `headless.open_for_import`: bootstrap with `discover=False`; nothing imports user code (Stage 3). |
| I1 | GUI button + CLI; new project or current project | ✅ | Whole project into a NEW project: `scistack import`, and the VS Code command *Import Project Bundle…*, which runs the same `bundle_cli` in its own process (Stage 8). Single pipeline into the current project: the GUI's JSON import. |
| I2 | Check the format version | ✅ | Bundle (`read_bundle`, also hashes and unlisted files) and the single-pipeline document. |
| I3 | Ask the user to trust the bundle's code | ✅ | Import itself runs no code. Trust is asked before the first thing that does: `--check-code` needs `--trust` or a yes; the extension's modal "Trust and Open" before opening the new project (Stage 8). |
| I4 | Create the project folder (`init`) | ✅ | `scidb.project.init.init_project`, the one owner (Stage 1); `import_project` calls it after writing the bundle's config. |
| I5 | Install the wheel + dependencies | ✅ | After trust, only what is missing, all or nothing after a full `pip --dry-run` check, rolled back on failure, never into a system Python; libraries from the bundle's wheelhouse first (`scidb.project.environment`, D-2026-10-09-1; Stage 10d). |
| I6 | MATLAB paths for the installed `.m` files | ✅ | An installed library's `matlab/` folder (`scidb.project.library.matlab_dir`, found without running the package) joins `matlab_sources` and the MATLAB path; `+package` folders are walked and named `pkg.fn` (`matlab_parser.matlab_package_prefix` / `matlab_path_entry`) (Stage 10a). |
| I7 | Data folders | ✅ | `import_project(path_roots={root name: folder})` saves each in `machine.toml`; see "Data folders on import". |
| I8 | Schema choice + key map | ✅ | `scidb/schema_map.KeyMap` (auto by name + overrides), applied by each section to its own data: config tables, PathInput templates, node levels and location selections, submodule bindings, saved plots; dropped/flagged references reported (Stage 6). |
| I9 | Recreate pipelines (reuse an identical one, fork one that differs) | ✅ | `_resolve_pipeline`, keyed on `pipeline_id`. |
| I10 | Mint node IDs | ✅ | `ids.new_manual_node_id` (every Python site; the frontend mints its own). |
| I11 | Mint edge IDs | ✅ | `ids.new_manual_edge_id` (a drawn edge's stored id is allocated; `connection_id` derives the connection's id for matching, a different concept). |
| I12 | Restore the rest of the GUI state, with schema keys remapped | ✅ | `canvas_snapshot.apply` + `remap_schema_keys` (Stages 2, 6). |
| I13 | Add missing PathInputs/Sweeps to the recipient's source | ✅ | Becomes unnecessary for new projects (the entities file arrives in the wheel); still needed when importing into an existing project. |
| I14 | Restore history / data | ✅ | History + data + same schema: loaded live, verbatim, and the GUI tables verbatim too. History without data, or another schema: kept as files in `.scistack/imported/run-history/`; exclusions and schema key types still go live when the schema was kept. `import_history=False` declines it (Stage 7). Dataset intent that does not go live (no history exported, history declined, another schema) is an import WARNING naming what was left behind and how to re-declare it (manifest `intent_rows`, 2026-11-01); `.claude/plan-dataset-intent-section.md` makes it always travel. |
| I15 | Check that every canvas node's code is found | ✅ | The import itself runs no code (`discovered=False`): it reports the check as not done (`unresolved_labels=None`) and defers PathInput/Sweep materialisation (`deferred`). After trust, `headless.check_code` (`scistack import --check-code`) lists every canvas node whose code is missing; the GUI checks on open (Stage 8). |
| I16 | Same function identity from a wheel and from loose files | ✅ | Moot for a bundle import: the code stays source in `src/<pkg>/`, the exporter's own layout. Revisit for libraries (Stage 10). |
| I17 | Reproduction check | ✅ | Stage 9a: `scidb verify` / `scistack verify` COMPARES (never runs code) the recipient's live history after their own run with the exporter's imported run history, matched by a content-free structural key; reports reproduced / differs at source / differs downstream / code changed / not run / new. |
| I18 | Import report | ✅ | `ImportReport.to_dict`; printed by the CLI, shown as a Markdown document by the extension, including everything the schema remap flagged and the history outcome (Stage 8). |

## Open questions

1. Installed packages' entities files: not read today (only the project's own
   file is loaded). Stage 5 adds it, under the merge rule in "Reusing code".
2. Constants path (E9): the palette is now `_pipeline_palette_parameters
   (name, seq)` in DuckDB (`stores/layout.py`): names and order only, values
   live in the entities TOML. Remaining question: does the export need the
   order at all?

## Related docs

- `project-library-structure.md`: project vs library wall (uv parts superseded)
- `gui-export-to-plain-python.md`: disconnected wiring at export time
- `database-model.md`: provenance tables
- `edge-model.md`, `node-identity.md`, `iteration-level-identity.md`
- `config-file-formats.md`, `entities-toml-format.md`
- `undo-redo.md`: the per-store table declaration pattern reused for portable tables
