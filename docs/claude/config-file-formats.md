# Config File Format: `scistack.toml`

**One file.** A SciStack project's configuration lives in `scistack.toml` at
the project root, and nowhere else (decision 2026-10-08, plan
`.claude/plan-portability.md` Stage 1a). The whole file is the config.

`pyproject.toml` is **packaging metadata only**. Its `[project].name` is read
so that a project that is itself a package (`src/<name>/`) gets its own code
loaded as a package; nothing else in it is read, and a `[tool.scistack]` table
there is ignored. The GUI never edits a `pyproject.toml`.

Why not `[tool.scistack]` inside `pyproject.toml`? The GUI writes the config
constantly (Paths popup, entities file, glue dir, aliases, colors) by
regenerating the whole file. That is safe in a file the GUI owns and
impossible in the user's packaging file, where a writer bug would break
`pip install`, wheel builds and therefore project export. Neither file ships
inside a wheel, so installing one project into another never brings a second
config either way.

The location has one owner: `scifor.project.config.CONFIG_FILENAME` /
`config_path_at(root)`. scidb (`project_config_at`), the scidb CLI and the
GUI (`config.locate_config_at`) all go through it.

```toml
modules = ["src/my_study/pipeline.py"]
entities_file = "src/scistack_entities.toml"
packages = ["lab_shared_utils"]
auto_discover = true
db = "data/my_study.duckdb"      # optional: the scidb CLI's default database

[matlab]
functions = ["matlab/functions/*.m"]
variables = ["matlab/types/*.m"]
variable_dir = "matlab/types"
```

With no `scistack.toml`, the GUI falls back to a folder scan of the project
root (a project's own `src/<name>/` package is still loaded as a package, not
as loose files).

## The three entity-declaration keys

Easy to confuse, so stated once. Full detail in `entities-toml-format.md`.

| Key | Format | Written by the GUI? |
|---|---|---|
| `entities_file` | TOML | **Yes — the only one.** Default `src/scistack_entities.toml` |
| `variable_file` | `.py` | No. Read-only legacy; folded into `modules` so its declarations stay discovered |
| `[matlab] entities_file` | `.m` script | Read-only in principle; still writable pending a decision |

A top-level `entities_file` (TOML, language-neutral) and a `[matlab]
entities_file` (a MATLAB script) are different keys in different tables.

## Which directory is "the project"?

**One resolver answers this for readers and writers alike:**
`config.resolve_project_root(project_path, db_path)`. Everything — locating
the config file, folder-scan discovery, where a new `scistack.toml` and
`src/scistack_entities.toml` get written — hangs off its answer.

**The project root is the folder the user opened.** Most to least
authoritative, logging which rule fired:

1. An explicit `--project`/`--module` argument — the user naming a project
   outright. A file means its containing directory.
2. `--project-root`, i.e. the VS Code workspace folder (passed by
   `extension/src/pythonProcess.ts`).
3. The current working directory (browser/CLI). The extension also spawns
   the server with `cwd` set to the workspace folder, so rules 2 and 3
   agree there.
4. The database's own directory, as a last resort, with a WARNING.

**The database's location does not decide the project** (except as rule 4).
A `.duckdb` usually lives in a datasets folder that has nothing to do with
the code.

Then `config.locate_config_at(root)` looks for `scistack.toml` **in that
directory only**. A `pyproject.toml` there is never config.

### Why there is no upward walk any more

Until 2026-09-01 there were *two* resolvers: writing used
`infer_project_root` (which consulted `--project-root`), while reading used
`_locate_pyproject`, which walked upward from the **database** directory.
With a database on `C:\Users\...\Datasets` and a project on
`Y:\LabMembers\...`, that walk could never reach the project — so the GUI
wrote a `scistack.toml` it was structurally incapable of reading back, then
folder-scanned the datasets directory and reported `0 .py, 0 .m` forever.
`add_path` used the same db-rooted lookup to decide "is this the first
write?", so it also re-seeded from scratch every time, silently discarding
previously added paths.

Searching upward from the *project* root was considered and rejected: a
stray `pyproject.toml` in a parent directory — entirely plausible on a
shared network drive — would capture every project beneath it. The cost is
that opening a **subfolder** of a packaged repo no longer finds the config
above it; open the repo root instead. The resolved root is logged on every
load and returned by `describe_managed_paths` (`project_root`,
`config_path`), so the Paths popup can show which folder it settled on.

**No layer walks upward any more (2026-09-23, D-2026-09-23-1).** The upward
walk `scifor.project.discovery.find_project_config` is gone; scidb, scimatlab and
PathInput resolution read `scifor.project_root()` (the pinned root, else the
cwd) and look for the config AT it with `scifor.project.config.project_config_at`.
The GUI decides its root here and `registry.load_from_config` pins it into
scifor, so every layer in the GUI process sees the same folder.

### First write

The first `add_path`/`set_entities_file` on a project with no config seeds
`modules` with **both** the database's directory and the project root.
Creating a config file switches discovery from folder-scan to config-driven,
so seeding only the new root would silently stop discovering code the folder
scan was already finding.

Under pytest, rule 3 would make the repo itself the project root — the GUI
test suite pins the hint to `tmp_path` in an autouse fixture
(`scistack-gui/tests/conftest.py::_pin_project_root`). That pin now governs
config *reading* and folder-scan discovery too, not just where files land.

## `[schema_keys]` — declared level order

**Not the list of keys.** The keys themselves live only in the database
(`_schema`'s columns); this table orders each key's VALUES. scidb reads it and
the GUI never edits it, with one exception: when a schema key is RENAMED
(**Schema keys…**, `change_schema_keys`), its entry here, like its
`[aliases]`/`[colors]` entries, is renamed with it
(`scidb.project.key_rename`; docs/claude/changing-schema-keys.md). A DELETED
key's entry is kept and reported.

```toml
# scistack.toml
[schema_keys]
session = ["BL", "POST", "FU"]
speed   = ["SSV", "FAST"]
```

A schema key's levels have no inherent order: `session` is chronological to the
person who ran the study and alphabetical to everything else, so without this
every axis and every table reads `BL, FU, POST`. Declared levels come first, in
the declared order; anything not named is appended in whatever order sorted it
before, so a level collected after the file was written shows up at the end
rather than disappearing.

**Undeclared levels** (since 2026-12-17). `DatabaseManager.distinct_schema_values`
is the one owner of level order; every consumer below reads it. Per key, over
all its stored values (`_default_schema_levels`, `db_helpers._sorted_levels`):

1. all numbers: as numbers;
2. all dates: by date;
3. one shared text prefix + a number (`PLT003`, `S01`): by the number;
4. any other text: **the order first saved**, so a spreadsheet's order
   survives. Before this it was alphabetical (`bfd348b0`, 2026-05-21).

**Loaded rows** (`_sort_by_schema_keys`) place a text value by its first save
WITHIN the keys before it, so Hip's `movement` order never depends on
Shoulder's. **A list or an axis** (`distinct_schema_values`) has one slot per
value, so it uses one order for the whole key: first saved anywhere.

"First saved" is per LOCATION, by any variable: the earliest `_record_save`
event still present, by timestamp then `rowid`
(`SciDuck.locations_by_first_save`). So a variable computed from a sheet loads
in the sheet's order, and re-running one location does not move it. It is not
`schema_id`: **Clear data** deletes the save events and keeps `_schema`, so
clearing and re-running sets a new order; without a clear, re-importing a
reordered sheet keeps the old one. `RecordStore.write_batch_rows` must insert
save events in row order (`ON CONFLICT DO NOTHING` shuffled them in DuckDB 2.0.1).

It depends on save history, so two databases with the same data can differ;
declare the order to fix it. CSV sources have no save history and still use
natural sort. Tests: `scidb/tests/test_text_level_order.py`.

Values are matched as text, so `"01"` stays `"01"` — which spelling is identity
is `schema_key_types`' decision (`docs/claude/schema-key-types.md`), never this
table's.

One reader owns it, `scifor.project.schema_order`. Nothing keeps a copy: a
`DatabaseManager`'s `dataset_schema_key_order` is a **property** that asks
`schema_order.project_level_order` on every access, so an edit to
scistack.toml reaches the next table and the next figure without a restart. (It
used to be snapshotted when the database opened, which is why edits "did
nothing" until the GUI was restarted.) Cheap: the config's location is cached
for `LOCATE_TTL` (2 s) and its content on the file's mtime.

**Which config.** The first project config found walking up from, in order:
the root pinned with `scifor.set_project_root` (MATLAB bridge, generated
commands), the cwd (scripts; the GUI server, which the extension spawns in the
workspace folder), then the database file's folder.

**Every consumer**, and what it orders:

| Consumer | Orders |
|---|---|
| `DatabaseManager._sort_by_schema_keys` | every loaded DataFrame (`load(as_df=True)`, `load_all_as_df`, CSV export) |
| `DatabaseManager.distinct_schema_values` | `for_each(key=[])` iteration, hence for_each result frames; GUI `get_schema` level lists |
| `scidb.provenance.locations._build_tree` | the location picker's tree |
| `ScidbSource._ordered` → `LongTable.level_order` | plot x axis, colour, facet panels, nested-x plan (plotly + matplotlib) |
| `render.base.legend_entry_labels` | legend entry order in both renderers (plotly `legendrank`, matplotlib handle order) — NOT draw order, which is panel by panel |
| `ScidbSource._cache_generation` | drops built plot tables when the declaration changes |
| `scistackplot.export.codegen._level_order_lines` | exported seaborn code: `order=`, `hue_order=`, `col_order=`, `row_order=` (filtered to the levels each figure's `df` holds) |

**Diagnosing "my levels are in the wrong order".** `grep level_order scistack.log`
(DEBUG) says which rule ordered each key. For a declaration, `grep schema_order scistack.log`:
`[schema_order] using <config> (found from the …)` names the config in use;
`no project config found from …` lists where it looked; `<config> has no
[schema_keys] table` and `declares level order for …` say what was read; and
`table cache: schema key level order changed` shows a plot panel
picking up an edit. A key named here that is not a schema key of the dataset
is WARNED about when the database opens and whenever the declaration changes —
otherwise a typo is completely silent.

**The GUI round-trips this table without understanding it.** `add_path` and
friends rewrite the whole file from the fields they know, so the table is
carried across verbatim and emitted last (a TOML table swallows every key after
it). Tests pin both halves.

## `[aliases]`: display names for figures

Added 2026-09-24. The concept is in `plot-text-and-labels.md`.

```toml
# scistack.toml
[aliases.session]                 # one entry per thing: a schema key, a
name = "Session"                  # variable, "Var.Column", ColName, Variant

[aliases.session.levels]          # its values, keyed by level TEXT (quoted)
"BL" = "Baseline"
"01" = "Visit 1"

[aliases."Demographics.Sex"]
name = "Sex"
levels = { "F" = "Female", "M" = "Male" }
```

- **Display only.** Nothing in scidb reads it to decide anything.
  Plotting shows the aliases, and each plot may override them
  (`PlotSpec.aliases`).
- **Owner:** `scifor.project.aliases` owns the grammar. It is read live, through
  `DatabaseManager.dataset_aliases`, from the same config `[schema_keys]`
  comes from (`schema_order.locate_config`). The parse is cached on mtime.
  WARNs cover unknown names, a schema key and a variable that share a name,
  and two levels with the same alias. A malformed entry is dropped with a
  WARN; it never fails the read.
- **Unlike `[schema_keys]`, it is NOT part of `ScidbSource._cache_generation`.**
  An edit rebuilds no table. Each table carries a live reader instead.
- **The GUI round-trips it** through `_render_scistack_toml(aliases=)`, whose
  `[aliases]` text comes from `scifor.project.aliases.render_aliases_table`. Inline
  `levels = {…}` comes back as a `[….levels]` sub-table.
- **Diagnosing:** `grep "\[aliases\]" scistack.log` shows what was read
  (`session (name, 2 level(s))`) and any warnings.

## `[colors]`: mark colours for figures

Added 2026-09-27. The concept is in `plot-colors.md`.

```toml
# scistack.toml
[colors]
default = "#333333"               # the one colour of a figure with no colour layer

[colors.session]                  # one table per thing: schema key, variable,
"BL" = "#0072b2"                  # "Var.Column", ColName, Variant; keys are
"01" = "#d55e00"                  # level TEXT (quoted)
```

- **Display only.** Plotting paints with it, and each plot may override it
  (`PlotSpec.colors`, `style.mark_color`).
- **The type rule.** A STRING directly under `[colors]` is a setting (only
  `default`). A TABLE is a thing.
- **Owner:** `scifor.project.colors` owns the shape. It is read live through
  `DatabaseManager.dataset_colors`, from the same config as `[schema_keys]`
  and `[aliases]`, and mtime-cached.
  - Colour TEXT is kept as written. `scistackplot.text.colors.parse_color`
    decides what it means (and WARNs and drops a bad value at draw time).
  - Unknown things get a WARN.
- **Not part of `_cache_generation`.** An edit rebuilds no table.
- **The GUI round-trips it** through `_render_scistack_toml(colors=)`. Every
  whole-file write passes `colors=section.get("colors")`.
  `set_project_color` canonicalises to `#rrggbb` before writing.
- **Diagnosing:** `grep "\[colors\]" scistack.log`.

## `[units]`: variable units for figures

Added 2026-12-08 (layers plan, Stage 5).

```toml
# scistack.toml
[units]
KneeAngle = "deg"
PeakKneeAngleTime = "s"
```

- **Optional and partial.** A variable with no entry has an unknown unit, and
  that never blocks anything.
- **One question only.** Plot Studio asks whether two variable rows may share
  a panel's axis (`VariantSet.panel`). Declared units that DIFFER are refused
  (`panel_assignment.panel_conflicts`). Anything undeclared is allowed. The
  unit TEXT is compared as written: `"deg"` and `"degrees"` differ, and there
  is no unit algebra.
- **Owner:** `scifor.project.units` (`normalize`, `project_units`). It is read
  live, like `[colors]`, and cached on the file's mtime. scistackplot reads it
  through `LongTable.units_source` / `unit_of()`, which `ScidbSource` fills.
  `config_file.TABLE_ORDER` round-trips it.
- **Diagnosing:** `grep "\[units\]" scistack.log` and
  `grep "\[panel_conflict\]" scistack.log`.

## `[outputs]`: the project's output folder

```toml
[outputs]
folder = "outputs"          # relative to the project root
# folder = "/data/aim2/out" # or absolute
# folder = "{results}/aim2" # or a machine root
```

Where every **relative** `PathOutput` path is written (figures from `plot_`
nodes, any file a function is handed an output path for). Each node keeps only
its own relative template, so moving every output is one edit here, not one per
node (GitHub issue #19).

- **Owner:** `scifor/project/outputs.py` (`declared_folder` reads the shape,
  `output_folder` resolves it, `under_output_folder` joins a path).
  `PathOutput.resolve` calls it; an absolute template is never moved.
- **Unset means unchanged:** a relative path stays relative, so it is written
  under the working directory, which every GUI and generated MATLAB run sets to
  the project root.
- **Read live** like `[aliases]`: located through `schema_order.locate_config`,
  parsed on the file's mtime; `config_file.write` clears the cache.
- **Not part of identity.** Changing it does not make nodes stale; files already
  written stay put until their node runs again (force).
- **The GUI writes it** from the Paths popup (`config.set_output_folder`, RPC
  `set_output_folder`) and shows it with `describe_output_folder`.
- **Diagnosing:** `grep "\[outputs\]" scistack.log`.

## All fields are optional

Every config field has a sensible default. An empty `scistack.toml` produces a valid config:

| Field | Default | Effect when omitted |
|---|---|---|
| `modules` | `[]` | No local `.py` files loaded explicitly (project source scanner still walks `src/{name}/`). Entries can be files, directories (recursive), or glob patterns. |
| `entities_file` | not set | Auto-created as `src/scistack_entities.toml` in the project root the first time an entity is created from the GUI (or eagerly at project creation) |
| `variable_file` | not set | No legacy `.py` entities file; nothing to fold into `modules` |
| `packages` | `[]` | No extra pip-installed packages scanned |
| `auto_discover` | `true` | `scistack.plugins` entry points are scanned |
| `matlab.functions` | `[]` | No MATLAB `.m` function files loaded |
| `matlab.variables` | `[]` | No MATLAB `.m` classdef files loaded |
| `matlab.variable_dir` | not set | "Create Variable" cannot generate MATLAB classdef files |

**Note**: The MATLAB path (`addpath` directories) is auto-derived from the parent directories of `matlab.functions`, `matlab.variables`, and `matlab.variable_dir`. There is no explicit `matlab.addpath` config field.

## `modules` accepts files, directories, and globs

Each entry in `modules` can be:

- **A `.py` file path**: loaded directly.
- **A directory**: all `.py` files under it are discovered recursively.
- **A glob pattern** (contains `*`, `?`, or `[`): expanded, but only `.py` matches are kept.

These can be mixed freely:

```toml
modules = [
    "pipeline.py",           # single file
    "lib/",                   # all .py files under lib/, recursively
    "extras/**/*.py",         # glob pattern
]
```

An empty directory or a glob that matches no `.py` files logs a warning but is not an error.

## `auto_discover` and `scistack.plugins` entry points

When `auto_discover = true` (the default), SciStack scans all installed Python packages for `scistack.plugins` entry points at startup. This is how shared library packages make their pipeline code visible without every project needing to list them explicitly.

### What makes a package auto-discoverable

A pip-installed package must declare a `scistack.plugins` entry point in its own `pyproject.toml`. This uses the standard Python entry point syntax (PEP 621) — it looks verbose, but it's the same mechanism used by pytest plugins, Flask extensions, etc., and only needs to be written once per library:

```toml
[project.entry-points."scistack.plugins"]
my_filters = "my_package.filters"
```

- **Left side** (`my_filters`): an arbitrary name used for logging. Multiple entry points per package are allowed by using different names.
- **Right side** (`"my_package.filters"`): a dotted Python module path. SciStack imports this module (via `importlib.metadata.entry_points(group="scistack.plugins")`) and scans it for `BaseVariable` subclasses, `@lineage_fcn`-decorated functions, `Constant` instances, and other top-level callables.

A package that does **not** declare this entry point will never be auto-discovered, even if it contains scistack-compatible code. To load such a package, list it explicitly in `packages`.

### When to set `auto_discover = false`

Auto-discovery is almost always what you want. Set it to `false` only if:
- You need full control over which packages are loaded (e.g. to avoid name collisions from a library you installed but don't want active)
- Startup time is a concern and you have many installed packages with entry points

### `packages` vs `auto_discover`

| Mechanism | Who declares it | Where it's configured |
|---|---|---|
| `packages = [...]` | The **project** author lists packages to scan | Project's `scistack.toml` |
| `auto_discover = true` | The **library** author declares an entry point | Library's own `pyproject.toml` |

Both can be used together. If the same package appears via both `packages` and auto-discovery, it is only scanned once.

## Edge cases

- **Empty `scistack.toml`**: Valid. Parses as `{}`, uses all defaults.
- **A `pyproject.toml` with `[tool.scistack]`**: ignored (2026-10-08). Move the keys into `scistack.toml`.
- **No config file at all**: not an error. `load_config` falls back to folder-scan discovery rooted at the project root (`_folder_scan_config`), and `services.project_init_service.ensure_project_files` creates a `scistack.toml` + entities file at open/create time. This is server-side for both front ends; the VS Code extension used to pre-check and prompt for it in `projectInit.ts`, which was removed along with the "How should SciStack discover your pipeline code?" picker.
- **Both files in the same directory**: `scistack.toml` is the config; `pyproject.toml` is packaging only.

## Paths are cross-platform, in both directions

A config file is committed and shared: the same project gets opened on
Windows and on macOS. Both halves of that have to be handled, and both used
to be wrong (fixed 2026-09-10).

**Reading** — `scifor.project.config.resolve_config_path(root, raw)` is the single
place a raw config string becomes a `Path`. Backslash is treated as a
separator whenever the host is not Windows, because on POSIX `\` is a legal
*filename* character: `entities_file = "src\scistack_entities.toml"` written
by a Windows session does not error on macOS, it names a file called
`src\scistack_entities.toml` in the **project root**. The GUI created and
read exactly that file, and everything derived from its location moved with
it — MATLAB classdef stubs sit beside the entities file, so they went to
`<root>/scistack_matlab_variables` instead of
`<root>/src/scistack_matlab_variables`. That was the visible symptom.

`scistack_gui.project.config` routes every read through `_config_path` (Path form) or
`_config_pattern` (glob patterns, expanded as text); `scidb.project.entities`
resolution goes through the same scifor function. Nothing joins a raw string
onto the project root directly.

**Writing** — relative keys (`entities_file`, `glue_dir`) point *inside* the
project, so they must round-trip on another machine. They are recorded with
forward slashes (`config._portable_relpath`), which Windows accepts natively.
`str(WindowsPath("src/x.toml"))` is `src\x.toml`, which is how the broken
values got written in the first place.

**Absolute values** (`Y:\LabMembers\...`, `/home/me/mnt/rto/...`) are a
different problem: they name a drive or mount that exists on one machine
only. Since 2026-10-19 they are made portable with **machine roots** (below).
A value that still cannot resolve here (another platform's absolute path, or
an unmapped root) is skipped by the config loops and reported once in the
non-blocking `machine_config_paths` startup notice
(`startup.check_machine_config_paths`). It is no longer a "File does not
exist" load error on every refresh. `windows_config_paths` now covers only
*relative* backslashed values.

## Machine roots: `{name}/rest`

The shared config writes a machine-specific path once:

```toml
# scistack.toml (committed)
modules = ["{rto}/LabMembers/MTillman/GitRepos/data-analytics-code-libraries"]
```

Each computer says what `rto` means in a file **outside** every project:

```toml
# ~/.scistack/machine.toml   (Windows: %USERPROFILE%\.scistack\machine.toml)
machine_id = "6f1c..."      # generated on first use; logged, nothing else
[roots]
rto = "Y:/"                  # on the Linux box: "/home/mtillman/mnt/rto"
```

- **Owner:** `scifor/project/machine.py` owns the grammar and the file: `machine_config`,
  `expand_roots`, `unresolvable_here`, and `portable_form`.
  `resolve_config_path` and `normalize_config_separators` call `expand_roots`
  first, so every config reader gets it, including `scidb.project.entities`.
- **Grammar:** `{name}` only at the very start of a value; `name` matches
  `[A-Za-z_][A-Za-z0-9_-]*`. Anything else is an ordinary path.
- **The file:** it is created (with a `machine_id`) the first time a startup
  check runs, and re-read when its mtime changes, so an edit takes effect at
  the next refresh. Invalid TOML means no roots and a WARN, not a crash.
  `$SCISTACK_MACHINE_FILE` overrides the location; the GUI test suite pins it
  to tmp (conftest `_pin_machine_file`).
- **Writing:** 📁 Paths `add_path` records `{name}/rest` when the folder is under
  a mapped root (the longest root wins; case-insensitive for Windows paths).
  Dedup and `remove_path` compare resolved paths, so the `{root}` form and an
  absolute path to the same folder are one entry.
- **PathInput `root_folder`**: the file is always `root_folder + template`, and
  no save moves one into the other (`pathinput.place_template`; in v0.4.90 and
  v0.4.91 a folder in the project went into the template). Absent:
  the project folder. `"data"`: a folder in it, counted from the project folder
  (not the working directory). Elsewhere: a root's name, `"{gait_data}"`. The GUI's **Root Folder** box and a
  bundle import write only the name of an outside folder; the folder goes to this file
  (`path_input_service.set_data_folder`, `bundle._rewrite_path_inputs`). A full
  path in `root_folder` still works, and becomes a root the first time a folder
  is chosen for it. `PathInput._root_dir()` expands it, the one place file
  lookup reads it; `pi.root_folder` keeps the written form, so `to_spec()`, the
  GUI graph and the MATLAB bridge carry the name.
  `pi.folder_text()` is the text for logs (`{lab} -> /Volumes/lab`,
  `{lab} -> not set on this computer`, `in the project folder`).
- **Writing a root:** `machine.set_root(name, folder, replace=)` (keeps the
  file's comments and other roots; `RootTaken` when the name means another
  folder) and `machine.root_for(folder, project)` for the name. Undo in the GUI
  does not cover this file: it is a setting of the computer, not the project.
- **`db`** (2026-11-21): `scidb.inspect.cli._config_db` reads it through
  `resolve_config_path`. Unresolvable here raises `CLIError` (naming the root
  and the machine file) instead of returning None, because None would fall
  through to "single *.duckdb in cwd" and open a different database. Tests:
  `scidb/tests/test_inspect_cli.py` `TestDiscovery`.
- **Unresolvable:** the reason comes from `unresolvable_here`. It covers an
  unmapped root; a Windows-absolute path on POSIX; and a POSIX-absolute
  `/home/...` on Windows, which Windows would otherwise read relative to the
  current drive (scistack.log 2026-10-19: `y:\home\mtillman\mnt\rto\...`).

## Implementation

- **Reader + section meaning** (one owner): `scifor/project/config.py` — `read_project_config()` -> typed `ProjectConfig`/`MatlabSection`, `load_config_file()` (strict), `read_scistack_section()` (lenient), `project_config_at()`. Guarded by `scifor/tests/test_toml_reader_owner.py`.
- **Discovery from those sections**: `scistack_gui/project/config.py` — `load_config()`, `resolve_project_root()`, `locate_config_at()`, `_config_path()`; file name and location: `scifor/project/config.py` `CONFIG_FILENAME`, `config_path_at()`
- **Cross-platform path reading**: `scifor/project/config.py` — `resolve_config_path()`, `normalize_config_separators()`, `is_windows_absolute()`
- **Machine roots** (one owner): `scifor/project/machine.py`; startup notice `scistack_gui/project/startup.py` — `check_machine_config_paths()` via `check_config_paths()`
- **Project creation** (one owner): `scidb/project/init.py` — `init_project()`, called by `scistack init` and, on database creation, by the GUI's `ensure_project_files(create_new=True)`
- **Config/entities-file creation on open**: `scistack_gui/services/project_init_service.py` — `ensure_project_files()`, called from `bootstrap.open_or_create_project()` and `server.py`
- **Writing scistack.toml** (one owner): `scifor/project/config_file.py` — `render()`, `write()`; every key survives a write
- **VS Code server argv**: `extension/src/serverArgs.ts` — `buildServerArgs()`; never passes `--module`/`--project`, so the project root is always `--project-root` (the workspace folder)
