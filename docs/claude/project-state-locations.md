# Where a project's state lives (and what git can diff)

*Written 2026-12-06. Answers: "is everything needed to run a project, besides
raw data and the .duckdb, in plaintext in the project folder?"*

**Short answer: yes, but only because the `.duckdb` holds far more than data.**
The files in the folder are all plaintext (TOML, Python, MATLAB). Everything
the GUI canvas *says*, though (edges, Parameter values, node settings,
positions, saved plots), is rows in the project's one `.duckdb` file. None of
it is git-diffable, and `init`'s `.gitignore` excludes `*.duckdb`. So a git
checkout of a GUI-built project has the code and declarations, but not the
canvas.

## Files in the project folder (plaintext, diffable)

| What | File | Owner |
|---|---|---|
| Project config | `scistack.toml` (the only config file) | `scifor.project.config` (`CONFIG_FILENAME`); see `config-file-formats.md` |
| Variables, Parameters (with their values), PathInputs | `src/<pkg>/scistack_entities.toml` | `scifor.project.entities_file`; see `entities-toml-format.md` |
| Functions, glue, hand-written declarations | `.py` files the config's `modules` / discovery loads | the user |
| MATLAB functions and types | `.m` files under `[matlab]` paths | the user |
| Packaging and dependencies | `pyproject.toml` (only `[project].name` is read by SciStack) | the user |
| What an import brought in | `.scistack/imported/` (`import.json`, `environment.json`, `run-history/`, `logs/`) | `scidb/project/imported.py`; written only by an import |

Not needed to run a project and git-ignored by `init` (`scidb/project/init.py`
`_GITIGNORE`): `scistack.log`, `scistack-debug.log*`, `*.duckdb*`. MATLAB run
markers go to `<db stem>.runs/` beside the database (`matlab-run-completion.md`).

## Inside the `.duckdb` (not diffable)

Grouped by what it is, not by package. "Intent" means what the user says
should happen, and "fact" means what actually ran (`intent-and-fact.md`).

| Group | Tables | Owner |
|---|---|---|
| **Canvas intent** | `_intent` (edges, Parameter selections, input columns, hides, run options, ...), `_node_config`, `_node_wiring`, `_adopted` | `scistack_gui/stores/intent_store.py`, `pipeline_store.py`, `node_wiring.py` |
| **Canvas structure** | `_pipeline_nodes`, `_pipelines`, `_pipeline_uses`, `_hypotheses`, `_library_pipelines`, `_pipeline_builtin_functions`, `_pipeline_parameter_value_groups`, `_pipeline_path_input_history`, `_pipeline_path_input_renames` | `scistack_gui/stores/pipeline_store.py` |
| **Canvas layout** | `_pipeline_node_positions`, `_pipeline_palette_parameters` (names and order only), `_pipeline_notes` | `scistack_gui/stores/layout.py` (was the `<db>.layout.json` sidecar until 2026-10-21) |
| **Undo log** | `_canvas_change` | `scistack_gui/stores/history.py` |
| **Variant choices** | `_variant_pin`, `_variant_tombstone`, `_trash` | `scidb/store/tables.py` |
| **Saved plots and presets** | `_saved_plot`, `_plot_preset` | `scistackplotdb/saved.py`, `presets.py` |
| **Saved stats and presets** | `_stats_spec`, `_stats_preset` | `scistackstatsdb/saved.py` |
| **Schema** | `_schema`, `_schema_key_type`, `_schema_key_parent`, `_schema_key_between`, `_schema_key_expectation`, `_expectation_mark`, `__scidb_schema_overrides` | `scidb/store/tables.py` |
| **Run history (fact)** | `_record`, `_record_save`, `_constant`, `_invocation*`, `_function_source`, `_function_rename`, `_run*` | `scidb/store/tables.py`; see `database-model.md` |
| **Derived data** | one table per variable type, plus `_variables`, `_variable_groups`, `_registered_types` | `scidb` |

The authoritative list of the GUI's tables and how each one exports is each
store's `PORTABILITY` dict, guarded by `test_every_gui_table_is_classified`.
Use that instead of copying this table into code.

## Other things that aren't recorded in the folder

1. **Exact environment.** No lockfile. `pyproject.toml` lists dependencies,
   but resolved versions, the Python version, and the MATLAB release and
   toolboxes are only recorded in an export bundle's `env/` section.
2. **Machine-specific paths.** PathInput `root_folder` values in the entities
   TOML are absolute. They're diffable, but they're wrong on another machine.
   Import rewrites them (`portability.md`, "PathInput roots on import").
3. **The database can live outside the folder.** `db = "..."` in
   `scistack.toml` can point anywhere, and all the GUI state above goes with it.

## Getting a plaintext view of the GUI state

- **`scistack export`** writes a `.sciproject` zip. `gui/gui.json` (every
  visible canvas plus global GUI state, indented JSON), `plots/*.json`,
  `config/scistack.toml` and `env/` are all plaintext. Unzipping one into
  the repo gives a diffable snapshot, but nothing does that automatically,
  and the database is still the source of truth.
- **`python -m scistack_gui.canvas_shape_cli capture my.duckdb shapes.json`**
  writes sorted, indented JSON of what each canvas *shows* (its shape, not
  every setting). `compare` prints the differences. It was built as a
  regression oracle, but it works as a cheap "did my canvas change" diff.

## Why it is this way

The canvas moved into the database on purpose
(`canvas-as-document-explained.md`, `.claude/plan-canvas-as-document.md`
Stage 0a). That gives one file per project, one writer, and undo for every
GUI write, because undo works on DuckDB rows (`undo-redo.md`). The cost is
that git can't diff it. The plaintext route is the export bundle, not
sidecar files.
