# Decisions — one page each, newest first

Architecture decisions taken on `refactor/intent-and-fact` (2026-09-19/20),
in the ADR shape: context, decision, consequences, the doc that argues it in
full. The narratives stay where they are; this page is the index a reader
checks before reopening one of them. A decision here is CLOSED — reopen it
by adding a new entry that supersedes it, not by editing the old one.

---

## D-2026-12-31-2 — A struct record keeps its own fields; tables keep their columns

**Context.** Participants are recorded with different EMG muscles. `RawEMG` refused the second
one (`ColumnSetChangedError`), or in one run skipped it with only a warning. The 2026-10-01
decision had declined any change of a variable's columns.
**Decision (user, `.claude/plan-struct-own-fields.md`).** Structs only: the record is saved with
a logged warning (D1, D2). Selecting a field a record lacks is "no data" there, never fewer
columns than asked for (D3). A hidden `__fields` list per record says which fields are its own;
storing NaN as NaN instead was rejected (SQL averages, and no NaN for text or integers).
**Consequences.** Replaces the 2026-10-01 decision for structs. A field renamed by mistake
now saves, with the warning. Readers of a raw data table must hide `__fields`:
`variable-column-set.md`.

## D-2026-12-31-1 — A tab is a pipeline; closing it removes nothing; the code still says "hypothesis"

**Context.** Each tab once stood for one research hypothesis, with a question, a
statement and evidence for and against. Tabs now hold any pipeline, there are often more
than eight, and × (which hid the tab's pipeline everywhere, project exports included)
looked like delete.
**Decision (user, `.claude/plan-pipelines-list.md`).** On screen the word is "pipeline",
and the question is its Description. × closes a tab and nothing deletes; open or closed is
saved with the project; every tab may be closed, which shows a start screen. "Start open"
is a choice for imports only (D1a). A brand-new project shows the start screen, and "+ New"
there names its empty `main` (D2a).
**Consequences.** One stored mark, `_pipelines.hidden`, means closed on a top-level
pipeline and removed on a submodule. Only `pipeline_store` reads it (`_REMOVED`); others get
`open` from `list_hypotheses`, or a list without the removed ones.
**To be ported, in one pass** (names only, no behaviour depends on them):

- the `_hypotheses` table and its `research_question` column (the Description);
  `hypothesis_statement`, `evidence_for` and `evidence_against` have no screen;
- the `/api/hypotheses` routes and the `list_`, `create_`, `update_`, `duplicate_hypothesis(es)`
  handlers, and the functions of those names in `pipeline_store` and `scope_service`;
- `scope_service.is_hypothesis`, `pipeline_store.tag_as_hypothesis`;
- `HypothesisTabs.tsx`, and `hypotheses` in the browser code's replies;
- the `hypothesis` field in exported `.json` and `.sciproject` files: files people already
  have use it, so the reader must keep accepting it.

## D-2026-12-26-1 — A submodule step's level, locations and filters belong to the tab

**Context.** `preprocess_emg` is one submodule on 6MWT (trials) and 5x STS (none). Its
hand-set level, and every automatic one, was 6MWT's, and it was green on 5x STS where
nothing had run.
**Decision (user, D1a and D2a of `.claude/plan-per-tab-step-settings.md`).** Those three
settings are each tab's own; unset is automatic, never another tab's. Statements made on the
submodule before this are not read (they name no tab). In code, `task=["STS"]` with no Within
still replaces results everywhere, and now warns: treating it as a Within would leave
`subject=["P1"]`'s other subjects current at the old options.

**Full account:** `tab-scope.md`.

## D-2026-12-23-2 — A run replaces older results only inside its key scope

**Context.** Run options (the keys iterated, `distribute`, ...) were judged per function
over the whole database, so one tab running a shared step over other keys hid another
tab's results.

**Decision (user, D1a of `.claude/plan-submodule-step-keys-per-tab.md`).** Each run records
its scope, and replaces only inside it. Not "only where it wrote": a leftover trial from an
older run would read as current again (2026-09-14).

**Full account:** `iteration-level-identity.md`.

## D-2026-12-23-1 — A submodule's outside connections belong to its tab

**Context.** A submodule had one wiring for the whole project (2026-11-03), so
`emgPath_STS` could not be connected to `preprocess_emg` on the 5x STS tab while
6MWT fed it from `emgPath_6MWT`; the message said to Duplicate. Dropping the refusal
alone would have combined both tabs' inputs in one step.
**Decision (user, D1a and D2a of `.claude/plan-submodule-wiring-per-tab.md`).**
Ports are resolved for one tab, the one the request came from. Two placements on
the same tab still have to match. With no tab named and tabs that differ: neutral
colours, and Run refuses. ⎘ Duplicate is only for changing a copy's steps.
**Consequences.** One node holds one wiring per tab; its status is judged on the
asking tab's, not on its newest run's. Every request carries the tab.
**Full account:** `submodule-ports.md`, "One wiring per tab".

---

## D-2026-11-01-2 — A for_each save is atomic: data and graph commit together

**Context.** `_save_results` saved each output in its own transaction, then
wrote the provenance graph (`record_run`) in another one, inside
`except Exception: Log.error(...)`, a leftover of the lineage migration
(finished 2026-06). A failed graph write left records with no producing
invocation, and the run reported success (design review 04b, W1).
**Decision (user, D9 of `.claude/plan-tidy-00-index.md`).** All-or-nothing.
Phases 2–4 of `_save_results` (data, generates_file records, graph, function
source) run in ONE `DatabaseManager.transaction(...)`. Any failure raises
`OutputSaveError` inside it, so the whole call rolls back. Its `saved` is 0,
and its `blame` is `internal` when a cause is not an `ActionableError`.
`SciDuck.transaction` is re-entrant on the owning thread. Only the outermost
level issues SQL. DuckDB has no savepoints, so an inner rollback dooms the
outer one, and a swallowed inner failure makes the outer commit raise
`TransactionRolledBackError`. `DatabaseManager`'s schema-key kind caches are tied to the commit
revision, and a type registered inside a transaction is unconfirmed until a
commit (WP B4, D14); no rollback hook.
**Consequences.** One failed output discards the outputs that did save, and
later outputs are not attempted (their statements would hit an aborted
transaction). Each EachOf alternative is its own call, so earlier
alternatives stay committed. `_begin`/`_commit`/`_rollback` nest too, so
older writers join an outer transaction safely. **Doc:**
[matlab-run-completion.md](matlab-run-completion.md) ("A failed save fails
the run"); tests `sciduckdb/tests/test_transaction.py`,
`scidb/tests/test_save_provenance_failure.py`.

## D-2026-11-01-1 — One studio flow: shared design controls, one role vocabulary, one shared design

**Context.** Making a figure and making a statistics table took different
steps with different words: StatStudio opened only from Plot Studio, had its
own Measures and Design controls, three sets of role words lived in three
places, and a linked figure and table each kept a copy of the design, kept
in step by Sync banners (a NOTE 4 violation by construction).
**Decision (user).** Supersedes the "two-way design sync, banners in both
studios" part of D-2026-10-17-1. (1) One role vocabulary, owner
`scistackplot.model.role_labels`: Compare / Separate panels|sections / Separate
 figures|tables / Average over. (2) StatStudio opens from every place Plot
Studio does, plus `stat_` nodes. (3) StatStudio's Data and Structure groups
ARE Plot Studio's (design-only mode), and both studios share the rail
blocks, toolbar order and right rail. (4) A linked saved plot and its
tables share ONE design row set, `scistackplotdb.designs`; edits broadcast
live, and the divergence and sync RPCs are removed. (5) Plot Studio gets a
Step by step view whose first screens are StatStudio's (`SHARED_GUIDE_STEPS`).
**Consequences.** The link is still stored on the stats side
(`linked_plot`), but the design is not: an unlinked plot keeps its design in
its envelope. An older saved-plot version opens as saved, not with the shared
design. **Doc:** [studio-unification.md](studio-unification.md), plan
`.claude/plan-unify-process-plot-stats.md`.

## D-2026-10-22-1 — The canvas is a stored document; history annotates, never draws

**Context.** Settings (intent-and-fact) and node ids (node-identity) had
been split from fact, but topology had not: most of a run project's canvas
was re-derived from provenance on every build, then patched with what the
user drew (graduation, overlays, hides of history edges,
`reconcile_manual_inputs`). Every recurring canvas bug came from that union,
and clear-data would have erased the pipeline.
**Decision.** (1) *Adoption*: a build stores whatever history would draw that
the document lacks, once, under the id the build already gives it
(`services/adoption.py`, marker `_adopted`), with a notification (Q1).
Recorded Parameter values become STATED constants, never pending (pending
overrides). Missing combinations of a non-Cartesian step become hidden
combos (Q2a). (2) *Document view*: only stored rows are drawn
(`domain/adoption.document_view`). (3) *Run from the document*: a node's
stored edges decide its wiring; recorded rows of that wiring supply the exact
values (D1: no superfluous re-runs); otherwise edges + values. (4) Removing
an edge or node HIDES it and keeps the row (D2). Function nodes never
graduate; entity boxes still fold (D3). Step names (Q6) deferred.
**Consequences.** Deleted: function-node graduation, overlays,
`drop_superseded_manual_edges`, `reconcile_manual_inputs`,
`_apply_manual_output_types`, the history-wiring run path. A script run that
records a new wiring for an existing step adds a second node (until Q6).
**Doc:** [canvas-as-document-explained.md](canvas-as-document-explained.md),
plan `.claude/plan-canvas-as-document.md`.

## D-2026-10-17-3 — Generated `stat_` code calls scistackstats, it does not restate it

**Context.** Plot codegen emits literal seaborn so exported figures are
editable. Doing the same for statistics would copy design derivation, test
selection and correction families into generated text: a second owner.
**Decision.** The `stat_` function embeds the StatsSpec and calls
`scistackstats.run` / `describe_table` on the `for_each` table. A parity
test pins it (`scistackstats/tests/test_codegen.py`). Unsupported inputs
(ColName DVs, joined factors, variants, x variable) are refused with the
reason. **Doc:** [statistics.md](statistics.md).

## D-2026-10-17-2 — Derived difference bars join a request, never a spec

**Context.** Test brackets are intent computed from results (P6); storing
them in the plot spec would make them stale facts. **Decision.**
`DifferenceBar.origin`; `scistackplot.reduce.diffbars.with_derived_bars` is the one
merge (derived first, manual wins a duplicate pair). The GUI sends
`derived_bars` on resolve, export, save and add-to-pipeline, so the export
matches the preview. **Doc:** [difference-bars.md](difference-bars.md).

## D-2026-10-17-1 — csv-stats owns every descriptive formula; StatStudio is its own studio

**Context.** The preview drew 1.96·SEM and the export drew a bootstrap CI.
A plan to let scistackplot own "statistics a figure draws" would have given
mean/SD/CI two owners (csv-stats' test results carry them too).
**Decision (user).** `csvstats.descriptive` is the one owner. scistackplot
decides which rows, and how to draw "no interval". StatStudio is a separate
tab with two-way design sync (`scistackplot.model.design`), banners in both
studios, and the link stored on the stats side only. **Docs:**
[statistics-design.md](statistics-design.md) S10–S21,
[statistics.md](statistics.md).

## D-2026-10-14-1 — Automatic text size: ONE reference, stored ratios, per-element bands

Supersedes the per-element search of D-2026-10-06-2 (its band-by-destination,
`ResolvedPlot.auto_text` and `Log.trial` decisions stand).

**Context.** The per-element search let one element shrink alone, so a
crowded figure drew 8 pt tick labels under 12 pt axis titles: the hierarchy
the user intended was lost. The user's goals (2026-10-14): panels as large as
the canvas allows (unchanged), and text as large as possible within
floor/ceiling WITHOUT text running into text, keeping the intended relative
sizes.

**Decision (user: option 3, 0.5 pt steps).**
- One reference size. Auto searches it (binary search, 0.5 pt candidates,
  first layout at the top); a fixed `TextSizes.base` fixes it and is never
  clamped.
- Intended ratios are stored and never altered by sizing. One owner:
  `textsize.DEFAULT_TEXT_RATIOS` (title 1.44, axis/legend titles 1.2, rest
  1.0) plus `TextSizes.ratios`. Replaces `MEDIUM/LARGE/SMALL` and
  `CEILING_RATIOS`, so fixed and auto draw the same proportions.
- Each element's band is the target band × its ratio, user-editable in pt
  (`TextSizes.floors` / `ceilings`). Drawn =
  `clamp(reference × ratio, floor, ceiling)` (`textsize.drawn_sizes`); a clamp
  changes what is drawn, never the ratio.
- ANY failing rule steps ALL scaled text down. Rules: no text into text
  (categorical tick fit, numeric x/y drawn-label collisions, neighbour
  panels, brackets, legend at the right); nothing off the canvas; ≥ 3 drawn
  y tick labels per panel and ≥ 3 x labels per numeric x axis; no y title
  taller than its panel. At the bottom, the fitting handles what still fails
  and the INFO line names it.
- Removed: `MIN_DATA_FRACTION` (plot-area share), per-element blame,
  `VERIFY_ROUNDS`. `LayoutReport.blame()` became `failures()`.
- The preview copies the export's numeric x ticks (`base.AxisText`, the
  y-only `YAxisText` generalised).

**Consequences.** About 1 + log2(9) ≈ 5 layouts at print when the top fails;
1 when it fits. A fixed-Font plot's titles are now 1.2× / 1.44× its base, not
1.0× / 1.2×, and bracket rows 1.0×, not 0.833× (beta: no migration). Ratios,
floors and ceilings are settings: presets and saved plots carry them; drawn
sizes are never stored. Full argument: `docs/claude/plot-text-and-labels.md`,
"Automatic size"; plan `.claude/plan-dimension-text-sizing.md`.

## D-2026-10-09-2 — verify compares, never runs; matches by a content-free key

**Context.** A recipient needs to know whether re-running the shared code
on their own copy of the raw files reproduces the exporter's results, and
where it first stops doing so.

**Decision (user: compare only; tolerance when data travels).**
- `scidb.project.verify` compares the live history with the exporter's: the newest
  archive, or a bundle file. The exporter's side is loaded into a separate
  in-memory DuckDB.
- Records match by a STRUCTURAL key: type, schema_version, location
  (renamed through `.scistack/import.json`'s key map), and the producing
  call (function name and hash, run options, its bindings by their inputs'
  keys). So everything below a difference still finds its counterpart.
- Classes: reproduced / within_tolerance / differs_at_source /
  differs_downstream / code_changed / not_run / not_comparable; plus `new`.
- Values are compared within `rtol` / `atol` only when the exporter's DATA
  is available (a bundle exported with data); otherwise exact.
- Front ends: `scidb verify` (exit 2 on differences; `scistack verify` is
  an alias), and a ✓ verify popover running in the GUI's own process.

**Consequences.** A bundle imported WITH data has no separate history to
compare against. The tolerance workflow is: import into a fresh project
`--no-history`, re-run, then `verify --against` the bundle.

---

## D-2026-10-09-1 — An import installs what is missing, after trust, all or nothing

**Context.** A recipient expects an imported project's packages and
libraries to be installed. But an import runs no code before trust, and
installing into someone's environment can break it.

**Decision (user).**
- Installing happens only after the user trusts the bundle: the GUI's
  "Trust, Install and Open", or `scistack import --trust` /
  `scistack install`.
- Only MISSING packages are installed: declared dependencies and libraries,
  at the exporter's versions. A version that differs is reported and never
  changed.
- A full check comes first (`pip install --dry-run --report` resolves the
  whole tree). ANY resolved package that is already installed, or that is
  SciStack's own, stops everything, and nothing changes.
- The checked list is installed pinned with `--no-deps`, so the install
  is exactly what was checked; dependencies are in that list.
- A failed install is rolled back by uninstalling what went in (all of it
  was new).
- Never into a system Python.
- The import itself never depends on the install.
- One owner: `scidb.project.environment`; every pip call goes through `_pip`.

**Consequences.** Supersedes "nothing is installed automatically"
(Stages 5 and 8). A recipient whose environment already has a dependency at
another version gets no automatic install, but a list of exactly what
conflicts and the command to run.

---

## D-2026-10-08-11 — "Make my own copy" replaces the library

**Context.** A placed library submodule is read-only. A user who wants to
change it needs an editable copy, and the project may still use other
parts of the same library.

**Decision (user).** Copying is all-or-nothing per library. The library's
source goes to `src/<pkg>/<lib>/` (MATLAB: its `+<lib>/` folder into the
project's MATLAB sources), EVERY placement of that library switches to the
copy, and the library leaves `packages`. Function names stay `lib.fn`
(`copied_libraries` in scistack.toml tells `scifor.project.names`; MATLAB keeps
the name natively through the `+<lib>` folder), so history stays current.

**Consequences.** One source per name, never two `lib.fn`s side by side.
Copying one submodule of a big library copies all of it.

---

## D-2026-10-08-10 — A library's pipeline: shipped as a canvas document, seeded locked, re-synced

**Context.** "Use" must keep a library submodule read-only on the canvas
and follow library upgrades, for Python, MATLAB and mixed submodules alike.
The GUI reads `.m` files statically and never runs MATLAB to discover
anything.

**Decision (user: seed/lock/re-sync over rendering live from source; MATLAB
in scope).**
- A library ships each shared pipeline as `<lib>/pipelines/<name>.json`, a
  `canvas_snapshot` document (`scidb.project.library` owns the format). It is
  language-neutral. MATLAB functions live in `<lib>/matlab/+<lib>/` and
  are named `lib.fn` natively (`func2str`).
- The document is seeded into the canvas tables as LIBRARY-OWNED
  (`_library_pipelines`), with ids DERIVED from (library, pipeline, id in
  the document), and is not a tab.
- At each discovery pass, a changed `definition_hash` re-seeds the
  pipeline's own canvas in place; placements and bindings on the project's
  canvases are kept.
- Edits are refused by ONE guard, `library_lock`, active only inside
  undoable handlers (the undo system's definition of a user edit). Internal
  writes such as graduation are never refused.

**Consequences.**
- Per-node location choices inside a used library are not possible; the
  placement's `iterate` / `key_map` are.
- A bundle carries library pipelines by reference. The recipient's first
  open re-seeds them from their installed library.

---

## D-2026-10-08-9 — One bundle CLI, run by the terminal and the extension alike

**Context.** Bundles must work entirely headless and entirely in the GUI.
An import makes a NEW project with its own DuckDB file, but a GUI session's
process already holds its own database, and `scistack-gui` must never depend
on the `scistack` package that owns the `scistack` command.

**Decision.** The commands live in `scistack_gui/bundle_cli.py`.
`scistack export/import/bundle-info` mounts those parsers, and the VS Code
command *Import Project Bundle…* runs `python -m scistack_gui.bundle_cli
import --json` in its own process, then opens the new project as its own
session. Export from the GUI writes the session's already-open project
through `headless.export_open_project`, the same composition the terminal
reaches after opening. `bundle_cli.EXPORT_FLAGS` / `export_choices()` is
the one list of offered options: the CLI flags and the GUI checkboxes both
read it, with defaults from `ExportOptions`. Trust is asked before the
first step that runs the bundle's code (`--check-code`, or opening the new
project); the import itself never does.

**Consequences.** The browser (non-VS Code) build has no import; the
terminal covers it. The extension parses the CLI's last stdout line, so the
CLI's `--json` output is a contract (tested on both sides).

---

## D-2026-10-08-8 — History without its data is an archive, not live

**Context.** A bundle's history is on by default and its data is opt-in, so
the common bundle carries history without data. Loaded into the live
database, it would describe records with no rows behind them: some node
states would show "done" for things that cannot be loaded.

**Decision (user).** The live database only ever holds history together
with its data. History + data + same schema: both loaded verbatim
(`scidb.project.table_copy`: DDL from DuckDB's catalog + Parquet rows + views, so
primary keys and views survive), and the GUI tables travel verbatim too
(node ids, `_node_wiring`, hides, layout file). Otherwise the history is
archived under `.scistack/archive/<export time>/` for audit and
`scistack verify`; dataset intent (exclusions) still goes live when the
schema was kept. Data without history is refused at export.

**Consequences.** A default import shows a "not run" canvas with the
exporter's history available but inert; re-running regenerates the data.

---

## D-2026-10-08-7 — One key map for importing into another schema

**Context.** A bundle may be imported into a project with a different
schema (portability.md "Schema on import"). Schema keys are named by many
stores: config tables, PathInput templates, a node's iteration level and
location selection, submodule bindings, saved plot specs.

**Decision.** `scidb/schema_map.KeyMap` is the one map (exporter key ->
recipient key or `None`, matched by name, overridden by the user, refused if
it does not land on the recipient's schema) and owns the renaming of each
SHAPE (level, location selection via `LocationFilter.renamed`/`without_keys`,
template placeholders, keyed tables, exact strings). Each bundle section
applies it to its own data before writing and reports what it dropped or
flagged (`MapReport`); there is no second list of key-bearing places. Values
are never translated: a location selection, a binding's iteration values
and a plot spec the map touched are FLAGGED. Dropping a node's last level
key leaves it unset (the schema-level default rule decides). The exporter's
project root travels in the manifest so import makes its absolute
in-project config paths relative.

**Consequences.** PathInputs declared in Python source keep their templates
(only the entities TOML is rewritten). History and data are not imported
into a changed schema (Stage 7 enforces it).

---

## D-2026-10-08-6 — Names across packages: qualified library functions, merged Variables

**Context.** Once projects use libraries (and a bundle's code arrives in a
new project), two packages can declare the same name. A load error for
every collision would be common and mostly wrong: usually both mean the
same thing.

**Decision (user, 2026-10-08).**
- A function from a LIBRARY is recorded as `pkg.fn`; the project's own code
  is bare. One owner, `scifor.project.names.function_name`, used by every recording
  site (call site, run, node state, pipeline steps), the GUI registry and
  code export, so a script and a GUI run record the same name. A library is
  OPT-IN: listed under `packages` or advertising a `scistack.plugins` entry
  point, never "anything installed" (SciStack's own stubs carry user
  function names).
- Variables are not namespaced (the name is the table, the record type, the
  MATLAB class, and `.` means `Variable.Column`). `variable.same_definition`:
  same `schema_version` and codec = one type; a TOML entry only names a type
  and agrees with any definition (and never replaces one); a real conflict
  is recorded (`BaseVariable.definition_conflicts`) and reported naming
  both sources, the project's definition kept over a library's. A
  redefinition in the same module is an edit. The silent merge is for a
  LIBRARY boundary; two agreeing declarations inside the project (a
  classdef and a TOML entry) still warn, since one is redundant.
- A library's Parameters and PathInputs stay out of the project's names.

**Consequences.** Clean break (beta): a project that already ran functions
from a listed package now records them under `pkg.fn`, so earlier runs
appear under the bare name. A project's own entities TOML no longer
replaces a module-defined Variable of the same name (it still wins for
Parameters/PathInputs). Doc: `portability.md` "Reusing code".

---

## D-2026-10-08-5 — The `.scistack` bundle: scidb owns the format, sections are passed in

**Context.** A whole project has to travel as one file, written and read
from the terminal and from the GUI. Its parts are owned by three packages
(scidb: config, later history/data/code; scistack-gui: canvases;
scistackplotdb: saved plots), and scidb must not import the other two.

**Decision.** `scidb/project/bundle.py` owns the format: a plain zip named
`.scistack`, a manifest with a per-file SHA-256 that the reader checks (a
changed, missing or unlisted file is refused), `ExportOptions` as the one
owner of the defaults. Sections are provider objects (`name`, `export`,
`import_`) the front end passes in explicitly — no global registry, no
entry points. Import only ever makes a NEW project; the database is opened
through the front end's `open_db` (the GUI's never runs code). The GUI
section keeps every pipeline id and fills `main` rather than forking it.

**Consequences.** The manifest lists only sections actually written, so a
bundle never claims history it lacks. A section with no importer at the
target is reported. The single-pipeline JSON (GUI Export button) is a
separate format for importing into an existing project.

---

## D-2026-10-08-4 — One owner for copying a canvas

**Context.** Two paths copied canvas state. `scope_service._clone_nodes`
(duplicate, paste) carried every intent statement, hides and placements.
`portability_service` (export/import) was a weaker re-implementation: it
dropped the settings of nodes that had run, carried no statements or notes,
and minted its own ids.

**Decision.** `services/canvas_snapshot.py` is the one owner: `capture`
reads the resolved graph into plain data (history-derived nodes included),
and `apply` writes it with fresh ids (`ids.new_manual_node_id`/
`new_manual_edge_id`), always as manual nodes. Duplicate and paste are
capture + apply; export is capture + `to_dict`; import is `from_dict` +
apply (with `include_hides=False`). Import's reuse-or-fork decision compares
`canvas_snapshot.signature` on both sides. Every GUI table is classified in
its owner's `PORTABILITY` (canvas / global / history), with a guard test.
Export format v2; v1 is refused.

**Consequences.** Schema-key remap (Stage 6) is a pure function over a
snapshot. Saved plots, presets and variant pins are not in the GUI snapshot
(Stage 4 sections).

---

## D-2026-10-08-3 — One owner for creating a project; no uv

**Context.** Two code paths created projects and produced different trees:
`scistack project new` (`pyproject.toml`, `.scistack/`, `uv sync`) and the
GUI's `ensure_project_files` (`scistack.toml` and an entities file). The user
does not want SciStack managing environments.

**Decision.** `scidb.project.init.init_project` is the one owner. `scistack init`
and GUI database creation (`ensure_project_files(create_new=True)`, both entry
points) call it. It only creates what is missing: a buildable
`pyproject.toml`, `src/<pkg>/__init__.py`, the entities file inside the
package (`scifor.project.entities_file.default_entities_relpath`), `.gitignore`, and
`scistack.toml` seeded with `"."`. Opening a database never scaffolds a
package. uv is gone: `scistack/uv_wrapper.py`, the GUI's lockfile check, and
`scan_project` reading `uv.lock` (it reads `scistack.toml` `packages`).

**Consequences.** The browser wizard's "Entities file" field is optional
(blank = inside the package); creation can no longer opt out of an entities
file (clear it in Paths afterwards). `scifor.project.discovery.own_package_dir` is the
one answer to "is this project a package".

---

## D-2026-10-08-2 — `scistack.toml` is the only config file

**Context.** Config could live in `scistack.toml` or in `pyproject.toml`
`[tool.scistack]`. scifor and the GUI picked between them by different rules,
and the GUI refused to edit packaged projects. Portability needs one config.
Options weighed: `[tool.scistack]` everywhere (one file, but the GUI would
edit the user's packaging file) vs. `scistack.toml` (GUI-owned).

**Decision (user, option A).** `scistack.toml` only. `pyproject.toml` is
packaging: only `[project].name` is read; `[tool.scistack]` is ignored; the
GUI never edits it. The name and location have one owner
(`scifor.project.config.CONFIG_FILENAME` / `config_path_at`), and so does the text
(`scifor.project.config_file.render`/`write`). Every writer passes the whole config,
so keys the writer does not know (e.g. the scidb CLI's `db`) survive.

**Consequences.** Packaged projects are now GUI-editable (the read-only Paths
mode is gone). A project's own package is loaded as a package in every mode,
never also as loose files. Neither config file ships in a wheel. Doc:
`config-file-formats.md`.

---

## D-2026-10-08-1 — No user identity

**Context.** History recorded who did things: `SCIDB_USER_ID` was read into
`_run.user_id`, `_record_save.user_id`, `_variant_pin.pinned_by`, the
tombstone table's `deleted_by` and `_exclusions.changed_by`, and shown as
"by X" in the inspector, the scidb CLI and the Variants popup. Portability
(`portability.md`) wants history shared by default, and a "who" makes
every shared history a privacy question. It also makes two people's
histories of the same computation differ.

**Decision.** User identity is not a SciStack concept. Nothing reads the
environment for it, no table has a who-column, nothing displays one. History
records what ran and when. None of the removed values were in any ID or
hash, so no record identity changes.

**Consequences.** Old databases keep the nullable columns (no migrations in
beta). Every insert names its columns, so they're left NULL and nothing reads
them. `scidb/tests/test_no_user_identity.py` fails if the concept reappears
in any package's source, or if a fresh database gets a who-column or stores
a `SCIDB_USER_ID` value.

---

## D-2026-10-06-2 — Automatic text size: per element, by real layouts, in a destination band

**Context.** Text was a fixed 14 pt at any figure size. The user wants each
new figure's text "as close to publishable as possible": the bigger the
better, within limits. A single shared base would let one long label shrink
everything (the user's objection: a long x title must not shrink the y ticks).

**Decision.**
- `TextSizes.base = None` means AUTO and is the default. A number is the old
  fixed behaviour; a fixed element is never searched.
- `scistackplot.text.autosize` is the one owner. It runs a parallel binary search
  per element (x/y ticks, x/y titles, title, brackets, legend, difference
  labels) over real matplotlib layouts, and blames each layout problem on
  the element that has it. Plot area < 55% of the canvas is the one shared
  rule.
- The band follows the destination (`TextSizes.target`: print 8–12 pt,
  slide 14–28 pt), not the width (user). Choosing Slide never resizes the
  figure.
- Rotation and moving the legend below count as "too big", like shrinking
  and thinning. They are allowed only at the floor (user).
- Results ride on `ResolvedPlot.auto_text`. Renderers read
  `textsize.sizes_for`. The preview applies `layout_decisions["auto_text"]`.
  Codegen settles once and bakes the numbers into its literals.
- Trial layouts log through `scistacklog.Log.trial`, which demotes their
  INFO and WARN to DEBUG.

**Consequences.** Each figure costs about log2(candidates) + 2 extra layouts
(about 5 print, 7 slide) unless it fits at the ceiling (1). This is memoised
per resolve. A fan-out's generated code uses figure 1's sizes. Saved plots
from before keep their stored 14 pt (no migration, beta rule).
Full argument: `docs/claude/plot-text-and-labels.md`, "Automatic size".

## D-2026-10-06-1 — Plot presets: one field partition, the saved-plot store and salvage path

**Context.** Saved plots keep settings + data for one variable. Users want
the settings alone, applied to a new variable. Two risks: the "what is the
data?" rule written twice (save and apply drifting), and a second copy of
the named/versioned/hidden storage rules.

**Decision.**
- `scistackplot.model.presets.FIELD_CLASSES` classifies every spec setting as
  DATA, VARIABLE_TEXT, REBASED or TEMPLATE. Save strips with it, apply fills
  from the target with it. A guard test fails on an unclassified field.
- Title, y label and y limits (incl. per-panel ones and the measure's own
  alias) stay with the variable (user, D2). Applying replaces every
  template setting (user, D3). Project database only (user, D1).
- Apply = `restore_spec` + `reconcile` + kind fallback via `capabilities`.
  There is no preset-specific drift code.
- `scidb.store.versioned_store.VersionedStore` owns the storage rules for
  both `_saved_plot` and `_plot_preset`. `saved.py` was moved onto it with
  its API unchanged.

**Consequences.** A new spec field must be classified. A preset applies with
notes rather than failing. Applying in the GUI is one undo step. See
`docs/claude/plot-presets.md`.

## D-2026-10-03-1 — Undo records state diffs at the handler choke point

**Context.** Undo/redo was needed across the DAG canvas and Plot Studio, and
for every later feature. A command pattern would need a hand-written inverse
for each of ~50 mutations, and each inverse would be a second owner of what
its operation does.

**Decision.**
- Undoable handlers (`Handler.undoable=True`) are wrapped in
  `scistack_gui.stores.history.recording`. It diffs every tracked GUI table by
  primary key and records the before/after bytes of every project file
  written (`history.note_write`). Undo writes the before side back; redo
  writes the after side.
- The backend owns the change records, and the frontend owns the order,
  with one stack per surface (the pipeline page, and each Plot Studio).
  Plot Studio spec edits are local entries on its own stack.
- Undo and redo are idempotent (`applied`/`undone`). Every touched row and
  file must be unchanged since, or the step is refused, writes nothing,
  and is dropped from the stack. There is no "undo anyway".
- Undo of a create removes the created row or file. That is exempt from
  "never delete, mark hidden", because it restores an exact earlier state.
- Saved plots, runs, data and variant deletion are not undoable.
- Two guard tests make every non-GET handler declare `undoable`, and make
  every GUI table and file write tracked.

**Consequences.** A new feature gets undo by declaring one flag. Records are
in memory (500), so a backend restart forgets them. Each undoable call reads
the tracked tables twice; `snapshot_ms` is logged for every record so the
cost is measured, not assumed.

**Full argument:** `undo-redo.md`; plan `.claude/plan-undo-redo.md`.

---

## D-2026-10-01-1 — One edge model: a single effective edge set, kind-agnostic

**Context.** "Edge" was not one concept. History edges have per-kind ids that
encode their endpoints, while drawn edges have random ids. A port is `in__X`
or `param__X` depending on what feeds it. Every reader (canvas, run,
disconnected check, MATLAB command) worked out which edges exist from the raw
stored rows. On 2026-10-01 alone that produced five canvas-vs-run divergences,
each patched with a kind-specific rule.

**Decision.**
- Edge existence, visibility and identity are kind-agnostic. Kind-specific
  code lives only in binding semantics (EachOf, Parameter fan-out, PathInput
  replacement, glue).
- Done in three independently shippable steps, decided one at a time:
  1. one effective edge set per scope (`edge_view.effective_edges`) that every
     reader uses, enforced by an AST guard and a canvas-vs-run parity test;
     no id, port, data or frontend change;
  2. one port name per argument (`in__X`; `param__X` removed);
  3. hides keyed by connection `(source, target, port)` instead of edge id.
- Steps 2 and 3 are clean breaks (hidden edges reappear once). No migration.

**Consequences.** A new reader is correct by default. The twin-id rebuild and
the required `hidden_edge_ids` plumbing shrink with each step. The run path uses the clicked
node's scope for hidden edges, as it already does for hidden nodes; before this,
an edge hidden in one hypothesis tab also disconnected the node in another.
The work happens on branch `refactor/unified-edge-model`.

**Full argument:** `.claude/plan-unified-edge-model.md`; history of the bug class
in `manual-edges-on-history-nodes.md`.

---

## D-2026-09-27-1 — Mark colours: plot over project over palette, paint only

**Context.** The user wanted to choose the colours of summary marks (bars,
violins, boxes, lines), per plot or per project, with a colour picker in
the GUI.

**Decision.**
- **Layers.** The plot (`PlotSpec.colors`, plus `style.mark_color` for a
  figure with no colour layer) wins over the project (`[colors]` in the
  project config), which wins over the palette. The palette colour is taken
  at the level's DECLARED position, so pinning one level moves no other.
- **Grammar.** `[colors]` is a SEPARATE table from `[aliases]`: an alias is
  what a thing reads as, a colour is how it is painted.
  - `[colors.<thing>]` maps level text to a colour.
  - `[colors] default` is the single mark colour.
  - A string under `[colors]` is a setting and a table is a thing.
  
  The TOML grammar is owned by `scifor.project.colors`. The colour text grammar is
  owned by `scistackplot.text.colors.parse_color` alone, canonicalised to
  `#rrggbb`.
- **Drawing.** `render.base.palette_for` / `sample_palette_for` stay the ONE
  owner of a mark's colour and read `ResolvedPlot.colors` first. A pin on
  the Show sample colour key paints the overlay too.
- **Rebuilding.** Colours are plan-irrelevant. The project layer is a live
  reader on the table (`LongTable.colors_source`), as for aliases.
- **Export.** The merged pins are baked into the exported code as literals.
  With no pins, the export is byte-identical to before.
- **Scope.** Heatmap colormaps are out of scope.

**Consequences.** A project colour edit needs a re-export of the `plot_`
step. Every whole-file scistack.toml writer must carry `colors=`.

**Full doc.** `docs/claude/plot-colors.md`.

---

## D-2026-09-24-2 — Display aliases: project over raw, plot over project, text only

**Context.** Figures show raw levels and names (`BL`, `F`, `StepLength`).
The user wanted aliases for tick labels, legend entries and axis titles,
without restating them in every plot, and a separate size for each piece
of text.

**Decision.**
- **Where aliases live.** There are two layers.
  - The project: `[aliases]` in the project config, one entry per thing
    (`name`, plus a `levels` sub-table). Its grammar is owned by
    `scifor.project.aliases`, and it is read live.
  - The plot: `PlotSpec.aliases`, stored with the saved plot, which
    overrides the project field by field.
  - There is no per-plot .toml file, because it would be a second owner of
    plot state.
- **What an alias does.** It changes TEXT only. Every identity stays raw:
  panel keys, orders, offsets, facet rules, y limits, the CSV export.
  Within a factor the text must be one-to-one, and a clash is refused
  (`AliasError`, a `RoleError`).
- **How aliases reach a figure.**
  - The ONE owner of how text reads is `scistackplot.text.aliases.DisplayText`,
    on `ResolvedPlot.text`. The renderers never call `str(level)` for text.
  - `aliases` is plan-irrelevant.
  - Tables carry a live READER of the project layer
    (`LongTable.aliases_source`), not a copy. The plan cache keys on
    `id(table)`, so a copy would force a re-reduce.
- **Exported code.** It bakes the merged aliases in as a literal (lineage)
  and relabels the drawn text rather than renaming data.
- **Text sizes.** They are `StyleOptions.text` (`TextSizes`), resolved by
  `scistackplot.text.textsize`. A size the user sets is never shrunk by fitting.

**Consequences.**
- A project alias edit reaches the preview and saved figures at once, but an
  exported step only when it is re-exported.
- Hover text and the figure pager stay raw.
- `font_size`/`tick_font_size` were a clean break: old saved plots revert
  them with a note.
- The export must match the preview everywhere. The colour-on-x legend was
  fixed under that rule.

**Full argument:** `docs/claude/plot-text-and-labels.md`; build notes in
`.claude/plan-plot-text-sizes-and-aliases.md`.

---

## D-2026-09-24-1 — Saved plots are salvaged on open, never migrated

**Context.** Plot Studio saves named plots per variable (a `PlotSpec` plus
view settings). The spec keeps changing shape, and the strict
`PlotSpec.from_dict` refuses any renamed key. The beta rule forbids
migration code.

**Decision.** Writes are strict and reads are lenient.
- `save_plot` stores only the current format.
- `scistackplot.restore_spec` reads any stored spec field by field, driven
  by the dataclasses' type hints. Whatever no longer parses reverts to its
  default with a `RestoreNote`.
- Opening never rewrites the stored copy.
- A plot restored with notes opens as modified until it is re-saved.
- Storage is append-only (`plot_id` + `version`). "Remove" hides; nothing is
  deleted.
- Saved plots live in `scistackplotdb.saved`, not the intent store: they are
  display intent.

**Consequences.** A renamed setting comes back at its default, with a note
naming the old key; the user accepted this over writing upgraders. Adding a
`PlotSpec` field needs no restore code, but the round-trip test's
`full_spec()` fixture must set it.

**Full argument:** `docs/claude/saved-plots.md`.

---

## D-2026-09-23-1 — The project root is the pinned root, else the working directory

**Context.** Five places answered "which directory is this project?":
- `scifor.pathinput._find_project_root` walked up from the cwd to ANY
  `pyproject.toml`/`scistack.toml`.
- `scifor.project.discovery.find_project_config` walked up to a config that carried
  a scistack section. `scidb.project.entities.project_root` used it.
- `scifor.project.schema_order.locate_config` checked the pinned root, then the cwd,
  then the database's folder.
- The GUI's `config.resolve_project_root` used the folder the user opened and
  did no walk.
- `api/project.py._project_root` walked up from the database file.

The GUI never pinned scifor's root. So a GUI Python run resolved rootless
PathInputs against the server's cwd, while the canvas matched them against the
GUI's own root.

**Decision.** There is one owner, `scifor.project_root()`. It returns the root
pinned with `set_project_root`, else the cwd. **Nothing walks up to a config
file.** A project's config is the one AT that root
(`scifor.project.config.project_config_at`), so a config next to the database is no
longer a fallback either.
- **GUI:** it decides its root (`resolve_project_root`) and pins it in
  `registry.load_from_config`. `registry.get_project_root()` reads the pin.
- **MATLAB:** `load_entities(project_start)` pins the folder it is given,
  whether or not that folder has a config.

**Consequences.** A script run from a subfolder of its project gets that
subfolder as its root. It resolves rootless PathInputs there and reads no
`[schema_keys]` from above. Run from the project folder, or pin the root.
Still open: the GUI's `locate_config_at` counts a `pyproject.toml` with no
scistack section as the config, and scifor's does not. The GUI's "packaged
project" rule depends on that.

---

## D-2026-09-22-3 — A minted node id says only which function it runs

**Context.** D-2026-09-22-1 says a function node's id is allocated, and its
table proposes `fn__{label}__{uuid4[:8]}` — the shape manual nodes use. The
first implementation (2026-09-22) instead minted the *derived* spelling
`fn__{fn}__{wiring_id}` when it was free, reasoning that what is load-bearing
is that the id is minted once and **persisted**, not that it is random — and
that keeping the old spelling made an existing database open to exactly the
ids it already had.

**Decision.** Reverted the same day. `node_wiring.mint_node_id` mints
`fn__{fn}__{uuid4[:16]}`, always. The only readable thing in a node id is the
function it runs; its wiring, its constants and its scope are all looked up,
because every one of them can change while the node stays the same node.

Sixteen hex, not eight: `ids.parse_fn_node_id` recognises a DB-derived
function node by a 16-hex trailing segment in roughly forty places. That
length is a contract with the id grammar, not part of the decision.

**Consequences.** There is **no migration**. A database built before this
change has no associations, so the first build mints a fresh id for every
function node and every saved position, node config, hide and scope membership
keyed by `fn__{fn}__{wiring_id}` stops resolving. That churn is paid once and
is the point of the clean break: the alternative leaves ids that *look* like
wiring hashes and are not, which is exactly the confusion
`node-identity.md` §1 is about and exactly the mistake a reader would make in
six months. `node_wiring.forget_all` is the deliberate, manual way to pay it
again; nothing calls it.

The rejected alternative also cost more than compatibility. Minting the old
spelling only helps if the oldest wiring mints first, which forced
`resolve_identities` into a mint-one-then-re-resolve loop and made it read
`first_saved` out of `scidb.get_aggregated_variants` — a field added to a
shared layer on the canvas's hottest read purely to serve the shim. All three
went away with it.

## D-2026-09-22-4 — No absorb, and the graduation id-swap stays

**Context.** Stage 6 of `.claude/plan-node-identity.md` lists three repairs to
retire once identity stops moving: `superseded_manual_input_overrides`,
`_migrate_node_statements`, and the graduation id-swap — a manual node's
allocated id could simply *stay* its id once it has history, removing the
other half of the two-schemes problem (`node-identity.md` §4). The plan also
says, of the duplicate `grSides` already on a real canvas, *"do not build the
absorb patch."*

**Decision.** The first two are deleted. **No absorb was kept**: a first
implementation folded a pre-existing duplicate back together and carried its
statements over, and that is a migration — this is a beta project that takes
clean breaks (`feedback_beta_no_deprecation`), and under D-2026-09-22-3 there
is nothing to fold into anyway, since every node gets a fresh id on first
build. The graduation id-swap is **kept**, with `node_wiring.rekey_node` added
beside `intent_store.rekey_subject` in `pipeline_store.graduate_manual_node`
so a manual node that was RUN before it graduated carries its dispatch record
across.

**Consequences.** A duplicate that formed before this change stays two nodes
until the user hides or rewires one; it can no longer form again. Dropping the
absorb also removed the reason `resolve_identities` needed chronology: nothing
minted in a pass can claim anything in the same pass, so the whole thing is
one pass with no ordering.

A manual node still swaps identity once, at graduation, and that swap is still
where a pre-graduation id can be orphaned. Against that: `graduate_manual_node`
is asserted by roughly 130 assertions across twelve test files, and rewriting
them blind — in the same change as the identity model itself, before the suite
has been run and the canvas looked at — trades a known, contained defect for an
unknown one. Reopen this as its own change once `plan-node-identity.md`'s tests
are green and item 0p of `docs/gui-manual-testing-todo.md` has been checked.

## D-2026-09-22-5 — Identity failures stop the GUI

**Context.** The first implementation wrapped both halves of the identity
machinery — resolution on the graph build, recording at dispatch — in
`except Exception`, falling back to the derived id and logging a warning. The
reasoning was that a canvas that will not draw is worse than a node id that
moves.

**Decision.** Reverted (user decision 2026-09-23). Nothing swallows anything.
`node_wiring`'s reads raise, `_resolve_node_identity` raises, and
`record_dispatch_wirings` raises rather than letting a run write records that
nothing can attribute — and the identity seam takes no defaults, so a caller
that forgets to pass the mapping fails loudly too.

**Consequences.** If the association table cannot be read, the GUI cannot say
which node a run belongs to — and node state, the Run button, the variant rows
and every saved setting are then describing something unverified. Presenting
that as a working canvas is worse than presenting an error, because the user
has no way to tell the two apart. There is also no "old behaviour" left to
fall back to: the derivation the fallback used has been removed for being
wrong, so it would have been a fallback onto the bug.

The same reasoning reaches a **default argument**, which is a silent fallback
with no exception to catch. `token_for` and `is_current` on `graph_builder`'s
node-deriving functions are therefore required: forgetting one is a
`TypeError` at the call site, not a quiet return to deriving ids from wirings.
`identity_token` and the tests' `_all_current` are passed explicitly wherever
the equivalence genuinely holds — a stated assumption rather than an inherited
default.

## D-2026-09-22-2 — How a node claims an invocation

**Context.** D-2026-09-22-1 gives a function node an allocated id and demotes
`wiring_id` to an attribute. Hash equality then stops answering "which node
does this recorded invocation belong to", which it answered for free before,
and two nodes become able to share a wiring for the first time. Those were
listed as gating the implementation.

**Decision, three parts.**

*Attribution is recorded, not inferred, wherever it can be.* A GUI-started run
already carries the node id in its request — `matlab_command_service.
scope_variants_to_node` depends on it — so it writes the
`(node_id, wiring_id, run_id, first_seen, last_seen)` association at dispatch.
Only runs the GUI did not originate are inferred, on the next graph build:
one node in the scope **states** W → it; else one node has **previously run
as** W → it; else allocate. The first rule is what stops a node duplicating
after a run through a drawn edge, and it does so from the *stated* wiring —
what the user controls — rather than by repairing afterwards. The association
lives beside `_intent`, never in provenance (`intent-and-fact.md` §8; fact is
never edited). `run_id` is carried so the row also says *when and under which
run*, which makes a node's wiring chronology a query.

*Ambiguity resolves by scope, then history, then age — and raises a popup.*
Different scopes are already separated (D-2026-09-20-9). Within one scope,
prefer a node that has already run as W, else the oldest; either way warn the
user in the GUI, not only in `scistack.log`, because two nodes stating identical
wiring compute identical things and the state is almost certainly unintended.
**Not auto-merged**: silently collapsing two nodes a person created is worse
than a message they can act on, and the existing
`_wiring_conflicts_with_candidate` already declines to merge nodes the user
distinguished.

*Cross-database identity is a non-issue.* `portability_service` already mints
fresh node ids on import and remaps through `node_id_map`; DB-derived nodes
are not exported at all. The surviving constraint is intra-database: ids are
persisted and never re-derived, so reopening cannot churn them.

**Consequences.** D-2026-09-22-1 is no longer gated. The bootstrap doubles as
the migration: first open allocates one node per distinct `(wiring, scope)` in
history and seeds the association, which is today's derived behaviour
persisted once. A new GUI popup is needed for the ambiguity case. The
association table gives `scidb variants`' chronology (plan Problem 9) most of
what it needs for free. `docs/claude/node-identity.md` §7.

## D-2026-09-22-1 — Facts get computed ids, intents get allocated ids

**Context.** A `grSides` node duplicated itself after a run. The node id is
`fn__{fn}__{wiring_id}`, and `wiring_id` hashes the function's *recorded*
input bindings, so drawing an edge leaves the id alone (deliberate — position,
scope and config key off it) but *running* the node records that edge and
moves the id. Same canvas picture, two ids, depending on whether you have run
yet. The duplicate is the visible half; the invisible half is that every
statement keyed by the id is orphaned when it moves, and only
`columnSelections` is migrated — the user in that session silently lost
`schemaLevel` and re-entered it six minutes later.

The system already has two kinds of id and has never named the difference.
Content-derived ids (`record_id`, `invocation_id`, `function_hash`, `call_id`,
`wiring_id`) answer *"same content?"* and must be independently recomputable —
node state literally predicts `invocation_id`s forward and checks which are
present. Allocated ids (`run_id`, `pipeline_id`, manual node ids, edge ids)
answer *"same thing a person made?"* and must survive their content changing.

**Decision.** The two kinds are distinct and are assigned by the intent/fact
cut: **a fact is identified by its content; an intent is identified by
allocation.** A canvas function node is an intent entity — created,
configured and rewired by a person — and is therefore misclassified today. It
gains an allocated id, minted once. `wiring_id` is not removed: it stays a
content id answering "what shape did this run have?", demoted from *identity*
to *attribute*, with a node ↔ wiring association carrying the link that the
id used to carry implicitly.

This is the same decision already taken for Parameters (`ids.py`,
`PARAM_ID_PREFIX`: "the id no longer encodes which form the source currently
uses") and already true of manual nodes, which carry allocated ids until
graduation swaps them for a hash.

**Consequences.** `intent-and-fact.md` §3's "`subject_ref` is a STABLE id — a
`wiring_id`" is the assumption this corrects; §5's `wiring` aspect stops being
circular, because the statement that sets the wiring is no longer keyed by the
wiring. "I drew this" and "this has run" become the same node in two states
rather than two nodes, reportable through the `Decision` object and the
existing `mark_unused_intent` chip.

Three sub-decisions followed — attribution, ambiguity and cross-database
identity — and were **taken the same day in D-2026-09-22-2**
(`node-identity.md` §7). Implementation is not gated.

Argued in full: `docs/claude/node-identity.md`. Symptom it came from:
`.claude/plan-run-state-and-duplicate-nodes.md` Problem 3.

## D-2026-09-20-9 — A statement is made on a canvas and applies there

**Context.** `_intent` rows carried `scope` from the start, but every
node-config write landed at `global` and execution's hidden-value lookups
unioned every scope ("fail open"), so two placements of one wiring in two
hypotheses shared their run options and a value unchecked in one hypothesis
was excluded from another's run. The plan's Stage 6 asked: is a run scoped
to the hypothesis it was started in?

**Decision.** Yes. The scope of a statement about a node is a property of
the node id (`intent_store.scope_of_node`): a placement suffix names it, a
manual node's row names it, anything else is the root canvas `main` — the
same rule the `hidden` aspect always used. No request carries a scope. Reads
resolve `scope -> global`; `global` is not a canvas but the legacy layer
(rows written before 2026-09-20 applied everywhere and still do, until the
canvas shadows them). A duplicate copies the source AS RESOLVED into its
own scope (`copy_subject(src_scope, dst_scope)`) and is independent from
then on. Runs, compiled pipelines and both code exports read the hides of
the canvas they run from; only the name-scoped fallback (a run request with
no node id) still unions.

**Consequences.** A hypothesis can hold its own run options, schema level,
column selections and hidden values for a node the root also has. Editing
root after duplicating does not reach the duplicate (it copied). The
`_node_config` legacy import now lands a placed id's blob at its scope.
`docs/claude/intent-and-fact.md` §7, §11.

## D-2026-09-20-8 — A node id is a type

**Context.** ~40 call sites told a bare id from a placed one by a substring
test; every store keyed by the bare id had, at some point, been handed a
placed one and silently missed (the placement-id lookup trap, fixed twice).

**Decision.** `scistack_gui/ids.py` (a leaf) owns the vocabulary:
`BareNodeId` / `PlacedNodeId` (`str` subclasses — JSON, DuckDB and
`startswith` unchanged), `placement_id` / `parse_placement_id` /
`strip_placement` / `fn_node_id` / `parse_fn_node_id`, the prefixes, and
ONE root-scope spelling (`ROOT_SCOPE`; it had three). Placing an already
placed id is a `ValueError` at the seam that would have written `a::x::y`.

**Consequences.** `graph_builder` imports its ids like everyone else. A
store's seam strips once and says so; the type is information, not a
wrapper. `tests/test_ids.py`.

## D-2026-09-20-7 — One handler table serves both GUI transports

**Context.** Every GUI operation was written twice — an `_h_*` JSON-RPC
function reading a raw dict, a `@router.post` reading a pydantic model —
plus a third hand-kept list of which ones must not hold the DuckDB lock,
plus the frontend's own route map. Each could drift silently.

**Decision.** `scistack_gui/api/handlers.py`: a `Handler(name, path,
params, call, holds_db_lock, needs_db, http_errors)` row per operation;
`rpc_methods` / `self_managed` / `install_routes` derive the three
server-side artefacts from it, and RPC params are validated through the
same pydantic model as the HTTP body. `tests/test_api_handlers.py` checks
every row against `server.METHODS`, `create_app().openapi()`, the lock
policy AND `frontend/src/api.ts`. Plots first (2026-09-20), every other
family on 2026-09-21; `server.py` holds no handler at all. Rows that the
rest of the API needed: `path=None` (RPC-only), path placeholders filled
from URL + query + body into one model, `notify_dag_updated`,
`wants_transport`.

**Consequences.** Adding a method is one row. The first run of the test
found `plot_variant_sets_save` had no browser route.

## D-2026-09-20-6 — Shared things live below their readers

**Context.** `database` imported `provenance_query` inside twenty
functions because `provenance_query` needed one string rule from
`database`; five modules imported `foreach` inside functions for three
helpers; the role classifier was split between `discover` and `foreach`.

**Decision.** Move the shared thing down, never import lazily to dodge:
`roles.py`, `input_spec.py` (now a true leaf), `schema_values.py`,
`per_combo.py`. `scidb/tests/test_imports.py` imports every module first
in a fresh interpreter and allow-lists the three lazies that are genuinely
runtime inversions (`variable -> database`, `pipeline -> foreach`,
`input_spec -> the wrapper types`), each with its reason.

**Consequences.** A new cycle-dodge fails a test until it is argued for.

## D-2026-09-20-5 — The selection is a value; the combo carries one handle

**Context.** Which records a combination reads was encoded as
`__rid_{param}` / `__vsig_{param}` keys on the combo, on the frame, on the
result row and in scifor's global schema — a dict whose key prefix said what
the value was, parsed back out in eight places in two languages.

**Decision.** `scidb.run.bindings.Selection` (per input the rids; per split
aggregated input the group signature), built once per combination and held
on `RunBindings.selections`; the combo carries `__combo`, its index. scifor
grew `_select_rows(param, frame, combo)`; the frame keeps `__record_id`;
the schema is never extended. MATLAB gets the selection pre-computed
(`row_selection`, aligned with the combos it loops over).

**Consequences.** One rule selects the rows AND writes the edges. The
per-input spellings are deleted, not kept. `.claude/plan-2c-row-selection-seam.md`,
`docs/claude/archive/scidb-for-each-internals.md`.

## D-2026-09-20-4 — `AcrossVariants` is a fact

**Context.** The graph could not tell an explicitly pooled input from an
auto-split one, so the predictor always assumed split (conservative) and an
`AcrossVariants` step never planned green.

**Decision.** `_invocation.across_variants VARCHAR[]`, folded into
`invocation_id` only when non-empty (every existing id unchanged), carried
by `RunOptions` beside `distribute` / `as_table` and therefore in the call
id and the skip gate's run-option comparison.

**Consequences.** No gap between what ran and what the graph can say.

## D-2026-09-20-3 — One assembly of the call-site identity

**Context.** The call-id payload was assembled in four places
(`ForEachConfig`, `provenance_query.config_call_id`, `pipeline_variants`,
the GUI's `variant_resolver.compute_call_id`); every new run option touched
all of them.

**Decision.** `scidb.run.foreach_config.CallSite(fn_name, inputs, constants,
options, glue)` with `version_keys()` / `call_id`; the forward path fills
it from live inputs, the backward paths from the graph, the GUI imports it.
Inputs are named by `input_spec.type_name` (one unwrap of the wrapper
stack). A `Fixed` pin is an edge, not part of the call site.

**Consequences.** `test_identity_parity.py` is the guard: forward and
backward ids agree by construction.

## D-2026-09-20-2 — Edges carry the real parameter name

**Context.** An aggregating call wrote its N input records under indexed
names (`value_0`, `value_1`); nothing folded them on read, so every
backward reconstruction named parameters the forward call did not have and
an aggregating step could never plan green.

**Decision.** Several edges per parameter, the parameter's own name (the
PK already allowed it); the predictor enumerates N bindings; every
aggregation `invocation_id` moved once. `execution_service._fold_indexed_params`
is a legacy-row repair only.

## D-2026-09-19-1 — Intent vs fact

Three decisions, argued in `docs/claude/intent-and-fact.md` §7:
a script run ignores GUI intent (origin `script` reads source only, and the
canvas must say "stated here, not used by the last run"); no write-back
into `.py` / `.m` (surfaces are peers; code export is the only bridge);
scope on every row, resolution walks `scope -> global`, duplication copies
(not `derived_from` inheritance). D-2026-09-20-9 finishes the third.

## Also this week, recorded elsewhere

* `schema_keys=None` is one call over the dataset; `[]` is every key
  (`for_each` refuses a bare string and an unknown key, 2026-09-20) —
  `docs/claude/archive/scidb-for-each-internals.md`.
* The schema level default has one owner (node > last run > inputs union
  > all keys) — `execution_service.default_schema_level`.
* Variant space is three dimensions in one dict; run options are not a
  coordinate — `docs/claude/variant-space.md`.

## D-2026-11-15: statistics on the figure, one Studio tab

The figure owns what it draws of a test (`PlotSpec.stat_marks`); the tab's
`StatsSpec` owns test settings; `marks_for` computes facts, never stored.
`StatsSpec.overlay` removed (beta: no migration; old rows report "overlay is
no longer a setting"). Figure and Statistics are two views of one tab over one
in-memory design (Python's `design_fields` is the one list). The
saved record is one per tab: the figure plus the table's settings; the
shared-design store (`_plot_design`) and `linked_plot` are retired (rows kept).

## D-2026-11-16: saved plots become pipeline nodes (issue #19)

"Save" in Plot Studio takes an **Add to pipeline** checkbox (default on). It
writes the generated `plot_` (and `stat_`, when the plot carries exportable
test settings) function between id markers, and places the node wired on the
root canvas. The **marker** is the saved-plot ↔ function link, not an envelope
field. The snippet and the canvas wiring render from one map
(`EndpointCode.inputs`). `Variant(...)` pins are refused for placement in v1.
Output paths get a canvas binding (`pathoutput` aspect, mirroring ColName).
The shared root is **one** `[outputs] folder` in scistack.toml (owner
`scifor.project.outputs`): unset = unchanged behaviour, and it is not part of
identity. Rejected: named output roots, and a `{root}` placeholder inside the
template (it clashes with schema-key substitution). Stats get no file output in
v1, because the DB record plus `scidb report` already cover it.

## D-2026-11-16: an import's footprint is `.scistack/imported/`, no "archive"

Everything an import keeps from the sender's bundle lives in one folder,
`.scistack/imported/`, with one subfolder per concern: `import.json`,
`environment.json`, `wheelhouse/`, `run-history/` (the sender's run history
when it is not loaded live, which `scistack verify` reads) and `logs/` (issue
#20). Owner: `scidb.project.imported`. This supersedes the
`.scistack/archive/<export time>/` folder in the 2026-10 decision above.
"Archive" named a storage state and not the content or its origin, and an
import always makes a new project, so the `<export time>` level was never more
than one folder. The import report's `history.archived` became
`history.kept_at`. Beta: no migration; a project imported earlier needs
`verify --against <its old folder>`.

## D-2026-12-02: `.sciproject` and `.scimodule`; libraries are found by their folder

User, 2026-12-02 (plan `.claude/plan-library-file-sharing.md`). Sharing a
library now works like sharing a project: one **⇧ Export** button on a
submodule makes one file, one **Import** button opens it.

- The project bundle extension is `.sciproject` (was `.scistack`, which also
  named the `.scistack/` folder inside every project). Clean break: no alias.
  Owner `scidb.project.bundle.EXTENSION`; the extension's TS copy is guarded by
  `test_extension_bundle_extension_matches_its_owner`.
- A library file is a `.scimodule`: the library FOLDER (`pyproject.toml` +
  `src/<lib>/`) zipped byte for byte, NOT a wheel. A wheel has no
  `pyproject.toml` or `src/` layout, so unzipping it does not give back a
  folder you can edit and share on. Both file types use one archive format,
  owned by `scidb.project.archive` (manifest + per-file SHA-256, version
  refusal, safe paths).
- Export = ⇪ Share (or publish) and then pack, so the file is exactly what the
  exporter's project uses. ⇪ Share and ⇪ publish are gone from the GUI; one ⇧.
- Import unzips into a folder the user picks (picker starts at the project
  root, every time). It never replaces an existing folder; it says whether that
  copy was changed since its import (`.scimodule-origin.json`). Renaming on
  import (`--as`) was DROPPED for now: a same-named library already importable
  makes the Make-my-own-copy machinery read the wrong package.
- **A library is found by its folder, not by a list.** `libs/<name>/`, plus
  any library-shaped folder (`scifor.project.discovery.is_library_folder`:
  `pyproject.toml` + `src/<name>/scistack_entities.toml` with `[library]`) that
  is a `modules` folder entry or directly inside one. No `library_dirs` key and
  no "use" step: the project's `modules` stays the one owner of "where is my
  code". So moving `libs/<name>/` into a code folder is a cut and paste, and
  the moved library is re-imported from its new place in a running session.
- The same name in two folders is used from neither (logged, and an error row
  in the Libraries list) rather than silently picking one.
- × Stop using is refused for a library folder (unlisting changes nothing).


## D-2026-12-03: named outputs; one plot function, many instances

Context: one plotting function had to be placed several times on the canvas,
each instance with its own input variable and its own title / axis labels from
Parameter edges. Aliases could not do it (one variable needs different labels
in different plots), and a title as an ordinary constant forked a rival variant
on every typo fix. Plan `.claude/plan-plot-canvas-display-text.md`; concept
`display-only-parameters.md`.

- `PathOutput(template, *, name)` requires a name in Python and MATLAB, like
  `PathInput`. The name is identity (call, record, invocation, latest
  collapse); the template is not. Clean break: no migration code, the error
  message is the guide, old figure records keep their old ids.
- A Python `plot_` step takes no `outputs=`. scidb records each figure into an
  implicit type per name (`Figure_<name>`), loaded with `scidb.load_figure`.
  One type per name was chosen over one shared type so that two instances
  differ by output type, which every wiring-id reader already counts
  (a separate wiring term was tried and reverted).
- Display text is declared by the function (`fn.display_params`): out of the
  call id and the branch params, in the record id and the invocation id (as a
  marked edge). Only generated plot functions declare it.
- A saved plot puts ONE variable-agnostic function on the canvas, drawing with
  `scistackplot.render` for whichever variable scidb says fed it
  (`FigureInfo.inputs` as `context`). Grouping variables, x variables and
  several variant rows fall back to the literal function for now.
- GUI: instances are named `name`, `name_2`, ...; paste and Plot Studio's
  Duplicate share `_clone_nodes`; re-save targets the node it was opened from;
  canvas-set text is read-only in Plot Studio.
- Not done: MATLAB `plot_` steps keep their declared output; `stat_` names do
  not split canvas nodes; no "show node" link from Plot Studio.

## D-2026-12-06: a submodule is shared as a `.scimodule`, and export leaves the sender alone

User, 2026-12-06 (plan `.claude/plan-scimodule-export-leaves-sender-alone.md`).
Reverses "the file is exactly what this project now uses" from D-2026-12-02.

- One file type per object: a submodule exports as `.scimodule`, a hypothesis as
  `.json`, a project as `.sciproject`. The ⇧ on a submodule node used to write
  a `.json`. It now opens the same dialog as the sidebar row
  (`ExportLibraryButton`, the one owner of that dialog). `.json` import is
  unchanged: nested submodules still travel inside a hypothesis's file.
- **Export writes only the file.** For a project submodule,
  `library_authoring.export_library` builds the library in a temporary folder
  (`plan_library` -> `_write`), packs it and deletes the folder. It never calls
  `switch_project`, so no `libs/<name>/`, `packages` entry, relabel or history
  rename happens. The recipient still gets an editable library: a folder-found
  library is authored there (✏, O12).
- **A pipeline already in a library folder this project authors** (Q1): publish
  into that folder, then pack. The folder IS the library, and this is the only GUI
  action that writes canvas edits back to it.
- **`share` stays** as `scistack library create` (Q2): the explicit in-place
  conversion. It shares `_run`/`switch_project` with ✎ Make my own copy.
- Cost accepted (80/20): a labmate with the same code receives `name.fn`, so
  their existing results for those steps do not match, and the steps run again.

## 2026-12-21: runs refused before they start; a submodule runs within its tab's scope

Plan: `.claude/plan-run-preflight.md`. From the AFL log of 16:05–16:21.

- **A step inside a submodule runs within its tab's "Within"**, at any depth
  (`key_scope_service.node_values`). Placed on several tabs: the tab the user
  opened it from (the run request's `tab_id`, D1), else the one scope those
  tabs agree on, else none (WARN). A scope stated on the submodule itself wins.
  Step colours read the same scope, so a step's colour follows what its run does.
- **Refused before it starts** (`execution_service`): a wired PathInput that is
  not declared (a wiring reason, so the canvas, the Python run and the MATLAB
  route all say it); an input Variable with no data within the scope and made by
  no earlier step of the same run (`run_preflight`, `scidb.types_without_data`);
  a schema key the node states that has no values, unless a file template the
  step reads names it or the tab's scope states it (D2).
- **Never refused:** a loader in a scope with no data yet (Within task=6MWT and
  no 6MWT record). It reads files, not Variables; making that data is the run
  (user, 2026-12-21).
- **Kept advisory:** a MATLAB Variable with no classdef and no declaration. A
  user's `startup.m` can put a class on MATLAB's path that the GUI never sees
  (`matlab_command_format._unresolvable_var_types`).
- **Figures are not data tables:** the data view refuses a `Figure_*` type, and
  a figure's name always resolves to its FigureRecord type
  (`BaseVariable.get_subclass_by_name`). A plain class under that name made the
  next plot run refuse its own output.
- **A second entities file is named at startup** (`scifor ... unread_entities_files`),
  and a PathInput drawn only from a run's recorded template shows "not declared in …".

## 2026-12-22: several struct records are a struct array, not a table

Plan: `.claude/plan-struct-array-delivery.md`. `aggTableData` ran per
subject/session/task over struct records saved per cycle, and got a table.

- **Breaking:** with `as_table=false`, a call over several struct (dict) records
  gets an Mx1 struct array (list of dicts). It used to get a table, so the type
  depended on how many records a call covered. A function written for the table
  sets `as_table=true`, or changes `mean(s.RHAM, 1)` to `mean([s.RHAM], 2)`.
- **Same rule** for nested structs and for a struct saved at no schema location.
- **Finished steps stay skipped.** The delivered form is not part of a call's
  identity, so a result computed from the table stands until its inputs or code
  change.
- **`AcrossVariants` keeps the table:** its rows carry the setting columns.
- **Glue** on several structs must return as many: the row check a table had.

## 2026-12-22: the fields of a struct are stored alike; a stored column can deepen

Plan: `.claude/plan-struct-field-shapes.md`. Rules: `struct-columns.md`. One
muscle of `SPM_EMG_6MWT` had one cluster (1x2) and was `DOUBLE[]` beside
`DOUBLE[][]` fields.

- **Only two shape conversions:** `DOUBLE` -> `DOUBLE[]` and `DOUBLE[]` ->
  `DOUBLE[][]`, stored values included. One level at a time, never back.
- **A number beside a vector stays a number** until that same field holds a
  vector in some record: it may be a real scalar.
- **A vector beside matrices of its length is always a matrix row**, square
  matrices included (3x1 beside 3x3 comes back 1x3).
- **No conversion script:** the next save of the variable converts its column.

## 2026-12-27: a Parameter has its own values in each tab

Plan: `.claude/plan-parameter-value-per-tab.md`. Rules: `parameter-values-per-tab.md`.
The user had `sheet_name_ROM`, `sheet_name_MMT`... because one Parameter meant one
list of values for every tab.

- **The tab owns the choice,** not its Within: two tabs can share a Within.
- **The declaration keeps every value,** so code outside the GUI reads it as before.
- **Editing a value in place changes it in every tab using it** (D1). Typing, ticking
  and removing touch only the tab they are done in.
- **A tab that has not chosen among several values can't run** once some tab has.
  It never guesses.
- Replaces the per-canvas list of unticked values. No conversion: old rows are not read.
