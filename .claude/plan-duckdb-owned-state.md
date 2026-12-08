# Mega-plan: an append-only database, DuckDB-owned state, and the GUI ↔ backend bug classes

*Drafted 2026-12-07 against DuckDB 2.0.1. Background and plain-language
explanations: `docs/claude/duckdb-owned-state.md` (read its section for your
work package before starting). This file is the single actionable plan; it
replaces `.claude/plan-append-only-guard.md`.*

---

## 0. Decisions already made (do not re-open)

| # | Decision | By, when |
|---|---|---|
| D1 | **The database is append-only.** No row is ever updated or deleted. The one exception: deleting **variables' data** in limited cases. Nowhere: `UPDATE`, `DELETE`, `TRUNCATE`, `ON CONFLICT DO UPDATE`, `INSERT OR REPLACE`. | Owner, 2026-12-07 |
| D2 | **Lineage records are kept** when variables' data is deleted. | Owner, 2026-12-07 |
| D3 | **The guard enforces from the start.** It has no warn-only or log-only mode. | Owner, 2026-12-07 |
| D4 | **No legacy allowances.** Every existing update and delete is converted; the guard's only allowance is the data-delete exception. | Owner, 2026-12-07 |
| D5 | **No migration** (beta). Existing project files are not converted. A file whose tables have the old shape is refused with a clear message, not repaired. | Standing rule (memory) |
| D6 | `ON CONFLICT DO NOTHING` **stays.** It never changes a row, and `AFTER INSERT` triggers work with it. | Analysis, 2026-12-07 |
| D7 | Triggers are **not** used for undo or cascades. Undo reads the append-only tables (WP A10). Cascades are moot once lineage is kept (D2). | Follows from D1, D2 |
| D8 | **Clear data** deletes only the variables' data tables and appends one "cleared" marker row. Status and "which result is current" treat every record saved before the marker as gone. | Owner, 2026-12-07 |
| D9 | **A kept record whose data was deleted** is absent for load, node colours and "current result", and shown as "deleted on <date>" in lineage and history views. | Owner, 2026-12-07 |
| D11 | **The guard also refuses `DROP TABLE`, `CREATE OR REPLACE TABLE` and `ALTER TABLE ... DROP COLUMN` on tables that hold rows** (or, for a column, any non-NULL value). Dropping an empty table or an all-NULL column deletes nothing, so it stays allowed. Views are not checked. Known sites: `db_save.py` ~151 (rebuilds an empty variable table: allowed), the schema-key rebuild and in-place delete (A8), and the two `ALTER TABLE ... DROP COLUMN IF EXISTS schema_level` statements in `tables.py` ~264/~284. Those are old-file migrations: delete them (D5). | Owner, 2026-12-07 |
| D10 | **The guard also checks `insert_frame`** (and so `bulk_insert`): the same SQL check runs on every statement that reaches DuckDB, bulk inserts included. | Owner, 2026-12-07 |
| D12 | **Schema-key changes stay linear.** A key change is allowed only when it removes nothing. Adding a key, and renaming a key that no row names, are allowed. Deleting a key is allowed only if its column is empty in every table. The rebuild runs only when the location and run-outcome tables are empty. Anything else is refused: "this project already has history under the current keys; export it and import into a new project with the new keys" (`import_project` already takes `schema_keys` + `key_map`). No location history, no generations. | Owner, 2026-12-07 |
| D13 | **Import creates the project.** Import stays the one way to *make* a project from a bundle (`import_project` already refuses a folder that holds a project). It opens the new database **without starter rows** (`open_for_import` skips the GUI's first-write seed), loads the bundle, and `table_copy.load` **refuses a non-empty target table** instead of deleting its rows. Log tables are loaded in their original `seq` order and renumbered from the new project's `_append_seq`, so the history stays linear. Export redaction transforms values while copying. In the GUI this is "New project from bundle…", not an action on an open project. | Owner, 2026-12-07 |
| D14 | **Schema-key kind caches are invalidated by the commit revision** (C1), not by a rollback listener: B4 measured the uncached reads as too slow (~4 ms per restored value, ~10 ms per key). `_registered_types` stays as it is; it also maps names to classes. Once the caches no longer use it, `add_rollback_listener` is removed. | Owner, 2026-12-07 |
| D15 | **Schema-key changes take one path** (`.claude/plan-schema-keys-one-path.md`): A8's rebuild and its renamed-aside tables are removed. A rename is refused only when a record or run stores the key's *name* (`key_usage`). Values in key columns follow `RENAME COLUMN`, so rows in `_schema` / `_run_outcome` no longer block it. This loosens D12's rename rule. Keyed tables have no generated columns; their indexes come from the declaration, and a key change drops and re-creates them. | Owner, 2026-12-07 |
| D16 | **After a clear, a location counts only if something was saved there after the latest clear marker** (`_data_clear`), for `for_each(key=[])` "all values" resolution and for `expectation` (and every other reader of `DatabaseManager.distinct_schema_values` / `distinct_schema_combinations`, the GUI's level lists included). No rows are deleted: `_schema` keeps every location for lineage. A database never cleared behaves exactly as before. One rule: `deleted_records.live_locations_sql` ("a record with data sits there"; a clear deletes every save event, so any save event is newer than the marker). Key-type checks keep reading every stored value (`SciDuck.distinct_schema_values` without a filter). Restores the 2026-11-17 behaviour without deleting rows. Known edge: data saved after the clear and later removed by a variant delete no longer marks its location (D9). | Owner, 2026-12-08 |

Standing project rules apply to every package (CLAUDE.md):
- one owner per concept (NOTE 4);
- logging and regression tests for every change (NOTE 2);
- fixes in the right layer (NOTE 3);
- grugbrain: read `docs/claude/grugbrain-principles.md` before touching
  `scidb/run/foreach.py`, `DatabaseManager`, `PlotStudio.tsx` or
  `run_service.py`.

---

## 1. How subagents use this plan

- **One work package (WP) per agent**, in its own git worktree. Start only
  when every package in its "Depends on" line has merged.
- **Stay inside your "Owns" files.** If you must touch another package's file,
  keep it to the smallest possible edit and say so in your hand-back. The
  shared files are listed in §5.
- **Read before you change** (Chesterton's fence): the relevant package
  README, then the `docs/claude` page named in your WP, then the code.
- **Tests:** run pytest with `/workspace/.venv-linux/bin/python -m pytest`.
  Run only the files your change affects, each file as its own background
  job; the full suite is CI's job (except WP A11).
- **Every conversion WP (A3–A9)** runs its test files under the
  `append_only_guard` pytest fixture from WP A2, and must show zero forbidden
  SQL in its owned files with:
  ```bash
  grep -rnEi 'DO UPDATE|INSERT OR REPLACE|\bUPDATE\s|DELETE FROM|TRUNCATE|bulk_update\(' <owned files>
  ```
  Allowed hits: `allow_data_delete` sites (A9 only), comments, and
  identifiers such as `updated_at`. The grep misses SQL split across lines;
  the fixture catches those.
- **Hand-back report:**
  - what changed;
  - tests added and their results (paste the summary line);
  - timings where the WP asks for them;
  - anything left undone, and any edits outside your owned files.
- **Don't commit or push** unless the orchestrator says so. The orchestrator
  merges in dependency order.
- **Open decisions** (§6) block only the packages named there. Don't guess an
  answer; stop and report.

---

## 2. Dependency graph

```mermaid
flowchart TD
    subgraph A["Track A: append-only (D1–D4)"]
        A1["A1 append-only table primitive"]
        A2["A2 guard + test fixture"]
        A3["A3 GUI pipeline store"]
        A4["A4 GUI layout, intents, wiring, step names"]
        A5["A5 scidb bookkeeping tables"]
        A6["A6 scidb save path"]
        A7["A7 bundle import / export"]
        A8["A8 schema-key change"]
        A9["A9 keep lineage on data delete"]
        A10["A10 undo from append-only tables"]
        A11["A11 switch the guard on for good"]
    end
    subgraph B["Track B: rules DuckDB owns (Part 1)"]
        B1["B1 location IDs from a sequence"]
        B2["B2 lineage in one recursive query"]
        B3["B3 'current result' as a view"]
        B4["B4 drop rollback-listener caches"]
        B5["B5 CHECK constraints + shared macros"]
        B6["B6 DuckDB 2.0 upgrade risks"]
    end
    subgraph C["Track C: GUI ↔ backend (Part 2)"]
        C1["C1 G2 commit log replaces the 1 s timing guess"]
        C2["C2 G3 run started / ended rows"]
        C3["C3 G4 one node-state calculation"]
        C4["C4 G6 'what will Run do?' one owner (empty-plan bug)"]
        C5["C5 G6 function catalog + plan as rows"]
        C6["C6 G1 Quack server-mode spike"]
    end
    A1 --> A3 & A4 & A5 & A6 & A7 & A8 & A9
    A2 --> A3 & A4 & A5 & A6 & A7 & A8 & A9
    A1 --> B1
    A3 & A4 --> A10
    A3 & A4 & A5 & A6 & A7 & A8 & A9 & A10 & B1 --> A11
    B2 --> B3
    A5 & A9 --> B3
    A6 --> C2
    C4 --> C5
    C1 & C2 --> C5
    C1 --> A11
    C1 --> B4
```

**Can start immediately, in parallel:** A1, A2, B2, B4, B5, B6, C1, C3, C4,
C6. **C4 is the user's live bug** (the empty plan popup); do it first.

---

## 3. Shared conventions (every package follows these)

### 3.1 The append-only table shape (built by A1, used by A3–A10, B1, C1, C2)

A mutable concept such as "node 7's position" becomes a **log table**, plus a
**view under the old table name** that shows the current rows:

```sql
CREATE SEQUENCE IF NOT EXISTS _append_seq;            -- one, shared: a global order

CREATE TABLE _pipeline_node_positions__log (
    pipeline_id VARCHAR, node_id VARCHAR,             -- the key columns
    x DOUBLE, y DOUBLE,                               -- the value columns
    seq       BIGINT  DEFAULT nextval('_append_seq') PRIMARY KEY,
    change_id VARCHAR,                                -- undo grouping (A10), may be NULL
    removed   BOOLEAN NOT NULL DEFAULT false,         -- tombstone
    written_at TIMESTAMP DEFAULT current_timestamp
);
CREATE INDEX ... ON _pipeline_node_positions__log (pipeline_id, node_id);

CREATE VIEW _pipeline_node_positions AS
SELECT pipeline_id, node_id, x, y FROM _pipeline_node_positions__log
QUALIFY row_number() OVER (PARTITION BY pipeline_id, node_id ORDER BY seq DESC) = 1
        AND NOT removed;
```

Verified on 2.0.1:
- The primary key must be `seq` alone: key columns in a primary key become
  `NOT NULL`, and several keys legitimately contain `NULL`.
- `PARTITION BY` groups `NULL` keys correctly.
- Writing to the view fails loudly (`Catalog Error: ... is not an table`), so
  any writer that wasn't converted is found at once.
- Reading the current rows over 200k log rows and 20k keys takes about 23 ms;
  a point read about 2 ms.

**Readers don't change:** they keep selecting from the old name.

**Writers use only the A1 helpers:**
- `append(table, rows)`: append-if-changed. A row identical to the current
  one is skipped (compared with `IS NOT DISTINCT FROM`), so repeated saves
  don't grow the log.
- `remove(table, keys)`: append tombstones.
- Rekey, move or rename: `remove` the old key plus `append` the new key,
  inside one `duck.transaction(...)`.

**`change_id`:** a per-thread context on `DuckConnection`
(`with duck.change(change_id):`), which `append`/`remove` stamp onto rows.
sciduckdb doesn't know what a change is; the GUI's undo recording (A10)
opens the context.

**Write-once tables stay as they are:** `_record`, `_invocation*`, `_run`,
`_function_source`, content-addressed `INSERT ... ON CONFLICT DO NOTHING`.
Only tables that are updated or deleted from today become logs.

**Counters:** replace every "highest + 1" (`COALESCE(MAX(x), 0) + 1`) with
`_append_seq`, with no exceptions. A number people see that counts from 1
(such as a saved plot's "version 3") is **derived on read** with
`row_number() OVER (PARTITION BY item ORDER BY seq)`. Rows are never deleted
(D1), so the derived number never changes. `versioned_store.py` is converted
the same way (A5).

**Old project files (D5):** on open, if a declared append-only table exists
as a plain table (the old shape), refuse with: "This project file was created
by an older SciStack (table X has the old shape). Create a new project."
Log the table name.

### 3.2 Logging (NOTE 2)

- Each converted write path logs at DEBUG: table, keys, appended or skipped
  as unchanged, and `change_id`.
- Every guard refusal logs at ERROR (statement kind, truncated SQL, thread,
  transaction owner).
- Every allowed data delete logs at INFO (reason, tables, rows).
- Timing-sensitive paths (save, undo, graph build) record before/after
  timings in the hand-back.

### 3.3 Tests

- Prefer integration tests through the public surface (grugbrain).
- Every conversion adds the regression pair:
  - "the operation still behaves the same from the outside";
  - "the log gained the expected rows and nothing was updated or deleted"
    (assert on the `__log` table).

---

## 4. Work packages

### Track A: the append-only database

#### A1. Append-only table primitive

- **Goal:** the §3.1 shape as one reusable piece, so ~25 tables don't each
  invent their own.
- **Depends on:** none.
- **Owns:**
  - new `sciduckdb/src/sciduckdb/append_log.py`: DDL builder, `append`,
    `remove`, the old-shape check;
  - `DuckConnection.change()` context in `sciduckdb/src/sciduckdb/connection.py`
    (this one method only);
  - new `sciduckdb/tests/test_append_log.py`;
  - an `append_only` / key-columns option on
    `scidb/src/scidb/store/tables.py` `TableDecl`, so declared tables are
    created in log-plus-view form;
  - README sections in `sciduckdb/README.md` and `scidb/README.md`.
- **Design:** §3.1. Generate the view from the declaration (one owner of the
  key columns). `append` takes a list of rows (vectorized like `insert_frame`;
  don't loop `execute`).
- **Tests:**
  - append, append-unchanged (skipped), change, remove, re-add after remove;
  - `NULL` key columns;
  - rekey in one transaction;
  - `change_id` stamping, per thread;
  - a write to the view fails;
  - an old-shape table is refused with the message;
  - read time over 200k log rows (assert under a generous bound, report the
    number).
- **Done when:** the tests pass and the READMEs document the shape and the
  helpers.

#### A2. The guard (enforcing; one allowance only)

- **Goal:** refuse every forbidden statement (D1, D3, D4).
- **Depends on:** none.
- **Owns:**
  - new `sciduckdb/src/sciduckdb/append_only.py`;
  - new `sciduckdb/tests/test_append_only_guard.py`;
  - the `append_only_guard` pytest fixture, importable by the scidb and GUI
    conftests.
- **Design:**
  - `check_append_only(sql, *, allowance)`:
    1. Regex pre-filter on the whole words `UPDATE|DELETE|TRUNCATE|REPLACE`
       (measured about 1.5 µs; `updated_at` doesn't match).
    2. Confirm with `duckdb.extract_statements(sql)` (about 24 µs, only on a
       pre-filter hit): types `UPDATE` and `DELETE` (TRUNCATE parses as
       DELETE).
    3. Text checks the parser misses: an INSERT containing `DO UPDATE` or
       `OR REPLACE`, and a SELECT containing `UPDATE`/`DELETE` (a
       data-modifying CTE).
    4. Raise `AppendOnlyViolation(RuntimeError)`, with a message naming the
       statement kind and pointing at the doc section.
    - DDL: refuse `DROP TABLE`, `CREATE OR REPLACE TABLE` and
      `ALTER TABLE ... DROP COLUMN` when the table holds rows (or the column
      holds a non-NULL value), checked with one `EXISTS` query (D11; these
      statements are rare, so the cost doesn't matter). The parser reports
      `DROP` and `ALTER`. Views and other DDL are not checked. Read-only
      connections are skipped.
  - **The only allowance:** `DuckConnection.allow_data_delete(reason, tables)`.
    - Per-thread (`threading.local`).
    - Permits `DELETE` only; still refuses UPDATE and upserts.
    - The DELETE target table (parsed from `DELETE FROM "?name`) must be in
      `tables`. Callers pass variable-data table names only (D2).
    - Logs INFO.
  - The fixture patches every `DuckConnection` method that runs caller SQL to
    call the check: `execute`, `_executemany`, `bulk_update`, `fetch_table`,
    `fetchall`, `_fetchall_with_frame`, `_fetchdf_with_frame`, `fetchone`,
    `fetchdf`, `fetchdf_if_open`, **and `insert_frame`** (D10). `insert_frame`
    (also behind `bulk_insert`) checks the statement it builds, so one check
    covers every path that reaches DuckDB, bulk or not. The cost is one regex
    per frame, not per row.
  - **Permanent wiring happens in A11, not here**: wiring it now would break
    main until the conversions land. There is still no warn mode at any
    point (D3).
- **Tests:**
  - refuses each forbidden form through each method kind;
  - `insert_frame` and `bulk_insert` run the check: a patched or future
    `conflict=` that produces `DO UPDATE` is refused, and a plain frame insert
    with `ON CONFLICT DO NOTHING` passes;
  - allows `ON CONFLICT DO NOTHING`, SELECT, DDL, `updated_at`;
  - the allowance permits only DELETE, only on its named tables, only on its
    own thread, only until exit;
  - a refused statement inside a transaction leaves the database unchanged;
  - log records (`caplog`).
- **Done when:** the tests pass and the fixture is usable from scidb and GUI
  tests.

#### A3. GUI pipeline store

- **Depends on:** A1, A2.
- **Owns:** `scistack-gui/scistack_gui/stores/pipeline_store.py` and its
  tests.
- **Sites to convert; every one is removed, upserts included (D1)** (2026-12-07; the fixture finds the rest):
  - `write_builtin_function` (upsert)
  - `delete_node`
  - `move_pipeline_use_parent`
  - `move_node_scope`
  - `graduate_manual_node`
  - `_rebased`
  - `relabel_manual_nodes`
  - `rename_pipeline`
  - `_hard_delete_pipeline`
  - `hide_pipeline` / `unhide_pipeline`
  - `remove_pipeline_use`
  - `set_use_child`
  - `update_use_binding`
  - `update_hypothesis`
  - `set_parameter_value_group` (upsert)
  - `clear_parameter_value_group`
  - `_upsert_node` (upsert)
  - `set_library_owner` (upsert) / `release_library_owner`
  - `clear_pipeline_content`
  - the `_node_config` upsert (~line 587)
- **Tables:**
  - `_pipelines`, `_pipeline_nodes`, `_pipeline_uses`, `_node_config`,
    `_hypotheses`;
  - `_pipeline_parameter_value_groups`, `_pipeline_builtin_functions`,
    `_library_pipelines`.
  - Declare each as append-only via A1; the key columns are today's primary
    key.
- **Design:**
  - upsert or UPDATE → `append`; delete → `remove`;
  - rename, move or rekey → `remove` + `append` in one transaction;
  - hard delete of a pipeline → `remove` of its rows, so its history stays.
- **Watch:** `UNDOABLE_TABLES` in this module feeds undo (A10); keep the
  list, now naming the logical tables.
- **Tests:**
  - the existing pipeline-store tests, run under the fixture;
  - the regression pair (§3.3) for each converted operation.

#### A4. GUI layout, intents, node wiring, step names

- **Depends on:** A1, A2.
- **Owns:**
  - `stores/layout.py` (every site below is converted; no upsert, UPDATE or DELETE remains, D1):
    - `_upsert_position`, `_delete_position`
    - `drop_scope_positions`, `drop_node_positions`
    - `delete_parameter_from_palette`
    - `write_note`
    - `rebase_node_positions`
    - the `MAX(seq)+1` at ~line 439 becomes a sequence
  - `stores/intent_store.py`:
    - the upsert at ~153
    - `delete_scope`, `clear_aspect`, `delete_statements`
    - `rekey_subject`, `move_subject_scope`, `move_edge_hides`
  - `stores/node_wiring.py`: `record`, `forget_node`, `rekey_node`,
    `forget_all`
  - `project/step_names.py`: `set_step_name`
  - check `services/adoption.py` (it uses `ON CONFLICT DO NOTHING`, which is
    fine);
  - the tests for all of these.
- **Tables:**
  - `_pipeline_node_positions`, `_pipeline_notes`, `_pipeline_palette_parameters`;
  - `_intent`, `_node_wiring`;
  - `_pipeline_path_input_history` / `_pipeline_path_input_renames` if
    written here.
- **Design and tests:** as A3.

#### A5. scidb bookkeeping tables

- **Depends on:** A1, A2.
- **Owns:**
  - `store/db_versions.py`: `exclude_variant` / `include_variant` toggle
    `_record.excluded`. Move that flag into an append-only
    `_record_exclusion` log, keyed by `record_id`. `_record` itself becomes
    write-once. Every reader of `excluded` reads the view (find them with
    findReferences / grep).
  - `store/variant_pins.py` `_release` → append a release row.
  - `store/trash.py` `write_state` / `set_state` → an append-only state log.
  - `store/versioned_store.py` (saved plots, plot presets; used by
    scistackplotdb and scistackstatsdb). Today it is a hand-rolled
    append-only store with its own rules: a second owner of "append-only
    versioned rows" (NOTE 4). It has `MAX(version)+1` inside the INSERT, and
    it UPDATEs `name`/`hidden` on every version (rename, hide) and
    `envelope_json` in place (`remap_in_place`, on a key rename). It becomes
    three A1 pieces:
    - **versions**, write-once: `version_id` from `_append_seq`, `item_id`,
      `saved_at`. The user-visible version number is
      `row_number() OVER (PARTITION BY item_id ORDER BY version_id)`.
    - **envelope**, a log keyed by `version_id`. A save appends the first
      revision; `remap_in_place` appends a remapped revision. The old
      envelope stays in the log, and version numbers don't move (appending a
      new *version* for a remap would turn v3 into v4).
    - **label**, a log keyed by `item_id`: name, scope, hidden. Rename and
      hide append here once per item, not once per version.
    - A view under the old table name joins the three, so `VersionedStore`'s
      reads and its callers don't change. Keep its rules: the id is the
      identity, the name is a label, and names are unique per scope among
      visible items.
    - Tests: the saved-plot and preset suites under the fixture; versions
      stay 1, 2, 3 across renames, hides and remaps; an old version opens
      after a key rename; two saves in one transaction get distinct
      versions.
  - `store/key_orders.py`:
    - `write_default`, `_renumber`, `rename_keys`, `set_key_order`,
      `delete_key_order` → log form (`_schema_key_order`);
    - `_renumber` should append only rows whose position changed.
  - `store/schema_tree_store.py` `write_tree`: today it empties and rewrites.
    First decide whether this is derived data. If so, compute it on read (a
    view or a Python function) instead of storing it; otherwise use log form.
  - the tests for all of these.
- **Not here:** `sciduck.py` (B1 owns it).
- **Tests:** the existing suites for each module under the fixture, plus the
  regression pair.

#### A6. scidb save path

- **Depends on:** A1, A2.
- **Owns:**
  - **removing** the three `_variables` upserts (`ON CONFLICT (variable_name)
    DO UPDATE SET dtype = ...`) in `store/db_save.py` (`_save_columnar` ~246,
    `_save_native` ~611) and `store/record_store.py` (`write_batch_rows`
    ~315). No upsert remains (D1):
    - `_variables` is declared as an A1 log keyed by `variable_name` (dtype,
      description). The view under the old name keeps every reader as it is.
    - The three copies of the same statement become **one** function (one
      owner; e.g. `record_variable_dtype(duck, name, dtype_json)` in
      `db_save.py`), which calls A1's `append`. A save whose dtype is
      unchanged appends nothing (append-if-changed), so steady-state saves
      don't grow the log. A changed dtype appends one row, and the earlier
      dtype stays in the history.
    - Delete `ALTER TABLE _variables DROP COLUMN IF EXISTS schema_level`
      (`tables.py` ~284): an old-file migration (D5, D11).
    - It runs once per saved batch, not per row; include its time in the
      `timings` report (today `variables_upsert`);
  - the PathInput spec `bulk_update` of `_constant.value_repr` in
    `provenance/save.py` (~1486, ~1556): make it an append-only
    `_pathinput_spec` log, keyed by `record_id`. Readers of a PathInput's
    `value_repr` take the latest spec. `_constant` becomes write-once;
  - removing `DuckConnection.bulk_update` from sciduckdb (no callers remain);
  - the tests for these.
- **Watch:** this is the hottest write path. Time a large `for_each` save
  before and after with the existing `timings` dict, and report both.
- **Tests:**
  - re-saving the same data is a no-op;
  - re-saving with an unchanged dtype appends nothing to the `_variables`
    log; a changed dtype appends exactly one row, and the view shows the new
    dtype;
  - all three save paths (columnar, native, batch) go through the one
    function (a grep test: no `INSERT INTO _variables` elsewhere);
  - a PathInput over moved files shows the new spec, and the old spec
    remains in the log.

#### A7. Bundle import and export

- **Depends on:** A1, A2. (Q4 answered: D13.)
- **Owns:**
  - `scidb/src/scidb/project/table_copy.py` `load`: today it empties the
    target's seeded tables;
  - `scistack-gui/scistack_gui/bundle_section.py`
    `_hide_path_input_history`: today it empties a table;
  - `scidb/src/scidb/project/path_redaction.py` `_constant_rule` and
    `redact_tables`: today they UPDATE the export copy;
  - their tests.
- **Design (D13):**
  - Import stays the one way to make a project from a bundle; in the GUI,
    "New project from bundle…", never an action on an open project.
    `import_project` already refuses a folder that holds a project.
  - The new database is opened **without starter rows**: `open_for_import`
    skips the GUI's first-write seed (`project/init.py` ~224). The bundle
    carries its own root pipeline.
  - `table_copy.load` **refuses a target table that isn't empty** (clear
    error naming the table and its row count) instead of running `DELETE`.
  - Log tables (A1) load in their original `seq` order and are renumbered
    from the new project's `_append_seq`, so history stays linear and the
    sequence never collides.
  - Export redaction is applied **while copying** (the `SELECT` that writes
    the Parquet transforms the values, including
    `_pipeline_path_input_history`), so nothing is updated or deleted in the
    scratch copy.
- **Logging:** per table, rows loaded and the seq range renumbered; any
  refusal at ERROR.
- **Tests:**
  - the existing bundle round-trip tests under the fixture;
  - the redaction leftover check still refuses an export that leaks a path;
  - import into a fresh folder gives exactly the bundle's rows, with no
    starter rows, and history in the original order;
  - a target table with rows makes the load refuse and write nothing.

#### A8. Schema-key change

- **Depends on:** A1, A2. (Q1 answered: D12.)
- **Owns:** `scidb/src/scidb/store/schema_keys_change.py`, its tests, and
  `docs/claude/changing-schema-keys.md` (original plan:
  `.claude/plan-change-schema-keys.md`).
- **Today** (read 2026-12-07). Two paths:
  - **Rebuild** (`change_schema_keys`, only when no variable record exists,
    `scidb.store.emptiness.is_empty`):
    - `_schema` and `_run_outcome` are **dropped and recreated empty**;
    - the rule tables (`__scidb_schema_overrides`, `_expectation_mark`) are
      read, dropped, recreated with the new key columns, and refilled;
    - `UPDATE _record SET schema_id = NULL` blanks the location of any
      internal-type records.
  - **In place** (`_change_in_place`, when records exist; only keys no record
    uses):
    - adding a key is `ADD COLUMN`; renaming is `RENAME COLUMN`;
    - deleting a key first deletes the leftover `_run_outcome` rows and the
      unreferenced `_schema` rows that name it, then runs `DROP COLUMN`.
- **Design (D12): a key change is allowed only when it removes nothing.**
  - Adding a key: allowed. Existing rows get NULL, which already means "this
    location doesn't name that key".
  - Renaming a key that no row names: allowed.
  - Deleting a key: allowed only if its column is NULL in every schema-keyed
    table. `DROP COLUMN` of an all-NULL column passes the guard (D11).
    Remove the leftover-row deletes; refuse instead, naming the tables and
    counts.
  - Rebuild: allowed only while `_schema` and `_run_outcome` are empty, so
    dropping them deletes nothing. Carry the rule tables over into new
    tables, without `DROP` of a non-empty table: create the new-shape tables
    under the new keys, then copy. Remove the `UPDATE _record`; refuse if a
    record has a location.
  - **Anything else is refused** with: "This project already has history
    under its current keys. Export it and import it into a new project with
    the new keys." `import_project` already takes `schema_keys` and
    `key_map`, so the GUI's refusal can offer that route.
- **Logging:** each refusal names the key, the tables and the row counts;
  each allowed change logs its DDL.
- **Tests:**
  - adding a key to a project with data;
  - renaming an unused key;
  - deleting an all-NULL key;
  - refusal when a leftover location or run outcome names the key (nothing
    changes);
  - rebuild on a fresh project;
  - refusal of a rebuild when history exists, with the export/import
    message;
  - an export → import with a `key_map` that re-keys the project end to end.

#### A9. Keep lineage on data delete

- **Depends on:** A1, A2. (Q2 and Q3 answered: D8, D9.)
- **Owns:**
  - `scidb/src/scidb/store/variant_delete.py`: `_remove_rows` today deletes
    `_invocation*`, `_run_invocation`, `_run`, `_run_outputs`,
    `_record_save` and `_record`;
  - `scidb/src/scidb/store/clear_data.py`: today it empties `_record`,
    `_record_save`, `_constant`, `_invocation*`, `_function_source`,
    `_run_invocation` and `_schema`;
  - the trash-restore path;
  - the readers that must understand "record kept, data gone" (load, node
    state, `current_record_ids`): small, targeted edits, coordinated with B3.
- **Design:**
  - Only the per-variable data tables are deleted, under
    `allow_data_delete(reason, tables=[...data tables])`.
  - Lineage and `_record` rows stay.
  - A record whose data is gone is marked by the existing tombstone
    (`_variant_tombstone`) or an equivalent log row. It is absent for load,
    node colours and "current result", and shown as "deleted on <date>" in
    lineage and history views (D9).
  - `clear_data`'s table classification (`TableDecl` `cleared=True`) shrinks
    to the variable data tables. Clear data appends one "cleared" marker row
    (a sequence number from `_append_seq`), and records saved before it count
    as gone (D8). The marker is the one owner of "cleared"; B3's view and
    node state read it.
  - The "Kept" list in `clear_data.py`'s docstring and the owner's
    2026-11-17 decision (empty `_schema` on clear) are superseded by D8;
    update the docstring and `docs/claude` page.
- **Tests:**
  - after a variant delete, lineage queries still show the deleted results'
    history;
  - load and node state treat them as absent;
  - restore brings the data back;
  - the guard refuses a delete on a lineage table even inside the allowance.

#### A10. Undo from the append-only tables (doc item 4, G5)

- **Depends on:** A3, A4 (and every table listed in `UNDOABLE_TABLES`).
- **Owns:** `scistack-gui/scistack_gui/stores/history.py` and its tests;
  `docs/claude/undo-redo.md`.
- **Today:**
  - photographs every `UNDOABLE_TABLES` table before and after each handler
    and diffs on the primary key;
  - writes back with `DELETE` / `INSERT OR REPLACE` (`_write_rows` ~1025);
  - upserts its own audit row (`_persist` ~446, `_canvas_change`).
- **Design:**
  - `history.recording` opens `duck.change(change_id)`, so every log row the
    handler appends carries the change id. No more before/after reads.
  - **Undo of change C:** for each key C touched, append the row version
    that was current just before C (or a tombstone, if the key didn't exist),
    under a new change id.
  - **Conflict:** a later change (a different change id) touched the same
    key; refuse and write nothing, as today.
  - **Redo:** re-append C's versions.
  - `_canvas_change` becomes an append-only event log (created / undone /
    redone).
  - File writes (`note_write`) are unchanged.
- **Tests:**
  - the existing undo/redo suite;
  - undo after a rekey;
  - conflict refusal;
  - undo time against today's (report both).

#### A11. Switch the guard on for good

- **Depends on:** A3–A10, B1, C1 (C1 also edits `connection.py`).
- **Owns:**
  - the wiring in `sciduckdb/src/sciduckdb/connection.py`: every method from
    A2 calls the check;
  - deleting the fixture and its uses;
  - a CI grep test for forbidden SQL in non-test source;
  - doc updates.
- **Steps:**
  1. Wire the check in.
  2. Run the full scidb, scistack-gui and sciduckdb suites, sharded by file,
     in parallel.
  3. Fix any stragglers in the owning module, or reopen its WP.
  4. Real-app check: create a project, build a canvas, move nodes, rename,
     undo and redo, run a step, delete a variant, export and import a bundle.
     Confirm no violation and that the log lines read well.
  5. Update `docs/claude/duckdb-owned-state.md`: "Enforcing the rule" is
     built, and the counts table becomes zero.

### Track B: rules DuckDB owns (doc Part 1)

#### B1. Location IDs from the database's counter (item 1)

- **Depends on:** A1 (for `_variable_groups`).
- **Owns:** `scidb/src/scidb/store/sciduck.py`, the `_schema` declaration in
  `store/tables.py`, and tests.
- **Today:** two "highest + 1" allocators (`sciduck.py` ~200 single, ~269
  batch). `_schema_id_seq` (`tables.py` ~261) exists but is unused.
- **Design:**
  - `schema_id INTEGER PRIMARY KEY DEFAULT nextval('_schema_id_seq')`;
  - a generated location-key column (each key `COALESCE`d to a sentinel) with
    a unique index. Plain `UNIQUE` treats `NULL`s as distinct, and
    `UNIQUE NULLS NOT DISTINCT` is a parse error;
  - get-or-create as `INSERT ... ON CONFLICT DO NOTHING RETURNING`, plus a
    select-back for rows that already existed. Gaps in the numbering are
    harmless;
  - also convert `remove_from_group` (`_variable_groups` delete, ~334) to log
    form.
- **Tests:**
  - single and batch allocation agree;
  - a duplicate location with a blank key gets one id;
  - concurrent-style interleaving in one process gives no duplicate.
- **Reference:** `docs/claude/schema-id-allocation.md` (the earlier
  duplicate-id bug).

#### B2. Lineage in one recursive query (item 2)

- **Depends on:** none.
- **Owns:** the level-by-level walks in `scidb/src/scidb/provenance/query.py`
  (about lines 456, 1062, 2475), `_DIST_INV` (~49), and tests.
- **Design:**
  - `WITH RECURSIVE ... USING KEY (node, min(depth))` (verified);
  - the per-edge classification (display selectors, PathInput and glue
    types, `MERGE_TYPE`, `SELECTION_TYPE`, constant namespacing by function
    name) becomes a SQL `CASE`;
  - put shared fragments such as `_DIST_INV` in a table macro;
  - in 2.0, `UNION` and `UNION ALL` behave differently in recursive CTEs;
    choose deliberately.
- **Tests:** an oracle test comparing the new query with the old Python walk
  on the existing fixtures, before deleting the old walk. Report timings for
  both.

#### B3. "Which result is current?" as a view (item 3)

- **Depends on:** B2, A5 (exclusion log), A9 (data-less records).
- **Owns:** `current_record_ids` in `provenance/query.py`, a new view in the
  file, and the MATLAB raw-SQL readers (`raw_sql.m`) that should use it.
- **Design:**
  - a plain view: no materialized views in 2.0, and a trigger-maintained
    cache would have to update its own rows (D1);
  - window functions or `QUALIFY` for "newest per group";
  - variant keys plus the four supersession rules: run-option families, the
    global run-option rule, renamed functions, hand saves replace;
  - the same "latest per key" pattern as §3.1.
- **Tests:** an oracle test of view against Python on the existing
  `current_record_ids` fixtures, then switch Python to read the view (one
  owner).

#### B4. Drop the rollback-listener caches (item 6)

- **Depends on:** C1 (the commit revision). Re-scoped by D14 after the
  first attempt measured the uncached reads as too slow (2026-12-07).
- **Owns:**
  - `DatabaseManager._forget_uncommitted_caches`
    (`scidb/src/scidb/store/database.py` ~855);
  - the schema-key kind caches in `store/db_schema_keys.py`;
  - `DuckConnection.add_rollback_listener` (`connection.py` ~416): only its
    removal, coordinated with A11.
- **Design (D14):**
  1. The kind caches (`_schema_key_numeric_cache`,
     `_schema_key_datetime_cache`) store the commit revision they were
     filled at, and refill when C1's current revision differs. Reading the
     revision must be cheap; time it and report the number.
  2. A rolled-back write never moves the revision, so the cache never
     shows uncommitted kinds. A write inside the open transaction must still
     be seen by the writer: clear the cache on this connection's own writes
     to schema-keyed tables, or on transaction begin (choose and explain).
  3. `_registered_types` stays as a name → class map. Today the listener
     also forgets a type whose registration was rolled back. Keep that
     safety without the listener. Record the revision R current at
     registration time, and treat the entry as **unconfirmed** until the
     current revision is greater than R. While it is unconfirmed, a save
     checks the table (about 2.3 ms). After a commit, that check succeeds
     and confirms the entry. After a rollback, the revision is still R, the
     check finds no row, and the type is registered again. The same rule
     covers kind-cache entries filled inside an open transaction. Add a test: a registration that was rolled back is
     re-registered on the next save.
  4. Remove `_forget_uncommitted_caches` and `add_rollback_listener` once
     nothing uses them.
- **Tests:** a rolled-back key-kind change isn't visible afterwards; an
  external commit that changes a key's kind is seen; a load of 10k rows
  takes the same time as before (report both).

#### B5. CHECK constraints and shared macros (item 7)

- **Depends on:** none.
- **Owns:** declarations in `store/tables.py` (CHECK clauses only), the
  `meta_select` / `meta_from` fragments in `store/db_load.py` (~91) becoming
  table macros, and tests.
- **Design:**
  - CHECKs such as "a `__constant__` record has no `schema_id`" refuse bad
    writes from MATLAB too;
  - optional: one-statement entity-plus-edges writes using a data-modifying
    CTE.
- **Never store** `variable_content_fingerprint`: `hash()` isn't stable
  across DuckDB versions.

#### B6. DuckDB 2.0 upgrade risks

- **Depends on:** none.
- **Owns:** small fixes wherever the audit finds them, plus
  `sciduckdb/pyproject.toml` (the comment).
- **Tasks:**
  1. **In 2.0, any error inside an explicit transaction aborts it**,
     including binder errors. Find code that catches an error from `execute`
     inside `duck.transaction(...)` and carries on. Fix each site: check
     first, or move the risky statement outside the transaction.
     - Don't use the global
       `default_transaction_invalidation_policy = 'SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'`
       fallback without asking.
     - Related page: `docs/claude/duckdb-transaction-safety.md`.
  2. Fix the comment that says 2.x writes "storage format 999"; it is storage
     version 69. Files made by 2.0 can't be opened by 1.x, including an old
     MATLAB-side DuckDB.
- **Tests:** a regression test for each fixed site.

### Track C: GUI ↔ backend bug classes (doc Part 2)

#### C1. G2: a commit log replaces the 1-second timing guess

- **Depends on:** none (uses an append-only insert; doesn't need A1).
- **Owns:**
  - sciduckdb's commit path in `connection.py` (`_commit`, plus autocommitted
    writes in `execute` / `insert_frame`): the commit-log insert only;
  - a new `_commit_log` declaration;
  - `extension/src/ownWrites.ts`, `extension/src/session.ts`
    (`onDbFileChanged`);
  - the GUI endpoint that reports the latest revision;
  - tests.
- **Design:**
  - Each committed write appends `(revision from a sequence, writer kind:
    gui / script / matlab, pid, at)`. Only transactions that executed a
    write; track a flag set by the write methods.
  - "Current revision" is the largest one.
  - The extension redraws when the revision moved and the writer isn't the
    extension's own server.
  - Delete `OWN_WRITE_WINDOW_MS`.
  - The "MATLAB holds the file" deferral stays until G1.
- **Logging:** every refresh decision logs the revision seen, the revision
  last drawn, and the writer.
- **Tests:**
  - a GUI write followed by an external write still refreshes;
  - a GUI write alone doesn't;
  - an autocommitted write is logged.

#### C2. G3: run "started" and "ended" rows

- **Depends on:** A6 (`provenance/save.py` is shared).
- **Owns:**
  - the `_run` start/end writes (today `_run` is inserted after the saves,
    `provenance/save.py` ~1615);
  - `scistack-gui/.../services/run_service.py` (`_active_runs`): read
    `docs/claude/grugbrain-principles.md` first;
  - `scistack-gui/.../matlab/run_watch.py`;
  - tests.
- **Design:**
  - Append a started row (run id, PID, start time) when a run begins, and an
    ended row (`finished` / `failed` / `cancelled`) at the end. Never update
    (D1).
  - Started with no ended row: running if the PID is alive, crashed if not.
  - Consumers: Runs console, node states, run report.
  - Full live visibility while MATLAB holds the file needs G1.
- **Tests:**
  - a crashed run reads as crashed;
  - a script run is visible while it runs, from a second read-only
    connection after it has written its start row.

#### C3. G4: one node-state calculation

- **Depends on:** none.
- **Owns:** `check_node_state` (`scidb/src/scidb/provenance/state.py` ~371),
  `step_status` / `needs_running` (`provenance/status.py` ~1115), and
  `scidb/tests/test_pipeline_status.py`.
- **Design:**
  1. Find where they genuinely differ (variants, PathInput-only steps; see
     `docs/claude/function-node-colour.md`) and time both.
  2. Make one the owner and derive the other from it.
  3. **Stop and report** before deleting either if they differ in meaning.

#### C4. G6: "What will Run do?" has one owner (the empty-plan bug)

- **Depends on:** none. **Do first.**
- **The bug** (from `scistack-debug.log`, 2026-12-07):
  - On a submodule, Run showed the plan dialog with zero steps.
  - `plan_pipeline` → `build_backend_pipeline` looked up each canvas
    function only in the **Python** registry (`registry.get_function`) and
    skipped every MATLAB function with a WARN. The scope compiled to 0
    steps, and the dialog disabled ▶ Run, so the MATLAB-capable run path was
    never reached.
- **Owns:**
  - `scistack-gui/scistack_gui/services/execution_service.py`:
    `_scope_function_node_ids` ~2495, `pipeline_has_matlab_steps` ~2540,
    `build_backend_pipeline` ~2565, `plan_pipeline` ~2855;
  - the other scope compilers: `services/matlab_command_service.py`
    `generate_matlab_pipeline_command` ~975, and `services/code_export_service.py`
    (~630);
  - `api/scopes.py` `_get_pipeline_plan` ~254;
  - `frontend/src/components/PipelineRunController.tsx` (`PlanPreviewDialog`);
  - tests.
- **Design:**
  - One owner, `resolve_function(name) -> (language, function-or-None,
    reason)`, that asks both the Python and the MATLAB registries
    (`project/registry.py` ~1427 and `matlab/registry.py`). Every scope
    compiler uses it.
  - The plan returns **every** canvas step, with its language, plus skipped
    steps with a reason ("not found in either registry", "load error: ...").
    Nothing is dropped silently.
  - The dialog lists MATLAB steps and skipped steps.
  - Run is enabled when any step is runnable. The run path stays as it is;
    `start_pipeline_run` already dispatches MATLAB.
- **Logging:** one plan summary line: scope, total steps, python / matlab /
  skipped counts, and the skip reasons.
- **Tests:**
  - an all-MATLAB scope gives a non-empty plan;
  - for a mixed scope, the plan's steps equal the steps the run executes;
  - a function missing from both registries is listed with its reason, not
    dropped.

#### C5. G6 phase 2: function catalog and plan as rows (later)

- **Depends on:** C4, C1, C2.
- **Design:**
  - **Function catalog:** discovery writes an append-only `_function_catalog`
    (name, language `CHECK IN ('python','matlab')`, source path, load
    error). The in-memory registries keep only callables, as working copies
    of the catalog.
    - A table macro `plan_steps(pipeline_id)` `LEFT JOIN`s canvas steps to
      the catalog, so a missing function is a row with a reason.
    - A recursive CTE over `_pipeline_uses` gives the submodule closure
      (today `_closure_pipeline_ids` in Python).
  - **Plan as rows:** the preview writes a plan (plan id, revision from C1,
    one row per step: language or skip reason, with a CHECK that one of them
    is set).
    - ▶ Run executes by plan id; C2's run row records the plan id.
    - If the revision moved since the preview, Run says "the canvas changed;
      preview again".
    - The MATLAB command generator, code export and the run report read the
      plan rows.
- **Limits:** canvas membership and per-step targets
  (`derive_target_for_node`) stay in Python; only their result is stored.

#### C6. G1: Quack server-mode spike (research only)

- **Depends on:** none. **Needs network access** to `extensions.duckdb.org`,
  which the assistant's sandbox couldn't reach on 2026-12-07.
- **Owns:** a findings page only, `docs/claude/quack-spike.md`. No production
  code.
- **Questions to answer:**
  1. Can the GUI backend `quack_serve` the project file while MATLAB
     (through `py.scidb`) and a terminal script connect with
     `ATTACH 'quack:...'`?
  2. Write throughput for a large `for_each` save over the connection.
  3. Behaviour when the server dies mid-write.
  4. Windows.
- **If it works, it could retire:**
  - the per-request open/close and connection policy (`runtime/db.py`);
  - lock-error text parsing and retry;
  - `external_db_access` and the sidecar hand-off;
  - refresh deferral during MATLAB runs;
  - the lock-holder PID probe.

---

## 5. Shared files: who edits what

| File | Packages | Rule |
|---|---|---|
| `sciduckdb/src/sciduckdb/connection.py` | A1 (`change()`), A6 (remove `bulk_update`), C1 (commit log), B4 (remove listener), A11 (wiring) | Merge in that order; A11 last |
| `scidb/src/scidb/store/tables.py` | A1 (TableDecl option), A3–A9 / B1 / C1 / C2 (their own declarations), B5 (CHECKs) | Edit only your own tables' declarations; rebase before merge |
| `scidb/src/scidb/provenance/query.py` | B2 (walks, `_DIST_INV`), B3 (`current_record_ids`), A5 / A9 (reader edits) | B2 before B3; A5 / A9 keep reader edits minimal |
| `scidb/src/scidb/provenance/save.py` | A6 (PathInput spec), C2 (`_run` rows) | A6 before C2 |
| `stores/history.py` `UNDOABLE_TABLES` lists in each store | A3, A4 keep the lists; A10 changes how they're used | A10 after A3, A4 |

---

## 6. Open decisions (each blocks only the named package)

| # | Question | Blocks | Proposal |
|---|---|---|---|
| Q1 | ~~Linear schema-key changes?~~ | | **Answered: D12** |
| Q2 | ~~What does Clear data remove?~~ | | **Answered: D8** |
| Q3 | ~~How does a kept record with deleted data appear?~~ | | **Answered: D9** |
| Q4 | ~~Robust import into a new project?~~ | | **Answered: D13** |
| Q5 | ~~Refuse dropping tables?~~ | | **Answered: D11** |
| Q6 | ~~Keep the rollback listener for the caches?~~ | | **Answered: D14** |

---

## 7. Not in scope (stays in Python)

- Content hashing and the per-batch invocation-id memos (`inv_cache` in
  `provenance/save.py`, `inv_id_cache` in `run/foreach_save.py`); the ids
  come from scicanonicalhash.
- Filesystem caches (`_discovery_cache` in `provenance/state.py`, the
  entities cache in `project/entities.py`).
- Re-entrant transactions in `DuckConnection.transaction`: no savepoints in
  2.0.
- Canvas membership and step-target derivation (C5 limits).
- Cascade-delete triggers (doc item 5): moot under D2.

---

## 8. Verified DuckDB 2.0.1 facts (don't re-probe; re-check after 2.1)

| Fact | Result |
|---|---|
| `AFTER INSERT` statement trigger + `ON CONFLICT DO NOTHING` | Works; `NEW TABLE` holds only the inserted rows |
| Any `UPDATE`/`DELETE` trigger + `ON CONFLICT` | Fails: `MERGE INTO is not supported on tables with triggers` |
| INSERT trigger with `NEW TABLE` + `DO UPDATE` / `INSERT OR REPLACE` | Fails |
| `INSERT ... SELECT ... WHERE NOT EXISTS` with a DELETE trigger | Works; needs `DISTINCT` for in-batch duplicates; about as fast as `ON CONFLICT` (0.12 s vs 0.15 s, 200k into 1M) |
| Plain duplicate `INSERT` inside a transaction | Constraint error, and the transaction is aborted |
| Any error inside an explicit transaction | Aborts it (new in 2.0) |
| `AFTER UPDATE` trigger calling `error()` | Refuses the update; but the trigger breaks `ON CONFLICT` on that table |
| `duckdb.extract_statements(sql)[0].type` | `UPDATE` and `DELETE` (TRUNCATE parses as DELETE); upsert reads as `INSERT`; data-modifying CTE as `SELECT` |
| `json_serialize_sql` | SELECT only |
| Primary key columns | Become `NOT NULL` |
| Plain `UNIQUE` with NULLs | NULLs are distinct |
| `UNIQUE NULLS NOT DISTINCT`, `ON DELETE CASCADE`, `SAVEPOINT` | Parse errors |
| Unique index on a generated `COALESCE` column | Works |
| Sequence default + `ON CONFLICT DO NOTHING RETURNING` | Works (gaps) |
| Recursive CTE `USING KEY` | Works |
| Table macros, data-modifying CTEs | Work |
| Deferred PK / UNIQUE | New; can't be an `ON CONFLICT` target |
| Materialized views | Not in 2.0 |
| Log table + `QUALIFY row_number()` view (§3.1) | Works; writes to the view fail loudly; about 23 ms over 200k log rows |
| Trigger referencing a `TEMP` table | Refused (different catalog) |
| Quack | Untested (extension download blocked) |

Probe scripts from the analysis (session scratchpad, may be gone):
`probe.py`, `probe3.py`, `probe4.py`, `probe5.py`. Re-run a fact with a
throwaway `duckdb.connect()` in `/workspace/.venv-linux/bin/python`.

---

## 9. Done when

- A11 has merged: the guard is wired into every SQL-running
  `DuckConnection` method, and the full suites pass.
- The forbidden-SQL grep test finds nothing outside the A9 data-delete sites.
- C4 has merged: a submodule's plan lists its MATLAB steps.
- Every package has added its tests and logging, and its `docs/claude` page
  is updated.
- `docs/claude/duckdb-owned-state.md` is updated to say what was built.
