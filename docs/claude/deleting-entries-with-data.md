# Deleting entries that have data behind them

*Written 2026-11-19 for GitHub #26. Plan: `.claude/plan-delete-entries-with-data.md`.
Built 2026-11-19 (all six stages); pytest pending.*

## Why "delete" used to be impossible for anything that had run

The GUI shows an entry from **two sources**: what source declares now, and what
DB history says has run. Removing only the declaration leaves the history half
standing, so the entry stays on screen.

| Entry | Declared side | History side | What a source-only delete left behind |
|---|---|---|---|
| Parameter value | `scidb.Parameter(...)` args (`update_parameter`) | `_constant` records on `_invocation_input` edges, keyed by `parameter.parameter_node_name` | a grey `history` row with no × (`ParameterSettingsPanel.tsx`) |
| Variable / Parameter / PathInput entity | entities file (`remove_declaration`) | records of the type / bound inputs | palette Delete refused while on any canvas, and a node drawn only from history counts as placed (`entity_delete_service`) |
| Function | `.py` / `.m` / GUI-owned file | `_invocation` rows with `function_name` | a history node on the canvas; removing it from the canvas only hides it |
| Submodule | `_pipeline*` rows | none (records belong to functions) | the ✕ hid the pipeline (`delete_pipeline`) |
| Old code version / run-option set | — | variant cards | already deletable per card in the Variants popup |

Unchecking a Parameter value on the canvas is hiding, not deleting. Don't
confuse the two.

## The rule (user, 2026-11-19)

- **Where:** right-click a sidebar palette item, then pick the red **Delete…**.
  This is the only Delete for entities; the hover 🗑 and the Submodule ✕ are gone
  (`EditTab.tsx` `PaletteMenu`, `DeleteEntityDialog.tsx`, pure text in `deletePlan.ts`).
- **What:** a dry run, then a confirmation, then the deletion.
  - It deletes the entity's data **and everything downstream of it**, plus its
    declaration and its canvas nodes.
  - Being placed on a canvas never blocks it. Placements are listed, and their
    nodes are removed.
- **There's one behaviour:** no "keep the data" variant.
- **Parameter:** per-value checkboxes. All ticked deletes the whole Parameter;
  a subset deletes only those values.
- **Function:**
  - deletes its outputs plus everything downstream;
  - deletes its file only when the GUI created it (functions_dir, glue);
  - user `.py` / `.m` / library code is never touched, so the function stays in the palette.
- **Submodule:** removes its placements (`scope_service.remove_pipeline_use`)
  and hides the pipeline (`hide_pipeline`, the store's user-facing removal; it
  refuses the last visible pipeline, so the plan blocks that). **No data**,
  because records belong to functions.
- **Refusals come first.** A recording keeps nothing when its handler raises,
  and rows written before the raise stay. So the plan finds every refusal
  (stale entities file, library-locked canvas, last pipeline) and the execute
  re-plans and checks the fingerprint. After the data delete, a failing step
  goes into `warnings` and the call still returns, so Ctrl Z can undo it all.
- **Reason** defaults to `deleted from sidebar: <kind> <name>[=values]`, and
  can be edited in the dialog. It goes on the tombstone.

## Ownership (NOTE 4)

| Concept | Owner |
|---|---|
| Which records a target means, and the downstream closure | scidb `store/variant_delete._seed_records` + `_downstream` (`delete_plan`) |
| Executing the delete atomically, the fingerprint check, the tombstone | scidb `store/variant_delete.delete_variant` |
| Trash files, state, purge | scidb `store/trash` |
| Restore / redo and their preconditions | scidb `store/variant_delete` (`restore_deleted`, `delete_again`, `restore_conflicts`, `redo_conflicts`) |
| Which values a Parameter ran with | scidb `variant_delete.parameter_values` (the same edge rule as the target) |
| The sidebar Delete (plan, execute, order) | `scistack_gui/services/entity_delete_service` (RPCs `delete_entity_plan`, `delete_entity`) |
| Declaration edits | `target_file_service` (`remove_declaration`, `update_parameter`) |
| "Where is it placed" | `entity_delete_service.entity_placements` (the resolved graph) |
| Undo of GUI state and files | `scistack_gui/history` (row diff of `UNDOABLE_TABLES`, `note_write`) |
| Undo of data | `stores/history` `note_trash` + `ChangeRecord.trash`, which call scidb restore / redo |

The Variants popup (`variant_cards_service._delete_targets`) and the sidebar
Delete both go through the one scidb `delete_plan`.

## Undo: a trash, not a hard delete (user 2026-11-19)

This amends `undo-redo.md`'s "data is never undoable".

- **Files, not mirror tables.**
  - `delete_variant` saves each row it's about to delete as Parquet in
    `<db>.trash/<tombstone_id>/NN_CCC__<table>.parquet`.
  - This happens inside the delete's transaction, right before each
    `_delete_in`. Each step saves after the earlier steps have deleted, so
    every row lands in exactly one file.
  - Why files:
    - The table registry forbids undeclared tables.
    - A mirror per `<Type>_data` would be a second owner of each column list.
    - Parquet keeps the column types.
    - Purging frees disk space.
  - Since 2026-12-07 (plan-duckdb-owned-state WP A9) the files hold only
    data: the `<Type>_data` rows and the `_record_save` rows. Lineage is
    never deleted, so it is never trashed (see "Lineage is kept" below).
- **State:** the current `_trash` row per tombstone (`trashed` / `restored` /
  `purged`). `_trash` is append-only since 2026-12-07: a log `_trash__log`
  behind the view `_trash`; a state change appends a row.
  - It also holds the record / invocation / run ids, the released pins and the
    plan fingerprint.
  - `Tombstone.trash_state` reads it. `None` means a hard delete: a clear, a
    `:memory:` database, or a delete made before this change.
- **Restore** (`variant_delete.restore_deleted`) runs `INSERT ... BY NAME` from
  the files in one transaction, then re-pins the released pins.
  - It is refused (`trash.TrashConflict`, nothing written) when:
    - a file is missing or a table is gone;
    - the variable was saved again with other columns or types since
      (`_shape_conflict`, 2026-12-16; variable-column-set.md);
    - a record has data again (a re-run saved it: it has a `_record_save` row);
    - a clear ran since the delete (records saved before a clear stay gone, D8).
- **Redo** (`delete_again`) re-plans with a `record_ids` target and requires the
  original fingerprint. A record computed from the restored data since then
  makes the redo refuse rather than delete something unplanned. It reuses the
  tombstone.
- **Purge:** `trash.purge_trash` (`scidb purge-trash --yes`).
  `trash.sweep_orphans` removes folders with no `trashed` row: left by a crash
  mid-delete. (Before 2026-12-07 `clear_data` emptied `_trash` too; it keeps it now.)
- **Failure:** a delete that rolls back removes its folder (`TrashWriter.discard`).
- **Ctrl Z.** One Delete is one undoable handler call, so one Ctrl Z step.
  - The service calls `history.note_trash(tombstone_id)` after the scidb delete;
    the change record carries the ids (persisted in `_canvas_change`).
  - Undo checks row, file AND `restore_conflicts` first (nothing written on any
    conflict), writes rows and files, then restores the data last; if that
    fails the rows and files are put back.
  - Redo is the mirror, with `redo_conflicts` / `delete_again`.
  - A record that ages out of the 500-entry window purges its trash
    (`history._purge_aged_out`).
  - The Variants popup's delete is undoable the same way (2026-11-19).

## Lineage is kept; only data is deleted (2026-12-07)

Plan `.claude/plan-duckdb-owned-state.md`, decisions D1, D2, D8 and D9, WP A9.
The database is append-only; its one exception is deleting variables' data.

**What a variant delete or a clear deletes:** the `<Type>_data` rows and the
`_record_save` save events of the records, nothing else
(`deleted_records.data_tables`). Both run inside
`duck.allow_data_delete(reason, tables)`, which names exactly those tables, so
the append-only guard refuses a delete on any lineage table.

**What stays:** `_record`, `_invocation*`, `_run*`, `_constant`,
`_function_source`, `_schema`, tombstones, pins, the trash state.

**"Record kept, data gone".** Owner: `scidb/store/deleted_records.py`.

- A variable record has data exactly when it has a save event
  (`has_data_sql`). `_record_save` is classified as data where it is declared:
  its bundle section is `data`.
- Load, the skip gate, `current_record_ids` and variant cards already start
  from `_record_save`, so a record whose data is gone is absent there with no
  change.
- Readers that start from `_record` or the graph ask `has_data_sql`:
  - node completeness (`present_invocation_schema_pairs`; otherwise a deleted
    result would leave its node green);
  - `emptiness.variable_record_counts`;
  - `_any_records_exist`, so a load after a clear says "no saved records";
  - `expectation._variable_locations` / `_rare_values`, so a location whose
    records were all deleted is not "present" (2026-12-08).
  - a PathInput loader's **expected** set (`realized_inputless_invocations`,
    and through it `realized_inputless_schema_ids`), so a location the loader
    wrote before a clear or delete is no longer expected (2026-12-08). Before
    this, "expected" read every location ever written and "present" only those
    with data. Trial "001" was saved before `trial` was declared numeric, then
    cleared, then re-run at "1", so `loadXSENSOneFile` stayed red forever. A
    deleted output whose file is still on disk is reported missing by
    `state._discovery_gate`. Test: `scidb/tests/test_cleared_loader_state.py`.
- `for_each` input loading: a variable with no records with data loads as an
  empty table *with* the schema-key columns
  (`foreach_load._keyed_if_no_records`). A frame with no columns at all
  reads to scifor as a constant, so before 2026-12-08 a cleared, deleted or
  never-saved input reached `fn` as an empty array at every location and the
  empty result was saved.
- `emptiness.is_empty` still counts kept records. They still name their
  locations and keys (`key_usage`), so a cleared dataset's existing keys
  stay fixed.
- Lineage views say why: `TraceNode.deleted` (`Inspector.trace`) reads
  `deleted_on_batch`, which gives "deleted on <date> (<reason>)" from the
  newest tombstone that applies. A clear's tombstone applies to every record.

**The cleared marker (D8).** `clear_data` appends one `_data_clear` row (`seq`
from `_append_seq`, `cleared_at` in naive UTC). It is the one owner of
"cleared". Readers:

- `outcomes.latest_outcomes`: run outcomes before it are history, not status;
- `status._resolve_step`: the last run counts only after it;
- `variant_delete._restore_conflicts`: a delete made before it cannot be
  restored;
- `live_locations_sql` (D16): which locations count.

**A clear no longer empties `_schema`** (D8 supersedes the 2026-11-17
decision), but after a clear a location counts only if something was saved
there since (D16, 2026-12-08): `DatabaseManager.distinct_schema_values` /
`distinct_schema_combinations` apply `deleted_records.live_locations_sql`, so
`for_each(key=[])`, expected locations and the GUI's level lists forget the
old key values, as they did when `_schema` was emptied. Key-type checks read
`SciDuck.distinct_schema_values` (every stored value) instead. Never cleared:
no change.

```mermaid
flowchart LR
    D["delete / clear"] -->|allow_data_delete| T["Type_data rows<br/>_record_save rows"]
    D -.->|kept| L["_record, _invocation*, _run*,<br/>_constant, _schema"]
    C["clear"] --> M["_data_clear marker<br/>(seq from _append_seq)"]
    M --> S["outcomes / status / restore<br/>ignore what came before"]
```

## Data popup deletes: a variant, a location everywhere (2026-12-08)

Plan `.claude/plan-data-view-deletes.md`. All three popup deletes (cell,
variant, location) run one flow, `DataViewPopup.planAndDelete`: dry run,
confirm text from `dataView.ts deletePlanText`, reason, delete with the
fingerprint. All go through the existing `delete_variant_plan` /
`delete_variant` RPCs, so all are one Ctrl Z.

- **Delete V<n>…** (beside the variant picker, focused on one variable): the
  shown card whole, every location. Target `{"variable", "card_id"}`; nothing
  new below the GUI.
- **Delete <location> everywhere…** (cell pane): the ROW's full path, across
  every variable. For a wrong key spelling, e.g. `subject=01` beside
  `subject=1` when the key was not ticked numeric.
  - scidb target `{"location": {key: stored text}}`, resolved by
    `variant_delete.location_schema_ids`: exact VARCHAR match (no numeric
    canonicalisation, on purpose), deeper rows included, `—` = NULL,
    `(all)` = any; a location naming no key is refused (that is a clear).
  - The data delete alone would leave the `_schema` rows counting as
    locations (before any clear every row counts), so the row would come back
    as "missing". The delete also writes `_location_removal` rows
    (`deleted_records.write_location_removal`, the one writer; table in
    `tables.py`, bundled with history, no `seq`).
  - The one rule, `deleted_records.live_locations_sql`, is now
    `has data at the location OR (never cleared AND not removed)`; `None`
    (every row counts, zero cost) when never cleared and nothing removed.
  - Undo restores the data, so the location is live again; redo keeps the
    first delete's markers. Saving there again brings it back.
  - GUI: `DeletePlanRequest.location` (variable optional); the plan reply
    adds `removed_location_count`.
  - Tests: `scidb/tests/test_delete_location.py`,
    `scistack-gui/tests/test_variants_popup_service.py::TestDeleteLocationEverywhere`,
    `dataView.test.ts` ("deletePlanText…").
  - Logs: `delete_plan: location {...} -> N schema row(s), M record(s)`,
    `[deleted_records] location removal: tombstone=… N schema row(s)`,
    `[variants] delete targets: …`, GUI console `[DataView] delete plan …`.

Not covered: key-type impact checks (`schema_types`) still read every stored
value, so declaring a key numeric after removing `"01"` still asks to confirm
the re-spelling; an exclusion at a removed location still shows its row; a
removed location whose data is re-saved and then deleted per cell stays
removed.

## Known gaps

- A Parameter target matches plain constant edges only. A value that reaches a
  function through constant-fed glue binds a `__constant_glue__` record and is
  not found.
- Trash files stay on this machine; a bundle does not carry them.
- `clear_data` is still a hard delete (its own `--backup` is the undo).
- Only `Inspector.trace` shows "deleted on <date>" so far. The other history
  views (run reports, `upstream_provenance`, the GUI panels) show a deleted
  record without that note.
- `_data_clear` travels in no bundle. An imported project does not know about
  an earlier clear.
- The clear's GUI-canvas refusal is still in place. It was needed because a
  clear used to delete history; it no longer does.
