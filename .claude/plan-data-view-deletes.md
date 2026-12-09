# Plan: two deletes in the Data popup (2026-12-08)

User ask: (1) delete one variant's data from the Data popup; (2) delete a
schema-key combination (a location) across every variable, "almost as though
it had never existed" (use case: a PathInput key not ticked "numeric", so
`subject=01` and `subject=1` both exist).

## 1. Delete one variant (GUI only)

The popup's variant picker already carries `card_id`s, and the existing RPCs
`delete_variant_plan` / `delete_variant` already take `card_id` (the Variants
popup's per-card delete). Add a **Delete V<n>…** button beside the picker when
one card is selected: dry run → confirm (records + downstream) → reason →
delete → picker resets to scidb's default. Undoable (trash, one Ctrl Z).

## 2. Delete a location everywhere (scidb + GUI)

**scidb (`store/variant_delete.py`)**: new target kind
`{"location": {key: stored text}}`: every record whose `_schema` row has those
key values (deeper rows included), plus the usual downstream closure. Values
match the stored VARCHAR text exactly (no numeric canonicalisation, because the
point is to remove a wrong spelling). `—` (unrecorded) matches NULL; `(all)`
is a wildcard. An empty location is refused (that is a clear).

**"As though it never existed"**: the data delete alone leaves the `_schema`
rows (append-only, lineage kept), and before any clear every `_schema` row is
a live location, so the row would come back as "missing". New append-only
marker table `_location_removal (tombstone_id, schema_id, removed_at)`, bundled
with history, written by the delete for every `_schema` row the location
matches. One owner of the rule: `deleted_records.live_locations_sql` becomes

    has data at the location  OR  (never cleared AND not removed)

so `distinct_schema_values/combinations` (for_each `[]`, expected locations,
Data view rows, level lists) forget it. Undo (restore) brings the data back,
so the location is live again; redo keeps the old marker rows.

Not changed (documented): key-type impact checks still read every stored
value; exclusions at the location still show their row.

**GUI**: `DeletePlanRequest` gains `location: dict` (variable optional); one
target-building owner `_delete_targets`. CellPane gets
**Delete <location> everywhere…** using the row's full path.

One owner for confirm text across the three popup deletes:
`dataView.ts deletePlanText`.

## Tests / logs

- `scidb/tests/test_delete_location.py`: seeds two spellings, deletes one;
  records gone, downstream gone, `distinct_schema_values` forgets it,
  `data_view` rows forget it, restore brings it back, empty location refused.
- `test_table_registry` classification gains `_location_removal`.
- `dataView.test.ts`: `deletePlanText`.
- Logs: `delete_plan: location {...} -> N schema row(s), M record(s)`;
  `[deleted_records] location removal: tombstone … N schema row(s)`;
  `[locations] … removed locations hidden` debug.
