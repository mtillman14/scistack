# Plan: Data popup cleanup (2026-12-02)

Files: `scidb/src/scidb/provenance/data_view.py`,
`scistack-gui/frontend/src/components/DataView/{DataViewPopup.tsx,dataView.ts,dataView.test.ts}`,
tests in `scidb/tests` + `scistack-gui/tests/test_step_status_service.py`,
`docs/claude/pipeline-status.md`.

## Findings

- **"any data" column** carries no information: rows are *built from*
  `any_data` (every location with anything saved), so every row shows the same
  grey ●. Footer = count of rows.
- **Sidebar Data card** already opens the popup with `variables=[name]`, so
  only that column is shown, but rows are still every location in the
  database (any variable). (Card opens on single click; double click opens it
  twice, harmlessly.)
- **"planned"** in the footer is `counted` = the locations scidb's
  `status.planned_locations` says the step should produce for this variable
  (from its inputs' locations), minus excluded ones. It is per variable, not
  "exists for any variable".
- **"Where did my subjects go?"** is `_dropoff`: distinct values of the first
  schema key with data, column to column. Only the popup consumes it.

## Changes

1. **Remove "any data" column** (header, cells, footer cell).
2. **Rows owned by scidb.** `data_view` returns `locations` (replaces
   `any_data`): every saved location when showing all variables; otherwise
   the union of the shown columns' cell locations. One rule, one owner. The
   GUI's `buildRows` consumes it unchanged.
3. **Focus / back.** Popup keeps `variables` as local state seeded from the
   request. When set: a "◂ All variables" button top-left clears it (reload).
   In the all-variables view, clicking a column header focuses that variable.
4. **Collapse all** next to Expand all.
5. **Footer label** "present / planned" → chosen term (see question), with a
   per-cell tooltip "12 of 15 expected locations have X saved".
6. **Remove the drop-off strip** in the GUI and `_dropoff`/`dropoff`/
   `dropOffText` + their tests (no other consumer).

## Logging / tests

- `[data_view] … N row location(s) (all|focused on [...])` INFO.
- `[DataView] focus <var>` / `back to all variables` console.info.
- pytest: `data_view(variables=[X])["locations"]` ⊆ X's cell keys; all-variables
  equals the saved locations. Node test for unchanged `buildRows`.
