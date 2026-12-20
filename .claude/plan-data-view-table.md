# Plan: the one-variable Data view as a table of values

*Approved 2026-12-20: D1 A, D2 A, D3 A. Status: IMPLEMENTED 2026-12-20 (all three stages).*

## The request

When the ▦ Data view shows **one** variable, you want to see its **values** in a flat table, like
a DBeaver result grid, instead of a tree of status symbols you expand and collapse. Each row's
status (present, failed, missing…) shows as colour. You want to sort, search, and filter with
`where=`. In practice this merges the Data view and the separate Data preview popup
for that case.

Scope calls:
- The **every-variable** view keeps its tree. Its roll-up (trial → subject) is what makes it
  useful across variables.
- `where=` filtering is built now (D2 = A, your answer), as structured filter rows like a
  function node's Filters section, not a typed expression.
- The Data preview popup stays for its other entry points: canvas input ports, Merge settings,
  the run report.

## What you will see (before → after)

Before: open ▦ Data on `KneeAngle` (focus it). You see a tree: `subject 01 ▸`. Expand it and each
`trial` row shows one symbol (✓ / ✗ / ∅) in a column headed "status". To see a value: click the
symbol, click **Preview…**, then read the second popup (first 50 rows).

After: the same view shows a table:

```
status                     | subject | trial | knee              | side
✓ present                  | 01      | 1     | float[1200]       | L
✓ present                  | 01      | 2     | float[1180] 3 NaN | L
✗ failed: ValueError: …    | 01      | 3     |                   |
∅ missing                  | 02      | 1     |                   |
```

"The shown variant" means the variant picked in the view's variant picker, which works as it
does today (the current variant, or every variant pooled). Excluded locations stay hidden until
you tick their chip, as now.

- **Rows.** One row per data row of the shown variant. A table-valued variable with 10 rows per
  trial gives 10 rows per trial, as in DBeaver. A location with no data (missing, not run,
  failed, excluded) still gets **one** row: empty values, plus its status text.
- **Status.** A coloured left edge and the existing symbol. The colours are the view's existing
  `STATE_COLOR`, so they don't change.
- **Array cells** show their shape and NaN count (`float[1200] 3 NaN`), not the clipped text of
  the array (`[1.2 3.4 …`) that the preview shows today.
- **Column headers.** Hover a header for its stored type, its loaded types, its blank count and
  its NaN/constant counts (what the Preview popup shows today). Click a header to sort; click
  again to reverse the order. Numbers sort as numbers.
- **Search box.** Plain text, case-insensitive, matched against every cell's text.
- **The state chips** (the legend row) filter the rows, as they do now.
- **Filter rows (where=).** A "+ Filter" button adds a row `variable / column / op / value`,
  the same row a function node's Filters section has. Example: `Age > 80` keeps KneeAngle rows
  of subjects older than 80; `KneeAngle[side] == L` keeps left-side rows. Several rows mean AND,
  as on a node. A line under the filters reads "Age > 80: 12 locations pass, 30 fail, 2 no
  value". Rows whose location has no verdict (no data there, or the filter's variable has no
  value) are hidden while a filter is on, and counted in that line.
- **Clicking a row** opens the existing side panel (made by, Exclude, Delete, Plot…).
  **Preview…** is gone from that panel in this view, because the table already shows the
  values.
- **Too many rows.** Past the row cap (D1), a line reads "First 5,000 of 23,410 rows. Sort and
  search cover these rows only."

## With the error-surfacing work (`.claude/plan-setup-blame-and-received.md`, uncommitted)

- **Setup labels: included, no change needed.** A failed row's status text is
  `Outcome.describe()` (`scidb/provenance/outcomes.py`). It words the stored `blame` with
  `scistacklog.journal.blame_headline`, the same owner the run console uses. When that plan
  labels a failure as setup, the table's row reads "… failed here when run on …: Problem with
  your setup or data: Column(s) ['heel_strike'] not found…" with no code here.
- **"It received: …": not shown here.** That plan puts `received` on the run's failure record
  (`ComboFailure`), but the `_outcome` table the Data view reads stores only blame, probable
  and reason. Showing it in the table needs a `received` column on `_outcome` (a table change
  in the other plan's area). Not in this plan; a follow-up if you want it.
- **The status cell clips long text** (about 80 characters) and shows the full sentence on hover
  and in the side panel, so a long setup message doesn't widen the table.
- **No file overlap.** That work touches scifor, `scidb/run`, scistacklog and the run-failure
  views. This plan touches `scidb/provenance/data_view.py`, `scidb/inspect/preview.py`, the
  Data view files, `api/schema.py` / `api/variables.py` and `FunctionSettingsPanel.tsx`.
- **Bundle rebuild order.** Both change `frontend/`, and the bundle must be built from committed
  source. Commit the error-surfacing work first (or together), then rebuild once.

## Owners (one each)

- **A row's status, and which variant is shown:** `scidb.provenance.status.location_status`
  (through `data_view._variant_choice`). This doesn't change.
- **Which status cell a record belongs to:** today a loop inside `data_view._column`. It moves to
  `data_view._record_cells(vs, keys)`, used by both `_column` and the new table, so the two can't
  disagree.
- **Loading values, and the text of a cell:** `scidb.inspect.preview`. The load splits out into
  `_load_frame`, and `_json_cell` gains the array summary through `scicanonicalhash._cells.classify`.
  The Preview popup gets the same text.
- **Joining values to status:** a new function, `scidb.provenance.data_view.focused_table(db, vs)`.
  It joins on `__record_id` → cell. That join also keeps only the shown variant's rows, so
  "Some locations hold more than one variant" can't happen here.
- **Sort, search, state filter:** small pure functions in `dataView.ts`, which already owns row
  and filter rules. The popup only calls them.

## Stages

1. **scidb: the table reply** (scidb layer).
   - Split `preview.data_preview` into `_load_frame` + build. Behaviour is unchanged.
   - Teach `_json_cell` the array summary.
   - Factor out `data_view._record_cells`.
   - Add `focused_table(db, vs, schema_keys, limit=TABLE_ROW_LIMIT)`. It returns `columns`
     (ColumnPreview list), `rows` (`{location_key, state, glyph, detail, values}`), `n_rows`, and
     `truncated`.
   - When focused on one variable, `data_view()` adds `table` to its reply. That is a new field
     on the existing handler; there is no new endpoint.
   - Test: targeted pytest on the files listed under Tests.
2. **GUI: render the table** (GUI layer).
   - When `reply.table` is present, `DataViewPopup` renders a flat `<table data-testid="data-view-table">`
     instead of the tree.
   - Add `sortTableRows`, `searchTableRows` and `filterTableRows` to `dataView.ts`, with vitest
     coverage.
   - Clicking a row opens `CellPane`, without Preview…, in this view.
   - Hide Expand all / Collapse all in this view.
   - Rebuild the bundle.
3. **where= filter rows** (scidb + GUI; D2 = A).
   - scidb: `focused_table(..., where=[filter dicts])` runs `scidb.model.filters.filter_report`,
     which already owns pass / fail / no value per location, and keeps rows whose location passes
     every filter. It runs **before** the row cap, so filtering finds rows past the first 5,000.
     It returns the counts per filter, worded by `filter_label`.
   - Request: `DataViewQuery` gains `where: list[dict] | None`, validated by `filter_parts`
     (op in `FILTER_OPS`, variable known). A bad row returns its error text and is shown under the
     row; it never silently becomes "no filter".
   - GUI: move `WhereFilterRow` out of `FunctionSettingsPanel.tsx` into
     `components/WhereFilter/WhereFilterRow.tsx`, with a generic `resetKey` in place of `nodeId`.
     The node's Filters section and the Data view both use it: one filter editor.
   - The filters live in the popup's state only (not saved), and changing one refetches the view.

## Logging

- `[data_view] table KneeAngle: 412 record(s) → 4,920 row(s) (+38 rows without data), 0 dropped
  (other variants), truncated=False` plus `Log.timings` for `location_status`, the load and the
  join. If a row disappears, this line says whether the join dropped it.
- `[preview] …` already logs; add the load's elapsed time.
- `[where_check] target=KneeAngle locations=44 filters={...}` already logs from `filter_report`;
  add `[data_view] table where: 2 filter(s) → 12 of 44 location(s) kept`.
- GUI: `[DataView] table: sort=knee desc search="nan" states=failed,missing → 12 of 4,958 row(s)`,
  next to the existing `[DataView] filter:` line.

## Tests (targeted)

- `scidb/tests/test_data_view_dataset_level.py` (or a new `scidb/tests/test_data_view_table.py`, real
  DuckDB):
  - a scalar variable: one row per location; failed and missing locations appear as rows without
    values;
  - a table-valued variable: N rows per location, each carrying its location's state;
  - two variants: only the shown variant's rows; pooled shows both;
  - an array cell's text is `float[n] k NaN`;
  - `truncated` past the limit;
  - a where= filter keeps only passing locations, applies before the cap, and a bad op raises
    the `filter_parts` error.
- `scidb/tests/test_data_preview.py`: preview rows still match (the `_load_frame` split), plus the
  new array text.
- `scidb/tests/test_pipeline_status.py::TestDataViewVariants`: still passes after the
  `_record_cells` factoring.
- `scistack-gui/tests/test_step_status_service.py`: the `view` reply carries `table` only when
  focused on one variable.
- `dataView.test.ts`: sort (numeric-aware, blanks last), search, state filter.
- Existing node-filter coverage still passes after `WhereFilterRow` moves:
  `context/nodeDrafts.test.ts`, `scidb/tests` for `filter_report` (find with
  `grep -rl filter_report scidb/tests`).

## CI tripwires

- Bundle freshness (`test_bundle_freshness.py`): rebuild and commit `static/assets`.
- E2E journeys: `test_xsens_submodule_journey.py` and `test_data_view_plot_journey.py` open the
  **every-variable** view and use Preview… there. That path is unchanged, so both should still
  pass. Checked: both open the view from the "▦ Data" toolbar button, which shows every variable.
- scidb boundary imports: `data_view` importing `scidb.inspect.preview` helpers stays inside scidb.
- `DataPreviewQuery.limit` gains `Field(ge=1, le=…)` and `DataViewQuery` gains `where`, so the
  request schema changes: regenerate
  `generated/api-types.ts` / `api-schema.json`.
- LogTable validation and the statement budget: no new log tables and no new SQL statements per
  location, so neither applies.

## Risks

1. **Two owners?** Without the factoring, "which cell a record belongs to" would live in both
   `_column` and the table; `_record_cells` removes that. Cell text has one owner (`_json_cell`).
   The GUI doesn't build rows; it only sorts and filters the reply's rows.
2. **History leaking in?** Rows come from the shown variant's records (`location_status`), never
   "latest of any variant". Old variants can't show up silently, and dropped rows are counted in
   the log.
3. **Simplest version?** Your literal proposal is one table, status colour, sort, search, and
   where=. This plan is that, with where= as structured rows, not typed text. Earlier in this conversation I
   suggested one row per location for table-valued variables. This plan shows every data row
   instead, because that's what DBeaver does and it makes the join simple.
4. **Database or Python?** Values are stored in queryable DuckDB types (sciduckdb README), so a
   scalar column could be sorted and paged in SQL. Row status cannot: it comes from
   `location_status` in Python. D1 weighs that. The where= filter already resolves in SQL
   (`Filter.resolve`).
5. **New bug classes:** a large reply for big variables (hence the cap); a client-side sort over
   a truncated set (stated in the banner); a mismatch between record ids and cells if
   `saved_keys` ≠ run keys (covered by `_record_cells` being the one rule).
6. **What gets deleted:** in the one-variable view, the tree, Expand all / Collapse all, and
   Preview… in the side panel. Nothing is lost: the values and column summaries are in the table.
   `DataPreviewPopup` stays for its other entry points.
7. **Layer:** the join, the cell text and the cap are in scidb; only the rendering, sort and
   search are in the GUI.

## Not in this plan

- Server-side sort, search and paging (D1, option B).
- Editing values in the grid.
- Export to CSV from the table. Plot Studio's data export already exists.
- A table for the every-variable view.
- Free-text `where=` (a typed expression). Only structured filter rows.
- Showing "It received: …" on failed rows (needs a `received` column on `_outcome`).
- Saving the Data view's filters, or sending them to a node's Filters section.

## Decisions

- **D1. Big variables. Decided: A** (user, after weighing stored status: not stored; measure first). (A) Load once, cap at 5,000 rows, and sort/search in the browser, with
  a banner when truncated. (B) Server-side paging, sort and search.
  **Recommended: A.** Each row's status is computed in Python (`location_status`), not stored
  in a table. So B either reruns that work on every click (sort, keystroke, page), or keeps a
  server-side cache that must be cleared whenever a run saves data. A pays that cost once per
  open. Sorting 5,000 rows in the browser is instant, and the reply is about 1 MB at 10
  columns. Measure first: stage 1's timing line shows what an open costs on your real data. If
  it's slow, or you hit the cap often, B becomes its own plan.
- **D2. where= filter. Decided: A** (build it now, stage 3).
- **D3. Rows for table-valued variables. Decided: A** (every data row, status repeated).

## Ideas considered (Haiku swarm, 1 round)

- Architecture 1: join status and values in scidb, not the GUI. **Kept** (NOTE 3).
- Architecture 2: sort, filter and paging on the server through `DataPreviewQuery`. **Dropped
  for now**, as D1 option B: values are deserialized in Python anyway, and it adds a request per
  keystroke.
- Architecture 3: don't parse `where_clause`; use structured filters. **Kept** (stage 3).
- Reuse 1: join by location key using the existing reply. **Kept, changed**: join by
  `__record_id` instead, because a location can hold several variants and rows, and the reply's
  `record_ids` is cut to 5 per cell (`data_view.py`, `rids[:5]`).
- Reuse 2: reuse `Filter` / `filter_from_dict` for where=. **Kept**, through `filter_report`, which
  already gives pass / fail per location (D2).
- Reuse 3: client-side sort and filter. **Kept** (D1 option A).
- Security 1: a closed grammar; sort keys must be known columns; no eval or SQL. **Kept**:
  sorting is client-side over reply columns, and where= uses `FILTER_OPS` and bound values.
- Security 2: validate `DataPreviewQuery.limit` (a negative value makes `head(-n)` return almost
  everything). **Kept** as a one-line fix in stage 1 (`Field(ge=1, le=…)`); verified at
  `api/variables.py:49`.
- Security 3: keep file export out of the Data view. **Kept**, as "Not in this plan".
- Performance 1: DuckDB-side paging. **Dropped** (D1 option B), for the same reason as
  Architecture 2.
- Performance 2: status for every row, values only for the visible page. **Dropped**: sorting by
  a value needs every value loaded.
- Performance 3: time the preview load before optimizing. **Kept** (Logging).
- Logging 1: log sort and filter state, and say when where= is ignored. **Kept, changed**: log
  sort, search and states; there is no ignored where= to report, because none is accepted.
- Logging 2: an integration test on the reply shape. **Kept** (Tests).
- Logging 3: vitest for the pure sort and filter helpers. **Kept** (Tests).
- UX 1: a flat table with a placeholder row per missing location. **Kept** (core of the plan).
- UX 2: server-side search because the preview stops at 50 rows. **Dropped**: the cap rises to
  5,000, with a banner (D1).
- UX 3: reuse `STATE_COLOR` and the legend. **Kept**.
- Simplicity 1: reuse the preview's values; no new endpoint. **Kept**: a `table` field on the
  existing `data_view` reply.
- Simplicity 2: cut where= and sorting for v1. **Partly kept**: where= is deferred (D2), sorting
  stays because you asked for it and it is a small pure function.
- Simplicity 3: keep `DataPreviewPopup` for its other three entry points. **Kept**; verified in
  `PipelineDAG.tsx`, `RunReportPopup.tsx` and `MergeSettingsPanel.tsx`.
