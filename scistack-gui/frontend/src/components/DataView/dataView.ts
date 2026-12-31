/**
 * The data view's rules (GitHub #28): rows, cells, roll-up, filters.
 *
 * Every state is scidb's (`scidb.provenance.data_view`, through the
 * `data_view` handler, part `view`). A column is one variable at ITS keys; a
 * row is a location of the schema hierarchy (built from the reply's `locations`). This
 * module only decides which cell a row shows for a column:
 *
 *   row as deep as the column's keys   that location's cell
 *   row deeper (a trial, a subject-level column)   the column's cell at the
 *                                       row's projection (a coarser variable
 *                                       is the same value for every trial)
 *   row shallower (a subject, a trial-level column)   the WORST state of the
 *                                       column's cells under it (roll-up)
 *
 * `locationKey` is the same string as `data_view.location_key` in Python.
 */

import { cellText, type ColumnPreview } from '../DataPreview/previewCells.js'

export type CellState =
  | 'present' | 'outdated' | 'failed' | 'missing'
  | 'missing_input' | 'new' | 'not_run' | 'excluded'

export interface Cell {
  state: CellState
  glyph: string
  detail: string
  record_ids: string[]
  /** In a submodule's view: the step inside in the worst state among those
   *  that lead here (scidb `step_group`); `state` is that worst state. */
  cause?: { ref: string; label: string; state: CellState; glyph: string }
  /** A figure's file (scidb `figure_files.FigureFile`), in a plot step's view. */
  file?: { path: string; name: string; state: string; text: string; exists: boolean; other_files: string[] }
}

export interface DataKind {
  /** In words: "string", "vector", "dict of vectors" (sciduckdb `describe_data_kind`). */
  summary: string
  columns: { name: string; kind: string; duckdb_type: string }[]
}

export interface Column {
  variable: string
  /** Its name on screen, when that is not the variable ("Figure"). */
  label?: string
  function_name?: string | null
  /** In the step view's reply: which side of the step the variable is on;
   *  `inside` = made and used up inside a submodule. */
  role?: 'input' | 'output' | 'inside'
  keys: string[]
  resolved: boolean
  cells: Record<string, Cell>
  counts: Record<string, number>
  footer: string
  present: number
  counted: number
  notes: string[]
  /** What the data is; absent from an older backend. */
  data_kind?: DataKind
  /** Places holding results of more than one save, and what a clean-up
   *  deletes (scidb `mixed.cleanup_of`). Only for asked-for variables and a step's outputs. */
  mixed?: { places: number; notes: string[]; keeps: string[]; leftover_ids: string[] } | null
  error?: string
}

/** One row of the focused table (scidb `data_view.focused_table`): a data
 *  row of the shown variant, or a location with no data (`values` empty),
 *  with its cell's state. */
export interface TableRow {
  location_key: string
  state: CellState
  glyph: string
  detail: string
  values: Record<string, unknown>
}

/** One where= row's verdict counts over the variable's locations
 *  (scidb `filter_report`); `text` is scidb's `filter_label`. */
export interface WhereCount {
  text: string
  pass: number
  fail: number
  'no value': number
}

/** Focused on one variable: its values as a flat table. */
export interface FocusedTable {
  variable: string
  /** The location keys the variable is saved at (its cells' keys). */
  keys: string[]
  columns: ColumnPreview[]
  rows: TableRow[]
  /** Every row, before the cap; `rows` holds the first ones. */
  n_rows: number
  truncated: boolean
  where?: WhereCount[] | null
  where_error?: string | null
}

export interface DataViewReply {
  schema_keys: string[]
  glyphs: Record<CellState, string>
  labels: Record<CellState, string>
  /** Every state in scidb's order (`status.STATES`). Absent from an older backend. */
  states?: CellState[]
  /** One line per state (`status.MEANINGS`): the legend's tooltips. */
  meanings?: Record<CellState, string>
  /** The rows' locations (scidb `data_view._row_locations`): every
   *  location a shown column has a cell at, in the full view and a focused
   *  one alike (every column's, at any depth). */
  locations: string[]
  /** The distinct key orders the rows show in, the default first
   *  (scidb.store.key_orders: a planning group's scoped order, else the
   *  default). Absent from an older backend. */
  orders?: string[][]
  /** Each location's index into `orders`, parallel to `locations`. */
  location_orders?: number[]
  columns: Column[]
  /** The tab's key scope the view was limited to, in words ("task = 6MWT");
   *  '' = every location. Written by scidb (`store.key_scope.describe`). */
  within_text?: string
  /** The same as values per key. */
  within?: Record<string, string[]> | null
  /** Focused on one variable: its variants and the one shown. */
  variant?: VariantChoice | null
  /** Focused on one variable: its values with each row's state. */
  table?: FocusedTable | null
}

/** scidb `data_view._variant_choice`. */
export interface VariantChoice {
  variable: string
  choices: { card_id: string; ordinal: number; selection: Record<string, unknown>; label: string; is_default: boolean; records: number }[]
  /** The selection shown; null = every variant pooled. */
  selected: Record<string, unknown> | null
  selected_card_id: string | null
  /** The newest recorded run that wrote the shown variant(s). */
  run: { run_id: string; function_name: string } | null
}

export interface LegendEntry {
  state: CellState
  glyph: string
  label: string
  meaning: string
}

/** The data view's legend, which is also its filter row: every state the
 *  reply names, in its order. The words are the backend's; an older backend
 *  without `states` falls back to the order of `glyphs`. */
export function legendEntries(reply: Pick<DataViewReply, 'glyphs' | 'labels' | 'states' | 'meanings'>): LegendEntry[] {
  const order = reply.states ?? (Object.keys(reply.glyphs) as CellState[])
  return order.map(state => ({
    state,
    glyph: reply.glyphs[state] ?? '',
    label: reply.labels[state] ?? state,
    meaning: reply.meanings?.[state] ?? '',
  }))
}

export type Step = [string, string]

export interface Row {
  id: string
  key: string
  value: string
  /** The location this row stands for, outermost first. */
  path: Step[]
  depth: number
  children: Row[]
}

/** Worst first when rolling up (the Python side's `_SEVERITY`). */
export const SEVERITY: Record<CellState, number> = {
  excluded: 0, present: 1, new: 3, outdated: 4,
  not_run: 5, missing: 6, missing_input: 7, failed: 8,
}

/** THE text key of a location at some keys: `subject=01|trial=3`. */
export function locationKey(path: Step[] | Record<string, string>, keys: string[]): string {
  const loc: Record<string, string> = Array.isArray(path) ? Object.fromEntries(path) : path
  return keys.filter(k => loc[k] !== undefined && loc[k] !== null).map(k => `${k}=${loc[k]}`).join('|')
}

export function parseKey(key: string): Record<string, string> {
  const out: Record<string, string> = {}
  for (const part of key.split('|')) {
    const i = part.indexOf('=')
    if (i > 0) out[part.slice(0, i)] = part.slice(i + 1)
  }
  return out
}

function numericAware(a: string, b: string): number {
  const na = Number(a), nb = Number(b)
  if (!Number.isNaN(na) && !Number.isNaN(nb)) return na - nb
  return a < b ? -1 : a > b ? 1 : 0
}

/** The location hierarchy from the reply's `locations`, each in its own key
 *  order (`orderOf[i]`, from the reply's `orders`/`location_orders`; the
 *  schema order when absent). A non-contiguous save hangs a deeper key
 *  directly under a shallower one; the row carries its key so it reads right. */
export function buildRows(anyData: string[], schemaKeys: string[], orderOf?: (i: number) => string[] | undefined): Row[] {
  const roots: Row[] = []
  const index = new Map<string, Row>()
  anyData.forEach((key, i) => {
    const loc = parseKey(key)
    let parent: Row | null = null
    const path: Step[] = []
    for (const k of orderOf?.(i) ?? schemaKeys) {
      const v = loc[k]
      if (v === undefined) continue
      path.push([k, v])
      const id = JSON.stringify(path)
      let row = index.get(id)
      if (!row) {
        row = { id, key: k, value: v, path: [...path], depth: path.length - 1, children: [] }
        index.set(id, row)
        ;(parent ? parent.children : roots).push(row)
      }
      parent = row
    }
  })
  const sort = (rows: Row[]) => {
    rows.sort((a, b) => schemaKeys.indexOf(a.key) - schemaKeys.indexOf(b.key) || numericAware(a.value, b.value))
    rows.forEach(r => sort(r.children))
  }
  sort(roots)
  return roots
}

/** The cell a row shows for a column (see the module docstring), or null. */
export function cellFor(column: Column, path: Step[]): Cell | null {
  if (!column.resolved || column.error) return null
  const loc = Object.fromEntries(path)
  const has = column.keys.filter(k => k in loc)
  if (has.length === column.keys.length) {
    return column.cells[locationKey(loc, column.keys)] ?? null
  }
  // Shallower row: roll up the cells under it.
  const prefix = path.filter(([k]) => column.keys.includes(k))
  if (prefix.length === 0 && path.length > 0) {
    // The row names only keys the column does not have (non-contiguous): nothing to show.
    return null
  }
  let worst: Cell | null = null
  for (const [key, cell] of Object.entries(column.cells)) {
    const at = parseKey(key)
    if (!prefix.every(([k, v]) => at[k] === v)) continue
    if (worst === null || SEVERITY[cell.state] > SEVERITY[worst.state]) worst = cell
  }
  return worst
}

/** The row's path projected onto the column's own keys: where *column* is
 *  selected at this row. The one owner of that projection: the cell pane's
 *  location, `inheritedFrom` and "Plot…" all read it. */
export function ownLocation(column: Column, path: Step[]): Step[] {
  return path.filter(([k]) => column.keys.includes(k))
}

/** "Plot…" on a cell: Plot Studio at the level the variable is selected at,
 *  opened ON this location (.claude/plan-data-view-plot-at-level.md). The
 *  location is the column's own (`ownLocation`), so a dimmed, inherited cell
 *  plots at the variable's saved level. null when the row shows no cell for
 *  this column: nothing there to plot. */
export function plotAtCell(column: Column, path: Step[]): { variable: string; figureAt: Step[] } | null {
  if (cellFor(column, path) === null) return null
  return { variable: column.variable, figureAt: ownLocation(column, path) }
}

/** The menu text for `plotAtCell`: what the figures will be. */
export function plotAtLabel(figureAt: Step[]): string {
  const level = figureAt.length > 0 ? figureAt[figureAt.length - 1][0] : null
  return level ? `Plot… (one figure per ${level})` : 'Plot… (one figure)'
}

/** Where a row's cell for *column* really sits, when the row is FINER than
 *  the column (a trial row, a subject-level variable): the column's own
 *  location (`[['subject', '1']]`), shown dimmed as "inherited from". null
 *  when the cell is the row's own, a roll-up, or there is none. The data
 *  view has no iteration, so a coarser value repeated on each trial is a
 *  display convenience, not data saved there (user decision 2026-12-08). */
export function inheritedFrom(column: Column, path: Step[]): Step[] | null {
  if (!column.resolved || column.error) return null
  const rowKeys = new Set(path.map(([k]) => k))
  if (!column.keys.every(k => rowKeys.has(k))) return null
  if (path.length <= column.keys.length) return null
  if (cellFor(column, path) === null) return null
  return ownLocation(column, path)
}

/** Is the row's cell for *column* a ROLL-UP: the row sits ABOVE where the
 *  column is saved (a subject row, a trial-level variable), so its glyph is
 *  the worst state of what is under it, not something saved at this row?
 *  Shown less prominently than a cell at the variable's own level (user,
 *  2026-12-17). The counterpart of `inheritedFrom`, which is the row BELOW. */
export function isRollUp(column: Column, path: Step[]): boolean {
  if (!column.resolved || column.error) return false
  const rowKeys = new Set(path.map(([k]) => k))
  if (column.keys.every(k => rowKeys.has(k))) return false
  return cellFor(column, path) !== null
}

/** What the run did at each location: scidb `run_outcomes`, one run's column.
 *  `outcomes` lists all of a location's, the worst one first (`state`). */
export interface OutcomeCell {
  state: string
  glyph: string
  label: string
  tone: string
  /** Why it is in its tile: the input that changed, the error's message. */
  text: string
  detail: string
  /** "1 excluded": rows left out of a combination that did run. */
  note: string
  rank: number
  outcomes: string[]
  /** This step's own result, before and now, when `text` does not say it. */
  result: string
  /** The run was too large to compare up front: ask when the row is clicked. */
  compare: boolean
  /** The input variables that changed. */
  changed: string[]
}

export interface OutcomeColumn {
  keys: string[]
  cells: Record<string, OutcomeCell>
}

/** The outcome of a location the run did not cover. It has no tile: such rows
 *  show while no tile is switched off. */
export const NOT_IN_RUN = 'not_in_run'

/** The outcome a row shows: its own, the coarser location's it lies under, or
 *  the worst of what is under it (`cellFor`'s three cases). */
export function outcomeFor(run: OutcomeColumn, path: Step[]): OutcomeCell | null {
  const loc = Object.fromEntries(path)
  if (run.keys.every(k => k in loc)) return run.cells[locationKey(loc, run.keys)] ?? null
  const prefix = path.filter(([k]) => run.keys.includes(k))
  if (prefix.length === 0 && path.length > 0) return null
  let worst: OutcomeCell | null = null
  for (const [key, cell] of Object.entries(run.cells)) {
    const at = parseKey(key)
    if (prefix.every(([k, v]) => at[k] === v) && (worst === null || cell.rank > worst.rank)) worst = cell
  }
  return worst
}

/** The run's locations that *locations* lacks, inside the tab's key scope: a
 *  run made in another tab may have covered more. */
export function runOnlyLocations(run: OutcomeColumn, locations: string[], within?: Record<string, string[]> | null): string[] {
  const known = new Set(locations.map(l => locationKey(parseKey(l), run.keys)))
  return Object.keys(run.cells).filter(key => {
    const at = parseKey(key)
    return key !== '' && !known.has(key) && Object.entries(within ?? {}).every(([k, values]) => at[k] === undefined || values.includes(at[k]))
  })
}

function leaves(rows: Row[]): Row[] {
  return rows.flatMap(r => (r.children.length ? leaves(r.children) : [r]))
}

/** Per state, how many of the lowest rows have a cell in it. */
export function stateCounts(rows: Row[], columns: Column[]): Record<string, number> {
  const out: Record<string, number> = {}
  for (const row of leaves(rows)) {
    for (const s of new Set(columns.map(c => cellFor(c, row.path)?.state))) if (s) out[s] = (out[s] ?? 0) + 1
  }
  return out
}

/** The columns that say how a STEP stands: what it writes. Its inputs are
 *  shown beside them and judged at their own step, so they neither count nor
 *  filter here; a step that writes no variable falls back to every column. */
export function judgedColumns(columns: Column[]): Column[] {
  const outputs = columns.filter(c => c.role === 'output')
  return outputs.length ? outputs : columns
}

/** Rows (and their parents) where any of *columns* has one of *states*, and,
 *  beside a run, whose outcome there is one of *run.on*. Nothing switched on
 *  keeps no row. */
export function filterRows(
  rows: Row[], columns: Column[], states: readonly string[],
  run?: { column: OutcomeColumn; on: ReadonlySet<string> } | null,
): Row[] {
  const wanted = new Set(states)
  const passes = (row: Row): boolean => {
    const cells = columns.map(c => cellFor(c, row.path)).filter(c => c !== null)
    // A place only the run knows has no state of its own.
    if (cells.length ? !cells.some(c => wanted.has(c!.state)) : wanted.size === 0) return false
    return !run || (outcomeFor(run.column, row.path)?.outcomes ?? [NOT_IN_RUN]).some(o => run.on.has(o))
  }
  const keep = (row: Row): Row | null => {
    if (row.children.length === 0) return passes(row) ? row : null
    const children = row.children.map(keep).filter((r): r is Row => r !== null)
    return children.length ? { ...row, children } : null
  }
  return rows.map(keep).filter((r): r is Row => r !== null)
}

/** Every row id, for "expand all". */
export function allRowIds(rows: Row[]): string[] {
  return rows.flatMap(r => [r.id, ...allRowIds(r.children)])
}

/** A column's header. The view focused on ONE variable says "status", since
 *  the title already names the variable; every other view (the full view,
 *  even with one column, or a step's several outputs) names each column by
 *  its variable. Regression: keyed on the column count alone, the full view
 *  headed its column "status". */
export function columnHeader(column: Column, focusedOnOne: boolean): string {
  return focusedOnOne ? 'status' : column.label ?? column.variable
}

/** A footer cell's hover text: what `present/expected` counts. */
export function footerTitle(column: Column): string {
  if (column.error || !column.resolved) return ''
  const parts = [`${column.present} of ${column.counted} expected location(s) have ${column.variable} saved (excluded ones not counted)`]
  return parts.join('\n')
}

/** The data kind line of a focused view: "dict of vectors (Fx, Fy, Fz)".
 *  The words are scidb's; a dict or table names its first few fields. */
export function dataKindText(kind: DataKind | undefined, maxFields = 6): string {
  if (!kind || kind.summary === 'unknown') return ''
  const named = kind.columns.length > 1
  if (!named) return kind.summary
  const names = kind.columns.slice(0, maxFields).map(c => c.name)
  const more = kind.columns.length > maxFields ? `, +${kind.columns.length - maxFields} more` : ''
  return `${kind.summary} (${names.join(', ')}${more})`
}

/** Hover text: every field with its kind and stored DuckDB type. */
export function dataKindTitle(kind: DataKind | undefined): string {
  if (!kind || kind.columns.length === 0) return ''
  return kind.columns.map(c => `${c.name}: ${c.kind}${c.duckdb_type ? ` (${c.duckdb_type})` : ''}`).join('\n')
}

/** The reply of `delete_variant_plan` (scidb `DeletePlan`, ids dropped). */
export interface DeletePlanReply {
  total_records: number
  by_variable: Record<string, number>
  downstream_by_variable: Record<string, number>
  removed_location_count?: number
  warnings?: string[]
  fingerprint: string
}

/** THE confirm text of the Data popup's deletes (a cell, a variant, a
 *  location everywhere): what goes, what goes with it downstream, and
 *  whether rows leave the view. The counts are scidb's plan. */
export function deletePlanText(what: string, plan: DeletePlanReply): string {
  const counts = (m: Record<string, number> | undefined) =>
    Object.entries(m ?? {}).map(([v, n]) => `${n} ${v}`).join(', ')
  const parts = [`Delete ${what}: ${plan.total_records} record(s)`]
  const all = counts(plan.by_variable)
  if (all && Object.keys(plan.by_variable).length > 1) parts[0] += ` (${all})`
  const down = counts(plan.downstream_by_variable)
  if (down) parts.push(`including downstream ${down}`)
  const gone = plan.removed_location_count ?? 0
  if (gone) parts.push(`${gone} location row(s) leave the Data view`)
  let text = parts.join(', ') + '. Ctrl Z undoes it.'
  if (plan.warnings?.length) text += `\n⚠ ${plan.warnings.join('\n⚠ ')}`
  return text
}

/** The sort of the focused table: a key, a data column or `status`
 *  (worst first ascending is "best first"; see SEVERITY). */
export interface TableSort {
  column: string
  desc: boolean
}

/** The text a focused-table cell shows: a key's value from the row's
 *  location key, `status` as the state's glyph, else the value as the
 *  backend wrote it (`cellText`). */
export function tableCellText(row: TableRow, column: string, keys: string[]): string {
  if (column === 'status') return row.state
  if (keys.includes(column)) return parseKey(row.location_key)[column] ?? ''
  return cellText(row.values[column])
}

/** Rows sorted by one column: numbers as numbers, blanks last either way,
 *  ties in the reply's order (the location order). `status` sorts by
 *  SEVERITY. */
export function sortTableRows(rows: TableRow[], sort: TableSort | null, keys: string[]): TableRow[] {
  if (!sort) return rows
  const sign = sort.desc ? -1 : 1
  const indexed = rows.map((row, i) => ({ row, i, text: tableCellText(row, sort.column, keys) }))
  indexed.sort((a, b) => {
    if (sort.column === 'status') return sign * (SEVERITY[a.row.state] - SEVERITY[b.row.state]) || a.i - b.i
    const blankA = a.text === '', blankB = b.text === ''
    if (blankA !== blankB) return blankA ? 1 : -1
    return sign * numericAware(a.text, b.text) || a.i - b.i
  })
  return indexed.map(x => x.row)
}

/** Rows any of whose cells (keys, values, state, status text) contain
 *  *text*, case-insensitive. Blank text keeps every row. */
export function searchTableRows(rows: TableRow[], text: string, keys: string[], columns: string[]): TableRow[] {
  const needle = text.trim().toLowerCase()
  if (!needle) return rows
  return rows.filter(row => [
    row.state, row.detail, ...keys.map(k => tableCellText(row, k, keys)), ...columns.map(c => tableCellText(row, c, keys)),
  ].some(t => t.toLowerCase().includes(needle)))
}

/** Rows whose state is ticked in the legend row. */
export function filterTableRows(rows: TableRow[], states: string[]): TableRow[] {
  return rows.filter(row => states.includes(row.state))
}
