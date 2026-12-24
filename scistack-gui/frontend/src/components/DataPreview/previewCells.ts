/**
 * The data preview's shapes and cell text, with no DOM: the data view's
 * table (dataView.ts, built for node tests) reads them too. The content is
 * the backend's (`scidb.inspect.preview`); nothing here decides what a
 * column holds.
 */

export interface ColumnPreview {
  name: string
  stored_type: string
  loaded_types: Record<string, number>
  non_null: number
  n_rows: number
  samples: string[]
  /** What is inside the cells (scidb.inspect.cells): NaN elements, all-NaN /
   *  constant arrays, and its one-line description. Absent from an older backend. */
  cells?: { nan_elements: number; elements: number; problems: number; description: string }
}

export interface DataPreviewResult {
  ok: boolean
  error?: string
  variable?: string
  schema_keys?: string[]
  location?: Record<string, string>
  levels?: Record<string, string[]>
  n_records?: number
  n_rows?: number
  columns?: ColumnPreview[]
  rows?: Record<string, unknown>[]
  truncated?: boolean
  missing_columns?: string[]
  note?: string | null
}

/** A data column's heading: `RawEMG` for a variable that is one value per
 *  record, `GaitEvents.heel_strike` for one of several columns. */
export function columnTitle(variable: string, column: string): string {
  return column === 'value' || column === variable ? variable : `${variable}.${column}`
}

/** The heading's hover text: what the column holds over every row, not only
 *  the rows shown. */
export function columnSummary(c: ColumnPreview): string {
  return [
    `Loaded as: ${describeLoadedTypes(c.loaded_types)}`,
    `Not blank: ${c.non_null} of ${c.n_rows}`,
    c.cells?.description ? `Inside the cells: ${c.cells.description}` : '',
    hasMixedTypes(c) ? '⚠ The cells of this column are not all one type.' : '',
    c.cells && c.cells.problems > 0
      ? '⚠ Some cells hold NaN values, or are blank, empty or constant. `scidb nans <variable>` lists them.' : '',
  ].filter(Boolean).join('\n')
}

/** Whether the heading carries a warning mark. */
export function needsLook(c: ColumnPreview): boolean {
  return hasMixedTypes(c) || (c.cells?.problems ?? 0) > 0
}

/** `str x2, float x1`, or `none` when every cell is blank. */
export function describeLoadedTypes(types: Record<string, number>): string {
  const parts = Object.entries(types).map(([name, count]) => `${name} x${count}`)
  return parts.length ? parts.join(', ') : 'none'
}

/** A column whose cells are not all one type is what a function trips on. */
export function hasMixedTypes(column: ColumnPreview): boolean {
  return Object.keys(column.loaded_types).length > 1
}

export function cellText(value: unknown): string {
  return value === null || value === undefined ? '' : String(value)
}
