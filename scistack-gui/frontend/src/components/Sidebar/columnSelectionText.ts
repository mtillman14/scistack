/**
 * The one spelling of a column selection, matching the backend's
 * `domain/column_selection.describe` — two spellings is how a user ends up
 * reading a log line that disagrees with what the node shows. Pure (no
 * React), so the DAG nodes and node tests can use it too.
 */

export interface SelectionLike {
  columns: string[]
  iterate: boolean
  groups?: unknown[]
}

export function describeColumnSelection(sel: SelectionLike | undefined): string {
  if (!sel) return '(whole variable)'
  const n = sel.columns.length
  if (sel.groups && sel.groups.length > 0) return `per group (${sel.groups.length})`
  if (sel.iterate) return n === 0 ? 'per column' : `per column (${n})`
  if (n === 1) return `"${sel.columns[0]}"`
  return `${n} columns`
}
