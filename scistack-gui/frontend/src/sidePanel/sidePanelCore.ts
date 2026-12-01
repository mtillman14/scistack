/**
 * The left panel's Runs and Data tab rules, with no React import so
 * `npm test` runs them (docs/claude/left-panel.md).
 *
 * Every fact is someone else's: a run's verdict, status line and
 * non-default settings are scidb's (`list_runs` → `_run_summary`); a
 * table's counts and last save are scidb's Inspector (`list_data_tables`);
 * whether it is out of date is the canvas graph's (`outdated_variants`).
 * This module only colours, joins and sorts.
 */

import type { GraphPayload } from './pipelineTreeCore.js'

export interface RunRow {
  run_id: string
  function_name: string
  started_at: string | null
  duration_ms: number | null
  verdict: string
  status_line: string
  language: string | null
  non_default: string[]
}

export interface DataTableRow {
  name: string
  record_count: number
  variant_count: number
  last_saved: string | null
}

export type RunTone = 'ok' | 'failed' | 'neutral'

/** Green for a run that did its work, red for one where something failed;
 *  cancelled / stopped / nothing ran are neither. */
export function runTone(verdict: string): RunTone {
  if (verdict === 'ok') return 'ok'
  if (verdict === 'failed' || verdict === 'partial') return 'failed'
  return 'neutral'
}

/** Up to date / out of date / not on the canvas (so not judged). */
export type Freshness = 'current' | 'outdated' | 'unknown'

export interface DataCard extends DataTableRow {
  freshness: Freshness
  outdated_variants: number
}

/** Each table joined with the canvas graph's out-of-date count for it. */
export function dataCards(tables: DataTableRow[], graph: GraphPayload | null): DataCard[] {
  const outdated = new Map<string, number>()
  for (const n of graph?.nodes ?? []) {
    if (n.type !== 'variableNode' || !n.data.label) continue
    outdated.set(n.data.label, (outdated.get(n.data.label) ?? 0) + (n.data.outdated_variants ?? 0))
  }
  return tables.map(t => {
    const count = outdated.get(t.name)
    return {
      ...t,
      outdated_variants: count ?? 0,
      freshness: count === undefined ? 'unknown' : count > 0 ? 'outdated' : 'current',
    }
  })
}

export const SORT_MODES = [
  { id: 'name-asc', label: 'Alphabetical (A–Z)' },
  { id: 'name-desc', label: 'Alphabetical (Z–A)' },
  { id: 'modified-desc', label: 'Recently modified (newest first)' },
  { id: 'modified-asc', label: 'Recently modified (oldest first)' },
] as const

export type SortMode = (typeof SORT_MODES)[number]['id']

export const DEFAULT_SORT: SortMode = 'name-asc'

export function isSortMode(value: unknown): value is SortMode {
  return SORT_MODES.some(m => m.id === value)
}

/** A sorted copy. A table never saved to goes last in both time orders;
 *  ties fall back to the name, so the order never jitters between refreshes. */
export function sortCards<T extends DataTableRow>(rows: T[], mode: SortMode): T[] {
  const byName = (a: T, b: T) => a.name.localeCompare(b.name)
  const copy = [...rows]
  if (mode === 'name-asc') return copy.sort(byName)
  if (mode === 'name-desc') return copy.sort((a, b) => byName(b, a))
  const newestFirst = mode === 'modified-desc'
  return copy.sort((a, b) => {
    if (!a.last_saved || !b.last_saved) {
      if (a.last_saved) return -1
      if (b.last_saved) return 1
      return byName(a, b)
    }
    const cmp = a.last_saved.localeCompare(b.last_saved)
    if (cmp !== 0) return newestFirst ? -cmp : cmp
    return byName(a, b)
  })
}

/** `2026-11-30T14:05:09.123` → `2026-11-30 14:05`. */
export function shortTime(iso: string | null): string {
  return iso ? iso.slice(0, 16).replace('T', ' ') : ''
}
