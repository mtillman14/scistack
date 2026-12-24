/**
 * The left panel's Runs and Data tab rules, with no React import so
 * `npm test` runs them (docs/claude/left-panel.md).
 *
 * Every fact is someone else's: a run's verdict, status line and
 * non-default settings are scidb's (`list_runs` → `_run_summary`); a
 * table's counts and last save are scidb's Inspector (`list_data_tables`);
 * whether it is out of date, and whether it is in the open pipeline at all
 * (submodules included), is the graph's `pipeline_members`. This module only
 * colours, joins, filters and sorts.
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
  /** Every record saved, superseded re-runs included (append-only). */
  record_count: number
  /** Of those, what a `latest` load returns (scidb current_record_counts). */
  current_record_count: number
  variant_count: number
  last_saved: string | null
}

/** The card's record text: the current count, and the total beside it only
 *  when re-runs left superseded records behind ("44 record(s) (88 in all)"). */
export function recordsText(row: Pick<DataTableRow, 'record_count' | 'current_record_count'>): string {
  const current = `${row.current_record_count} record(s)`
  return row.record_count === row.current_record_count ? current : `${current} (${row.record_count} in all)`
}

export type RunTone = 'ok' | 'failed' | 'neutral'

/** Green for a run that did its work, red for one where something failed;
 *  cancelled / stopped / nothing ran are neither. */
export function runTone(verdict: string): RunTone {
  if (verdict === 'ok') return 'ok'
  if (verdict === 'failed' || verdict === 'partial') return 'failed'
  return 'neutral'
}

/** Up to date / out of date / not in this pipeline (so not judged). */
export type Freshness = 'current' | 'outdated' | 'unknown'

export interface DataCard extends DataTableRow {
  freshness: Freshness
  outdated_variants: number
}

/** What the open pipeline contains, submodules at any depth included: the
 *  graph's `pipeline_members` (scope_service.pipeline_members, the one
 *  owner). null when the graph does not say (no canvas open yet). */
export function pipelineMembers(graph: GraphPayload | null): { variables: Map<string, number>; functions: Set<string> } | null {
  const m = graph?.pipeline_members
  if (!m) return null
  return { variables: new Map(Object.entries(m.variables)), functions: new Set(m.functions) }
}

/** Each table joined with the pipeline's out-of-date count for it. A
 *  variable inside a submodule is judged like one on the root canvas. */
export function dataCards(tables: DataTableRow[], graph: GraphPayload | null): DataCard[] {
  const members = pipelineMembers(graph)
  return tables.map(t => {
    const count = members?.variables.get(t.name)
    return {
      ...t,
      outdated_variants: count ?? 0,
      freshness: count === undefined ? 'unknown' : count > 0 ? 'outdated' : 'current',
    }
  })
}

/** "This pipeline only": the cards of variables in it. Every card when the
 *  graph does not say what the pipeline holds (`filtered: false`), so the
 *  panel never hides everything for want of a canvas. */
export function pipelineCards(cards: DataCard[], graph: GraphPayload | null, thisPipelineOnly: boolean): { shown: DataCard[]; filtered: boolean } {
  const members = pipelineMembers(graph)
  if (!thisPipelineOnly || !members) return { shown: cards, filtered: false }
  return { shown: cards.filter(c => members.variables.has(c.name)), filtered: true }
}

/** "This pipeline only" for runs: those of a function in it. The same
 *  fallback as {@link pipelineCards}. */
export function pipelineRuns(runs: RunRow[], graph: GraphPayload | null, thisPipelineOnly: boolean): { shown: RunRow[]; filtered: boolean } {
  const members = pipelineMembers(graph)
  if (!thisPipelineOnly || !members) return { shown: runs, filtered: false }
  return { shown: runs.filter(r => members.functions.has(r.function_name)), filtered: true }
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

/** `2026-11-30T14:05:09.123` → `2026-11-30 14:05`. For save times, which are
 *  stored in local time. A run's start is stored in UTC: `startedMinute`
 *  (RunReport/runReportTypes.ts). */
export function shortTime(iso: string | null): string {
  return iso ? iso.slice(0, 16).replace('T', ' ') : ''
}
