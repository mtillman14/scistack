/**
 * The run report's wire types and the frontend's few rules about it.
 *
 * Every count, status label, sentence and attention item is the backend's
 * (scidb.provenance.run_report through `run_report`; docs/claude/run-report.md).
 * What lives here: which runs a `run_done` asks to be shown, whether the step
 * view opens by itself, and number formatting.
 */

import type { OutcomeColumn } from '../DataView/dataView.js'

export interface RunSummary {
  run_id: string
  group_id: string | null
  function_name: string
  output_types: string[]
  started_at: string | null
  duration_ms: number | null
  total: number
  computed: number
  up_to_date: number
  failed: number
  no_data: number
  saved_records: number
  cancelled: boolean
  stopped: boolean
  language: string | null
  verdict: Verdict
  /** The verdict's glyph and label (scidb run_summary.VERDICT_GLYPHS / _LABELS). */
  verdict_glyph?: string
  verdict_label?: string
  status_line: string
  /** What a list of runs says of it: "3 computed, 9 skipped" (scidb `RunSummary.short_count`). */
  short_count: string
  /** Why it ended early or failed, in words; "" otherwise. */
  ending?: string
}

export type Verdict = 'ok' | 'partial' | 'failed' | 'cancelled' | 'stopped' | 'nothing_ran'

/** One run verdict in the legend (scidb `run_summary.verdict_legend`). */
export interface VerdictLegendEntry {
  verdict: Verdict
  glyph: string
  label: string
  meaning: string
}

export interface Attention {
  severity: 'problem' | 'note'
  kind: string
  text: string
  variable: string | null
}

export interface LocationFilterWire {
  include?: [string, string][][]
  exclude_levels?: Record<string, string[]>
  text?: string
}

export interface RunSettings {
  function_versions: { hash: string; invocations: number; source: { entry: string | null; units: Record<string, string> } }[]
  run_options: string[]
  constants: Record<string, string[]>
  declared_names: Record<string, string>
  path_inputs: Record<string, string[]>
  selectors: Record<string, string[]>
  where: string | null
  locations: LocationFilterWire | null
  on_error: string | null
  skip_computed: boolean | null
  save: boolean | null
  /** Every option that differs from its default, as `name=value`. */
  non_default: string[]
}

/** One argument of the function, any kind (scidb `run_report._input_cards`). */
export interface InputCard {
  param: string
  kind: 'variable' | 'parameter' | 'constant' | 'path_input'
  kind_label: string
  // A variable:
  variable?: string
  through_glue?: boolean
  records?: number
  locations?: number
  variants?: ({ params: Record<string, string>; records: number } | { more: number })[] | null
  selectors?: string[]
  // A parameter, constant or path input:
  name?: string | null
  values?: string[]
  /** A path input: the real folders this run read it from. Absent or empty:
   *  the project folder, or a run from before they were kept. */
  folders?: string[]
}

export interface DataKind {
  summary: string
  columns: { name: string; kind: string; duckdb_type: string }[]
}

/** A variant card holding some of the run's records (scidb `_run_variants`). */
export interface RunVariant {
  card_id: string
  ordinal: number
  label: string
  selection: Record<string, unknown>
  distinguishing: Record<string, string>
  is_default: boolean
  records: number
}

export interface OutputCard {
  variable: string
  /** Its name on screen: "Figure" for a figure. */
  label: string
  records: number
  locations: number
  new_records: number
  resaved_records: number
  data_kind?: DataKind
  variants?: RunVariant[]
}

export interface RunReport {
  summary: RunSummary
  run: { timestamp: string | null; where: string | null; origin: string | null; step: string | null }
  settings: RunSettings
  inputs: InputCard[]
  outputs: OutputCard[]
  attention: Attention[]
  notes: string[]
  /** Where the run produced nothing, by reason, failures first. */
  not_produced?: NotProduced[]
  /** What the run did at each combination (scidb.provenance.run_outcomes). */
  outcomes?: RunOutcomes | null
  /** Every run verdict's glyph, label and meaning: the banner's legend. */
  verdict_legend?: VerdictLegendEntry[]
}

export interface NotProduced {
  status: 'failed' | 'no_data'
  status_label: string
  reason: string
  count: number
  /** At most 20 of them. */
  locations: Record<string, string>[]
}

/** One tile (scidb `run_outcomes.TILES`, in its order). */
export interface OutcomeTile {
  tile: string
  label: string
  glyph: string
  tone: string
  meaning: string
  count: number
  /** Results saved below the level the step runs at: "29 trials"; "" otherwise. */
  saved: string
  /** False: the run is from before this was stored, so 0 means "unknown". */
  recorded: boolean
  parts: { part: string; label: string; count: number }[]
}

export interface RunOutcomes {
  tiles: OutcomeTile[]
  /** What the tiles add up to, in scidb's words. */
  total: {
    /** null: the run is from before what it covers was stored. */
    count: number | null
    unaccounted: number
    text: string
    /** Combinations that were not part of the run, outside the total. */
    others: string
  }
  column: OutcomeColumn
  /** The button that keeps only the rows whose result differs from before. */
  differ: { label: string; title: string }
}

/** The arguments each input variable fed in the run, in the function's order. */
export function feedsOf(inputs: InputCard[]): Record<string, string[]> {
  const out: Record<string, string[]> = {}
  for (const c of inputs) if (c.variable) (out[c.variable] ??= []).push(c.param)
  return out
}

/** What a cell's `outcomes` hold: `changed_inputs/differ`, or `excluded`. */
export const partId = (tile: string, part: string): string => `${tile}/${part}`

/** Every switch of The Diff's tiles. */
export function switchesOf(outcomes: RunOutcomes): string[] {
  return outcomes.tiles.flatMap(t => (t.parts.length ? t.parts.map(p => partId(t.tile, p.part)) : [t.tile]))
}

export interface CellCounts {
  cells: number
  nan_elements: number
  problems: number
  min_length?: number | null
  max_length?: number | null
  description: string
}

export interface ColumnProfile {
  dtypes: string[]
  shapes: { shape: string; count: number }[]
  distinct_shapes: number
  cells: CellCounts
}

export interface VariableProfile {
  role: 'input' | 'output' | 'both'
  records: number
  records_with_data: number
  nbytes: number | null
  columns: Record<string, ColumnProfile>
  data_kind?: DataKind
}

/** What one argument or output held at one combination. */
export interface Side {
  records: number
  shape_text: string
  nbytes: number | null
  value: string
  dtype: string
  nan_elements: number
  problems: number
  findings: string
}

export type RowStatus = 'computed' | 'failed' | 'no_data'

export interface ReportRow {
  location: Record<string, string>
  status: RowStatus
  status_label: string
  reason: string
  inputs: Record<string, Side>
  outputs: Record<string, Side>
}

export interface RunReportData {
  run_id: string
  schema_keys: string[]
  variables: Record<string, VariableProfile>
  rows: ReportRow[]
  total_rows: number
  truncated: boolean
  status_counts: Record<RowStatus, number>
  status_labels: Record<RowStatus, string>
  attention: Attention[]
  notes: string[]
}

/** One function node a run covered (`run_done.reports`), in run order. */
export interface ReportEntry {
  node_id: string | null
  function_name: string
  /** Its stored runs; none when it left none, and `reason` says why. */
  run_ids: string[]
  reason: string | null
}

export function readReports(raw: unknown): ReportEntry[] {
  if (!Array.isArray(raw)) return []
  const out: ReportEntry[] = []
  for (const item of raw) {
    if (!item || typeof item !== 'object') continue
    const e = item as Record<string, unknown>
    out.push({
      node_id: typeof e.node_id === 'string' && e.node_id ? e.node_id : null,
      function_name: typeof e.function_name === 'string' ? e.function_name : '',
      run_ids: Array.isArray(e.run_ids) ? e.run_ids.filter((r): r is string => typeof r === 'string' && r !== '') : [],
      reason: typeof e.reason === 'string' && e.reason ? e.reason : null,
    })
  }
  return out
}

/** One line of the run summary: a stored run of a step (an EachOf leaves
 *  several), or a step that left none. */
export interface RunRow {
  nodeId: string | null
  functionName: string
  runId: string | null
  summary: RunSummary | null
  reason: string | null
}

export function runRows(entries: ReportEntry[], summaries: RunSummary[]): RunRow[] {
  const byRun = new Map(summaries.map(s => [s.run_id, s]))
  return entries.flatMap((e): RunRow[] => {
    const row = { nodeId: e.node_id, functionName: e.function_name, reason: e.reason }
    if (e.run_ids.length === 0) return [{ ...row, runId: null, summary: null }]
    return e.run_ids.map(runId => ({ ...row, runId, summary: byRun.get(runId) ?? null }))
  })
}

/**
 * Whether the step view opens by itself when a run ends: with "Open after
 * every run" ticked (the default, user decision 2026-12-23), always.
 * Unticked, only for a step that never started or whose verdict is "Nothing ran": nothing else on
 * screen says why (user decision 2026-12-21).
 */
export function opensByItself(enabled: boolean, rows: RunRow[]): boolean {
  return rows.length > 0 && (enabled || rows.some(r => r.runId === null || r.summary?.verdict === 'nothing_ran'))
}

/** Problems first, then notes; the backend's order within each. */
export function attentionOf(report: RunReport): Attention[] {
  const items = report.attention
  return [...items.filter(a => a.severity === 'problem'), ...items.filter(a => a.severity !== 'problem')]
}

export const AUTO_OPEN_STORAGE_KEY = 'scistack.runReport.autoOpen'

/** On unless the user unticked it ("off"). */
export function parseAutoOpen(stored: string | null): boolean {
  return stored !== 'off'
}

/** Records are read without asking up to this many computed combinations. */
export const AUTO_READ_MAX_COMBINATIONS = 500

export function shouldAutoRead(summary: RunSummary): boolean {
  return summary.computed > 0 && summary.computed <= AUTO_READ_MAX_COMBINATIONS
}

export function durationText(ms: number | null | undefined): string {
  if (ms == null) return '?'
  if (ms < 1000) return `${ms} ms`
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`
  const minutes = Math.floor(ms / 60_000)
  return `${minutes} min ${Math.round((ms % 60_000) / 1000)} s`
}

export function bytesText(n: number | null | undefined): string {
  if (n == null) return ''
  if (n < 1024) return `${n} B`
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} kB`
  if (n < 1024 * 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} MB`
  return `${(n / (1024 * 1024 * 1024)).toFixed(2)} GB`
}

/** `started_at` is naive UTC from the backend; shown in the viewer's time. */
export function startedText(startedAt: string | null): string {
  if (!startedAt) return '?'
  const d = new Date(/[zZ]|[+-]\d\d:?\d\d$/.test(startedAt) ? startedAt : `${startedAt}Z`)
  if (Number.isNaN(d.getTime())) return startedAt
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

/** `startedText` to the minute, for a Runs card. */
export function startedMinute(startedAt: string | null): string {
  return startedAt ? startedText(startedAt).slice(0, 16) : ''
}

/** The Diff's title: the newest run, or the picked one by its time. */
export function diffTitle(startedAt: string | null, latest: boolean): string {
  return latest ? 'The Diff: Latest Run' : `The Diff: Run of ${startedMinute(startedAt)}`
}

/** One line of the run's settings, and whether it is worth a line: what was
 *  left at its default shares one. `non_default` (scidb) decides. */
export function settingLines(s: RunSettings): { shown: string[]; atDefault: string[] } {
  const shown: string[] = []
  if (s.locations) shown.push(`locations = ${locationsText(s.locations)}`)
  if (s.where) shown.push(`where = ${s.where}`)
  const said = new Set(['locations', 'where', 'level', ...Object.keys(s.constants)])
  for (const line of s.non_default) {
    const [name, ...rest] = line.split('=')
    if (!said.has(name)) shown.push(`${name} = ${rest.join('=')}`)
  }
  const changed = new Set(s.non_default.map(l => l.split('=')[0]))
  const atDefault = [
    s.locations ? '' : 'locations = every location',
    s.where ? '' : 'where = none',
    ...(['on_error', 'skip_computed', 'save'] as const).map(k => (changed.has(k) || s[k] == null ? '' : `${k} = ${s[k]}`)),
  ].filter(Boolean)
  return { shown, atDefault }
}

/** The `locations=` selection in words. */
export function locationsText(locations: LocationFilterWire | null | undefined): string {
  if (!locations) return 'every location'
  if (locations.text) return locations.text
  const parts = (locations.include ?? []).map(prefix => prefix.map(([k, v]) => `${k}=${v}`).join(' / '))
  let text = parts.length ? parts.join('; ') : 'every location'
  for (const [key, values] of Object.entries(locations.exclude_levels ?? {})) {
    text += `; without ${key} in [${values.join(', ')}]`
  }
  return text
}

export function keysText(keys: Record<string, string>): string {
  const parts = Object.entries(keys).map(([k, v]) => `${k}=${v}`)
  return parts.length ? parts.join(', ') : '(everything)'
}

/** The banner's colour family for a run verdict. */
export function verdictTone(verdict: Verdict): 'ok' | 'warn' | 'bad' | 'neutral' {
  if (verdict === 'ok') return 'ok'
  if (verdict === 'partial' || verdict === 'stopped') return 'warn'
  if (verdict === 'failed' || verdict === 'cancelled') return 'bad'
  return 'neutral'
}

/** The banner's hover text: every verdict, its glyph, name and meaning. */
export function legendText(legend: VerdictLegendEntry[] | undefined): string {
  return (legend ?? []).map(e => `${e.glyph}  ${e.label}: ${e.meaning}`).join('\n')
}

/** One stored column's shapes in a few words: "all 3×1200", "lengths
 *  900–1,200", or the most common shapes. */
export function columnShapeText(col: ColumnProfile): string {
  if (col.distinct_shapes === 0) return 'no data'
  if (col.distinct_shapes === 1) return `all ${col.shapes[0].shape}`
  const oneD = col.shapes.every(s => /^\d+$/.test(s.shape))
  const lo = col.cells.min_length, hi = col.cells.max_length
  if (oneD && lo != null && hi != null) return `lengths ${lo.toLocaleString()}–${hi.toLocaleString()}`
  const shown = col.shapes.map(s => `${s.shape} ×${s.count}`).join(', ')
  return col.distinct_shapes > col.shapes.length ? `${shown}, …` : shown
}

/** An output's shape: one line per group of columns with the same shape
 *  text ("Fx, Fy: lengths 900–1,200"); a single column is just its text. */
export function shapeLines(profile: VariableProfile | undefined): string[] {
  if (!profile) return []
  const cols = Object.entries(profile.columns)
  if (cols.length === 0) return []
  if (cols.length === 1) return [columnShapeText(cols[0][1])]
  const groups = new Map<string, string[]>()
  for (const [name, col] of cols) {
    const text = columnShapeText(col)
    groups.set(text, [...(groups.get(text) ?? []), name])
  }
  return [...groups.entries()].map(([text, names]) => `${names.join(', ')}: ${text}`)
}
