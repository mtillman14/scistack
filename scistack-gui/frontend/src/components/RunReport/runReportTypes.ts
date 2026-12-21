/**
 * The run report's wire types and the frontend's few rules about it.
 *
 * Every count, status label, sentence and attention item is the backend's
 * (scidb.provenance.run_report through `run_report`; docs/claude/run-report.md).
 * What lives here: which runs a `run_done` asks to be shown, whether the
 * window opens by itself, how a tab is flagged, and number formatting.
 */

import type { StepVerdict } from '../DAG/stepVerdict'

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
  exclusions: { keys: Record<string, string>; reason: string; changed_at: string | null }[]
  marks: { variable: string; keys: Record<string, string>; expected: boolean; reason: string }[]
  attention: Attention[]
  notes: string[]
  /** The step verdict's reasons (scidb.provenance.status.run_verdict). */
  verdict?: StepVerdict | null
  /** "Changed schema key combinations" (scidb.provenance.combo_changes). */
  combo_changes?: ComboChanges | null
  /** "What looks odd?": the anomaly findings the run stored. */
  findings?: RunFinding[]
  /** Every run verdict's glyph, label and meaning: the banner's legend. */
  verdict_legend?: VerdictLegendEntry[]
}

export interface ChangeGroup {
  reason: 'new_data' | 'included_again' | 'excluded' | 'gone'
  label: string
  count: number
  compact: string[]
  locations: Record<string, string>[]
  truncated: boolean
}

export interface VariableChanges {
  variable: string
  headline: string
  before: number
  after: number
  added: ChangeGroup[]
  removed: ChangeGroup[]
}

export interface ComboChanges {
  run_id: string
  compared_to: { run_id: string; started_at: string | null } | null
  variables: VariableChanges[]
}

export interface RunFinding {
  location: Record<string, string>
  variable: string | null
  record_id: string
  kind: string
  label: string
  text: string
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

/** One function node a run covered that left a stored run (`run_done.reports`). */
export interface ReportEntry {
  node_id: string | null
  function_name: string
  run_ids: string[]
}

/** One tab of the window: a function node, opened on one of its runs. */
export interface ReportTab {
  nodeId: string | null
  functionName: string
  /** The run to open on; null = the node's newest (a right-click). */
  runId: string | null
  /** The node's output variable types, to tell two nodes of one function apart. */
  outputs?: string[]
}

/** `run_done.reports`, defensively: an older backend sends none. */
export function readReports(raw: unknown): ReportEntry[] {
  if (!Array.isArray(raw)) return []
  const out: ReportEntry[] = []
  for (const item of raw) {
    if (!item || typeof item !== 'object') continue
    const e = item as Record<string, unknown>
    const runIds = Array.isArray(e.run_ids) ? e.run_ids.filter((r): r is string => typeof r === 'string' && r !== '') : []
    if (runIds.length === 0) continue
    out.push({
      node_id: typeof e.node_id === 'string' && e.node_id ? e.node_id : null,
      function_name: typeof e.function_name === 'string' ? e.function_name : '',
      run_ids: runIds,
    })
  }
  return out
}

/** The tabs a finished run opens: one per function node, on its last stored
 * run (an EachOf leaves several; the picker reaches the others). */
export function tabsOf(entries: ReportEntry[]): ReportTab[] {
  return entries.map(e => ({
    nodeId: e.node_id,
    functionName: e.function_name,
    runId: e.run_ids[e.run_ids.length - 1],
  }))
}

/**
 * The tabs the window opens by itself when a run ends; none = it stays shut.
 *
 * A step whose verdict is "Nothing ran" (zero combinations, or no input data
 * at any of them) always opens it, ticked or not: nothing else on screen says
 * why (user decision 2026-12-21). Such steps come first, so the window opens
 * on one. The other steps join only with "Open after every run" ticked, and
 * open the window when something was computed or already up to date. Failed
 * runs keep their own surfaces (node badge, Failures panel).
 */
export function tabsToOpen(enabled: boolean, tabs: ReportTab[], summaries: RunSummary[]): ReportTab[] {
  const byRun = new Map(summaries.map(s => [s.run_id, s]))
  const nothingRan = (t: ReportTab) => t.runId != null && byRun.get(t.runId)?.verdict === 'nothing_ran'
  const first = tabs.filter(nothingRan)
  if (!enabled) return first
  if (first.length === 0 && !summaries.some(s => s.computed + s.up_to_date > 0)) return []
  return [...first, ...tabs.filter(t => !nothingRan(t))]
}

/** A tab is flagged when anything is marked "problem"; `pending` until read. */
export function tabTone(report: RunReport | undefined, data?: RunReportData): 'pending' | 'problem' | 'ok' {
  if (!report) return 'pending'
  const items = [...report.attention, ...(data?.attention ?? [])]
  return items.some(a => a.severity === 'problem') ? 'problem' : 'ok'
}

/** Problems first, then notes; the backend's order within each. */
export function attentionOf(report: RunReport, data?: RunReportData): Attention[] {
  const items = [...report.attention, ...(data?.attention ?? [])]
  return [...items.filter(a => a.severity === 'problem'), ...items.filter(a => a.severity !== 'problem')]
}

export const AUTO_OPEN_STORAGE_KEY = 'scistack.runReport.autoOpen'

/** Off unless the user ticked it ("on"). Off by default since 2026-12-02:
 *  double-click a run in the left panel's Runs tab to see its report. */
export function parseAutoOpen(stored: string | null): boolean {
  return stored === 'on'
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
