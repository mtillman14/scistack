/**
 * The step verdict as the canvas shows it (GitHub #28).
 *
 * Every word, glyph and count is scidb's (`scidb.provenance.status`, attached
 * to the node by `services/step_status_service.attach_step_verdicts`). This
 * module only picks the chip's tone, so the node, the Activity Bar tree and
 * the run report draw the same verdict the same way. The node colour stays
 * green/red ("does this need running?"); the chip says why.
 */

export type VerdictWord = 'succeeded' | 'not_complete'

export interface VerdictReason {
  kind: string
  count: number | null
  glyph: string
  text: string
  locations?: Record<string, string>[]
}

/** One part of "How it stands now"; `state` names the rows it is about. */
export interface StandingPart {
  state: string
  text: string
}

export interface StepVerdict {
  function_name: string
  word: VerdictWord
  glyph: string
  label: string
  status_line: string
  /** The status line in parts, an outdated one saying what changed (scidb `StepVerdict.standing`). */
  standing: StandingPart[]
  chip: string
  new_chip: string
  /** `⚠ 2 trials mixed`: results of more than one save at one place. */
  mixed_chip: string
  reasons: VerdictReason[]
  new: number
  excluded: number
  /** Expected locations the step's own selection leaves out. */
  not_selected: number
  counted: number
  present: number
  /** Planned locations per state: the coverage bar. */
  state_counts?: Record<string, number>
  /** The same in words (scidb `StepVerdict.coverage_text`). */
  coverage_text?: string
  needs_running: boolean
  /** The keys the step runs per; null when that is not known. */
  level?: string[] | null
  notes?: string[]
}

/** The coverage bar's parts, left to right: up to date, outdated, failed, not
 *  there yet. Excluded locations are not expected, so they take no room.
 *  Empty = nothing to count, no bar. */
export type CoverageTone = 'ok' | 'outdated' | 'failed' | 'absent'

export function coverageParts(v: Pick<StepVerdict, 'state_counts'> | null | undefined): { tone: CoverageTone; count: number }[] {
  const n = v?.state_counts ?? {}
  const sum = (...states: string[]) => states.reduce((t, s) => t + (n[s] ?? 0), 0)
  const parts: { tone: CoverageTone; count: number }[] = [
    { tone: 'ok', count: sum('present') },
    { tone: 'outdated', count: sum('outdated') },
    { tone: 'failed', count: sum('failed') },
    { tone: 'absent', count: sum('missing', 'missing_input', 'new', 'not_run') },
  ]
  return parts.filter(p => p.count > 0)
}

export type ChipTone = 'problem' | 'warning' | 'info' | 'none'

/** Reasons that mean "something is wrong here", not "run me". */
const PROBLEM_KINDS = new Set(['failed', 'missing_input', 'disconnected', 'cancelled', 'stopped'])

/** The reason chip's tone: a problem (red), a stale result (amber), informational (grey: exclusions, or locations the step's
 *  selection leaves out), or no chip at all. */
export function chipTone(v: StepVerdict | null | undefined): ChipTone {
  if (!v || !v.chip) return 'none'
  const top = v.reasons[0]
  if (top) return PROBLEM_KINDS.has(top.kind) ? 'problem' : 'warning'
  return 'info'
}

/** What the reason chip is about, in scidb's order (`StepVerdict.chip`). */
export function chipKind(v: StepVerdict): string {
  return v.reasons[0]?.kind ?? (v.excluded ? 'excluded' : 'not_selected')
}

/** The tooltip: the whole status line, then each reason. */
export function verdictTitle(v: StepVerdict): string {
  const lines = [v.status_line, ...v.reasons.map(r => r.text), ...(v.notes ?? [])]
  return [...new Set(lines.filter(Boolean))].join('\n')
}

/** The states the Step view's rows are filtered to when a chip or a left-panel
 *  reason is clicked; none = every row. */
export function statesForReason(kind: string | undefined): string[] {
  switch (kind) {
    case 'failed': return ['failed']
    case 'missing': return ['missing']
    case 'missing_input': return ['missing_input']
    case 'not_run': return ['not_run', 'new']
    case 'code_changed':
    case 'inputs_changed': return ['outdated']
    case 'excluded': return ['excluded']
    case 'new': return ['new']
    // Among them `not_selected`: the Step view's rows are the places the step
    // covers, so what it leaves out is a sentence there, never a row.
    default: return []
  }
}
