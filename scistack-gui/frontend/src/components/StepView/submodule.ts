/**
 * What a submodule's node carries for its Step view (`data.inside`, `group`,
 * `why`: `services/submodule_status_service.describe`), and finding a step in
 * it. Every word, state and order is the backend's.
 */

import type { StandingPart } from '../DAG/stepVerdict.js'
import type { InputSource, WireNode } from '../../sidePanel/pipelineTreeCore.js'

export interface InsideStep {
  kind: 'step'
  /** The step's canvas node id, without the canvas it is placed on. */
  ref: string
  label: string
  /** Its function, and what it writes when that function is used twice inside. */
  title: string
  state: string
  needs_running: boolean
  glyph: string
  standing: StandingPart[]
  waits_on: string[]
  judged_as: { function_name: string; outputs?: string[] } | null
}

/** scidb `step_group.GroupStatus.to_dict`. */
export interface GroupStatus {
  state_counts: Record<string, number>
  coverage_text: string
  standing: StandingPart[]
  /** The steps to look at first. */
  starts_at: { ref: string; label: string; state: string; text: string }[]
  /** What needs running, in order. */
  to_run: { ref: string; label: string }[]
}

export interface InsideSubmodule {
  kind: 'submodule'
  /** The placement (`use_id`). */
  ref: string
  pipeline_id: string
  binding?: unknown
  label: string
  title: string
  state: string | null
  inside: Inside[]
  output_variables: string[]
  group: GroupStatus | null
  why: { text: string; ref: string | null; more: number } | null
}

export type Inside = InsideStep | InsideSubmodule

/** An entry and the submodules around it, outermost first (for a submodule,
 *  without itself). */
export interface Found<E extends Inside = Inside> {
  entry: E
  around: InsideSubmodule[]
}

interface CanvasNode { id: string; type?: string; data: unknown }

/** A submodule node of the canvas in the same form as the ones inside it. */
export function submoduleOf(node: CanvasNode): InsideSubmodule | null {
  const d = node.data as Partial<InsideSubmodule> & { child_pipeline_id?: string; run_state?: string }
  if (node.type !== 'pipelineNode' || !d.inside) return null
  return {
    kind: 'submodule', ref: node.id, pipeline_id: d.child_pipeline_id ?? '', binding: d.binding,
    label: d.label ?? '', title: d.label ?? '', state: d.run_state ?? null,
    inside: d.inside, output_variables: d.output_variables ?? [], group: d.group ?? null, why: d.why ?? null,
  }
}

/** *ref* (a step or a submodule) in the submodules drawn on the canvas, the
 *  placement *via* first: the same submodule can be placed twice. */
export function findInside(nodes: readonly CanvasNode[], ref: string, via?: string): Found | null {
  const search = (entry: Inside, around: InsideSubmodule[]): Found | null => {
    if (entry.ref === ref) return { entry, around }
    if (entry.kind === 'step') return null
    for (const e of entry.inside) {
      const found = search(e, [...around, entry])
      if (found) return found
    }
    return null
  }
  const drawn = nodes.map(submoduleOf).filter((s): s is InsideSubmodule => s !== null)
  drawn.sort((a, b) => Number(b.ref === via) - Number(a.ref === via))
  for (const s of drawn) {
    const found = search(s, [])
    if (found) return found
  }
  return null
}

/** Its steps, nested submodules' included, in order: what the arrows walk. */
export function stepsOf(sub: InsideSubmodule): InsideStep[] {
  return sub.inside.flatMap(e => (e.kind === 'step' ? [e] : stepsOf(e)))
}

/** Everything inside, submodules too. */
export function inOrder(sub: InsideSubmodule): Inside[] {
  return sub.inside.flatMap(e => (e.kind === 'step' ? [e] : [e, ...inOrder(e)]))
}

/** The step inside *around* that writes *variable*, the nearest submodule
 *  first; null when none does. */
export function madeInside(around: readonly InsideSubmodule[], variable: string): InputSource | null {
  for (const sub of [...around].reverse()) {
    const step = stepsOf(sub).find(s => s.judged_as?.outputs?.includes(variable))
    if (step) return { kind: 'step', node: { id: step.ref, type: 'functionNode', data: { label: step.label } } as WireNode }
  }
  return null
}

/** One line's "how it stands now". */
export function standingText(e: Inside): string {
  if (e.kind === 'submodule') {
    if (!e.why) return 'nothing to run'
    return e.why.text + (e.why.more ? ` (+${e.why.more} more)` : '')
  }
  const waits = e.waits_on.length ? ` · waits on ${e.waits_on.join(', ')}` : ''
  return e.standing.map(p => p.text).join(' · ') + waits
}
