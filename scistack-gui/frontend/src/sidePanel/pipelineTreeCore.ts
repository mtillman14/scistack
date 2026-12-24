/**
 * The left panel's Steps tab rules (GitHub #28), with no React import so
 * `npm test` runs them. Moved here from extension/src when the Activity Bar
 * view became a webview (SidePanel.tsx, docs/claude/left-panel.md).
 *
 * Data: the step verdicts already built for the canvas. The extension host
 * relays every root `get_pipeline` reply the canvas fetches to the panel
 * (dagPanel.ts → sidePanel.ts), so no endpoint is added (grug: keep the
 * endpoint count down).
 * Every word is scidb's (`node.data.verdict`, attached by
 * services/step_status_service); this module orders steps and shapes rows.
 */

export interface WireVerdict {
  word: string
  glyph: string
  label: string
  status_line: string
  chip: string
  new_chip: string
  mixed_chip?: string
  reasons: { kind: string; count: number | null; text: string; locations?: Record<string, string>[] }[]
  needs_running: boolean
}

export interface WireNode {
  id: string
  type: string
  data: {
    label?: string
    output_types?: string[]
    verdict?: WireVerdict
    outdated_variants?: number
    total_records?: number
  }
}

export interface WireEdge { source: string; target: string }

export interface WireExclusion {
  keys: Record<string, string>
  reason: string
  changed_at: string | null
  variable: string | null
}

export interface GraphPayload {
  nodes?: WireNode[]
  edges?: WireEdge[]
  pipeline_id?: string
  exclusions?: WireExclusion[]
  /** What this pipeline contains, submodules at any depth included
   *  (scope_service.pipeline_members): each variable with its outdated
   *  variant count, and every function a run may be recorded under. Absent
   *  from an older backend or a build without run states. */
  pipeline_members?: { variables: Record<string, number>; functions: string[] } | null
}

export interface StepRow {
  nodeId: string
  label: string
  description: string
  tooltip: string
  glyph: string
  needsRunning: boolean
  reasons: { kind: string; text: string }[]
  outputs: { variable: string; description: string }[]
}

/** The nodes feeding each node, nearest first, stopping at (and including)
 *  the first node of a kind in *stopAt* on each path. */
function upstreamOf(graph: GraphPayload, stopAt: ReadonlySet<string>): (id: string) => WireNode[] {
  const byId = new Map((graph.nodes ?? []).map(n => [n.id, n]))
  const sources = new Map<string, string[]>()
  for (const e of graph.edges ?? []) {
    if (!byId.has(e.source) || !byId.has(e.target)) continue
    sources.set(e.target, [...(sources.get(e.target) ?? []), e.source])
  }
  return id => {
    const seen = new Set<string>([id])
    const out: WireNode[] = []
    const queue = [...(sources.get(id) ?? [])]
    while (queue.length) {
      const next = queue.shift()!
      if (seen.has(next)) continue
      seen.add(next)
      const node = byId.get(next)!
      out.push(node)
      if (!stopAt.has(node.type)) queue.push(...(sources.get(next) ?? []))
    }
    return out
  }
}

const FUNCTION = new Set(['functionNode'])
const PRODUCERS = new Set(['functionNode', 'pipelineNode', 'inputPortNode'])

/** Where an input of a step comes from, on this canvas. */
export type InputSource =
  | { kind: 'step'; node: WireNode }
  | { kind: 'elsewhere'; text: string }

/** The step that made *variable* for the function node *nodeId*, followed
 *  back through glue and merge nodes; or, in words, why there is none here. */
export function inputSource(graph: GraphPayload, nodeId: string, variable: string): InputSource {
  const upstream = upstreamOf(graph, PRODUCERS)
  const node = upstream(nodeId).find(n => n.type === 'variableNode' && n.data.label === variable)
  const made = node ? upstream(node.id).filter(n => PRODUCERS.has(n.type)) : []
  const step = made.find(n => n.type === 'functionNode')
  if (step) return { kind: 'step', node: step }
  const inside = made.find(n => n.type === 'pipelineNode')
  if (inside) return { kind: 'elsewhere', text: `${variable} is made inside the submodule ${inside.data.label ?? ''}. Double-click it on the canvas to go in.` }
  if (made.length > 0) return { kind: 'elsewhere', text: `${variable} comes in through this submodule's input port ${made[0].data.label ?? ''}.` }
  return { kind: 'elsewhere', text: `No step on this canvas makes ${variable}: it was saved by hand, or by code outside this canvas.` }
}

/** Function nodes in pipeline order: a topological sort over what feeds
 *  what, through variables, glue, merge and submodule nodes; ties by label. */
export function stepsInOrder(graph: GraphPayload): WireNode[] {
  const nodes = graph.nodes ?? []
  const fns = nodes.filter(n => n.type === 'functionNode')
  const walk = upstreamOf(graph, FUNCTION)
  const upstream = new Map(fns.map(f => [
    f.id, new Set(walk(f.id).filter(n => n.type === 'functionNode').map(n => n.id)),
  ]))
  const out: WireNode[] = []
  const done = new Set<string>()
  const remaining = [...fns].sort((a, b) => (a.data.label ?? '').localeCompare(b.data.label ?? ''))
  while (remaining.length) {
    const i = remaining.findIndex(f => [...(upstream.get(f.id) ?? [])].every(u => done.has(u)))
    const next = remaining.splice(i >= 0 ? i : 0, 1)[0] // a cycle: take the first
    done.add(next.id)
    out.push(next)
  }
  return out
}

export function stepRows(graph: GraphPayload): StepRow[] {
  const vars = new Map((graph.nodes ?? []).filter(n => n.type === 'variableNode').map(n => [n.data.label ?? '', n]))
  return stepsInOrder(graph).map(n => {
    const v = n.data.verdict
    const chips = [v?.chip, v?.mixed_chip, v?.new_chip].filter(Boolean).join(' · ')
    return {
      nodeId: n.id,
      label: n.data.label ?? n.id,
      glyph: v?.glyph ?? '○',
      description: v ? `${v.glyph} ${v.label}${chips ? ` — ${chips}` : ''}` : 'no verdict yet',
      tooltip: v?.status_line ?? 'Not judged yet (open or refresh the canvas).',
      needsRunning: v?.needs_running ?? true,
      reasons: (v?.reasons ?? []).map(r => ({ kind: r.kind, text: r.text })),
      outputs: (n.data.output_types ?? []).map(variable => {
        const vn = vars.get(variable)
        const outdated = vn?.data.outdated_variants ?? 0
        const records = vn?.data.total_records
        return {
          variable,
          description: [
            records !== undefined ? `${records} record(s)` : '',
            outdated ? `${outdated} outdated variant(s)` : '',
          ].filter(Boolean).join(' · '),
        }
      }),
    }
  })
}

export function exclusionRows(graph: GraphPayload): { label: string; description: string }[] {
  return (graph.exclusions ?? []).map(e => ({
    label: Object.entries(e.keys).map(([k, v]) => `${k}=${v}`).join(', ') + (e.variable ? ` (${e.variable})` : ''),
    description: `${e.reason}${e.changed_at ? ` · ${e.changed_at.slice(0, 16).replace('T', ' ')}` : ''}`,
  }))
}
