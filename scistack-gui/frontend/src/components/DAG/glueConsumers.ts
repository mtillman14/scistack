/**
 * The function nodes a glue node feeds, for "🧪 Test glue".
 *
 * A glue node never runs on its own: it runs as part of its consumer's run.
 * Testing it therefore means a glue test of the CONSUMER (run_options.glue_test,
 * scistack_gui.services.run_service), so the menu needs the consumers. A glue
 * may feed another glue first (a chain), so this follows glue -> glue edges
 * until it reaches function nodes. A cycle is cut, never followed forever.
 *
 * Pure: no React, so node --test runs it (tsconfig.test.json).
 */

export interface GlueGraphNode {
  id: string
  type?: string
  data?: unknown
}

export interface GlueGraphEdge {
  source: string
  target: string
}

export interface GlueConsumer {
  nodeId: string
  functionName: string
  outputs: string[]
  language?: string
  schemaLevel?: string[] | null
  runOptions?: Record<string, unknown> | null
}

export function glueConsumers(
  glueId: string,
  nodes: GlueGraphNode[],
  edges: GlueGraphEdge[],
): GlueConsumer[] {
  const byId = new Map(nodes.map(n => [n.id, n]))
  const seen = new Set<string>([glueId])
  const queue = [glueId]
  const found: GlueConsumer[] = []
  while (queue.length) {
    const current = queue.shift()!
    for (const e of edges) {
      if (e.source !== current || seen.has(e.target)) continue
      seen.add(e.target)
      const node = byId.get(e.target)
      if (!node) continue
      if (node.type === 'glueNode') {
        queue.push(node.id)
      } else if (node.type === 'functionNode') {
        const d = (node.data ?? {}) as {
          label?: string
          output_types?: string[]
          language?: string
          schemaLevel?: string[] | null
          runOptions?: Record<string, unknown> | null
        }
        found.push({
          nodeId: node.id,
          functionName: String(d.label ?? node.id),
          outputs: d.output_types ?? [],
          language: d.language,
          schemaLevel: d.schemaLevel ?? null,
          runOptions: d.runOptions ?? null,
        })
      }
    }
  }
  return found
}
