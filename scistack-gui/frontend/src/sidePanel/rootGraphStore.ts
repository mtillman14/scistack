/**
 * The browser GUI's twin of the extension's `relayGraph` (extension/src/
 * sidePanel.ts): the canvas publishes every `get_pipeline` reply here, and
 * the left panel (same page) reads the latest one that describes a whole
 * pipeline. So the Steps tab and the Data tab's out-of-date colours show the
 * canvas's own verdicts, with no endpoint of their own
 * (docs/claude/left-panel.md).
 *
 * Which reply that is, the backend says: `whole_pipeline` (graph_service.
 * build_graph, from scope_service.is_hypothesis). It is true for the open
 * hypothesis tab, whichever one, and false for a submodule the canvas
 * descended into: the panel always describes the whole pipeline. Nothing
 * here compares a scope id with 'main'.
 *
 * React-free so node --test can run it (tsconfig.test.json).
 */

/** Whether the backend marked this graph as the one the left panel shows. */
export function isWholePipelineGraph(graph: unknown): boolean {
  return (graph as { whole_pipeline?: unknown } | null)?.whole_pipeline === true
}

type Listener = (graph: unknown) => void

let latest: unknown = null
const listeners = new Set<Listener>()

/** Returns whether the graph was taken (false for a submodule's). */
export function publishRootGraph(graph: unknown): boolean {
  const g = graph as { nodes?: unknown[]; pipeline_id?: string } | null
  if (!isWholePipelineGraph(graph)) {
    console.debug(`[side] graph of '${g?.pipeline_id}' not published: not a whole pipeline`)
    return false
  }
  latest = graph
  const n = g?.nodes?.length ?? 0
  console.debug(
    `[side] graph of '${g?.pipeline_id}' published (${n} nodes, ${listeners.size} listener(s))`,
  )
  for (const fn of listeners) fn(graph)
  return true
}

/** No canvas is on screen: the panel then shows every pipeline's runs and
 *  data, not the last canvas's. */
export function forgetRootGraph(): void {
  if (latest === null) return
  latest = null
  console.debug('[side] graph forgotten: no pipeline is on screen')
  for (const fn of listeners) fn(null)
}

export function latestRootGraph(): unknown {
  return latest
}

export function subscribeRootGraph(fn: Listener): () => void {
  listeners.add(fn)
  return () => {
    listeners.delete(fn)
  }
}

/** Tests only: forget the stored graph and every listener. */
export function resetRootGraphStore(): void {
  latest = null
  listeners.clear()
}
