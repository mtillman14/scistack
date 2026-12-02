/**
 * The browser GUI's twin of the extension's `relayGraph` (extension/src/
 * sidePanel.ts): the canvas publishes every ROOT `get_pipeline` reply here,
 * and the left panel (same page) reads it. So the Steps tab and the Data
 * tab's out-of-date colours show the canvas's own verdicts, with no endpoint
 * of their own (docs/claude/left-panel.md).
 *
 * Nested scopes (a sub-pipeline the canvas descended into) are ignored: the
 * panel always describes the whole pipeline.
 *
 * React-free so node --test can run it (tsconfig.test.json).
 */

/** The canvas's top-level scope id; undefined/'' also mean the root. */
export const ROOT_SCOPE = 'main'

export function isRootScope(scope: string | null | undefined): boolean {
  return !scope || scope === ROOT_SCOPE
}

type Listener = (graph: unknown) => void

let latest: unknown = null
const listeners = new Set<Listener>()

/** Returns whether the graph was taken (false for a nested scope). */
export function publishRootGraph(scope: string | null | undefined, graph: unknown): boolean {
  if (!isRootScope(scope)) return false
  latest = graph
  const n = (graph as { nodes?: unknown[] } | null)?.nodes?.length ?? 0
  console.debug(`[side] graph published (${n} nodes, ${listeners.size} listener(s))`)
  for (const fn of listeners) fn(graph)
  return true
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
