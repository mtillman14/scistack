/**
 * The breadcrumb after stepping into a pipeline.
 *
 * Nesting can't repeat: placing a pipeline refuses a cycle. So a pipeline already
 * on the path means the click came from something out of date (a canvas that
 * hadn't caught up), or from a path `jumpTo` built without one parent holding the
 * next. Going back to the existing crumb gets the user where they asked in every
 * case, and never leaves the click doing nothing.
 *
 * Pure: no React, no RPC. ScopeProvider owns the state and the logging.
 */

export function descendInto<C extends { pipeline_id: string }>(path: C[], crumb: C): C[] {
  const existing = path.findIndex(c => c.pipeline_id === crumb.pipeline_id)
  if (existing < 0) return [...path, crumb]
  if (existing === path.length - 1) return path
  return path.slice(0, existing + 1)
}

/**
 * The breadcrumb after opening a pipeline by name (the sidebar's submodule
 * list, a "where it is used" link), not by stepping into a placement.
 *
 * A hypothesis is its own root: every hypothesis tab is top-level, and `main`
 * is only the default one. A submodule opens under the hypothesis the user is
 * in (the path's first crumb), whichever that is.
 */
export function jumpPath<C extends { pipeline_id: string }>(
  path: C[],
  crumb: C,
  isHypothesis: boolean,
): C[] {
  if (isHypothesis) return [crumb]
  const root = path[0]
  if (!root) return [crumb]
  return root.pipeline_id === crumb.pipeline_id ? [root] : [root, crumb]
}
