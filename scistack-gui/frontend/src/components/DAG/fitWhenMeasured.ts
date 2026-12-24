/**
 * When the canvas may be fitted to its nodes. React Flow measures nodes in
 * batches as they render and fits the ones measured so far, so a fit that is
 * asked for early zooms in on a part of the pipeline.
 */
interface Measurable {
  hidden?: boolean
  measured?: { width?: number; height?: number }
}

/** Whether there are nodes and all of them have a size (hidden ones never get one). */
export function allMeasured(nodes: readonly Measurable[]): boolean {
  const shown = nodes.filter(n => !n.hidden)
  return shown.length > 0 && shown.every(n => !!n.measured?.width && !!n.measured?.height)
}
