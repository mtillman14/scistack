/**
 * The figure menu of a canvas `plot_` node (NodeFigureView): which of the
 * node's figures is shown. React-free.
 */

/** One figure the node draws (`scidb.run.figure_preview.FigurePreview`). */
export interface NodeFigureInfo {
  location: Record<string, unknown>
  inputs: Record<string, unknown>
  variables: Record<string, string>
  variant: Record<string, unknown>
  path: string | null
}

/** Where the figure on screen is in a redrawn list: the same label when it is
 *  still there (the code or the wiring may have changed the list), else the
 *  same place, never past the end. */
export function keepChoice(labels: string[], shown: string | null, index: number): number {
  const at = shown === null ? -1 : labels.indexOf(shown)
  if (at >= 0) return at
  return Math.max(0, Math.min(index, labels.length - 1))
}

/** The name Save as… offers: the run's own file name for this figure. */
export function suggestedName(figure: NodeFigureInfo | null, fn: string): string {
  const name = (figure?.path ?? '').split(/[\\/]/).pop()
  return name || `${fn}.png`
}

/** What the figure was drawn from, one line each. */
export function drawnFrom(figure: NodeFigureInfo | null): string[] {
  if (!figure) return []
  const text = (values: Record<string, unknown>) =>
    Object.entries(values).map(([k, v]) => `${k} = ${String(v)}`).join(', ')
  const inputs = Object.entries(figure.variables).map(([param, variable]) => `${param} ← ${variable}`).join(', ')
  return [text(figure.location), inputs, text(figure.variant)].filter(Boolean)
}
