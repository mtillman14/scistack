/**
 * Which node a selection points at after the canvas is rebuilt.
 *
 * The server re-keys nodes: a variable placed by hand
 * (`var__SeasonAvg__or1squ`) graduates onto its canonical id
 * (`var__SeasonAvg::main`) once a run writes it, and a function node is
 * re-keyed to the id grammar. Matching the selection by id alone dropped it
 * on that refresh, closing the sidebar and the Plot Studio inside it under
 * the user's cursor (the Best Player e2e journey, 2026-12-09: "Open Plot
 * Studio →" / "Advanced" never found).
 *
 * Kept: the same id; else the ONE node of the same type and label (the
 * re-keyed node). Two candidates (a function placed twice) are ambiguous and
 * clear the selection, as before.
 */

export interface SelectableNode {
  id: string
  type?: string
  data?: unknown
}

function labelOf(node: SelectableNode): string | undefined {
  const label = (node.data as { label?: unknown } | undefined)?.label
  return typeof label === 'string' ? label : undefined
}

export function followSelection<N extends SelectableNode>(selected: SelectableNode, nodes: N[]): N | null {
  const same = nodes.find(n => n.id === selected.id)
  if (same) return same
  const label = labelOf(selected)
  if (label === undefined) return null
  const candidates = nodes.filter(n => n.type === selected.type && labelOf(n) === label)
  return candidates.length === 1 ? candidates[0] : null
}
