// "Colour by" on a layer (`Layer.colour_by`; scistackplot model/slots.py
// `colour_by_of` is the one reader): a schema key's name, or a grouping (a
// column of the layer's own variable, or another variable at one variant).
//
// Pure helpers for the rail's select: what an option's value is, and what a
// stored choice reads as. What may colour a variable is the backend's
// (`plot_grouping_graph` / `plot_grouping_columns`, the Group by offers).
import type { FactorVariable } from '../../generated/api-types'

export type ColourBy = string | FactorVariable | null | undefined

/** The `<select>` value of a choice: '' for none, stable for equal choices. */
export function colourByValue(choice: ColourBy): string {
  if (!choice) return ''
  if (typeof choice === 'string') return `key:${choice}`
  return `var:${choice.variable}\u0000${choice.column ?? ''}`
}

/** How a choice reads in the rail: `cycle`, `Gender`, `SegmentedEMG.Side`. */
export function colourByLabel(choice: ColourBy): string {
  if (!choice) return ''
  if (typeof choice === 'string') return choice
  return choice.column ? `${choice.variable}.${choice.column}` : choice.variable
}
