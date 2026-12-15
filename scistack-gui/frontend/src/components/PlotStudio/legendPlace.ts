/**
 * Figure > Legend: where the legend goes. Pure, so `npm test` runs it.
 *
 * WHICH places exist is Python's (`scistackplot.reduce.legendplace`,
 * `LEGEND_PLACES`), reaching here as the generated `StyleOptions['legend']`;
 * this module only words them and picks the panel a corner legend names.
 * Which panel a stored `legend_panel` means is Python's too
 * (`legendplace.legend_panel_index`: no match = the first panel); the select
 * mirrors that so it shows the panel the figure drew the legend in.
 */
import type { StyleOptions } from '../../generated/api-types.js'
import { matchId, type MetaPanel } from './panelOverrides.js'

export type LegendPlace = NonNullable<StyleOptions['legend']>

/** Every place, in the order the select lists it. A `Record`, so a place
 *  Python adds fails the type check here until it is worded. */
export const LEGEND_PLACE_LABELS: Record<LegendPlace, string> = {
  auto: 'Automatic (right; below if it does not fit)',
  right: 'Right of the panels',
  left: 'Left of the panels',
  above: 'Above the panels',
  below: 'Below the panels',
  upper_right: 'Inside, upper right',
  upper_left: 'Inside, upper left',
  lower_right: 'Inside, lower right',
  lower_left: 'Inside, lower left',
}

export const LEGEND_PLACES = Object.keys(LEGEND_PLACE_LABELS) as LegendPlace[]

/** Whether the place is a corner inside a panel's axes. */
export function isInsidePlace(place: LegendPlace | null | undefined): boolean {
  return !!place && (place.startsWith('upper_') || place.startsWith('lower_'))
}

/** The panel select is offered for a corner place of a figure with several panels. */
export function offersLegendPanel(place: LegendPlace | null | undefined, panels: MetaPanel[]): boolean {
  return isInsidePlace(place) && panels.length > 1
}

/** The select's value: the stored panel when this figure has it, else the
 *  first panel (what the engine draws in). */
export function legendPanelId(stored: Record<string, string> | null | undefined, panels: MetaPanel[]): string {
  const wanted = matchId(stored ?? {})
  const found = panels.find(panel => matchId(panel.match) === wanted)
  return matchId((found ?? panels[0])?.match)
}

/** The match to store for the panel picked in the select. */
export function legendPanelMatch(id: string, panels: MetaPanel[]): Record<string, string> {
  return { ...(panels.find(panel => matchId(panel.match) === id)?.match ?? {}) }
}
