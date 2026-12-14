// Pure helpers of the "Group by" row (GroupByRow.tsx). What a set MEANS is
// the backend's (`scistackplot.model.partition`); this only builds the set
// a click writes.
/** One key a layer may be split by (`group_by_report`'s offers). */
export interface GroupByOffer {
  key: string
  chosen: boolean
  available: boolean
  reason: string | null
}

/** What the rail's "Group by" row shows for one layer. */
export interface GroupByInfo {
  /** The keys that split its marks, outermost first. */
  keys: string[]
  /** Whether the set is the layer's own, or still read from an older level. */
  stored: boolean
  /** The figure's keys: they always split the first shown layer. */
  figure_keys: string[]
  /** The keys split by the figure's "One panel per": always in the set,
   *  never offered here (`levels.group_by_report`). */
  panel_keys?: string[]
  offers: GroupByOffer[]
  averages: string[]
  every_record: boolean
  /** The row's name: "One line per" (`partition.mark_label`, the owner). */
  label: string
  marks_text: string
  /** The layer's Colour by key when its Group by leaves it out: colour is
   *  paint and never splits the marks, so nothing is painted until the key
   *  is ticked (`levels.group_by_report`). */
  unpainted?: string | null
}


/** The set after toggling `key`, in the offers' order, with the figure's
 *  own keys kept in front (the first shown layer is always split by them)
 *  and the panels' keys kept (they split whatever is ticked here). */
export function toggledGroupBy(info: GroupByInfo, key: string): string[] {
  const chosen = info.offers.filter(o => (o.key === key ? !o.chosen : o.chosen)).map(o => o.key)
  return [...info.figure_keys, ...chosen, ...(info.panel_keys ?? [])]
}

/** Every key the layer can be split by: "Every record". */
export function everyGroupByKey(info: GroupByInfo): string[] {
  return [...info.figure_keys, ...info.offers.map(o => o.key), ...(info.panel_keys ?? [])]
}

/** No key ticked: "One per figure" (one mark per panel where there are panels). */
export function noGroupByKey(info: GroupByInfo): string[] {
  return [...info.figure_keys, ...(info.panel_keys ?? [])]
}
