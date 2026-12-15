// What the backend reports about the keys that split one layer's marks
// (`capabilities.layers[].group_by`, `levels.group_by_report`). The key
// board (KeyBoard.tsx) is where they are chosen.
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

