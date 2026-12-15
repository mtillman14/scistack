/**
 * The Plot Studio controls rail (docs/claude/plot-studio-controls.md): the
 * Layers list, then LAYER (the selected layer's settings) → FIGURE → NOT YET
 * REDESIGNED, which holds the groups the three-section rail has not taken in
 * (DATA, STRUCTURE, STATISTICS). CHART's and APPEARANCE's sections are
 * mounted inside LAYER and FIGURE; design-only mode (StatStudio's rail)
 * still shows DATA and STRUCTURE as groups of their own.
 *
 * React-free, so `npm test` can run it. Three things live here:
 * - which groups exist and which start open, and the tolerant reader for the
 *   per-viewer open state (localStorage can hold anything, or nothing);
 * - the rail's width class, which the responsive rows read (the rail is
 *   user-resizable by drag; nothing may assume a width);
 * - the one-line summary each collapsed group shows. Summaries only DISPLAY
 *   the spec; they never decide anything the backend decides.
 */

export type GroupId =
  | 'layer' | 'data' | 'figure' | 'chart' | 'structure' | 'statistics' | 'appearance' | 'parked'
  // The two halves of the key board ("Where each key goes"), which is
  // pinned above the tabs: each folds on its own (user, 2026-12-15: once a
  // figure's or a layer's keys are set they are rarely touched again, and
  // the rail was out of room).
  | 'boardFigure' | 'boardLayer'

export const GROUP_ORDER: GroupId[] = [
  'layer', 'figure', 'parked', 'data', 'chart', 'structure', 'statistics', 'appearance', 'boardFigure', 'boardLayer',
]

/** Appearance is long and visited last, so it starts closed. */
export const DEFAULT_OPEN: Record<GroupId, boolean> = {
  layer: true,
  data: true,
  figure: true,
  chart: true,
  structure: true,
  statistics: true,
  appearance: false,
  // "Not yet redesigned": the controls the three-section rail has not
  // taken in yet (rail plan, D4). Closed until wanted.
  parked: false,
  boardFigure: true,
  boardLayer: true,
}

export const OPEN_GROUPS_STORAGE_KEY = 'scistack.plotStudio.openGroups'

/** Stored open state, falling back per group to the default for anything unreadable. */
export function parseOpenGroups(raw: string | null | undefined): Record<GroupId, boolean> {
  const open = { ...DEFAULT_OPEN }
  if (!raw) return open
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    return open
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return open
  for (const id of GROUP_ORDER) {
    const value = (parsed as Record<string, unknown>)[id]
    if (typeof value === 'boolean') open[id] = value
  }
  return open
}

export function serializeOpenGroups(open: Record<GroupId, boolean>): string {
  const out: Record<string, boolean> = {}
  for (const id of GROUP_ORDER) out[id] = open[id]
  return JSON.stringify(out)
}

// --- rail width ---------------------------------------------------------------

export type RailWidth = 'narrow' | 'normal' | 'wide'

/** Width of the controls column (content box, px) → the layout its rows use. */
export function railWidthClass(px: number): RailWidth {
  if (px < 300) return 'narrow'
  if (px < 420) return 'normal'
  return 'wide'
}

/** Text-size boxes per row: one when narrow, where two overflowed. */
export function textSizeColumns(width: RailWidth): number {
  return width === 'narrow' ? 1 : 2
}

// --- summaries ----------------------------------------------------------------

const SEP = ' · '

export const SPREAD_LABELS: Record<string, string> = {
  sd: 'SD',
  sem: 'SEM',
  ci95: '95% CI',
  iqr: 'IQR',
  none: 'none',
}

function plural(n: number, word: string): string {
  return `${n} ${word}${n === 1 ? '' : 's'}`
}

export function dataSummary(args: {
  variantCount: number
  /** The location picker's own summary, or null when there are no schema keys. */
  locations: string | null
  filterCount: number
}): string {
  const parts: string[] = []
  if (args.variantCount > 1) parts.push(plural(args.variantCount, 'variant'))
  if (args.locations) parts.push(args.locations)
  if (args.filterCount > 0) parts.push(plural(args.filterCount, 'filter'))
  return parts.join(SEP) || 'All data'
}

export function chartSummary(args: {
  kindLabel: string | null
  /** The per-record statistic when a 1-D measure is being reduced, else null. */
  perRecord: string | null
}): string {
  const parts: string[] = [args.kindLabel ?? 'No plot type']
  if (args.perRecord) parts.push(`per-record ${args.perRecord}`)
  return parts.join(SEP)
}

const ROLE_WORDS: [string, string][] = [
  ['facet', 'subplots'],
  ['iterate', 'figures'],
  ['collapse', 'collapse'],
]

/** What the marks are painted by, as the BACKEND settled it: each drawn
 *  layer's own Colour by, else the figure's (`partition.colour_of`, reported
 *  in `capabilities.marks[].color`; `grouping.color` before a figure level
 *  is set). Layers painted by different keys read "a / b", as the legend's
 *  title does. '' when nothing paints them.
 *
 *  The rail's read-only texts read this and never `spec.color`: that is
 *  only the figure's setting, and showed "Coloured by trial" over a layer
 *  painted by session (2026-12-12). */
export function paintedBy(capabilities: {
  grouping?: { color?: string | null }
  marks?: { color: string | null; reference?: boolean }[]
} | null | undefined): string {
  const drawn = (capabilities?.marks ?? []).filter(mark => !mark.reference)
  const keys = drawn.length > 0 ? drawn.map(mark => mark.color) : [capabilities?.grouping?.color ?? null]
  return [...new Set(keys.filter((key): key is string => Boolean(key)))].join(' / ')
}

export function structureSummary(args: {
  /** Grouping layers, innermost first — as the GroupingList shows them. */
  grouped: string[]
  color: string | null
  roles: Record<string, string>
  /** Compare to reference (compare.compareSummary), '' when none. */
  compare?: string
}): string {
  const parts: string[] = []
  if (args.grouped.length) parts.push(`group ${args.grouped.join(' › ')}`)
  if (args.color) parts.push(`colour ${args.color}`)
  if (args.compare) parts.push(args.compare)
  for (const [role, word] of ROLE_WORDS) {
    const names = Object.entries(args.roles)
      .filter(([, r]) => r === role)
      .map(([name]) => name)
    if (names.length) parts.push(`${word} ${names.join(', ')}`)
  }
  return parts.join(SEP) || 'Ungrouped'
}

export function statisticsSummary(args: {
  summarizing: boolean
  centre: string
  spread: string
  pooled: boolean
  /** Keys the sample overlay shows. */
  shown: string[]
  /** Difference bars in the spec (differenceBars.barCount). */
  differenceBars?: number
}): string {
  const parts: string[] = []
  if (args.summarizing) {
    const spread = SPREAD_LABELS[args.spread] ?? args.spread
    parts.push(args.spread === 'none' ? args.centre : `${args.centre} ± ${spread}`)
    if (args.pooled) parts.push('weighted by N')
  }
  if (args.shown.length) parts.push(`sample ${args.shown.join(', ')}`)
  if (args.differenceBars) {
    parts.push(`${args.differenceBars} difference bar${args.differenceBars === 1 ? '' : 's'}`)
  }
  return parts.join(SEP) || 'Raw values'
}

function num(value: number): string {
  return String(Number(value.toPrecision(4)))
}

function limitText(value: number | string | null): string {
  if (value === null) return 'auto'
  return typeof value === 'string' ? value : num(value)
}

export function appearanceSummary(args: {
  width: number
  height: number
  /** The fixed font size, or null for AUTO (`TextSizes.base` None). */
  font: number | null
  /** `style.text.target`, said when the font is auto. */
  fontTarget?: string
  /** A number, or the date text a datetime axis was given (shown as typed). */
  yMin: number | string | null
  yMax: number | string | null
  /** Non-empty per-panel overrides (panelOverrides.overrideCount). */
  panelOverrides?: number
}): string {
  const y =
    args.yMin === null && args.yMax === null
      ? 'y auto'
      : `y ${limitText(args.yMin)}–${limitText(args.yMax)}`
  const font = args.font === null ? `auto text (${args.fontTarget ?? 'print'})` : `${num(args.font)} pt`
  const parts = [`${num(args.width)}×${num(args.height)} in`, font, y]
  const panels = args.panelOverrides ?? 0
  if (panels > 0) parts.push(`${panels} panel${panels === 1 ? '' : 's'} set`)
  return parts.join(SEP)
}
