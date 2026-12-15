// The key board's pure half (KeyBoard.tsx draws it). What a row MEANS, what
// a move writes and what it would draw are the backend's
// (`scistackplot.model.board`, `capabilities.board`); this only finds the
// move a drop names, applies the patch it carries, and words the counts.
// Plan: .claude/plan-plot-studio-key-board.md.

/** A row of the board. The first two are the whole figure's (every layer);
 *  the last two are one layer's own (`board.ROWS`). */
export type BoardRow = 'figure' | 'panel' | 'mark' | 'average'

export const BOARD_ROWS: BoardRow[] = ['figure', 'panel', 'mark', 'average']
export const FIGURE_ROWS: BoardRow[] = ['figure', 'panel']
export const LAYER_ROWS: BoardRow[] = ['mark', 'average']

/** What a placement draws (`board.Counts`). */
export interface BoardCounts {
  figures: number
  panels: number
  marks: number
  records_min: number
  records_max: number
  too_many: boolean
}

/** The stored fields a move writes (`board.moved`). Applied verbatim. */
export interface BoardPatch {
  figure_by: string[]
  figure_level: string
  key_order: string[]
  roles: Record<string, string>
  groups: string[]
  mark_level: null
  layers: Record<string, Record<string, unknown>>
  /** Only in a patch that takes a key out of use (`board.unused`): the
   *  project's keys the plot still uses, and the filters left. */
  uses?: string[]
  filters?: unknown[]
  /** Only in a patch that sets a key of the data aside or brings it back
   *  (`board.set_aside`, `board.brought_back`), or moves a set-aside key. */
  set_aside?: string[]
}

/** Moving a key of the DATA to "Not used" (`board.set_aside`): the patch, or why not. */
export interface BoardAside {
  available: boolean
  reason: string | null
  patch: BoardPatch | null
}

export interface BoardMove {
  layer: string
  key: string
  row: BoardRow
  available: boolean
  reason: string | null
  counts: BoardCounts
  patch: BoardPatch | null
}

export interface BoardLayer {
  available: boolean
  reason: string | null
  /** What one mark is called: "line", "bar". */
  mark?: string
  rows?: Record<BoardRow, string[]>
  counts?: BoardCounts
  /** How many values each key has in the rows plotted. */
  values?: Record<string, number>
  /** Averaged keys that hold one value inside every mark. */
  constant?: string[]
}

export interface BoardKey {
  label: string
  kind: 'schema' | 'derived' | 'comparison' | 'joined' | 'columns'
  text: string
}

export interface BoardReport {
  available: boolean
  reason: string | null
  /** For a plot the board cannot show (made before levels): the patch that
   *  puts every key inside one figure, from where each is moved to its row. */
  start?: BoardPatch
  keys: Record<string, BoardKey>
  layers: Record<string, BoardLayer>
  moves: BoardMove[]
  /** For each key on the board that the plot uses from its project
   *  (`spec.uses`): the patch that moves it to "Not used" (`board.unused`). */
  unuse?: Record<string, BoardPatch>
  /** For every other key on the board (a key of the data): what moving it
   *  to "Not used" writes: averaged in every layer (`board.set_aside`). */
  aside?: Record<string, BoardAside>
  /** The keys of the data that ARE set aside, each with the patch that
   *  brings it back to "Averaged together" (`board.brought_back`). They are
   *  in no layer's rows. */
  set_aside?: Record<string, BoardPatch>
}

/** What dropping `key` on "Not used" does, as the backend offers it: a
 *  project's derived key stops being used (`unuse`), a key of the data is
 *  set aside (`aside`). Undefined when the key cannot be dropped there at
 *  all; `patch` null when it is refused, with the reason. */
export function notUsedOffer(board: BoardReport | null | undefined, key: string | null): { patch: BoardPatch | null; reason: string | null; derived: boolean } | undefined {
  if (!board || !key) return undefined
  const unuse = board.unuse?.[key]
  if (unuse) return { patch: unuse, reason: null, derived: true }
  const aside = board.aside?.[key]
  if (aside) return { patch: aside.available ? aside.patch : null, reason: aside.reason, derived: false }
  return undefined
}

/** The glyph in front of a key that is not a schema key (its tooltip says
 *  the rest, `BoardKey.text`). */
export const ORIGIN_GLYPH: Record<BoardKey['kind'], string> = {
  schema: '', derived: 'ƒ ', comparison: '≟ ', joined: '⋈ ', columns: '▦ ',
}

export const ROW_TITLE: Record<BoardRow, (mark: string) => string> = {
  figure: () => 'Separate figures',
  panel: () => 'Separate panels',
  mark: mark => `Separate ${mark}s`,
  average: () => 'Averaged together',
}

/** The move that puts `key` in `row`, as the backend offers it for `layer`. */
export function moveOf(board: BoardReport | null | undefined, layer: string, key: string, row: BoardRow): BoardMove | undefined {
  return board?.moves.find(m => m.layer === layer && m.key === key && m.row === row)
}

/** The layer whose rows the board shows: the selected one when it has
 *  rows, else the first that does (an axis line has none). */
export function boardLayerName(board: BoardReport | null | undefined, selected: string | null): string | null {
  if (!board) return null
  if (selected && board.layers[selected]?.available) return selected
  return Object.keys(board.layers).find(name => board.layers[name].available) ?? null
}

const plural = (n: number, word: string) => `${n} ${word}${n === 1 ? '' : 's'}`

/** "44" or "21–23": how many records one mark averages. */
export function recordsText(counts: BoardCounts): string {
  return counts.records_min === counts.records_max ? String(counts.records_max) : `${counts.records_min}–${counts.records_max}`
}

/** What a placement draws, in one line: "3 figures × 1 panel × 2 lines,
 *  44 records each". Shown on a row while a key is held over it. */
export function countsText(counts: BoardCounts, mark: string): string {
  const each = counts.records_max > 1 ? `, ${recordsText(counts)} records each` : ''
  return `${plural(counts.figures, 'figure')} × ${plural(counts.panels, 'panel')} × ${plural(counts.marks, mark)}${each}`
}

/** A row's own count, at its right edge. */
export function rowCountText(row: BoardRow, counts: BoardCounts, mark: string): string {
  if (row === 'figure') return plural(counts.figures, 'figure')
  if (row === 'panel') return `${plural(counts.panels, 'panel')} per figure`
  if (row === 'mark') return `${plural(counts.marks, mark)} per panel`
  return counts.records_max > 1 ? `${recordsText(counts)} records per ${mark}` : 'nothing averaged'
}

/** One line for a folded half of the board: each of its rows with its
 *  keys, outermost first ("Separate figures: subject, joint · Separate
 *  panels: none"). Display only. */
export function halfSummary(rows: Record<BoardRow, string[]>, half: BoardRow[], mark: string, label: (key: string) => string = key => key): string {
  return half.map(row => `${ROW_TITLE[row](mark)}: ${(rows[row] ?? []).map(label).join(', ') || 'none'}`).join(' · ')
}

/** The number on a chip: its values in the rows plotted, or "1 per line"
 *  for an averaged key that cannot vary inside a mark. */
export function chipCountText(layer: BoardLayer, key: string, row: BoardRow): string {
  if (row === 'average' && layer.constant?.includes(key)) return `1 per ${layer.mark ?? 'mark'}`
  const n = layer.values?.[key]
  return n === undefined ? '' : String(n)
}

/** What to do about a project key that was dragged from "Not used" to
 *  `row`: it was used first (the backend has no move for a key that is not
 *  in the table), and is placed when a report shows it on the board.
 *  `wait`: no report shows it yet. `done`: it is already in that row.
 *  `move`: the backend's move, to apply. `refused`: it cannot go there (it
 *  stays where its default put it), with the reason. */
export type PlacingStep =
  | { step: 'wait' }
  | { step: 'done' }
  | { step: 'move'; move: BoardMove }
  | { step: 'refused'; reason: string }

export function placingStep(board: BoardReport | null | undefined, layer: string | null, key: string, row: BoardRow): PlacingStep {
  const rows = layer ? board?.layers[layer]?.rows : undefined
  if (!board?.available || !layer || !rows || !board.keys[key]) return { step: 'wait' }
  if (rows[row]?.includes(key)) return { step: 'done' }
  const chosen = moveOf(board, layer, key, row)
  if (!chosen?.available || !chosen.patch) return { step: 'refused', reason: chosen?.reason ?? 'the board offers no such move' }
  return { step: 'move', move: chosen }
}

/** `rows` with `key` shown in `row` at once (a drop shows before the
 *  backend's next report replaces it). Display only. */
export function rowsWith(rows: Record<BoardRow, string[]>, key: string, row: BoardRow): Record<BoardRow, string[]> {
  const out = {} as Record<BoardRow, string[]>
  for (const name of BOARD_ROWS) out[name] = (rows[name] ?? []).filter(k => k !== key)
  out[row] = [...out[row], key]
  return out
}

/** `spec` with a move's patch applied, verbatim: each top-level field is
 *  set (null, or an empty key order, removes it) and each named layer's
 *  fields likewise. No rule lives here: `board.moved` decided every value. */
export function applyBoardPatch<S extends { layers?: unknown }>(spec: S, patch: BoardPatch): S {
  const next: Record<string, unknown> = { ...spec }
  for (const [field, value] of Object.entries(patch)) {
    if (field === 'layers') continue
    if (value === null || (field === 'key_order' && Array.isArray(value) && value.length === 0)) delete next[field]
    else next[field] = value
  }
  const layers = (spec.layers as { name: string }[] | undefined) ?? []
  next.layers = layers.map(layer => {
    const fields = patch.layers[layer.name]
    if (!fields) return layer
    const edited: Record<string, unknown> = { ...layer }
    for (const [field, value] of Object.entries(fields)) {
      if (value === null) delete edited[field]
      else edited[field] = value
    }
    return edited
  })
  return next as S
}

/** One mark and the records it averages (`board.mark_members`). */
export interface MarkMembersEntry {
  panel: Record<string, unknown>
  mark: Record<string, unknown>
  records: number
  /** The records, by the averaged keys (`MarkMembers.averaged`). */
  rows: unknown[][]
  truncated: boolean
}

/** Which records each mark of one layer averages, in one figure. */
export interface MarkMembers {
  available: boolean
  reason: string | null
  layer: string
  mark?: string
  figure?: Record<string, unknown>
  figures?: number
  averaged?: string[]
  unequal?: boolean
  /** Said when each mark is a mean across the table's columns (`ColName`
   *  averaged): the backend's words (`board.columns_note`). */
  columns_note?: string | null
  marks: MarkMembersEntry[]
}

/** "side R · joint Knee": what names one mark (or one figure). */
export function namedText(values: Record<string, unknown>, label: (key: string) => string = key => key): string {
  return Object.entries(values).map(([key, value]) => `${label(key)} ${value ?? '—'}`).join(' · ')
}

/** The heading of one mark in the list: its panel and mark values, then
 *  how many records it averages. */
export function memberTitle(entry: MarkMembersEntry, mark: string, label?: (key: string) => string): string {
  const name = namedText({ ...entry.panel, ...entry.mark }, label) || `the ${mark}`
  return `${name}: ${entry.records === 1 ? '1 record, drawn as is' : `mean of ${entry.records} records`}`
}

/** `order` with `key` put just before `target` (or just after it): how a
 *  key is reordered WITHIN a row of the board. `order` is the whole nesting
 *  order (or, for the figures' row, the figures' keys); only the two keys'
 *  relative place changes, every other key keeps its neighbours. Null when
 *  either key is not in the order, or nothing would move. What the order
 *  MEANS (which key nests outside which) is Python's (`partition.lowered`,
 *  `partition.figure_nesting`). */
export function placedBeside(order: string[], key: string, target: string, after: boolean): string[] | null {
  if (key === target || !order.includes(key) || !order.includes(target)) return null
  const next = order.filter(k => k !== key)
  next.splice(next.indexOf(target) + (after ? 1 : 0), 0, key)
  return next.join('\u0000') === order.join('\u0000') ? null : next
}

/** The key beside `key` in its row: the one before it (-1) or after it (+1), or null at an end. */
export function neighbourInRow(row: string[], key: string, delta: -1 | 1): string | null {
  const at = row.indexOf(key)
  return at < 0 ? null : row[at + delta] ?? null
}
