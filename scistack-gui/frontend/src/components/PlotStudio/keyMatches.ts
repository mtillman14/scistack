/**
 * Key comparisons: `PlotSpec.key_matches`. A row is plotted only where two
 * keys compare: `MuscleSide = side` keeps each sided muscle on its own leg's
 * gait cycles, `MuscleSide ≠ side` on the other leg's. Several mean AND.
 *
 * What a comparison MEANS is Python's (`reduction.MatchKeys`; the stored
 * shape is `model.spec.key_match`: `[left, right]` to agree,
 * `[left, right, 'ne']` to differ). These are the edits behind the Filters
 * section's rows (`KeyComparisons.tsx`). Pure, so `npm test` runs them.
 *
 * The right side may be a column of ANOTHER variable (`SegmentedEMG.side`).
 * It is joined as a grouping variable (`PlotSpec.factor_variables`) so the
 * comparison can read it, under the name `layers.groupingName` gives it. A
 * grouping joined only for a comparison is in no Group by and no Colour by,
 * so it splits no mark; it leaves with the last comparison that names it.
 */

import type { FactorVariable, PlotSpec } from '../../generated/api-types.js'
import { groupingName, layersOf, removeGroupingVariable } from './layers.js'

/** `scistackplot.model.spec.KEY_MATCH_DIFFER`. */
export const DIFFER = 'ne'

export type ComparisonOp = 'eq' | 'ne'

export interface KeyComparison {
  left: string
  op: ComparisonOp
  right: string
}

/** The comparisons a spec stores, in order. */
export function comparisonsOf(spec: Pick<PlotSpec, 'key_matches'> | null | undefined): KeyComparison[] {
  return (spec?.key_matches ?? [])
    .filter(pair => pair.length >= 2)
    .map(pair => ({ left: pair[0], right: pair[1], op: pair[2] === DIFFER ? 'ne' : 'eq' }))
}

/** One comparison as the spec stores it (agree is two elements). */
export function stored(row: KeyComparison): string[] {
  return row.op === 'ne' ? [row.left, row.right, DIFFER] : [row.left, row.right]
}

/** `=` or `≠`. */
export const signOf = (op: ComparisonOp): string => (op === 'ne' ? '≠' : '=')

/** How a comparison reads: `MuscleSide = side`. */
export const comparisonText = (row: KeyComparison): string => `${row.left} ${signOf(row.op)} ${row.right}`

/** Whether anything but a `where=` comparison uses the grouping variable
 *  `name`: a comparison KEY, a role, the figure's colour or level, a layer's
 *  Group by, Colour by or level. Its place in the grouping order is not a use. */
export function groupingInUse(spec: PlotSpec, name: string): boolean {
  // A comparison key (a derived key with `compare_with`) reads both its sides.
  if (Object.values(spec.derived_keys ?? {}).some(key => key.compare_with && (key.source === name || key.compare_with === name))) return true
  if (spec.roles?.[name]) return true
  if ((spec.groups ?? []).includes(name)) return true
  if (spec.color === name || spec.figure_level === name || spec.mark_level === name) return true
  return layersOf(spec).some(layer => {
    const colour = layer.colour_by
    const colourName = colour && typeof colour === 'object' ? groupingName(colour as FactorVariable) : colour
    return (layer.group_by ?? []).includes(name) || colourName === name || layer.level === name
  })
}

/** `spec` with its comparisons replaced by `rows`. A grouping variable that
 *  a comparison named before, that none names now and that nothing else
 *  uses, is no longer joined. */
function withComparisons<S extends PlotSpec>(spec: S, rows: KeyComparison[]): S {
  const named = new Set(rows.flatMap(row => [row.left, row.right]))
  const before = new Set(comparisonsOf(spec).flatMap(row => [row.left, row.right]))
  let next: S = { ...spec, key_matches: rows.map(stored) }
  for (const group of spec.factor_variables ?? []) {
    const name = groupingName(group)
    if (before.has(name) && !named.has(name) && !groupingInUse(next, name)) {
      next = removeGroupingVariable(next, name)
    }
  }
  return next
}

/** The comparison at `index` set to `row` (`index` past the end adds it).
 *  `join`: the grouping the right side is read from when it is a column of
 *  another variable; joined unless a grouping of that name already is. A
 *  key compared with itself says nothing, so the edit is not made. */
export function setComparison<S extends PlotSpec>(spec: S, index: number, row: KeyComparison, join?: FactorVariable | null): S {
  if (!row.left || !row.right || row.left === row.right) return spec
  const rows = comparisonsOf(spec)
  const at = Math.min(Math.max(index, 0), rows.length)
  rows[at] = row
  let next = spec
  if (join && !(spec.factor_variables ?? []).some(group => groupingName(group) === groupingName(join))) {
    next = { ...spec, factor_variables: [...(spec.factor_variables ?? []), join] }
  }
  return withComparisons(next, rows)
}

/** Without the comparison at `index`. */
export function removeComparison<S extends PlotSpec>(spec: S, index: number): S {
  const rows = comparisonsOf(spec)
  if (index < 0 || index >= rows.length) return spec
  return withComparisons(spec, rows.filter((_, i) => i !== index))
}

/** The grouping variable a comparison's side is read from, or undefined
 *  when it is a key of the data or a derived key. */
export function joinedFor(spec: Pick<PlotSpec, 'factor_variables'>, name: string): FactorVariable | undefined {
  return (spec.factor_variables ?? []).find(group => groupingName(group) === name)
}
