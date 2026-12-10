/**
 * Which levels of the ⋔ picker would draw nothing (user, 2026-12-09: instead
 * of the old "adopt a combination" buttons, empty levels are greyed in the
 * picker itself, so there is one place to choose a variant).
 *
 * The combinations that have records come from the backend
 * (`variant_graph.combinations` ← `variants.recorded_combinations`, the one
 * owner); this file only asks them a question.
 */

/** The tooltip of a greyed level: what it means, and that it can still be picked. */
export const NO_RECORDS_TITLE =
  'No records with your other choices: this level was never run with them. ' +
  'You can still pick it, then change another axis.'

/** The one level each axis takes right now: the slot's explicit choices over
 *  the default (`default_selection`, latest code / first parameter value).
 *  A choice of 'latest' on a code axis means the default's resolved version. */
export function effectiveChoice(
  selection: Record<string, unknown>,
  defaults: Record<string, unknown> | undefined,
): Record<string, string> {
  const out: Record<string, string> = {}
  for (const [column, value] of Object.entries(defaults ?? {})) out[column] = String(value)
  for (const [column, value] of Object.entries(selection)) {
    const level = Array.isArray(value) ? (value.length === 1 ? value[0] : undefined) : value
    if (level === undefined || level === null || level === 'latest') continue
    out[column] = String(level)
  }
  return out
}

/** Whether choosing `level` on `column`, with every OTHER axis as `chosen`
 *  has it, matches a recorded combination. True when the combinations are
 *  unknown (an older backend, a CSV): never grey what we cannot judge. */
export function levelHasRecords(
  combinations: Record<string, string>[] | undefined,
  chosen: Record<string, string>,
  column: string,
  level: string,
): boolean {
  if (!combinations || combinations.length === 0) return true
  return combinations.some(
    combo =>
      combo[column] === level &&
      Object.entries(chosen).every(([other, value]) => other === column || !(other in combo) || combo[other] === value),
  )
}
