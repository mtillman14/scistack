/**
 * The Distribute run option as the settings panel shows it: one select, off or
 * a key.
 *
 * The stored value is scidb's own (`for_each(distribute=...)`): `false` or a
 * schema key name (`distribute="trial"`). A stored `true` comes from a node
 * set before 2026-12-06; the run refuses it, and the select reads "choose a
 * key" so the user can. The keys the dropdown
 * offers come from the backend (`get_schema_level`'s `distribute_targets`,
 * owned by `scifor.distribute.distribute_target_choices`); nothing here
 * decides which keys are valid.
 */

export type DistributeValue = boolean | string

/** The select's value meaning a stored `true` (no key yet). */
export const CHOOSE_A_KEY = '__choose__'

/** The select's value: `''` is off, a key is itself, a stored `true` is
 *  `CHOOSE_A_KEY`. */
export function distributeSelectValue(value: DistributeValue | undefined): string {
  if (typeof value === 'string') return value
  return value === true ? CHOOSE_A_KEY : ''
}

/** The stored value for a select choice: `''` is off, else the key. */
export function distributeFromSelect(choice: string): DistributeValue {
  return choice === '' || choice === CHOOSE_A_KEY ? false : choice
}

/** The keys to list: the backend's choices, plus a stored target that is no
 *  longer among them (shown so the user sees what the node says, and can
 *  change it, rather than the dropdown silently reading "automatic"). */
export function distributeChoices(
  value: DistributeValue | undefined,
  offered: readonly string[] | undefined,
): string[] {
  const keys = [...(offered ?? [])]
  if (typeof value === 'string' && value !== '' && !keys.includes(value)) keys.push(value)
  return keys
}
