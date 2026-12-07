/**
 * The Distribute run option as the settings panel shows it: a checkbox plus a
 * target dropdown.
 *
 * The stored value is scidb's own (`for_each(distribute=...)`): `false`,
 * `true` (the key below the iterated ones, by the schema tree), or a schema
 * key name (the stated target, `distribute="trial"`). The keys the dropdown
 * offers come from the backend (`get_schema_level`'s `distribute_targets`,
 * owned by `scifor.distribute.distribute_target_choices`); nothing here
 * decides which keys are valid.
 */

export type DistributeValue = boolean | string

/** The dropdown's value: `''` for automatic (`true`), else the key. */
export function distributeSelectValue(value: DistributeValue | undefined): string {
  return typeof value === 'string' ? value : ''
}

/** The stored value for a dropdown choice: `''` is automatic (`true`). */
export function distributeFromSelect(choice: string): DistributeValue {
  return choice === '' ? true : choice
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
