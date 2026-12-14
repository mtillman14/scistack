/**
 * Picking two keys to compare: the left key, and the right key or a column
 * of another variable. THE one set of pickers, for both things a comparison
 * of two keys is used for:
 *
 * - the Filters section's `where=` (`KeyComparisons.tsx`,
 *   `PlotSpec.key_matches`): plot a row only where the two agree;
 * - a comparison key (`ComparisonKeysEditor.tsx`, a `DerivedKey` with
 *   `compare_with`): name the rows where they agree and where they differ.
 *
 * A column of another variable is not a key of the plot until it is joined
 * (`PlotSpec.factor_variables`); `resolveRight` says what a picked option
 * is and which grouping to join for it. The offers are the ones Colour by
 * shows (`useGroupingOffers`, the one loader). Key names read as the
 * backend calls them (`keyLabel`).
 */
import type { ReactElement } from 'react'
import type { FactorVariable } from '../../generated/api-types'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { colourByLabel, colourByValue } from './colourBy'
import { groupingName, keyLabel, leadVariable } from './layers'
import { useGroupingOffers } from './useGroupingOffers'

const KEY = 'key:'

/** What a picked right side is: the key's name, and the grouping to join
 *  when it is a column of another variable. */
export interface PickedRight {
  right: string
  join?: FactorVariable
}

export interface KeyPairs {
  /** Every key of the plot that can be compared, derived keys first. */
  keys: string[]
  /** How a key reads (`keyLabel`). */
  label: (name: string) => string
  error: string
  setError: (message: string) => void
  /** `exclude`: keys not to offer (a comparison key cannot compare itself). */
  leftSelect: (value: string, onChange: (left: string) => void, testid: string, exclude?: string[]) => ReactElement
  /** `value` null: nothing chosen yet (a draft row). */
  rightSelect: (left: string, value: string | null, onChange: (raw: string) => void, testid: string, exclude?: string[]) => ReactElement
  /** A right select's value as a key name (and what to join for it), or
   *  null when it opened a wide table's column list (pick again). Throws
   *  when the backend cannot say which variant to join. */
  resolveRight: (raw: string) => Promise<PickedRight | null>
}

export function useKeyPairs(s: PlotStudioState, log: string): KeyPairs {
  const { spec, capabilities, csvPath } = s
  const variable = csvPath ? null : leadVariable(spec)
  const { candidates, columns, error, setError, fetchColumns, groupingFor } = useGroupingOffers(variable, s.sourceParams ?? {}, log)

  // Every key of the plot (the backend's factors; not a variant, not a
  // struct's field names): derived keys first, they are what is compared.
  const factors = (capabilities?.factors ?? []).filter(f => !f.is_variant && !f.is_field)
  const derived = factors.filter(f => f.derived_from).map(f => f.name)
  const plain = factors.filter(f => !f.derived_from).map(f => f.name)
  const keys = [...derived, ...plain]

  /** How a key reads: the backend's name for it (`keyLabel`, the one reader). */
  const label = (name: string) => keyLabel(capabilities, name)
  const joinedNames = new Set((spec?.factor_variables ?? []).map(groupingName))
  // Offers not joined yet, as Colour by lists them.
  const offered = (choice: FactorVariable) => !joinedNames.has(groupingName(choice))
  const own = candidates.find(c => c.own)
  const ownColumns = (own ? columns[own.variable] ?? [] : []).map(o => ({ variable: o.variable, column: o.column })).filter(offered)
  const others = candidates.filter(c => !c.own)

  const resolveRight = async (raw: string): Promise<PickedRight | null> => {
    if (raw.startsWith(KEY)) return { right: raw.slice(KEY.length) }
    if (raw.startsWith('open:')) {
      // A wide table: list its columns, then the user picks one.
      await fetchColumns(raw.slice(5))
      return null
    }
    const [name, column] = raw.slice(4).split('\u0000')
    const join = await groupingFor(name, column || null)
    return { right: groupingName(join), join }
  }

  const leftSelect = (value: string, onChange: (left: string) => void, testid: string, exclude: string[] = []) => (
    <select data-testid={testid} aria-label="Key" value={value} style={{ ...styles.wideSelect, flex: '1 1 80px', minWidth: 0 }} onChange={e => onChange(e.target.value)}>
      {!keys.includes(value) && <option value={value}>{value} (not in this plot)</option>}
      {derived.length > 0 && (
        <optgroup label="Derived keys">{derived.filter(k => !exclude.includes(k)).map(k => <option key={k} value={k}>{k}</option>)}</optgroup>
      )}
      <optgroup label="Keys">{plain.filter(k => !exclude.includes(k)).map(k => <option key={k} value={k}>{label(k)}</option>)}</optgroup>
    </select>
  )

  /** The right side: every other key of the plot, then what can be joined. */
  const rightSelect = (left: string, value: string | null, onChange: (raw: string) => void, testid: string, exclude: string[] = []) => {
    const option = (choice: FactorVariable, levels?: number) => (
      <option key={colourByValue(choice)} value={colourByValue(choice)}>
        {colourByLabel(choice)}{levels ? ` (${levels})` : ''}
      </option>
    )
    const otherOffers = others.flatMap(c =>
      c.kind !== 'columns'
        ? [{ variable: c.variable, column: null }].filter(offered).map(choice => option(choice, c.offer?.level_count))
        : columns[c.variable]
          ? columns[c.variable].filter(o => offered({ variable: o.variable, column: o.column })).map(o => option({ variable: o.variable, column: o.column }, o.level_count))
          : [<option key={`open:${c.variable}`} value={`open:${c.variable}`}>{c.label}: list its {c.column_count} column(s)…</option>]
    )
    return (
      <select
        data-testid={testid}
        aria-label="Key or column to compare with"
        value={value === null ? '' : KEY + value}
        style={{ ...styles.wideSelect, flex: '2 1 110px', minWidth: 0 }}
        title="Another key of this plot, or a column of another variable recorded with it (a gait cycle's side)"
        onChange={e => e.target.value && onChange(e.target.value)}
      >
        {value === null && <option value="">choose…</option>}
        {value !== null && !keys.includes(value) && <option value={KEY + value}>{value} (not in this plot)</option>}
        <optgroup label="Keys of this plot">
          {keys.filter(k => k !== left && !exclude.includes(k)).map(k => <option key={k} value={KEY + k}>{label(k)}</option>)}
        </optgroup>
        {ownColumns.length > 0 && own && (
          <optgroup label={`Columns of ${own.variable}`}>{ownColumns.map(choice => option(choice))}</optgroup>
        )}
        {otherOffers.length > 0 && <optgroup label="Other variables">{otherOffers}</optgroup>}
      </select>
    )
  }

  return { keys, label, error, setError, leftSelect, rightSelect, resolveRight }
}
