/**
 * The Filters section's `where=` (`PlotSpec.key_matches`; named as
 * for_each's `where=`, which also keeps the rows a condition holds for): rows of
 * `[key] [= or ≠] [key, or a column of another variable]`. A row of the
 * data is plotted only where every comparison holds.
 *
 * The case it was built for: `SegmentedEMG_TimeNormalized` holds LHAM,
 * RHAM, … for every gait cycle, `MuscleSide` (L, R) is read from the column
 * names, and the cycle's own side is `SegmentedEMG.side`. `MuscleSide =
 * SegmentedEMG.side` draws each muscle on its own leg's cycles only.
 *
 * What a comparison means is Python's (`reduction.MatchKeys`); the edits
 * are `keyMatches.ts`. Picking a column of another variable joins it for
 * the comparison (`PlotSpec.factor_variables`): nothing else has to be set,
 * and it does not split or colour the marks. The offers are the ones Colour
 * by shows (`useGroupingOffers`).
 */
import { useState } from 'react'
import type { FactorVariable } from '../../generated/api-types'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { colourByLabel, colourByValue } from './colourBy'
import { groupingName, leadVariable } from './layers'
import { comparisonsOf, comparisonText, groupingInUse, joinedFor, type ComparisonOp, type KeyComparison } from './keyMatches'
import { useGroupingOffers } from './useGroupingOffers'

const KEY = 'key:'

export function KeyComparisons({ s }: { s: PlotStudioState }) {
  const { spec, dispatchSpec, capabilities, csvPath } = s
  const variable = csvPath ? null : leadVariable(spec)
  const { candidates, columns, error, setError, fetchColumns, groupingFor } = useGroupingOffers(variable, s.sourceParams ?? {}, 'key_comparison')
  // "+ Add" opens a row that is stored once its right side is chosen: a
  // comparison made up for the user could empty the figure.
  const [draft, setDraft] = useState<{ left: string; op: ComparisonOp } | null>(null)

  // Every key of the plot (the backend's factors; not a variant, not a
  // struct's field names): derived keys first, they are what is compared.
  const factors = (capabilities?.factors ?? []).filter(f => !f.is_variant && !f.is_field)
  const derived = factors.filter(f => f.derived_from).map(f => f.name)
  const plain = factors.filter(f => !f.derived_from).map(f => f.name)
  const keys = [...derived, ...plain]
  const rows = comparisonsOf(spec)
  if (!spec || (keys.length < 2 && rows.length === 0)) return null

  /** How a key reads: a joined column as `Variable.column`. */
  const label = (name: string) => {
    const joined = joinedFor(spec, name)
    return joined ? colourByLabel(joined) : name
  }
  const joinedNames = new Set((spec.factor_variables ?? []).map(groupingName))
  // Offers not joined yet, as Colour by lists them.
  const offered = (choice: FactorVariable) => !joinedNames.has(groupingName(choice))
  const own = candidates.find(c => c.own)
  const ownColumns = (own ? columns[own.variable] ?? [] : []).map(o => ({ variable: o.variable, column: o.column })).filter(offered)
  const others = candidates.filter(c => !c.own)

  const commit = async (index: number, row: KeyComparison, rawRight?: string) => {
    try {
      if (rawRight === undefined || rawRight.startsWith(KEY)) {
        const next = { ...row, right: rawRight === undefined ? row.right : rawRight.slice(KEY.length) }
        console.info('[Plot Studio] key_comparison', index, comparisonText(next))
        dispatchSpec({ type: 'setKeyComparison', index, row: next })
        return true
      }
      if (rawRight.startsWith('open:')) {
        // A wide table: list its columns, then the user picks one.
        await fetchColumns(rawRight.slice(5))
        return false
      }
      const [name, column] = rawRight.slice(4).split('\u0000')
      const join = await groupingFor(name, column || null)
      const next = { ...row, right: groupingName(join) }
      console.info('[Plot Studio] key_comparison', index, comparisonText(next), 'joined', colourByLabel(join))
      dispatchSpec({ type: 'setKeyComparison', index, row: next, join })
      return true
    } catch (err) {
      setError((err as Error).message)
      return false
    }
  }

  const leftSelect = (value: string, onChange: (left: string) => void, testid: string) => (
    <select data-testid={testid} aria-label="Key" value={value} style={{ ...styles.wideSelect, flex: '1 1 80px', minWidth: 0 }} onChange={e => onChange(e.target.value)}>
      {!keys.includes(value) && <option value={value}>{value} (not in this plot)</option>}
      {derived.length > 0 && (
        <optgroup label="Derived keys">{derived.map(k => <option key={k} value={k}>{k}</option>)}</optgroup>
      )}
      <optgroup label="Keys">{plain.map(k => <option key={k} value={k}>{label(k)}</option>)}</optgroup>
    </select>
  )

  const opSelect = (value: ComparisonOp, onChange: (op: ComparisonOp) => void, testid: string) => (
    <select
      data-testid={testid}
      aria-label="Comparison"
      value={value}
      style={{ ...styles.wideSelect, flex: '0 0 auto', width: 'auto', minWidth: 0 }}
      title="= keeps the rows where the two are the same; ≠ the rows where they are not"
      onChange={e => onChange(e.target.value as ComparisonOp)}
    >
      <option value="eq">=</option>
      <option value="ne">≠</option>
    </select>
  )

  /** The right side: every other key of the plot, then what can be joined. */
  const rightSelect = (left: string, value: string | null, onChange: (raw: string) => void, testid: string) => {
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
          {keys.filter(k => k !== left).map(k => <option key={k} value={KEY + k}>{label(k)}</option>)}
        </optgroup>
        {ownColumns.length > 0 && own && (
          <optgroup label={`Columns of ${own.variable}`}>{ownColumns.map(choice => option(choice))}</optgroup>
        )}
        {otherOffers.length > 0 && <optgroup label="Other variables">{otherOffers}</optgroup>}
      </select>
    )
  }

  const rowStyle = { display: 'flex', flexWrap: 'wrap' as const, gap: 4, alignItems: 'center', marginBottom: 2 }

  return (
    <div data-testid="key-comparisons" data-comparisons={rows.map(comparisonText).join('; ')} style={{ marginTop: 6 }}>
      <div style={{ ...styles.ruleTitle, fontFamily: 'monospace' }} title="As for_each's where=: plot a row only where the condition holds (a muscle's side = the gait cycle's side, say). Several conditions must all hold. A row that lacks either key is kept.">
        where=
      </div>
      {rows.map((row, index) => {
        const joined = joinedFor(spec, row.right)
        return (
          <div key={index} data-testid="key-comparison" data-text={comparisonText(row)}>
            <div style={rowStyle}>
              {leftSelect(row.left, left => void commit(index, { ...row, left }), 'key-comparison-left')}
              {opSelect(row.op, op => void commit(index, { ...row, op }), 'key-comparison-op')}
              {rightSelect(row.left, row.right, raw => void commit(index, row, raw), 'key-comparison-right')}
              <button
                type="button"
                style={styles.variantRemove}
                data-testid="key-comparison-remove"
                title={`Stop comparing ${comparisonText(row)}`}
                aria-label={`Remove the comparison ${comparisonText(row)}`}
                onClick={() => {
                  console.info('[Plot Studio] key_comparison_remove', index, comparisonText(row))
                  dispatchSpec({ type: 'removeKeyComparison', index })
                }}
              >
                ✕
              </button>
            </div>
            {joined && !groupingInUse(spec, row.right) && (
              <div style={styles.hint} data-testid="key-comparison-joined">
                {colourByLabel(joined)} is joined for this comparison. It does not split or colour the marks.
              </div>
            )}
          </div>
        )
      })}
      {draft && (
        <div style={rowStyle} data-testid="key-comparison-draft">
          {leftSelect(draft.left, left => setDraft({ ...draft, left }), 'key-comparison-left')}
          {opSelect(draft.op, op => setDraft({ ...draft, op }), 'key-comparison-op')}
          {rightSelect(draft.left, null, raw => {
            void commit(rows.length, { left: draft.left, op: draft.op, right: '' }, raw).then(done => done && setDraft(null))
          }, 'key-comparison-right')}
          <button type="button" style={styles.variantRemove} data-testid="key-comparison-cancel" aria-label="Cancel the new where= condition" title="Cancel" onClick={() => setDraft(null)}>
            ✕
          </button>
        </div>
      )}
      {!draft && (
        <button
          type="button"
          style={styles.linkButton}
          data-testid="key-comparison-add"
          title="Plot a row only where two keys compare (each muscle on its own leg's gait cycles: MuscleSide = SegmentedEMG.side)"
          onClick={() => setDraft({ left: keys[0], op: 'eq' })}
        >
          + where=…
        </button>
      )}
      {error && <div style={styles.customWarn} data-testid="key-comparison-error">{error}</div>}
    </div>
  )
}
