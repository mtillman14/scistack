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
 *
 * "Name…" gives a condition a name: it becomes a comparison key plus a
 * filter on its level (`derivedKeys.withComparisonNamed`) and moves to the
 * "Named comparisons" list below (`ComparisonKeysEditor`),
 * where it can be renamed, switched between its two outcomes, coloured by.
 */
import { useState } from 'react'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { colourByLabel } from './colourBy'
import { comparisonsOf, comparisonText, groupingInUse, joinedFor, type ComparisonOp, type KeyComparison } from './keyMatches'
import { comparisonKeyProblem, freshKeyName, type DerivedKeys } from './derivedKeys'
import { useKeyPairs } from './useKeyPairs'

export function KeyComparisons({ s }: { s: PlotStudioState }) {
  const { spec, dispatchSpec } = s
  // The two key pickers and what a picked right side is (a key, or a column
  // of another variable to join): shared with the comparison keys of the
  // Derived keys editor (`useKeyPairs`, the one owner).
  const { keys, error, setError, leftSelect, rightSelect, resolveRight } = useKeyPairs(s, 'key_comparison')
  // "+ Add" opens a row that is stored once its right side is chosen: a
  // comparison made up for the user could empty the figure.
  const [draft, setDraft] = useState<{ left: string; op: ComparisonOp } | null>(null)
  // The row being named ("Name…"), and what is typed so far.
  const [naming, setNaming] = useState<{ index: number; name: string } | null>(null)
  const rows = comparisonsOf(spec)
  if (!spec || (keys.length < 2 && rows.length === 0)) return null

  /** Store the row at `index`; `rawRight` is the right select's value when
   *  it changed (a key, or a column of another variable to join). */
  const commit = async (index: number, row: KeyComparison, rawRight?: string): Promise<boolean> => {
    setError('')
    try {
      if (rawRight === undefined) {
        console.info('[Plot Studio] key_comparison', index, comparisonText(row))
        dispatchSpec({ type: 'setKeyComparison', index, row })
        return true
      }
      const picked = await resolveRight(rawRight)
      if (picked === null) return false // a wide table was opened: pick one of its columns next
      const next = { ...row, right: picked.right }
      console.info('[Plot Studio] key_comparison', index, comparisonText(next), picked.join ? `joined ${colourByLabel(picked.join)}` : '')
      dispatchSpec({ type: 'setKeyComparison', index, row: next, ...(picked.join ? { join: picked.join } : {}) })
      return true
    } catch (err) {
      setError((err as Error).message)
      return false
    }
  }

  // Every name a key of the plot already has (a derived key's included).
  const taken = (s.capabilities?.factors ?? []).map(f => f.name)
  const own = (spec.derived_keys ?? {}) as DerivedKeys

  /** Give the condition at `index` the typed name. */
  const name = (index: number, typed: string) => {
    const row = rows[index]
    const said = own[typed.trim()] ? `${typed.trim()} is already a derived key.` : comparisonKeyProblem(own, typed, row.left, row.right, taken)
    if (said) {
      setError(said)
      return
    }
    setError('')
    console.info('[Plot Studio] key_comparison name', index, comparisonText(row), '->', typed.trim())
    dispatchSpec({ type: 'nameKeyComparison', index, name: typed.trim(), taken })
    setNaming(null)
  }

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
            {naming?.index === index ? (
              <div style={rowStyle} data-testid="key-comparison-naming">
                <input
                  type="text"
                  autoFocus
                  data-testid="key-comparison-name"
                  aria-label={`A name for ${comparisonText(row)}`}
                  value={naming.name}
                  style={{ ...styles.wideSelect, flex: '1 1 90px', minWidth: 0 }}
                  onChange={e => setNaming({ index, name: e.target.value })}
                  onKeyDown={e => {
                    if (e.key === 'Enter') name(index, naming.name)
                    if (e.key === 'Escape') setNaming(null)
                  }}
                />
                <button type="button" style={styles.linkButton} data-testid="key-comparison-name-ok" onClick={() => name(index, naming.name)}>Name it</button>
                <button type="button" style={styles.linkButton} data-testid="key-comparison-name-cancel" onClick={() => { setNaming(null); setError('') }}>Cancel</button>
              </div>
            ) : (
              <button
                type="button"
                style={styles.linkButton}
                data-testid="key-comparison-name-start"
                title={`Give ${comparisonText(row)} a name: it becomes a key with the levels True and False that the plot is filtered by, and that a layer can be coloured or split by. The caption then says the name.`}
                onClick={() => { setError(''); setNaming({ index, name: freshKeyName(own, taken) }) }}
              >
                Name…
              </button>
            )}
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
