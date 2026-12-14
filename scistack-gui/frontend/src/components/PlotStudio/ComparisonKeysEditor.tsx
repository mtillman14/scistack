/**
 * A plot's COMPARISON keys, in the Derived keys editor: a key with two
 * levels, read off whether two keys agree on each row.
 *
 *     IpsiContra   MuscleSide = SegmentedEMG.side
 *                  when equal: Ipsi      when different: Contra
 *
 * It is the labelled form of the Filters section's `where=`: the filter
 * keeps the rows where the two agree, the key NAMES both halves, so a layer
 * can be coloured or split by them ("One line per", Colour by) and the
 * colours mean the same on an L gait cycle and an R one.
 *
 * What a definition does to a table is Python's
 * (`scistackplot.reduce.derived_keys`); the edits are `derivedKeys.ts`
 * (`withComparisonKey` and friends, through `plotSpecReducer`). The two key
 * pickers are `useKeyPairs`, the ones `where=` uses: picking a column of
 * another variable joins it in the same edit. A plot's own only: the
 * project stores no comparison key.
 */
import { useState } from 'react'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { colourByLabel } from './colourBy'
import {
  DEFAULT_OUTCOME_LABELS, DIFFER, EQUAL, comparisonKeyNames, comparisonKeyProblem, comparisonKeyText,
  freshKeyName, setComparisonSides, setOutcomeLabel, type DerivedKeys, type Outcome,
} from './derivedKeys'
import { useKeyPairs } from './useKeyPairs'

const OUTCOME_WORDS: Record<Outcome, string> = { equal: 'when equal', differ: 'when different' }

export function ComparisonKeysEditor({ s }: { s: PlotStudioState }) {
  const { spec, dispatchSpec, capabilities } = s
  const { keys, label, error, setError, leftSelect, rightSelect, resolveRight } = useKeyPairs(s, 'comparison_key')
  // "+ Key from a comparison" opens a row that is stored once its right
  // side is chosen, as a where= row is.
  const [draft, setDraft] = useState<{ left: string } | null>(null)
  const [problem, setProblem] = useState('')
  const own = (spec?.derived_keys ?? {}) as DerivedKeys
  const names = comparisonKeyNames(own)
  if (!spec || (keys.length < 1 && names.length === 0)) return null

  // Every name a key of the plot already has (a derived key's included).
  const taken = (capabilities?.factors ?? []).map(f => f.name)
  const rowStyle = { display: 'flex', flexWrap: 'wrap' as const, gap: 4, alignItems: 'center', marginBottom: 2 }
  const text = { ...styles.wideSelect, flex: '1 1 70px', minWidth: 0 }

  /** Store `name` compared `left` with the picked right side (`raw`: the
   *  right select's value), joining a column of another variable. */
  const store = async (name: string, left: string, raw: string | null, isNew: boolean): Promise<boolean> => {
    setError('')
    setProblem('')
    try {
      const current = own[name]
      const picked = raw === null ? { right: current?.compare_with ?? '' } : await resolveRight(raw)
      if (picked === null) return false // a wide table was opened: pick one of its columns next
      const said = comparisonKeyProblem(own, name, left, picked.right, isNew ? taken : [])
      if (said) {
        setProblem(said)
        return false
      }
      const key = isNew
        ? { source: left, compare_with: picked.right, levels: { ...DEFAULT_OUTCOME_LABELS } }
        : setComparisonSides(own, name, left, picked.right)[name]
      console.info(
        '[Plot Studio] comparison_key', isNew ? 'add' : 'sides', name, comparisonKeyText(key),
        'join' in picked && picked.join ? `joined ${colourByLabel(picked.join)}` : '',
      )
      dispatchSpec({ type: 'setComparisonKey', name, key, ...('join' in picked && picked.join ? { join: picked.join } : {}) })
      return true
    } catch (err) {
      setError((err as Error).message)
      return false
    }
  }

  const rename = (from: string, to: string, input: HTMLInputElement) => {
    const name = to.trim()
    if (name === from) return
    const others = taken.filter(k => k !== from)
    const said = !name ? 'Give the key a name.' : others.includes(name) ? `${name} is already a key of this plot.` : ''
    if (said) {
      setProblem(said)
      input.value = from
      return
    }
    setProblem('')
    console.info('[Plot Studio] comparison_key rename', from, '->', name)
    dispatchSpec({ type: 'renameComparisonKey', from, to: name, taken: others })
  }

  const relabel = (name: string, outcome: Outcome, value: string, input: HTMLInputElement) => {
    const stored = own[name]?.levels?.[outcome] ?? ''
    if (value.trim() === stored) return
    const next = setOutcomeLabel(own, name, outcome, value)
    if (next === own) {
      // Refused: the other outcome has this name, or this is the last name.
      setProblem(
        value.trim()
          ? `Both outcomes of ${name} would be called ${value.trim()}: nothing would be told apart.`
          : `${name} needs a name for at least one outcome. Use ✕ to remove the key.`,
      )
      input.value = stored
      return
    }
    setProblem('')
    console.info('[Plot Studio] comparison_key label', name, outcome, JSON.stringify(stored), '->', JSON.stringify(value.trim()))
    dispatchSpec({ type: 'setComparisonKey', name, key: next[name] })
  }

  const onEnter = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'Enter') (e.target as HTMLInputElement).blur()
  }

  return (
    <div data-testid="comparison-keys" data-keys={names.join(',')} style={{ marginTop: 6 }}>
      <div style={styles.hint} title="A key with two levels: one for the rows where two keys are the same, one for the rows where they differ. Colour or split a layer by it, like any key.">
        From a comparison of two keys
      </div>
      {names.map(name => {
        const key = own[name]
        const left = key.source ?? ''
        const right = key.compare_with ?? ''
        return (
          <div key={name} data-testid="comparison-key" data-key={name} data-text={comparisonKeyText(key)} style={{ marginBottom: 6 }}>
            <div style={rowStyle}>
              <input
                key={`name:${name}`}
                type="text"
                data-testid="comparison-key-name"
                aria-label="Name of the key"
                defaultValue={name}
                style={{ ...text, fontWeight: 700 }}
                title="The key's name, as it is listed in One line per, Colour by and the legend"
                onBlur={e => rename(name, e.target.value, e.target)}
                onKeyDown={onEnter}
              />
              <button
                type="button"
                style={styles.variantRemove}
                data-testid="comparison-key-remove"
                title={`Remove the key ${name}`}
                aria-label={`Remove the key ${name}`}
                onClick={() => {
                  console.info('[Plot Studio] comparison_key remove', name)
                  setProblem('')
                  dispatchSpec({ type: 'removeComparisonKey', name })
                }}
              >
                ✕
              </button>
            </div>
            <div style={rowStyle}>
              {leftSelect(left, next => void store(name, next, null, false), 'comparison-key-left', [name])}
              <span style={styles.hint}>=</span>
              {rightSelect(left, right, raw => void store(name, left, raw, false), 'comparison-key-right', [name])}
            </div>
            <div style={rowStyle}>
              {([EQUAL, DIFFER] as Outcome[]).map(outcome => (
                <label key={outcome} style={{ display: 'flex', gap: 4, alignItems: 'center', flex: '1 1 110px', minWidth: 0 }}>
                  <span style={styles.hint}>{OUTCOME_WORDS[outcome]}</span>
                  <input
                    key={`${name}:${outcome}:${key.levels?.[outcome] ?? ''}`}
                    type="text"
                    data-testid={`comparison-key-${outcome}`}
                    aria-label={`What ${name} is called ${OUTCOME_WORDS[outcome]}`}
                    defaultValue={key.levels?.[outcome] ?? ''}
                    placeholder="left out"
                    style={text}
                    title={`The level of ${name} on the rows where ${label(left)} ${outcome === EQUAL ? 'equals' : 'differs from'} ${label(right)}. Empty: those rows are left out of the plot`}
                    onBlur={e => relabel(name, outcome, e.target.value, e.target)}
                    onKeyDown={onEnter}
                  />
                </label>
              ))}
            </div>
          </div>
        )
      })}
      {draft && (
        <div style={rowStyle} data-testid="comparison-key-draft">
          {leftSelect(draft.left, left => setDraft({ left }), 'comparison-key-left')}
          <span style={styles.hint}>=</span>
          {rightSelect(draft.left, null, raw => {
            void store(freshKeyName(own, taken), draft.left, raw, true).then(done => done && setDraft(null))
          }, 'comparison-key-right')}
          <button type="button" style={styles.variantRemove} data-testid="comparison-key-cancel" aria-label="Cancel the new key" title="Cancel" onClick={() => { setDraft(null); setProblem('') }}>
            ✕
          </button>
        </div>
      )}
      {!draft && keys.length > 0 && (
        <button
          type="button"
          style={styles.linkButton}
          data-testid="comparison-key-add"
          title="A key with two levels, read off whether two keys are the same on each row (a muscle's side and the gait cycle's side: Ipsi / Contra). Colour or split a layer by it."
          onClick={() => { setProblem(''); setDraft({ left: keys[0] }) }}
        >
          + Key from a comparison…
        </button>
      )}
      {(problem || error) && <div style={styles.customWarn} data-testid="comparison-key-error">{problem || error}</div>}
    </div>
  )
}
