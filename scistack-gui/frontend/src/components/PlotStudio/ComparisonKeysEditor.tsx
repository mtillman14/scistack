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
 * another variable joins it in the same edit.
 *
 * The PROJECT keeps a library of them (`scidb.store.derived_keys`): "Save
 * to project" stores a row's definition and the column it joins; another
 * plot (or a statistics design) lists it under "From the project" and "Use
 * in this plot" takes a copy, joining the column. A plot only ever draws
 * with its own copy (`model.derived.merged`), so a project comparison never
 * changes a plot that did not ask for it.
 *
 * A NAMED `where=` is one of these plus a filter on its level: each row's
 * "Plot" select keeps every row, or only one outcome's (`withKeptOutcome`,
 * an ordinary `PlotSpec.filters` entry). So its ONE home is Figure > Filters,
 * under `where=` ("Named comparisons"); a layer's Derived keys says where it
 * is. (It was inside that collapsed disclosure until 2026-12-13, where it
 * was not found; the rail's tabs all stay mounted, so two homes would be two
 * copies of every control.)
 */
import { useState } from 'react'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { callBackend } from '../../api'
import { colourByLabel, colourByValue } from './colourBy'
import { joinedFor } from './keyMatches'
import { DERIVED_KEYS_CHANGED_EVENT } from './useProjectDerivedKeys'
import {
  DEFAULT_OUTCOME_LABELS, DIFFER, EQUAL, comparisonKeyNames, comparisonKeyProblem, comparisonKeyText,
  comparisonKeyOf, comparisonsToUse, freshKeyName, keptOutcome, sameComparison, setComparisonSides, setOutcomeLabel,
  type DerivedKeys, type Outcome, type ProjectComparison,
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
  // The project's library (none for a CSV plot, which has no project).
  const project: ProjectComparison[] = s.projectDerivedKeys?.comparisons ?? []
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

  /** Store the plot's key `name` for the project, with the column it joins. */
  const saveToProject = async (name: string) => {
    const key = own[name]
    const joined = joinedFor(spec, key.compare_with ?? '')
    setError('')
    setProblem('')
    try {
      console.info('[Plot Studio] comparison_key save to project', name, comparisonKeyText(key), joined ? `joins ${colourByLabel(joined)}` : '')
      await callBackend('set_derived_key', {
        name, source: key.source ?? null, compare_with: key.compare_with, levels: key.levels ?? {},
        join: joined ? { variable: joined.variable, column: joined.column ?? null } : null,
      })
      window.dispatchEvent(new CustomEvent(DERIVED_KEYS_CHANGED_EVENT))
    } catch (err) {
      setError((err as Error).message)
    }
  }

  /** Take a copy of the project's comparison `stored` into this plot,
   *  joining the column its second key is read from. */
  const useFromProject = async (stored: ProjectComparison) => {
    setError('')
    setProblem('')
    try {
      const picked = stored.join
        ? await resolveRight(colourByValue({ variable: stored.join.variable, column: stored.join.column ?? null }))
        : { right: stored.compare_with }
      if (picked === null) return
      const key = { ...comparisonKeyOf(stored), compare_with: picked.right }
      const missing = [key.source, ...(stored.join ? [] : [key.compare_with])].filter(side => side && !keys.includes(side))
      if (missing.length > 0) {
        setProblem(`${stored.name} compares ${comparisonKeyText(key)}, and this plot has no ${missing.join(' or ')}.`)
        return
      }
      console.info('[Plot Studio] comparison_key use from project', stored.name, comparisonKeyText(key), stored.join ?? '')
      dispatchSpec({ type: 'setComparisonKey', name: stored.name, key, ...('join' in picked && picked.join ? { join: picked.join } : {}) })
    } catch (err) {
      setError((err as Error).message)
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
      <div style={styles.ruleTitle} title="A named where=: a key with two levels, one for the rows where two keys are the same and one for the rows where they differ. Plot only one of them here, or colour or split a layer by it like any key.">
        Named comparisons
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
            {s.projectDerivedKeys && !s.csvPath && (
              sameComparison(key, project.find(stored => stored.name === name)) ? (
                <div style={styles.hint} data-testid="comparison-key-in-project">In the project: other plots and statistics can use it.</div>
              ) : (
                <button
                  type="button"
                  style={styles.linkButton}
                  data-testid="comparison-key-save"
                  title={`Store ${name} for the project, so other plots and statistical tests can use it by name (Figure tab, Filters, "From the project"). ${project.some(stored => stored.name === name) ? 'Replaces the definition the project has.' : ''}`}
                  onClick={() => void saveToProject(name)}
                >
                  {project.some(stored => stored.name === name) ? 'Update in project' : 'Save to project'}
                </button>
              )
            )}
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
            <label style={rowStyle}>
              <span style={styles.hint}>Plot</span>
              <select
                data-testid="comparison-key-keep"
                aria-label={`Which rows of ${name} are plotted`}
                value={keptOutcome(spec, name) ?? ''}
                style={text}
                title={`Plot every row, or only the rows where ${label(left)} equals (or differs from) ${label(right)}. Stored as a filter on ${name}: the caption says "Only where: ${name} = …".`}
                onChange={e => {
                  const outcome = (e.target.value || null) as Outcome | null
                  console.info('[Plot Studio] comparison_key keep', name, outcome ?? 'all')
                  dispatchSpec({ type: 'keepComparisonOutcome', name, outcome })
                }}
              >
                <option value="">all rows</option>
                {([EQUAL, DIFFER] as Outcome[]).filter(outcome => key.levels?.[outcome]).map(outcome => (
                  <option key={outcome} value={outcome}>only {key.levels?.[outcome]}</option>
                ))}
              </select>
            </label>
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
          + Named comparison…
        </button>
      )}
      {comparisonsToUse(project, own, taken).length > 0 && (
        <div data-testid="comparison-keys-project" style={{ marginTop: 4 }}>
          <div style={styles.hint}>From the project</div>
          {comparisonsToUse(project, own, taken).map(stored => (
            <div key={stored.name} style={rowStyle} data-testid="comparison-key-project" data-key={stored.name}>
              <span style={{ ...styles.hint, flex: '1 1 120px' }}>
                <b>{stored.name}</b>: {stored.source} = {stored.join ? `${stored.join.variable}${stored.join.column ? `.${stored.join.column}` : ''}` : stored.compare_with}
                {' '}({[stored.levels.equal, stored.levels.differ].filter(Boolean).join(' / ')})
              </span>
              <button
                type="button"
                style={styles.linkButton}
                data-testid="comparison-key-use"
                title={`Use ${stored.name} in this plot: filter, colour or split by it${stored.join ? `; joins ${stored.join.variable}${stored.join.column ? `.${stored.join.column}` : ''}` : ''}`}
                onClick={() => void useFromProject(stored)}
              >
                Use in this plot
              </button>
            </div>
          ))}
        </div>
      )}
      {(problem || error) && <div style={styles.customWarn} data-testid="comparison-key-error">{problem || error}</div>}
    </div>
  )
}
