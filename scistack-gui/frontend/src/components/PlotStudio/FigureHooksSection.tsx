/**
 * The project's ``[[figure_hooks]]``, which run on every figure (built-in,
 * custom, pipeline): before it is drawn (they set ``plt.rcParams``) or on the
 * finished figure. ``FigureHooksList`` is the one editor of that list, shown
 * in the Paths popup (Plot hooks) and in Plot Studio (Appearance → Figure
 * hooks), where ``FigureHooksSection`` adds whether THIS figure uses them
 * (``PlotSpec.hooks``).
 *
 * The list is the project's (scistack.toml), read and written through
 * ``plot_figure_hooks``; the rules (what a hook is, its option controls) are
 * the backend's. .claude/plan-plot-types-first-class.md (stage 6).
 */

import { useCallback, useEffect, useState } from 'react'
import { callBackend } from '../../api'
import { styles } from './plotStudioStyles'
import { NewFileForm, OptionInputs } from './PlotTypeControls'
import {
  addHook,
  hookEntries,
  moveHook,
  removeHook,
  setHookOption,
  type HookEntry,
  type HookInfo,
} from './plotTypes'

interface HooksReply {
  hooks: HookInfo[]
  /** Functions that take ``fig``. */
  candidates: string[]
  /** Functions that set ``plt.rcParams``. */
  before_candidates?: string[]
}

export default function FigureHooksSection({
  on,
  onToggle,
  onProjectChanged,
  enabled = true,
}: {
  /** ``spec.hooks``: whether this figure uses the project's hooks. */
  on: boolean
  onToggle: (on: boolean) => void
  /** The project's list changed: re-draw the figure. */
  onProjectChanged: () => void
  /** False for a CSV plot: there is no project. */
  enabled?: boolean
}) {
  if (!enabled) return <div style={styles.hint}>Figure hooks are a project setting; this plot has no project.</div>
  return (
    <div>
      <label style={styles.factorRow} title="Turn the project's hooks off for this figure only">
        <span style={styles.factorName}>Apply to this figure</span>
        <input type="checkbox" checked={on} onChange={e => onToggle(e.target.checked)} />
      </label>
      <div style={styles.hint}>While a figure has hooks, its preview is the saved file.</div>
      <FigureHooksList onProjectChanged={onProjectChanged} />
    </div>
  )
}

/** The project's hooks: add, order, options, remove. */
export function FigureHooksList({ onProjectChanged }: {
  /** The list was saved. */
  onProjectChanged?: () => void
}) {
  const [reply, setReply] = useState<HooksReply | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [adding, setAdding] = useState('')

  const load = useCallback(() => {
    callBackend('plot_figure_hooks', {})
      .then(raw => { setReply(raw as HooksReply); setError(null) })
      .catch(err => setError(`Could not read the figure hooks: ${(err as Error).message}`))
  }, [])
  useEffect(() => { load() }, [load])

  const write = (entries: HookEntry[]) => {
    console.info('[FigureHooks] project hooks ->', entries.map(e => e.function))
    callBackend('plot_figure_hooks', { hooks: entries })
      .then(raw => { setReply(raw as HooksReply); setError(null); onProjectChanged?.() })
      .catch(err => setError((err as Error).message))
  }

  const hooks = reply?.hooks ?? []
  const entries = hookEntries(hooks)
  const unused = (names: string[] | undefined) =>
    (names ?? []).filter(c => !hooks.some(h => h.function === c))
  const addable = unused(reply?.candidates)
  const addableBefore = unused(reply?.before_candidates)

  return (
    <div>
      <div style={styles.hint}>
        Functions that run for every Python figure in this project, in Plot Studio and in pipeline
        runs: before it is drawn (to set fonts and colors) or on the finished figure. Changing them
        marks recorded figures out of date, so the next run redraws them. MATLAB figures do not use
        them.
      </div>
      {hooks.length === 0 && <div style={styles.hint}>No figure hooks yet.</div>}
      {hooks.map((hook, index) => (
        <div key={`${hook.function}:${index}`} style={{ marginBottom: 6 }}>
          <div style={styles.factorRow}>
            <span style={styles.factorName} title={hook.description ?? ''}>
              {index + 1}. {hook.label ?? hook.function}
              {hook.when === 'before' && <span style={styles.hint}> (before drawing)</span>}
            </span>
            <button type="button" style={styles.inlineButton} title="Run earlier"
              disabled={index === 0} onClick={() => write(moveHook(entries, index, -1))}>↑</button>
            <button type="button" style={styles.inlineButton} title="Run later"
              disabled={index === hooks.length - 1} onClick={() => write(moveHook(entries, index, 1))}>↓</button>
            <button type="button" style={styles.inlineButton} title="Remove from the project"
              onClick={() => write(removeHook(entries, index))}>✕</button>
          </div>
          {hook.problem && <div style={styles.customWarn}>{hook.problem}</div>}
          {hook.controls && (
            <OptionInputs
              controls={hook.controls}
              values={hook.option_values}
              onChange={(name, value) => write(setHookOption(entries, index, name, value))}
            />
          )}
          {(hook.notes ?? []).map(note => <div key={note} style={styles.hint}>{note}</div>)}
        </div>
      ))}
      {addable.length + addableBefore.length > 0 && (
        <div style={styles.factorRow}>
          <select value={adding} onChange={e => setAdding(e.target.value)}>
            <option value="">— add a hook —</option>
            {addableBefore.length > 0 && (
              <optgroup label="Before drawing (sets rcParams)">
                {addableBefore.map(name => <option key={name} value={name}>{name}</option>)}
              </optgroup>
            )}
            {addable.length > 0 && (
              <optgroup label="On the finished figure">
                {addable.map(name => <option key={name} value={name}>{name}</option>)}
              </optgroup>
            )}
          </select>
          <button type="button" style={styles.inlineButton} disabled={!adding}
            onClick={() => { write(addHook(entries, adding, addableBefore.includes(adding) ? 'before' : 'after')); setAdding('') }}>Add</button>
        </div>
      )}
      <NewFileForm kind="hook" onCreated={name => { load(); setAdding(name) }} />
      {error && <div style={styles.customWarn}>{error}</div>}
    </div>
  )
}
