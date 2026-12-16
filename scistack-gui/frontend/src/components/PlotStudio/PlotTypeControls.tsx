/**
 * The option inputs of a figure hook, and "New plot function…" / "New hook…".
 * The rules are the backend's; see plotTypes.ts.
 */

import { useState } from 'react'
import { callBackend, isVSCodeMode } from '../../api'
import { styles } from './plotStudioStyles'
import {
  newFileNameProblem,
  optionValue,
  parseOption,
  type OptionControl,
} from './plotTypes'

/** One control per option: a checkbox, a menu, or a text box parsed on blur. */
export function OptionInputs({
  controls,
  values,
  onChange,
}: {
  controls: OptionControl[]
  values: Record<string, unknown> | undefined
  /** ``undefined`` = back to the function's default. */
  onChange: (name: string, value: unknown) => void
}) {
  return (
    <>
      {controls.map(control => {
        const value = optionValue(control, values)
        const isSet = !!values && control.name in values
        const reset = isSet ? (
          <button
            type="button"
            style={styles.inlineButton}
            title={`Back to the default (${String(control.default)})`}
            onClick={() => onChange(control.name, undefined)}
          >
            ↺
          </button>
        ) : null
        if (control.control === 'toggle') {
          return (
            <label key={control.name} style={styles.factorRow}>
              <span style={styles.factorName}>{control.name}</span>
              <input
                type="checkbox"
                checked={Boolean(value)}
                onChange={e => onChange(control.name, e.target.checked)}
              />
              {reset}
            </label>
          )
        }
        if (control.control === 'choice') {
          return (
            <label key={control.name} style={styles.factorRow}>
              <span style={styles.factorName}>{control.name}</span>
              <select
                value={String(value)}
                onChange={e => onChange(control.name, parseOption(control, e.target.value))}
              >
                {control.choices.map(choice => (
                  <option key={String(choice)} value={String(choice)}>{String(choice)}</option>
                ))}
              </select>
              {reset}
            </label>
          )
        }
        return (
          <label key={control.name} style={styles.factorRow}>
            <span style={styles.factorName}>{control.name}</span>
            <input
              key={`${control.name}:${String(value)}`}
              type={control.control === 'text' ? 'text' : 'number'}
              step={control.control === 'integer' ? 1 : 'any'}
              defaultValue={value === null || value === undefined ? '' : String(value)}
              placeholder={control.nullable ? 'unset' : ''}
              onBlur={e => {
                const parsed = parseOption(control, e.target.value)
                if (parsed === undefined) {
                  e.target.value = value === null || value === undefined ? '' : String(value)
                  return
                }
                if (parsed !== value) onChange(control.name, parsed)
              }}
              style={{ width: control.control === 'text' ? 120 : 70 }}
            />
            {reset}
          </label>
        )
      })}
    </>
  )
}

/** A code folder a new file may go in (``plot_code_service.code_folders``). */
export interface CodeFolder {
  path: string
  label: string
  library: string | null
}

/**
 * "New plot function…" / "New hook…": a name, a folder, and a button. The
 * backend writes the template (its owner's) and refreshes the code, then the
 * file opens in the editor.
 */
export function NewFileForm({
  kind,
  onCreated,
}: {
  kind: 'plot_function' | 'hook'
  onCreated?: (fn: string) => void
}) {
  const [open, setOpen] = useState(false)
  const [name, setName] = useState(kind === 'plot_function' ? 'plot_' : '')
  const [folders, setFolders] = useState<CodeFolder[] | null>(null)
  const [folder, setFolder] = useState('')
  const [message, setMessage] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const what = kind === 'plot_function' ? 'plot function' : 'hook'

  const start = () => {
    setOpen(true)
    setMessage(null)
    if (folders === null) {
      callBackend('plot_figure_hooks', {})
        .then(raw => {
          const list = ((raw as { folders?: CodeFolder[] }).folders) ?? []
          setFolders(list)
          setFolder(list[0]?.path ?? '')
        })
        .catch(err => setMessage(`Could not list the code folders: ${(err as Error).message}`))
    }
  }

  const create = () => {
    const problem = newFileNameProblem(kind, name)
    if (problem) { setMessage(problem); return }
    setBusy(true)
    console.info('[Plot Studio] new', kind, name, 'in', folder)
    callBackend('plot_new_file', { kind, name, folder })
      .then(raw => {
        const reply = raw as { path: string; function: string }
        setMessage(kind === 'plot_function'
          ? `Wrote ${reply.path}. Drag ${reply.function} from the sidebar onto the canvas, connect its inputs, then open it from its node.`
          : `Wrote ${reply.path}.`)
        setOpen(false)
        onCreated?.(reply.function)
        if (isVSCodeMode) {
          callBackend('reveal_in_editor', { file: reply.path, line: 1 }).catch(() => undefined)
        }
      })
      .catch(err => setMessage((err as Error).message))
      .finally(() => setBusy(false))
  }

  if (!open) {
    return (
      <div>
        <button type="button" style={styles.inlineButton} onClick={start}>{`✚ New ${what}…`}</button>
        {message && <div style={styles.hint}>{message}</div>}
      </div>
    )
  }
  return (
    <div style={{ marginTop: 6 }}>
      <label style={styles.factorRow}>
        <span style={styles.factorName}>Name</span>
        <input value={name} onChange={e => setName(e.target.value)} style={{ width: 140 }} />
      </label>
      <label style={styles.factorRow} title="Your project's code folders and your own libraries">
        <span style={styles.factorName}>In</span>
        <select value={folder} onChange={e => setFolder(e.target.value)}>
          {(folders ?? []).map(f => <option key={f.path} value={f.path}>{f.label}</option>)}
        </select>
      </label>
      <button type="button" style={styles.inlineButton} disabled={busy || !folder} onClick={create}>
        {busy ? 'Writing…' : 'Create'}
      </button>
      <button type="button" style={styles.inlineButton} onClick={() => setOpen(false)}>Cancel</button>
      {message && <div style={styles.hint}>{message}</div>}
    </div>
  )
}
