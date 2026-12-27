/**
 * "Root Folder": one text box saying where a PathInput's files are on THIS
 * computer; empty is the project folder. The path is this + the template, which
 * a save never touches. A folder in the project may be typed from it ("data").
 * One outside is saved for this computer only (~/.scistack/machine.toml) while
 * the project keeps just its name: `path_input_service.set_data_folder` decides all of that.
 * PathInputs in the same folder move with it unless "Only this one" is
 * ticked; they are listed before anything is saved.
 *
 * Give it `key={name}`: another PathInput starts it afresh.
 */

import { useCallback, useEffect, useState } from 'react'
import { callBackend } from '../../api'
import {
  boxText, lockedLine, rootLine, sharedLine, type DataFolder, type SetFolderResult,
} from './pathInputFolderText'

interface Props {
  name: string
  /** Changes when the declaration does. */
  version: string
  onChanged: () => void
}

export default function PathInputDataFolder({ name, version, onChanged }: Props) {
  const [info, setInfo] = useState<DataFolder | null>(null)
  /** What is typed and not saved yet; null shows the saved folder. A canvas
   *  refresh re-reads `info` and must not take the typing away. */
  const [draft, setDraft] = useState<string | null>(null)
  const [error, setError] = useState('')
  const [note, setNote] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const [onlyThis, setOnlyThis] = useState(false)
  /** Typed, waiting for Save because other PathInputs would move too. */
  const [pending, setPending] = useState<{ folder: string | null } | null>(null)

  const load = useCallback(async () => {
    try {
      setInfo((await callBackend('get_path_input_folder', { name })) as DataFolder)
    } catch (err) {
      setError((err as Error).message)
    }
  }, [name])
  useEffect(() => { load() }, [load, version])

  const save = async (folder: string | null, only: boolean) => {
    setBusy(true)
    setError('')
    try {
      const res = (await callBackend('set_path_input_folder', {
        name, folder, only_this: only,
      })) as SetFolderResult
      if (!res.ok) { setError(res.error || 'The change was refused.'); return }
      setNote(lockedLine(res))
      setPending(null)
      setOnlyThis(false)
      await load()
      setDraft(null)
      onChanged()
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  if (!info) return error ? <div style={styles.error}>{error}</div> : null
  const saved = boxText(info)
  const grey = rootLine(info)

  const reset = () => { setDraft(null); setPending(null); setOnlyThis(false); setError('') }
  const commit = () => {
    if (draft === null || busy) return
    const folder = draft.trim()
    if (folder === saved) { reset(); return }
    setError('')
    if (info.shared_with.length) setPending({ folder: folder || null })
    else save(folder || null, false)
  }

  return (
    <section style={styles.section} data-testid="path-input-data-folder">
      <div style={styles.title}>Root Folder</div>
      <input
        style={info.editable ? styles.input : styles.inputLocked}
        data-testid="path-input-folder"
        aria-label="Root Folder"
        value={draft ?? saved}
        disabled={!info.editable || busy}
        placeholder="(the project folder)"
        onChange={e => { setDraft(e.target.value); setPending(null); setError(''); setNote(null) }}
        onBlur={commit}
        onKeyDown={e => {
          // Enter saves by blurring, so it saves once.
          if (e.key === 'Enter') e.currentTarget.blur()
          if (e.key === 'Escape') reset()
        }}
      />
      {draft === null && grey && <div style={styles.grey}>{grey}</div>}
      {draft === null && info.missing && <div style={styles.error}>{info.missing}</div>}
      {pending && (
        <div style={styles.confirm} data-testid="path-input-folder-confirm">
          {!onlyThis && <div>{sharedLine(info.shared_with)}</div>}
          <label style={styles.choice}>
            <input type="checkbox" checked={onlyThis} disabled={busy}
                   onChange={e => setOnlyThis(e.target.checked)} />
            Only this one
          </label>
          <button type="button" style={styles.button} disabled={busy}
                  onClick={() => save(pending.folder, onlyThis)}>Save</button>{' '}
          <button type="button" style={styles.button} disabled={busy} onClick={reset}>Cancel</button>
        </div>
      )}
      {note && <div style={styles.grey}>{note}</div>}
      {error && <div style={styles.error}>{error}</div>}
    </section>
  )
}

const box: React.CSSProperties = {
  width: '100%', background: '#1a1a2e', border: '1px solid #333', borderRadius: 3, color: '#ccc',
  fontFamily: 'monospace', fontSize: 11, padding: '3px 6px', minWidth: 0, boxSizing: 'border-box',
}
const styles: Record<string, React.CSSProperties> = {
  section: { marginBottom: 16 },
  title: {
    fontSize: 10, fontWeight: 700, color: '#666', textTransform: 'uppercase', letterSpacing: 0.8, marginBottom: 6,
  },
  input: box,
  inputLocked: { ...box, background: '#15151f', color: '#777', cursor: 'not-allowed' },
  choice: { display: 'flex', alignItems: 'center', gap: 6, fontSize: 12, marginTop: 2 },
  grey: { fontSize: 10, color: '#666', marginTop: 4, overflowWrap: 'anywhere' },
  confirm: { fontSize: 12, marginTop: 8, padding: 8, border: '1px solid #8886', borderRadius: 4, overflowWrap: 'anywhere' },
  button: { fontSize: 12, padding: '3px 8px', marginTop: 4, cursor: 'pointer' },
  error: { fontSize: 11, marginTop: 6, color: '#f87171', overflowWrap: 'anywhere' },
}
