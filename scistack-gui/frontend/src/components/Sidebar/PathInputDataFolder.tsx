/**
 * "Data location": where a PathInput's files are on THIS computer. In the
 * project folder (the default, nothing to set), or another folder, which is
 * saved for this computer only (~/.scistack/machine.toml) while the project
 * keeps just its name. PathInputs in the same folder move with it unless
 * "Only this one" is ticked; they are listed before anything is saved.
 */

import { useCallback, useEffect, useState } from 'react'
import { callBackend, pickOpenPath } from '../../api'
import {
  folderLine, lockedLine, rootLine, sharedLine, type DataFolder, type SetFolderResult,
} from './pathInputFolderText'

interface Props {
  name: string
  /** Changes when the declaration does. */
  version: string
  onChanged: () => void
}

export default function PathInputDataFolder({ name, version, onChanged }: Props) {
  const [info, setInfo] = useState<DataFolder | null>(null)
  const [error, setError] = useState('')
  const [note, setNote] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const [onlyThis, setOnlyThis] = useState(false)
  /** Chosen, waiting for Save because other PathInputs would move too. */
  const [pending, setPending] = useState<{ folder: string | null } | null>(null)

  const load = useCallback(() => {
    callBackend('get_path_input_folder', { name })
      .then(res => setInfo(res as DataFolder))
      .catch(err => setError((err as Error).message))
  }, [name])
  useEffect(() => { load() }, [load, version])
  // Only another PathInput drops a choice waiting for Save: a canvas refresh
  // changes `version` too, and took the confirmation away under the cursor.
  useEffect(() => { setPending(null); setOnlyThis(false); setError(''); setNote(null) }, [name])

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
      load()
      onChanged()
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  const choose = (folder: string | null) => {
    setError('')
    if (info?.shared_with.length) setPending({ folder })
    else save(folder, false)
  }

  const pick = async () => {
    try {
      const folder = await pickOpenPath({
        folders: true, title: `Folder with the files of ${name}`, openLabel: 'Use this folder',
        defaultPath: info?.folder ?? undefined,
      })
      if (folder) choose(folder)
    } catch (err) {
      setError((err as Error).message)
    }
  }

  if (!info) return error ? <div style={styles.error}>{error}</div> : null
  const inProject = info.written === null
  const disabled = busy || !info.editable
  const grey = rootLine(info)

  return (
    <section style={styles.section} data-testid="path-input-data-folder">
      <div style={styles.title}>Data location</div>
      <label style={styles.choice}>
        <input type="radio" checked={inProject} disabled={disabled}
               onChange={() => choose(null)} />
        In the project folder
      </label>
      <label style={styles.choice}>
        <input type="radio" checked={!inProject} disabled={disabled} onChange={pick} />
        Another folder
      </label>
      {!inProject && (
        <div style={styles.where}>
          <div style={styles.folder} data-testid="path-input-folder">{folderLine(info)}</div>
          {grey && <div style={styles.grey}>{grey}</div>}
          {info.missing && info.folder && <div style={styles.error}>{info.missing}</div>}
          <button type="button" style={styles.button} disabled={disabled} onClick={pick}>
            {info.folder && !info.missing ? 'Change…' : 'Choose folder…'}
          </button>
        </div>
      )}
      {pending && (
        <div style={styles.confirm} data-testid="path-input-folder-confirm">
          <div>New location: {pending.folder ?? 'the project folder'}</div>
          {!onlyThis && <div>{sharedLine(info.shared_with)}</div>}
          <label style={styles.choice}>
            <input type="checkbox" checked={onlyThis} disabled={busy}
                   onChange={e => setOnlyThis(e.target.checked)} />
            Only this one
          </label>
          <button type="button" style={styles.button} disabled={busy}
                  onClick={() => save(pending.folder, onlyThis)}>Save</button>{' '}
          <button type="button" style={styles.button} disabled={busy}
                  onClick={() => { setPending(null); setOnlyThis(false) }}>Cancel</button>
        </div>
      )}
      {note && <div style={styles.grey}>{note}</div>}
      {error && <div style={styles.error}>{error}</div>}
    </section>
  )
}

const styles: Record<string, React.CSSProperties> = {
  section: { marginBottom: 16 },
  title: { fontSize: 11, fontWeight: 600, marginBottom: 6, opacity: 0.8 },
  choice: { display: 'flex', alignItems: 'center', gap: 6, fontSize: 12, marginTop: 2 },
  where: { marginLeft: 20, marginTop: 4 },
  folder: { fontSize: 12, fontFamily: 'monospace', wordBreak: 'break-all' },
  grey: { fontSize: 11, opacity: 0.6, marginTop: 2 },
  confirm: { fontSize: 12, marginTop: 8, padding: 8, border: '1px solid #8886', borderRadius: 4, overflowWrap: 'anywhere' },
  button: { fontSize: 12, padding: '3px 8px', marginTop: 4, cursor: 'pointer' },
  error: { fontSize: 12, marginTop: 4, color: '#dc2626' },
}
