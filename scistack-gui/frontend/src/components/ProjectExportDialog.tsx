/**
 * "Export project…" — the whole project as a .sciproject bundle
 * (.claude/plan-portability.md Stage 8).
 *
 * The checkboxes, their labels and their defaults all come from the backend
 * (`get_export_options` → `bundle_cli.export_choices` → `ExportOptions`), so
 * this dialog and `scistack export`'s flags can never disagree about what is
 * offered or what is on by default. The file is written by the backend
 * (`export_project_bundle`, the same composition `scistack export` uses) to
 * a path chosen in the host's save dialog (VS Code) or typed (browser).
 *
 * Importing a bundle makes a NEW project, so it is not here: it is the
 * extension's "SciStack: New Project from Bundle…" command.
 */

import { useEffect, useState } from 'react'
import { callBackend, pickSavePath } from '../api'

export interface ExportChoice {
  name: string
  flag: string
  label: string
  default: boolean
}

export interface ExportOptionsResponse {
  choices: ExportChoice[]
  extension: string
  default_name: string
}

export interface ExportResult {
  path: string
  bytes: number
  options: Record<string, boolean>
}

export default function ProjectExportDialog({ onClose }: { onClose: () => void }) {
  const [spec, setSpec] = useState<ExportOptionsResponse | null>(null)
  const [values, setValues] = useState<Record<string, boolean>>({})
  const [busy, setBusy] = useState(false)
  const [message, setMessage] = useState('')
  const [error, setError] = useState('')

  useEffect(() => {
    callBackend('get_export_options')
      .then(d => {
        const s = d as ExportOptionsResponse
        setSpec(s)
        setValues(Object.fromEntries(s.choices.map(c => [c.name, c.default])))
      })
      .catch(err => setError((err as Error).message))
  }, [])

  const doExport = async () => {
    if (!spec) return
    const path = await pickSavePath({
      defaultName: spec.default_name,
      formats: [spec.extension.replace(/^\./, '')],
      filterName: 'SciStack project bundle',
      prompt: 'Save the project bundle as (absolute path):',
    })
    if (!path) return  // cancelled
    setBusy(true)
    setError('')
    setMessage('Exporting…')
    try {
      const r = await callBackend('export_project_bundle', { out_path: path, options: values }) as ExportResult
      const kb = Math.max(1, Math.round(r.bytes / 1024))
      setMessage(`Exported to ${r.path} (${kb.toLocaleString()} KB)`)
    } catch (err) {
      setMessage('')
      setError((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  return (
    <>
        <div style={styles.backdrop} onClick={onClose} />
        <div style={styles.popover} role="dialog" aria-label="Export project">
          <div style={styles.title}>Export project</div>
          <div style={styles.note}>
            Always included: code, config, canvas, saved plots. Raw input files never are.
          </div>
          {spec?.choices.map(c => (
            <label key={c.name} style={styles.row}>
              <input
                type="checkbox"
                checked={values[c.name] ?? c.default}
                disabled={busy}
                onChange={e => setValues(v => ({ ...v, [c.name]: e.target.checked }))}
              />
              <span>{c.label}</span>
            </label>
          ))}
          {message && <div style={styles.message}>{message}</div>}
          {error && <div style={styles.errorBlock}>{error}</div>}
          <div style={styles.actions}>
            <button style={styles.btn} onClick={onClose} type="button">
              Close
            </button>
            <button style={styles.primary} onClick={doExport} disabled={busy || !spec} type="button">
              {busy ? 'Exporting…' : 'Export…'}
            </button>
          </div>
        </div>
    </>
  )
}

const styles: Record<string, React.CSSProperties> = {
  backdrop: { position: 'fixed', inset: 0, zIndex: 999 },
  popover: {
    position: 'fixed',
    top: 48,
    left: 'calc(50% - 170px)',
    zIndex: 1000,
    width: 340,
    background: '#1a1a2e',
    border: '1px solid #3a3a5a',
    borderRadius: 6,
    padding: 12,
    boxShadow: '0 6px 20px rgba(0,0,0,0.5)',
    color: '#ccc',
    fontSize: 12,
  },
  title: { fontWeight: 700, fontSize: 13, color: '#fff', marginBottom: 6 },
  note: { color: '#888', fontSize: 11, marginBottom: 8 },
  row: { display: 'flex', alignItems: 'flex-start', gap: 6, margin: '6px 0', cursor: 'pointer' },
  message: { marginTop: 8, color: '#9ae6b4', wordBreak: 'break-all' },
  errorBlock: { marginTop: 8, color: '#f87171', wordBreak: 'break-word' },
  actions: { display: 'flex', justifyContent: 'flex-end', gap: 8, marginTop: 10 },
  btn: {
    background: 'transparent',
    border: '1px solid #3a3a5a',
    borderRadius: 3,
    color: '#ccc',
    padding: '4px 10px',
    cursor: 'pointer',
  },
  primary: {
    background: '#7b68ee',
    border: 'none',
    borderRadius: 3,
    color: '#fff',
    padding: '4px 12px',
    cursor: 'pointer',
  },
}
