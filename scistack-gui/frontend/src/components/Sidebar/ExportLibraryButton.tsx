/**
 * ⇧ Export on a submodule row (up: the library goes out; ⇩ Import brings one in): the submodule as ONE library file, a
 * `.scimodule` (.claude/plan-library-file-sharing.md). It replaced ⇪ Share
 * and ⇪ publish: one button, matching Import in the Libraries header.
 *
 * The one export dialog for a submodule: its sidebar row and the ⇧ on its
 * canvas node both render this component.
 *
 * The backend (services/library_authoring.export_library): a project
 * submodule is built as a library in a temporary folder and zipped; THIS
 * project is left exactly as it was (user decision 2026-12-06). A pipeline of
 * a library this project authors is published into that library's folder
 * first (the folder is the library), then that folder is zipped. An Import
 * unzips the file byte for byte into a library folder the recipient edits.
 */

import { showMessage } from '../dialogs'
import { useState } from 'react'
import { createPortal } from 'react-dom'
import { callBackend, pickSavePath } from '../../api'
import {
  exportedLine,
  isLibraryName,
  reportLines,
  type AuthoringReport,
  type PackedFile,
} from './libraryReport'

interface Defaults {
  name: string
  folder: string
  pipeline: string
  publish: boolean
}

export default function ExportLibraryButton({ pipelineId, buttonStyle }: {
  pipelineId: string
  /** The canvas node passes its own button style; the sidebar row uses the default. */
  buttonStyle?: React.CSSProperties
}) {
  const [open, setOpen] = useState<null | { top: number; left: number }>(null)
  const [defaults, setDefaults] = useState<Defaults | null>(null)
  const [name, setName] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [result, setResult] = useState<null | { report: AuthoringReport; file: PackedFile }>(null)

  const show = (e: React.MouseEvent<HTMLButtonElement>) => {
    e.stopPropagation()
    const r = e.currentTarget.getBoundingClientRect()
    setError('')
    setResult(null)
    callBackend('share_library_defaults', { pipeline_id: pipelineId })
      .then(d => {
        const s = d as Defaults
        setDefaults(s)
        setName(s.name)
        setOpen({ top: r.bottom + 4, left: Math.max(8, r.left - 200) })
      })
      .catch(err => void showMessage((err as Error).message))
  }

  const doExport = async () => {
    const lib = name.trim()
    const outPath = await pickSavePath({
      defaultName: `${lib}.scimodule`,
      formats: ['scimodule'],
      filterName: 'SciStack library',
      prompt: 'Save the library file as (absolute path):',
    })
    if (!outPath) return // cancelled
    setBusy(true)
    setError('')
    callBackend('export_library', { pipeline_id: pipelineId, name: lib, out_path: outPath })
      .then(d => setResult(d as { report: AuthoringReport; file: PackedFile }))
      .catch(err => setError((err as Error).message))
      .finally(() => setBusy(false))
  }

  const publish = defaults?.publish ?? false

  return (
    <>
      <button
        style={buttonStyle ?? styles.rowBtn}
        title="Export as a library file (.scimodule) to share; this project stays as it is…"
        onClick={show}
        type="button"
      >
        ⇧
      </button>
      {/* A portal: on the canvas, the node sits inside a transformed viewport,
          which would move a position:fixed popover. */}
      {open && createPortal(
        <div
          className="nodrag nowheel"
          style={{ ...styles.popover, top: open.top, left: open.left }}
          onClick={e => e.stopPropagation()}
        >
          <div style={styles.title}>{publish ? `Export ${defaults?.name}` : 'Export as a library'}</div>
          {!result && !publish && (
            <>
              <label style={styles.label}>Library name (its import name)</label>
              <input style={styles.input} value={name} onChange={e => setName(e.target.value)} disabled={busy} />
              <div style={styles.note}>
                Saves one <code>.scimodule</code> file: the pipeline, the code it runs (Python and
                MATLAB), its Variables and its Parameters / PathInputs as defaults. Its functions are
                named <code>{name.trim() || defaults?.name}.fn</code> in the file. This project stays
                exactly as it is. Whoever imports the file gets a library they can edit.
              </div>
            </>
          )}
          {!result && publish && (
            <div style={styles.note}>
              Writes this canvas into <code>{defaults?.folder}</code> (with any project code it now
              uses, renamed into the library; code already in the library is never overwritten),
              then saves that folder as one <code>.scimodule</code> file.
            </div>
          )}
          {result && (
            <div style={styles.report}>
              <div style={styles.ok}>{exportedLine(result.file)}</div>
              {reportLines(result.report).map((line, i) => <div key={i}>{line}</div>)}
              {result.report.warnings.map((w, i) => <div key={`w${i}`} style={styles.warn}>{w}</div>)}
            </div>
          )}
          {error && <div style={styles.error}>{error}</div>}
          <div style={styles.actions}>
            <button style={styles.btn} onClick={() => setOpen(null)} type="button">Close</button>
            {!result && (
              <button
                style={styles.primary}
                onClick={doExport}
                disabled={busy || (!publish && !isLibraryName(name))}
                type="button"
              >
                {busy ? 'Exporting…' : 'Export…'}
              </button>
            )}
          </div>
        </div>,
        document.body,
      )}
    </>
  )
}

const styles: Record<string, React.CSSProperties> = {
  rowBtn: { background: 'transparent', border: 'none', color: '#888', cursor: 'pointer', fontSize: 12 },
  popover: {
    position: 'fixed', zIndex: 1000, width: 380, background: '#1a1a2e', border: '1px solid #3a3a5a',
    borderRadius: 6, padding: 12, boxShadow: '0 6px 20px rgba(0,0,0,0.5)', color: '#ccc', fontSize: 12,
    cursor: 'default',
  },
  title: { fontWeight: 700, fontSize: 13, color: '#fff', marginBottom: 6 },
  label: { display: 'block', color: '#999', fontSize: 11, marginTop: 6 },
  input: {
    width: '100%', boxSizing: 'border-box', background: '#111127', border: '1px solid #3a3a5a',
    borderRadius: 3, color: '#ddd', fontSize: 12, padding: '4px 6px', outline: 'none',
  },
  note: { color: '#888', fontSize: 11, marginTop: 8 },
  report: { display: 'flex', flexDirection: 'column', gap: 3, wordBreak: 'break-word' },
  ok: { color: '#86efac' },
  warn: { color: '#fbbf24' },
  error: { marginTop: 8, color: '#f87171', wordBreak: 'break-word' },
  actions: { display: 'flex', justifyContent: 'flex-end', gap: 8, marginTop: 10 },
  btn: { background: 'transparent', border: '1px solid #3a3a5a', borderRadius: 3, color: '#ccc', padding: '4px 10px', cursor: 'pointer' },
  primary: { background: '#7b68ee', border: 'none', borderRadius: 3, color: '#fff', padding: '4px 12px', cursor: 'pointer' },
}
