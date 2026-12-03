/**
 * Libraries, inside the Submodules category (.claude/plan-portability.md
 * Stage 10a; .claude/plan-library-fork-chain.md).
 *
 * A library is a package listed under `packages` in scistack.toml. Its
 * shared pipelines are seeded by the backend as LIBRARY-OWNED pipelines
 * (services/library_service.py); here each one is a row you drag onto the
 * canvas to place it (placing declares the Parameters / PathInputs the
 * project lacks), or click to look inside.
 *
 * Two kinds, one list: a library you INSTALLED is read-only (🔒, refused by
 * library_lock); a library FOLDER this project can see (✏, `authored`: made by
 * ⇧ Export or ✎ Make my own copy in libs/<name>/, or unzipped by Import, or
 * any library folder inside one of the project's code folders) is edited here
 * and ⇧ exports it. ✎ on an installed one copies it under a new name.
 *
 * Import (header) unzips a .scimodule into a folder you pick
 * (.claude/plan-library-file-sharing.md): the picker starts at the project
 * root, asks every time, and never replaces an existing folder. Adding a
 * library by name (+) only LISTS an installed package: SciStack never
 * installs anything.
 */

import { askConfirm, askText } from '../dialogs'
import { useCallback, useEffect, useState } from 'react'
import { callBackend, pickOpenPath } from '../../api'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import ProjectTunables from '../Tunables/ProjectTunables'
import ExportLibraryButton from './ExportLibraryButton'
import {
  importLines,
  importQuestion,
  isLibraryName,
  reportLines,
  suggestCopyName,
  type AuthoringReport,
  type ImportResult,
  type LibraryFileInfo,
} from './libraryReport'

export interface LibraryPipelineRow {
  name: string
  pipeline_id: string
  seeded: boolean
}

export interface LibraryRow {
  library: string
  schema_keys: string[] | null
  matlab: boolean
  /** A library FOLDER this project can see (⇧ Export / ✎ copy / Import): editable, ⇧ exports it. */
  authored: boolean
  derived_from?: string[]
  pipelines: LibraryPipelineRow[]
  errors: string[]
  /** Where a library folder of this project is (null: installed). */
  folder?: string | null
  /** Imported from a .scimodule: its file, version and the files changed since. */
  origin?: { file: string; version: string; imported_at: string; changed: string[] } | null
}

interface Props {
  currentScope: string
  /** Every library-owned ROOT pipeline id, so the plain submodule list can
   *  leave them out (they are listed here instead). */
  onLibraryPipelineIds: (ids: Set<string>) => void
  onOpen: (pipelineId: string, name: string) => void
}

export default function LibrariesSection({ currentScope, onLibraryPipelineIds, onOpen }: Props) {
  const [libraries, setLibraries] = useState<LibraryRow[]>([])
  const [adding, setAdding] = useState(false)
  const [draft, setDraft] = useState('')
  const [error, setError] = useState('')
  const [hint, setHint] = useState('')
  const [projectRoot, setProjectRoot] = useState('')
  const [importing, setImporting] = useState(false)

  const apply = useCallback((rows: LibraryRow[]) => {
    setLibraries(rows)
    onLibraryPipelineIds(new Set(rows.flatMap(l => l.pipelines.map(p => p.pipeline_id))))
  }, [onLibraryPipelineIds])

  const fetchLibraries = useCallback(() => {
    callBackend('list_libraries')
      .then(d => {
        const r = d as { libraries: LibraryRow[]; project_root?: string }
        apply(r.libraries)
        if (r.project_root) setProjectRoot(r.project_root)
      })
      .catch(err => setError((err as Error).message))
  }, [apply])

  useEffect(() => { fetchLibraries() }, [fetchLibraries])
  useBackendMessage(useCallback((msg: Record<string, unknown>) => {
    if (msg.type === 'dag_updated' || msg.method === 'dag_updated') fetchLibraries()
  }, [fetchLibraries]))

  const commitAdd = () => {
    const name = draft.trim()
    setAdding(false)
    setDraft('')
    if (!name) return
    callBackend('add_library', { name })
      .then(d => {
        const r = d as { libraries: LibraryRow[]; hint?: string }
        apply(r.libraries)
        setError('')
        setHint(r.hint ?? '')
      })
      .catch(err => setError((err as Error).message))
  }

  const remove = async (name: string) => {
    if (!(await askConfirm(`Stop using the library '${name}'? Its pipelines stay on your canvases.`))) return
    callBackend('remove_library', { name })
      .then(d => { apply((d as { libraries: LibraryRow[] }).libraries); setError(''); setHint('') })
      .catch(err => setError((err as Error).message))
  }

  const makeCopy = async (name: string) => {
    const newName = await askText(
      `Make your own copy of '${name}', under a new name. It becomes a library this project `
      + `authors (libs/<new name>/): every placement of ${name} switches to it, its functions `
      + `are named <new name>.fn (results whose code is unchanged carry over), and its `
      + `pipelines become editable. New name:`,
      suggestCopyName(name),
    )
    if (newName === null) return
    if (!isLibraryName(newName)) {
      setError(`'${newName}' is not a valid library (import) name`)
      return
    }
    callBackend('make_library_copy', { name, new_name: newName.trim() })
      .then(d => {
        const r = d as { libraries: LibraryRow[]; report: AuthoringReport }
        apply(r.libraries)
        setError('')
        setHint(
          reportLines(r.report).join(' · ')
          + (r.report.warnings.length ? ` · Warnings: ${r.report.warnings.join('; ')}` : '')
        )
      })
      .catch(err => setError((err as Error).message))
  }

  const importFile = async () => {
    setError('')
    setHint('')
    const path = await pickOpenPath({
      title: 'Import a library file', openLabel: 'Import', formats: ['scimodule'],
      filterName: 'SciStack library', defaultPath: projectRoot || undefined,
    })
    if (!path) return
    // Asked every time, starting at the project root (user, 2026-12-02).
    const intoDir = await pickOpenPath({
      folders: true, title: 'Unzip the library into this folder', openLabel: 'Unzip here',
      defaultPath: projectRoot || undefined,
    })
    if (!intoDir) return
    try {
      const info = await callBackend('describe_library_file', { path, into_dir: intoDir }) as LibraryFileInfo
      if (info.problem) { setError(info.problem); return }
      if (!(await askConfirm(importQuestion(info, intoDir)))) return
      setImporting(true)
      const r = await callBackend('import_library_file', {
        path, into_dir: intoDir, add_to_modules: !info.in_scope,
      }) as ImportResult & { libraries: LibraryRow[] }
      apply(r.libraries)
      setHint(importLines(r).join(' · '))
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setImporting(false)
    }
  }

  const onDragStart = (e: React.DragEvent, lib: LibraryRow, p: LibraryPipelineRow) => {
    e.dataTransfer.setData(
      'application/scistack-pipeline',
      JSON.stringify({ pipeline_id: p.pipeline_id, name: p.name, library: lib.library }),
    )
    e.dataTransfer.effectAllowed = 'move'
  }

  return (
    <div style={styles.wrap}>
      <div style={styles.header}>
        <span style={{ flex: 1 }}>Libraries</span>
        <button
          style={styles.importBtn}
          onClick={importFile}
          disabled={importing}
          title="Import a library file (.scimodule): unzip it into a folder this project uses"
        >
          {importing ? 'Importing…' : '⇩ Import'}
        </button>
        <button style={styles.addBtn} onClick={() => setAdding(true)} title="Use an installed package as a library (by name)">
          +
        </button>
      </div>
      {adding && (
        <input
          autoFocus
          style={styles.input}
          value={draft}
          placeholder="package import name…"
          onChange={e => setDraft(e.target.value)}
          onKeyDown={e => {
            if (e.key === 'Enter') commitAdd()
            if (e.key === 'Escape') { setAdding(false); setDraft('') }
          }}
          onBlur={commitAdd}
        />
      )}
      {libraries.length === 0 && !adding && (
        <div style={styles.empty}>No libraries. Import opens a .scimodule; + lists an installed package.</div>
      )}
      {libraries.map(lib => (
        <div key={lib.library} style={styles.library}>
          <div style={styles.libRow}>
            <span
              style={{ flex: 1 }}
              title={[
                lib.schema_keys ? `schema: ${lib.schema_keys.join(', ')}` : 'declares no schema keys',
                lib.folder ? `folder: ${lib.folder}` : 'installed package',
                lib.origin ? `imported from ${lib.origin.file}${lib.origin.version ? ` (${lib.origin.version})` : ''}` : '',
              ].filter(Boolean).join('\n')}
            >
              📦 {lib.library}{lib.matlab ? ' (MATLAB)' : ''}{lib.authored ? ' · yours' : ''}
            </span>
            {!lib.authored && (
              <button style={styles.rowBtn} onClick={() => makeCopy(lib.library)} title="Make my own copy, under a new name (edit it in this project)">
                ✎
              </button>
            )}
            <button style={styles.rowBtn} onClick={() => remove(lib.library)} title="Stop using this library">
              ×
            </button>
          </div>
          {lib.pipelines.length === 0 && <div style={styles.empty}>no shared pipelines</div>}
          {lib.pipelines.map(p => (
            <div
              key={p.pipeline_id}
              draggable={p.seeded}
              onDragStart={e => onDragStart(e, lib, p)}
              onClick={() => p.seeded && onOpen(p.pipeline_id, p.name)}
              style={{
                ...styles.item,
                ...(p.pipeline_id === currentScope ? styles.current : {}),
                opacity: p.seeded ? 1 : 0.5,
              }}
              title={!p.seeded
                ? 'Not loaded yet: Refresh'
                : lib.authored
                  ? 'Your library: edit it here, ⇧ exports it. Drag onto the canvas to place.'
                  : 'Read-only (from the library). Drag onto the canvas to place; click to look inside.'}
            >
              {lib.authored ? '✏' : '🔒'} ⧉ {p.name}
              {lib.authored && p.seeded && <ExportLibraryButton pipelineId={p.pipeline_id} />}
            </div>
          ))}
          {lib.origin && lib.origin.changed.length > 0 && (
            <div style={styles.note} title={lib.origin.changed.join('\n')}>
              changed since import: {lib.origin.changed.length} file(s)
            </div>
          )}
          {lib.errors.map((e, i) => (
            <div key={i} style={styles.errorText}>{e}</div>
          ))}
        </div>
      ))}
      {hint && <div style={styles.hint}>{hint}</div>}
      {error && <div style={styles.errorText}>{error}</div>}
      {libraries.length > 0 && <ProjectTunables />}
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  wrap: { marginTop: 12, borderTop: '1px solid #2a2a4a', paddingTop: 8 },
  header: {
    display: 'flex', alignItems: 'center', justifyContent: 'space-between',
    fontSize: 10, fontWeight: 700, color: '#888', textTransform: 'uppercase', letterSpacing: 0.6,
    marginBottom: 4,
  },
  addBtn: { background: 'transparent', border: 'none', color: '#888', cursor: 'pointer', fontSize: 14 },
  importBtn: {
    background: 'transparent', border: '1px solid #3a3a5a', borderRadius: 3, color: '#aaa',
    cursor: 'pointer', fontSize: 10, padding: '1px 6px', marginRight: 4, textTransform: 'none',
  },
  note: { fontSize: 11, color: '#888', padding: '2px 10px' },
  input: {
    width: '100%', boxSizing: 'border-box', background: '#1a1a2e', border: '1px solid #7b68ee',
    borderRadius: 3, color: '#ccc', fontSize: 12, padding: '4px 6px', outline: 'none', marginBottom: 4,
  },
  library: { marginBottom: 6 },
  libRow: { display: 'flex', alignItems: 'center', fontSize: 12, color: '#bbb', padding: '2px 0' },
  item: {
    fontSize: 12, color: '#ccc', padding: '4px 8px', margin: '2px 0 2px 10px', cursor: 'pointer',
    borderLeft: '3px solid #64748b', background: '#16162c', borderRadius: 3,
  },
  current: { background: '#2a2a4a' },
  rowBtn: { background: 'transparent', border: 'none', color: '#777', cursor: 'pointer', fontSize: 12 },
  empty: { fontSize: 11, color: '#666', padding: '2px 10px' },
  hint: { fontSize: 11, color: '#fbbf24', padding: '4px 0', wordBreak: 'break-word' },
  errorText: { fontSize: 11, color: '#f87171', padding: '2px 0', wordBreak: 'break-word' },
}
