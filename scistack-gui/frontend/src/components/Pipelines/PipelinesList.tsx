/**
 * The Pipelines list: every top-level pipeline, open and closed. Two places
 * show it, the left panel's Pipelines tab and the start screen
 * (docs/claude/left-panel.md).
 *
 * Styled with VS Code's theme variables; in the browser and on the start
 * screen the wrapper supplies them (sidePanel/panelTheme.ts).
 */

import { useRef, useState, type CSSProperties, type ReactNode } from 'react'
import { askText } from '../dialogs'
import {
  copyPipeline, exportAsCode, exportToShare, importPipeline, newPipeline, renamePipeline, setPipelineOpen,
  type Made,
} from './pipelineActions'
import { listGroups, type PipelineRow } from './pipelinesCore'
import type { ShowPipelineRequest } from './showPipeline'
import { usePipelineList } from './usePipelineList'

/** "Open after import": this computer's choice; on until turned off. */
const OPEN_AFTER_IMPORT_KEY = 'scistack.pipelines.openAfterImport'

function readOpenAfterImport(): boolean {
  try {
    return window.localStorage.getItem(OPEN_AFTER_IMPORT_KEY) !== 'false'
  } catch {
    return true
  }
}

export default function PipelinesList({ current, show, source }: {
  /** The pipeline on the canvas, marked in the list. */
  current: string | null
  show: (req: ShowPipelineRequest) => void
  /** Where this list is, for the log: `list` (left panel) or `start`. */
  source: 'list' | 'start'
}) {
  const { reply, error: unreadable } = usePipelineList()
  const [query, setQuery] = useState('')
  /** null until clicked: then folded away, unless nothing is open. */
  const [closedShown, setClosedShown] = useState<boolean | null>(null)
  const [menuFor, setMenuFor] = useState<string | null>(null)
  const [openAfterImport, setOpenAfterImport] = useState(readOpenAfterImport)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const file = useRef<HTMLInputElement>(null)

  const act = async (what: () => Promise<void>) => {
    setMenuFor(null)
    setError('')
    setBusy(true)
    try {
      await what()
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setBusy(false)
    }
  }
  const made = (m: Made, how: string) => show({ ...m, source: how })

  const onNew = async () => {
    const name = (await askText('Name of the new pipeline'))?.trim()
    if (name) await act(async () => made(await newPipeline(name), 'new'))
  }
  const onCopy = async (p: PipelineRow) => {
    setMenuFor(null)
    const name = (await askText(`Name of the copy of '${p.name}'`, `${p.name} copy`))?.trim()
    if (name) await act(async () => made(await copyPipeline(p.pipeline_id, name), 'copy'))
  }
  const onRename = async (p: PipelineRow) => {
    setMenuFor(null)
    const name = (await askText(`New name of '${p.name}'`, p.name))?.trim()
    if (name && name !== p.name) await act(() => renamePipeline(p.pipeline_id, name))
  }
  const onImport = (chosen: File | undefined) => {
    if (!chosen) return
    void act(async () => {
      const m = await importPipeline(chosen, openAfterImport)
      if (openAfterImport) made(m, 'import')
    })
  }

  const rows = reply?.hypotheses ?? []
  const groups = listGroups(rows, query)
  const searching = query.trim() !== ''
  const closedOpen = searching || (closedShown ?? groups.open.length === 0)

  const card = (p: PipelineRow) => (
    <div
      key={p.pipeline_id}
      data-testid="pipeline-card"
      data-label={p.name}
      data-open={p.open}
      style={{ ...styles.card, ...(p.pipeline_id === current ? styles.cardCurrent : {}) }}
      title={p.open ? `Go to ${p.name}` : `Open ${p.name}`}
      onClick={() => show({ pipeline_id: p.pipeline_id, name: p.name, source })}
    >
      <div style={styles.cardText}>
        <div style={styles.cardName}>{p.name}</div>
        {p.research_question && <div style={styles.cardDescription}>{p.research_question}</div>}
      </div>
      <span style={styles.menuAnchor} onClick={e => e.stopPropagation()}>
        <button
          type="button"
          style={styles.menuButton}
          title="Copy, rename, export, open or close"
          aria-haspopup="menu"
          aria-expanded={menuFor === p.pipeline_id}
          data-testid="pipeline-menu"
          onClick={() => setMenuFor(m => (m === p.pipeline_id ? null : p.pipeline_id))}
        >
          ⋯
        </button>
        {menuFor === p.pipeline_id && (
          <>
            <div style={styles.backdrop} onClick={() => setMenuFor(null)} />
            <div style={styles.menu} role="menu">
              <Item onClick={() => void onCopy(p)}>Copy…</Item>
              <Item onClick={() => void onRename(p)}>Rename…</Item>
              <Item
                onClick={() => void act(() => exportToShare(p.pipeline_id, p.name))}
                title="A file with this pipeline and everything it uses, for another SciStack user. No data"
              >
                Export to share
              </Item>
              <Item
                onClick={() => void act(() => exportAsCode(p.pipeline_id, p.name))}
                title="A standalone Python or MATLAB script"
              >
                Export as code
              </Item>
              {p.open ? (
                <Item
                  onClick={() => void act(() => setPipelineOpen(p.pipeline_id, false, source))}
                  title="Takes its tab away. Nothing is deleted"
                >
                  Close
                </Item>
              ) : (
                <Item onClick={() => { setMenuFor(null); show({ pipeline_id: p.pipeline_id, name: p.name, source }) }}>
                  Open
                </Item>
              )}
            </div>
          </>
        )}
      </span>
    </div>
  )

  return (
    <div data-testid="pipelines-list">
      <div style={styles.bar}>
        <button type="button" style={styles.button} disabled={busy || !reply} onClick={() => void onNew()} data-testid="pipeline-new">
          + New
        </button>
        <button
          type="button"
          style={styles.button}
          disabled={busy || !reply}
          onClick={() => file.current?.click()}
          title="Import a pipeline another SciStack user exported"
        >
          Import
        </button>
        <label style={styles.tick} title="Off: an imported pipeline goes to Closed. Remembered on this computer">
          <input
            type="checkbox"
            checked={openAfterImport}
            data-testid="open-after-import"
            onChange={e => {
              setOpenAfterImport(e.target.checked)
              try {
                window.localStorage.setItem(OPEN_AFTER_IMPORT_KEY, String(e.target.checked))
              } catch { /* not remembered */ }
            }}
          />
          Open after import
        </label>
        <input
          ref={file}
          type="file"
          accept=".json"
          style={{ display: 'none' }}
          data-testid="pipeline-import-file"
          onChange={e => {
            const chosen = e.target.files?.[0]
            e.target.value = '' // so the same file can be chosen again
            onImport(chosen)
          }}
        />
      </div>
      <input
        type="search"
        style={styles.search}
        value={query}
        placeholder="Search names and descriptions"
        aria-label="Search pipelines"
        onChange={e => setQuery(e.target.value)}
      />
      {error && <p style={styles.error}>{error}</p>}
      {unreadable && <p style={styles.error}>Could not read the pipelines: {unreadable}</p>}
      {groups.open.map(card)}
      {reply && !searching && groups.open.length === 0 && <p style={styles.muted}>No pipeline is open.</p>}
      {searching && groups.open.length + groups.closed.length === 0 && (
        <p style={styles.muted}>No pipeline matches “{query.trim()}”.</p>
      )}
      {groups.closed.length > 0 && (
        <button
          type="button"
          style={styles.section}
          aria-expanded={closedOpen}
          data-testid="closed-pipelines"
          onClick={() => setClosedShown(!closedOpen)}
        >
          {closedOpen ? '▾' : '▸'} Closed ({groups.closed.length})
        </button>
      )}
      {closedOpen && groups.closed.map(card)}
    </div>
  )
}

function Item({ onClick, title, children }: { onClick: () => void; title?: string; children: ReactNode }) {
  return (
    <button type="button" role="menuitem" style={styles.item} title={title} onClick={onClick}>
      {children}
    </button>
  )
}

const BORDER = '1px solid var(--vscode-panel-border, #444)'

const styles: Record<string, CSSProperties> = {
  bar: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 6, marginBottom: 6 },
  button: {
    background: 'var(--vscode-button-background)',
    color: 'var(--vscode-button-foreground)',
    border: 'none',
    borderRadius: 3,
    padding: '4px 10px',
    cursor: 'pointer',
    font: 'inherit',
  },
  tick: { display: 'flex', alignItems: 'center', gap: 4, cursor: 'pointer', whiteSpace: 'nowrap' },
  search: {
    width: '100%',
    boxSizing: 'border-box',
    marginBottom: 6,
    padding: '4px 6px',
    background: 'var(--vscode-dropdown-background)',
    color: 'var(--vscode-dropdown-foreground)',
    border: '1px solid var(--vscode-dropdown-border, #444)',
    borderRadius: 3,
    font: 'inherit',
  },
  card: {
    display: 'flex',
    alignItems: 'flex-start',
    gap: 4,
    border: BORDER,
    borderRadius: 4,
    padding: '6px 4px 6px 8px',
    marginBottom: 6,
    cursor: 'pointer',
  },
  cardCurrent: { borderColor: 'var(--vscode-focusBorder)' },
  cardText: { flex: 1, minWidth: 0 },
  cardName: { fontWeight: 600, overflowWrap: 'anywhere' },
  cardDescription: { opacity: 0.75, marginTop: 2, overflowWrap: 'anywhere' },
  menuAnchor: { position: 'relative', flexShrink: 0 },
  menuButton: {
    background: 'none', border: 'none', color: 'var(--vscode-foreground)', cursor: 'pointer', font: 'inherit', padding: '0 6px',
  },
  backdrop: { position: 'fixed', inset: 0, zIndex: 999 },
  menu: {
    position: 'absolute',
    top: '100%',
    right: 0,
    zIndex: 1000,
    minWidth: 130,
    background: 'var(--vscode-dropdown-background)',
    border: '1px solid var(--vscode-dropdown-border, #444)',
    borderRadius: 4,
    boxShadow: '0 4px 12px rgba(0,0,0,0.4)',
  },
  item: {
    display: 'block',
    width: '100%',
    padding: '6px 12px',
    background: 'none',
    border: 'none',
    color: 'var(--vscode-dropdown-foreground)',
    textAlign: 'left',
    cursor: 'pointer',
    whiteSpace: 'nowrap',
    font: 'inherit',
  },
  section: {
    background: 'none', border: 'none', color: 'var(--vscode-foreground)', cursor: 'pointer', font: 'inherit', fontWeight: 600, padding: '4px 0 8px',
  },
  muted: { opacity: 0.7 },
  error: { color: 'var(--side-red, #f85149)', overflowWrap: 'anywhere' },
}
