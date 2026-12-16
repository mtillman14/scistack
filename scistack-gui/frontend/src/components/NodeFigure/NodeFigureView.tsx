/**
 * A canvas `plot_` node in Plot Studio: a viewer (docs/claude/custom-plot-kinds.md).
 *
 * The function's code and its node decide everything about the figure, so
 * there are no settings here: choose which figure to look at, draw it again,
 * copy it, save it. `node_figure_service` draws it as a run would and records
 * nothing.
 */

import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react'
import { callBackend, pickSavePath } from '../../api'
import { copyFigurePng } from '../PlotStudio/clipboardPng'
import CustomFigure, { customPreviewBlob, customPreviewSize, type CustomPreviewPayload } from '../PlotStudio/CustomFigure'
import { styles as studio } from '../PlotStudio/plotStudioStyles'
import { drawnFrom, keepChoice, suggestedName, type NodeFigureInfo } from './figureChoices'

/** `custom_plot_service.describe_function`'s reply for a viewed node. */
interface NodeFigureOpen {
  node_id: string
  function: string
  file: string | null
  line: number | null
  hooks: string[]
}

interface Drawn {
  ok: boolean
  error: string | null
  traceback: string | null
  figure_labels: string[]
  figure_index: number
  figure: NodeFigureInfo | null
  result: CustomPreviewPayload | null
  seconds: number
}

/**
 * Opens a `plot_` node: the viewer, or `children` (Plot Studio) when the node
 * runs a saved plot, whose look is still edited there. The backend decides.
 */
export default function PlotNodeGate({ plotNode, onClose, children }: {
  plotNode: string | null
  /** Absent in an editor tab, which has its own close button. */
  onClose?: () => void
  children: ReactNode
}) {
  const [opened, setOpened] = useState<{ view?: NodeFigureOpen; error?: string } | null>(null)
  useEffect(() => {
    if (!plotNode) return
    let cancelled = false
    setOpened(null)
    callBackend('plot_describe_function', { node_id: plotNode })
      .then(raw => !cancelled && setOpened({ view: (raw as { node_figure?: NodeFigureOpen }).node_figure }))
      .catch(err => !cancelled && setOpened({ error: (err as Error).message }))
    return () => { cancelled = true }
  }, [plotNode])
  if (!plotNode || (opened && !opened.view && !opened.error)) return <>{children}</>
  const body = opened?.view
    ? <NodeFigureView key={plotNode} node={opened.view} onClose={onClose} />
    : (
      <div style={styles.page}>
        <div style={styles.bar}>
          <span style={{ flex: 1 }}>{opened ? '' : 'Opening…'}</span>
          {onClose && <button type="button" style={studio.inlineButton} onClick={onClose}>Close</button>}
        </div>
        {opened?.error && <div style={styles.error} data-testid="node-figure-error">{opened.error}</div>}
      </div>
    )
  return onClose
    ? <div style={studio.overlay}><div style={{ ...studio.panel, position: 'relative' }}>{body}</div></div>
    : body
}

function NodeFigureView({ node, onClose }: { node: NodeFigureOpen; onClose?: () => void }) {
  const [drawn, setDrawn] = useState<Drawn | null>(null)
  const [labels, setLabels] = useState<string[]>([])
  const [index, setIndex] = useState(0)
  const [busy, setBusy] = useState(false)
  const [notice, setNotice] = useState('')
  const request = useRef(0)

  const draw = useCallback(async (at: number) => {
    const mine = ++request.current
    setBusy(true)
    setNotice('')
    setIndex(at)
    try {
      const reply = await callBackend('plot_node_figure', { node_id: node.node_id, figure_index: at }) as Drawn
      if (mine !== request.current) return null
      setDrawn(reply)
      // A failed draw lists nothing; the menu keeps what was there.
      if (reply.figure_labels.length) { setLabels(reply.figure_labels); setIndex(reply.figure_index) }
      return reply
    } catch (err) {
      if (mine === request.current) {
        setDrawn({ ok: false, error: (err as Error).message, traceback: null, figure_labels: [], figure_index: at, figure: null, result: null, seconds: 0 })
      }
      return null
    } finally {
      if (mine === request.current) setBusy(false)
    }
  }, [node.node_id])

  useEffect(() => { void draw(0) }, [draw])

  /** Draw again after the code, the node or the data changed. */
  const redraw = async () => {
    const shown = labels[index] ?? null
    const reply = await draw(index)
    if (!reply?.figure_labels.length) return
    const at = keepChoice(reply.figure_labels, shown, reply.figure_index)
    if (at !== reply.figure_index) await draw(at)
  }

  const result = drawn?.ok ? drawn.result : null

  const copy = async () => {
    if (!result) return
    try {
      const blob = customPreviewBlob(result)
      if (blob) await navigator.clipboard.write([new ClipboardItem({ [blob.type]: blob })])
      else if (result.kind === 'plotly') {
        const size = customPreviewSize(result) ?? { width: 800, height: 600 }
        await copyFigurePng(result.figure, size.width, size.height)
      }
      setNotice('Copied the figure')
    } catch (err) {
      setNotice(`Could not copy: ${(err as Error).message}`)
    }
  }

  const saveAs = async () => {
    const path = await pickSavePath({
      defaultName: suggestedName(drawn?.figure ?? null, node.function),
      formats: ['png', 'svg', 'pdf', 'jpg', 'tiff'],
      filterName: 'Figure',
      prompt: 'Save this figure as (full path):',
    })
    if (!path) return
    setNotice('Saving…')
    try {
      const reply = await callBackend('plot_node_save', { node_id: node.node_id, figure_index: index, path }) as Drawn
      setNotice(reply.ok ? `Saved ${path}` : `Could not save: ${reply.error}`)
    } catch (err) {
      setNotice(`Could not save: ${(err as Error).message}`)
    }
  }

  const openCode = async () => {
    const where = `${node.file}:${node.line}`
    try {
      const reply = await callBackend('reveal_in_editor', { file: node.file, line: node.line }) as { ok?: boolean; error?: string }
      if (reply.ok === false) setNotice(`Could not open ${where}: ${reply.error}`)
    } catch {
      setNotice(`The code is at ${where}`) // the browser build has no editor
    }
  }

  return (
    <div style={styles.page} data-testid="node-figure">
      <div style={styles.bar}>
        <strong>{node.function}</strong>
        {labels.length > 1 && (
          <>
            <button type="button" style={studio.inlineButton} disabled={busy || index === 0} aria-label="Previous figure"
                    onClick={() => void draw(index - 1)}>◀</button>
            <select value={index} aria-label="Figure" onChange={e => void draw(Number(e.target.value))} style={{ maxWidth: 420 }}>
              {labels.map((label, i) => <option key={i} value={i}>{label}</option>)}
            </select>
            <button type="button" style={studio.inlineButton} disabled={busy || index >= labels.length - 1} aria-label="Next figure"
                    onClick={() => void draw(index + 1)}>▶</button>
            <span style={styles.faint}>{index + 1} of {labels.length}</span>
          </>
        )}
        <span style={{ flex: 1 }} />
        <button type="button" style={studio.inlineButton} disabled={busy} onClick={() => void redraw()}
                title="Draw again with the node, code and data as they are now">{busy ? 'Drawing…' : '↻ Redraw'}</button>
        <button type="button" style={studio.inlineButton} disabled={!result} onClick={() => void copy()}>Copy</button>
        <button type="button" style={studio.inlineButton} disabled={!result || busy} onClick={() => void saveAs()}>Save as…</button>
        {node.file && <button type="button" style={studio.inlineButton} onClick={() => void openCode()}>Open code</button>}
        {onClose && <button type="button" style={studio.inlineButton} onClick={onClose}>Close</button>}
      </div>
      {notice && <div style={styles.note} role="status">{notice}</div>}
      <div style={{ ...styles.canvas, opacity: busy ? 0.5 : 1 }}>
        {drawn && !drawn.ok && (
          <div style={styles.error} data-testid="node-figure-error">
            {drawn.error}
            {drawn.traceback && <pre style={styles.trace}>{drawn.traceback}</pre>}
          </div>
        )}
        {result && <CustomFigure payload={result} fillHeight={480} label={labels[index] ?? node.function} />}
        {!drawn && <div style={styles.faint}>Drawing…</div>}
      </div>
      <div style={styles.note}>
        {drawn?.figure?.path && <div data-testid="node-figure-path">Run saves this figure as {drawn.figure.path}</div>}
        {drawnFrom(drawn?.figure ?? null).map(line => <div key={line}>{line}</div>)}
        {node.hooks.length > 0 && <div>Figure hooks: {node.hooks.join(', ')}</div>}
        <div>The function's code and its node on the canvas set how this looks. Change them there, then press Redraw.</div>
      </div>
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  page: { position: 'absolute', inset: 0, display: 'flex', flexDirection: 'column', background: 'var(--ps-bg)', color: 'var(--ps-text)', fontFamily: 'sans-serif', fontSize: 13 },
  bar: { display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: 6, padding: '6px 10px', borderBottom: '1px solid var(--ps-border)', background: 'var(--ps-surface)' },
  canvas: { flex: 1, minHeight: 0, overflow: 'auto', padding: 12 },
  note: { padding: '5px 10px', fontSize: 11, color: 'var(--ps-text-secondary)', borderTop: '1px solid var(--ps-border)' },
  faint: { fontSize: 11, color: 'var(--ps-text-secondary)' },
  error: { margin: 12, padding: 10, border: '1px solid var(--ps-warn)', borderRadius: 4, whiteSpace: 'pre-wrap', userSelect: 'text' },
  trace: { margin: '8px 0 0', fontSize: 11, overflow: 'auto', userSelect: 'text' },
}
