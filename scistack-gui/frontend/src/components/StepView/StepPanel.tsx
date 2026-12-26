/**
 * StepPanel — one step at a time, below the canvas
 * (.claude/plan-step-view.md, docs/claude/run-report.md).
 *
 * Two boxes: THE DIFF (LastRun.tsx) is what one stored run did and does not
 * change afterwards; NOW (StepNow.tsx) is the database at this moment. Their
 * one table has a "This run" column; The Diff's tiles and the counts in NOW's
 * sentence filter its rows.
 * The arrows walk the path through the step that was clicked (`pathThrough`:
 * its ancestors, itself, its descendants), selecting and centring each, so the
 * right sidebar shows its settings. After a run of several steps the panel starts on the run summary,
 * one line per step.
 */

import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useEdges, useNodes, useReactFlow, type Node } from '@xyflow/react'
import { useNodeFailures } from '../../context/NodeFailuresContext'
import { useSelectedNode } from '../../context/SelectedNodeContext'
import { useSidebarSelection } from '../../context/SidebarSelectionContext'
import { useStepView, type OpenedFrom } from '../../context/StepViewContext'
import { pathThrough, type GraphPayload, type WireNode } from '../../sidePanel/pipelineTreeCore'
import { NOT_IN_RUN } from '../DataView/dataView'
import { followSelection } from '../DAG/followSelection'
import { OTHER_KEY } from '../DAG/runFailures'
import FailureGroups from '../FailureGroups'
import ResizeHandle, { useResizablePanel } from '../ResizeHandle'
import { styles as report } from '../RunReport/runReportStyles'
import { feedsOf, startedText, switchesOf, verdictTone, type RunReport, type RunRow } from '../RunReport/runReportTypes'
import LastRun from './LastRun'
import StepNow from './StepNow'

const label = (n: WireNode | Node | undefined) => String((n?.data as { label?: unknown } | undefined)?.label ?? '')

export default function StepPanel() {
  const { view } = useStepView()
  const resize = useResizablePanel({ panel: 'stepView', edge: 'top', min: 140, reserve: 200 })
  const { getViewport, setViewport } = useReactFlow()
  const open = view !== null
  // Opening takes the bottom of the canvas: move what is drawn up by half of
  // that, so what was in the middle stays in the middle; closing undoes it.
  useLayoutEffect(() => {
    if (!open) return
    const half = (resize.panelRef.current?.getBoundingClientRect().height ?? 0) / 2
    const shift = (dy: number) => {
      const v = getViewport()
      void setViewport({ ...v, y: v.y + dy })
    }
    shift(-half)
    return () => shift(half)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open])
  if (!view) return null
  return (
    <>
      <ResizeHandle {...resize.handleProps} />
      <div ref={resize.panelRef} style={{ ...styles.panel, ...resize.widthStyle }} data-testid="step-view" data-view={view}>
        {view === 'run' ? <RunSummaryView /> : <StepView />}
      </div>
    </>
  )
}

function PanelButtons() {
  const { close, autoOpen, setAutoOpen } = useStepView()
  return (
    <span style={styles.right}>
      <label style={report.autoOpen} title="Open this panel by itself when a run ends. A step where nothing ran opens it either way.">
        <input type="checkbox" checked={autoOpen} onChange={e => setAutoOpen(e.target.checked)} />
        {' '}Open after every run
      </label>
      <button style={report.closeBtn} onClick={close} title="Close" type="button">×</button>
    </span>
  )
}

const TONE_COLOR = { ok: '#6be16b', warn: '#f0c040', bad: '#ff9a9a', neutral: '#ccc' } as const

function RunSummaryView() {
  const { lastRun, openStep } = useStepView()
  const { failures } = useNodeFailures()
  const loose = failures[OTHER_KEY]?.groups ?? []
  const started = lastRun?.find(r => r.summary?.started_at)?.summary?.started_at ?? null
  const steps = new Set((lastRun ?? []).map(r => r.nodeId ?? r.functionName)).size
  const glyph = (r: RunRow) => (r.runId ? r.summary?.verdict_glyph ?? '?' : '✕')
  return (
    <>
      <div style={styles.header}>
        <b>Run</b>
        <span style={report.dim}>{lastRun ? `${started ? `${startedText(started)} · ` : ''}${steps} step(s)` : ''}</span>
        <PanelButtons />
      </div>
      <div style={styles.scroll}>
        {!lastRun && loose.length === 0 && <div style={report.hint}>No run has ended since this page was opened.</div>}
        {(lastRun ?? []).map((r, i) => (
          <button
            key={`${r.runId ?? r.nodeId ?? r.functionName}:${i}`}
            type="button"
            style={styles.runRow}
            data-testid="run-summary-row"
            data-verdict={r.summary?.verdict ?? 'no_run'}
            onClick={() => openStep({ nodeId: r.nodeId, functionName: r.functionName, runId: r.runId }, 'summary')}
            title="Open this step"
          >
            <span style={{ color: TONE_COLOR[r.summary ? verdictTone(r.summary.verdict) : r.runId ? 'neutral' : 'bad'] }}>{glyph(r)}</span>
            <span style={report.fnName}>{r.functionName}</span>
            <span>{r.summary?.status_line ?? r.reason ?? 'Its counts could not be read. Open it to try again.'}</span>
          </button>
        ))}
        <FailureGroups groups={loose} nodeId="" />
      </div>
    </>
  )
}

function StepView() {
  const { step, pathNode, lastRun, openStep, showRun } = useStepView()
  const nodes = useNodes()
  const edges = useEdges()
  const { fitView, setNodes } = useReactFlow()
  const { setSelectedNode } = useSelectedNode()
  const { setSelectedItem } = useSidebarSelection()

  const graph = useMemo<GraphPayload>(() => ({ nodes: nodes as unknown as WireNode[], edges }), [nodes, edges])

  // The step's node on the open canvas. A refresh can re-key it
  // (followSelection). A Runs card names only the function: its node, when
  // the canvas has exactly one.
  const last = useRef<Node | null>(null)
  const node = useMemo(() => {
    if (!step) return null
    const fns = nodes.filter(n => n.type === 'functionNode')
    if (step.nodeId) {
      const known = last.current?.id === step.nodeId ? last.current : null
      return fns.find(n => n.id === step.nodeId) ?? (known ? followSelection(known, fns) : null)
    }
    const same = fns.filter(n => label(n) === step.functionName)
    return same.length === 1 ? same[0] : null
  }, [step, nodes])
  useEffect(() => { if (node) last.current = node }, [node])

  // The path the arrows walk. A step reached outside it (an input made on
  // another branch), or a path node that has left the canvas, starts its own.
  const nodeId = node?.id ?? null
  const { through, order } = useMemo(() => {
    if (!nodeId) return { through: null, order: [] as WireNode[] }
    const kept = pathNode ? pathThrough(graph, pathNode) : []
    return kept.some(n => n.id === nodeId) && kept.some(n => n.id === pathNode)
      ? { through: pathNode, order: kept }
      : { through: nodeId, order: pathThrough(graph, nodeId) }
  }, [graph, pathNode, nodeId])
  const pathText = order.map(label).join(', ')
  const throughName = label(order.find(n => n.id === through))
  useEffect(() => {
    if (through) console.info(`[StepView] path through ${throughName}: ${pathText}`)
  }, [through, throughName, pathText])

  const go = useCallback((id: string, from: OpenedFrom) => {
    const target = nodes.find(n => n.id === id)
    if (!target) return
    setNodes(prev => prev.map(n => (Boolean(n.selected) === (n.id === id) ? n : { ...n, selected: n.id === id })))
    setSelectedNode(target)
    setSelectedItem(null)
    void fitView({ nodes: [{ id }], duration: 250, maxZoom: 1 })
    openStep({ nodeId: id, functionName: label(target) }, from)
  }, [nodes, setNodes, setSelectedNode, setSelectedItem, fitView, openStep])

  if (!step) return null
  const functionName = node ? label(node) : step.functionName
  const at = node ? order.findIndex(n => n.id === node.id) : -1
  const prev = at > 0 ? order[at - 1] : undefined
  const next = at >= 0 ? order[at + 1] : undefined
  const outputs = (node?.data as { judged_as?: { outputs?: string[] }; output_types?: string[] } | undefined)
  // A step without a stored run, reached from the run summary: say why.
  const why = lastRun?.find(r => !r.runId && (step.nodeId ? r.nodeId === step.nodeId : r.functionName === functionName))?.reason
  const key = node?.id ?? step.nodeId ?? step.functionName
  return (
    <>
      <div style={styles.header}>
        <button type="button" style={styles.arrow} disabled={!prev} data-testid="step-prev"
          onClick={() => prev && go(prev.id, 'arrow')} title={prev ? `Previous step: ${label(prev)}` : 'The first step of this path'}
        >◂ {prev ? label(prev) : ''}</button>
        <span style={report.fnName} data-testid="step-name">{functionName}</span>
        <button type="button" style={styles.arrow} disabled={!next} data-testid="step-next"
          onClick={() => next && go(next.id, 'arrow')} title={next ? `Next step: ${label(next)}` : 'The last step of this path'}
        >{next ? label(next) : ''} ▸</button>
        {at >= 0 && (
          <span style={report.dim} data-testid="step-path" title={pathText}>
            {at + 1} of {order.length} in the path through {throughName}
          </span>
        )}
        {lastRun && lastRun.length > 1 && (
          <button type="button" style={report.linkBtn} onClick={showRun}>◂ Run summary</button>
        )}
        <PanelButtons />
      </div>
      <div style={styles.scroll}>
        <StepBoxes
          key={key}
          functionName={functionName}
          nodeId={node?.id ?? step.nodeId}
          node={node}
          graph={graph}
          outputs={outputs?.judged_as?.outputs ?? outputs?.output_types}
          runId={step.runId ?? null}
          why={why}
          onGoTo={id => go(id, 'input')}
        />
      </div>
    </>
  )
}

interface BoxesProps {
  functionName: string
  nodeId: string | null
  node: Node | null
  graph: GraphPayload
  outputs?: string[]
  runId: string | null
  why?: string | null
  onGoTo: (nodeId: string) => void
}

/** One step's two boxes (its parent keys it) and what they share: the run
 *  shown, and which of its outcomes are switched on. */
function StepBoxes({ functionName, nodeId, node, graph, outputs, runId, why, onGoTo }: BoxesProps) {
  const [shown, setShown] = useState<RunReport | null>(null)
  const [on, setOn] = useState<Set<string> | null>(null)
  const run = useMemo(() => {
    const outcomes = shown?.outcomes
    if (!shown || !outcomes) return null
    const all = switchesOf(outcomes)
    const filtered = on !== null && all.some(o => !on.has(o))
    // Rows the run did not cover belong to no tile: any switch off hides them.
    return { runId: shown.summary.run_id, feeds: feedsOf(shown.inputs), column: outcomes.column, on: filtered ? on : new Set([...all, NOT_IN_RUN]), filtered }
  }, [shown, on])
  return (
    <>
      <div style={styles.box} data-testid="step-last-run">
        <LastRun functionName={functionName} nodeId={nodeId} outputs={outputs} runId={runId} why={why}
          on={on} onChange={setOn} onShown={setShown} />
      </div>
      <div style={{ ...styles.box, ...styles.now }} data-testid="step-now">
        <div style={{ ...styles.boxTitle, color: '#0e7490' }}>How it stands now</div>
        <StepNow functionName={functionName} node={node} graph={graph} onGoTo={onGoTo} run={run} />
      </div>
    </>
  )
}

const styles: Record<string, React.CSSProperties> = {
  panel: {
    flex: '0 0 42%', minHeight: 0, display: 'flex', flexDirection: 'column',
    background: '#1a1a2e', color: '#eee', borderTop: '1px solid #3a3a5a', fontSize: 12,
  },
  header: {
    display: 'flex', alignItems: 'center', gap: 10, padding: '4px 10px', flexWrap: 'wrap',
    borderBottom: '1px solid #2a2a4a', background: '#22223a',
  },
  right: { marginLeft: 'auto', display: 'flex', alignItems: 'center', gap: 10 },
  arrow: {
    background: 'transparent', border: '1px solid #3a3a5a', borderRadius: 4, color: '#8ab4ff',
    cursor: 'pointer', fontSize: 12, padding: '2px 8px',
  },
  scroll: { flex: 1, minHeight: 0, overflow: 'auto', padding: 8, display: 'flex', flexDirection: 'column', gap: 8 },
  box: { border: '1px solid #3a3a5a', borderRadius: 6, padding: '6px 10px', flexShrink: 0 },
  // Light, like the Data popup its table comes from.
  now: { background: '#fff', color: '#1f2937', borderColor: '#a5f3fc' },
  boxTitle: { fontWeight: 700, fontSize: 11, letterSpacing: 0.6, textTransform: 'uppercase', color: '#9aa0ff' },
  runRow: {
    display: 'flex', gap: 10, alignItems: 'baseline', textAlign: 'left', background: 'transparent',
    border: 'none', borderBottom: '1px solid #2a2a4a', color: '#ddd', padding: '5px 4px', cursor: 'pointer', fontSize: 12,
  },
}
