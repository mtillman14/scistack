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
 *
 * A submodule has its own view (SubmoduleView.tsx). A step opened from it is
 * read from the submodule's node (`findInside`): the canvas does not move, the
 * arrows walk the submodule's steps, and the header leads back up.
 */

import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useEdges, useNodes, useReactFlow, type Node } from '@xyflow/react'
import { useNodeFailures } from '../../context/NodeFailuresContext'
import { useScope, type BindingSpec, type Crumb } from '../../context/ScopeContext'
import { useStepView, type OpenedFrom } from '../../context/StepViewContext'
import { inputSource, pathThrough, type GraphPayload, type InputSource, type WireNode } from '../../sidePanel/pipelineTreeCore'
import { NOT_IN_RUN } from '../DataView/dataView'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { descendInto } from '../../context/descendInto'
import { followSelection } from '../DAG/followSelection'
import { isNode, useSelectOnCanvas } from '../DAG/useSelectOnCanvas'
import { OTHER_KEY } from '../DAG/runFailures'
import FailureGroups from '../FailureGroups'
import ResizeHandle, { useResizablePanel } from '../ResizeHandle'
import { styles as report } from '../RunReport/runReportStyles'
import { feedsOf, startedText, switchesOf, verdictTone, type RunReport, type RunRow } from '../RunReport/runReportTypes'
import { showMessage } from '../dialogs'
import LastRun from './LastRun'
import { SHOW_STEP_EVENT, type ShowStepRequest } from './showStep'
import StepLine, { TONE_COLOR } from './StepLine'
import StepNow from './StepNow'
import { findInside, inOrder, madeInside, stepsOf, type Found, type InsideSubmodule } from './submodule'
import SubmoduleView from './SubmoduleView'

const label = (n: WireNode | Node | undefined) => String((n?.data as { label?: unknown } | undefined)?.label ?? '')

export default function StepPanel() {
  const { view } = useStepView()
  useStepsTab()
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
        {view === 'run' ? <RunSummaryView /> : view === 'submodule' ? <SubmodulePanel /> : <StepView />}
      </div>
    </>
  )
}

/** A step clicked in the left panel (in this page, or by way of the VS Code
 *  extension): its pipeline, the step selected, and its view. */
function useStepsTab() {
  const { openStep } = useStepView()
  const { breadcrumb, openPath } = useScope()
  const show = useCallback((req: ShowStepRequest) => {
    // The panel lists the open tab's own steps (rootGraphStore.ts), so the
    // way there is the breadcrumb's first place.
    if (breadcrumb.length > 0) openPath([breadcrumb[0]], req.node_id, 'steps tab')
    openStep({ nodeId: req.node_id, functionName: req.name, states: req.states }, 'steps tab')
  }, [breadcrumb, openPath, openStep])
  useEffect(() => {
    const onShow = (e: Event) => show((e as CustomEvent<ShowStepRequest>).detail)
    window.addEventListener(SHOW_STEP_EVENT, onShow)
    return () => window.removeEventListener(SHOW_STEP_EVENT, onShow)
  }, [show])
  useBackendMessage(useCallback(msg => {
    if (msg.method === 'show_step') show(msg.params as unknown as ShowStepRequest)
  }, [show]))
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
          <StepLine
            key={`${r.runId ?? r.nodeId ?? r.functionName}:${i}`}
            testid="run-summary-row"
            state={r.summary?.verdict ?? 'no_run'}
            glyph={glyph(r)}
            color={TONE_COLOR[r.summary ? verdictTone(r.summary.verdict) : r.runId ? 'neutral' : 'bad']}
            name={r.functionName}
            text={r.summary?.status_line ?? r.reason ?? 'Its counts could not be read. Open it to try again.'}
            onClick={() => openStep({ nodeId: r.nodeId, functionName: r.functionName, runId: r.runId }, 'summary')}
            title="Open this step"
          />
        ))}
        <FailureGroups groups={loose} nodeId="" />
      </div>
    </>
  )
}

/** *ref* inside a submodule of the open canvas. Kept as last seen when the
 *  canvas shown no longer holds it, like the rest of an open view. */
function useInside(ref: string | null, via?: string): Found | null {
  const nodes = useNodes()
  const last = useRef<Found | null>(null)
  const found = useMemo(() => (ref ? findInside(nodes, ref, via) : null), [nodes, ref, via])
  useEffect(() => { if (found) last.current = found }, [found])
  return found ?? (ref && last.current?.entry.ref === ref ? last.current : null)
}

/** The way back: the step an input led in from, then each submodule around
 *  this one, outermost first. */
function WayBack({ around }: { around: InsideSubmodule[] }) {
  const { cameFrom, openStep, openSubmodule } = useStepView()
  return (
    <>
      {cameFrom && (
        <button type="button" style={report.linkBtn} data-testid="step-came-from" onClick={() => openStep(cameFrom, 'back')}>◂ {cameFrom.functionName}</button>
      )}
      {around.map(s => (
        <button key={s.ref} type="button" style={report.linkBtn} data-testid="step-up" title="Back to this submodule's steps"
          onClick={() => openSubmodule({ ref: s.ref, name: s.label, via: around[0].ref }, 'inside')}>◂ {s.label}</button>
      ))}
    </>
  )
}

function useGoTo(via: string | undefined) {
  const { openStep, openSubmodule } = useStepView()
  return useCallback((ref: string, name: string, kind: 'step' | 'submodule') => {
    if (kind === 'submodule') openSubmodule({ ref, name, via }, 'inside')
    else openStep({ nodeId: ref, functionName: name, via }, 'inside')
  }, [openStep, openSubmodule, via])
}

function SubmodulePanel() {
  const { submodule, lastRun, showRun } = useStepView()
  const canvas = useCanvasStep()
  const found = useInside(submodule?.ref ?? null, submodule?.via)
  const sub = found?.entry.kind === 'submodule' ? found.entry : null
  const top = found ? found.around[0]?.ref ?? found.entry.ref : undefined
  const goTo = useGoTo(top)
  if (!submodule) return null
  const open = (ref: string) => {
    const entry = sub && inOrder(sub).find(e => e.ref === ref)
    if (entry) goTo(ref, entry.label, entry.kind)
  }
  return (
    <>
      <div style={styles.header}>
        <WayBack around={found?.around ?? []} />
        <span style={report.fnName} data-testid="submodule-name">⧉ {sub?.label ?? submodule.name}</span>
        {lastRun && lastRun.length > 1 && <button type="button" style={report.linkBtn} onClick={showRun}>◂ Run summary</button>}
        <PanelButtons />
      </div>
      <div style={styles.scroll}>
        {!sub && <div style={report.hint}>This submodule is not on the open canvas any more.</div>}
        {sub && found && (
          <SubmoduleView
            key={sub.ref}
            sub={sub}
            boxes={{ box: styles.box, now: styles.now, title: styles.boxTitle }}
            onOpen={open}
            sourceOf={v => madeInside([...found.around, sub], v) ?? inputSource(canvas.graph, top!, v)}
            onGoTo={s => {
              if (s.kind === 'elsewhere') void showMessage(s.text)
              else if (findInside(canvas.nodes, s.node.id, top)) goTo(s.node.id, label(s.node), s.kind)
              else canvas.go(s.node.id, 'input')
            }}
          />
        )}
      </div>
    </>
  )
}

/** The canvas as the views read it, and opening one of its nodes: selected,
 *  centred, its settings in the sidebar. */
function useCanvasStep() {
  const { openStep, openSubmodule } = useStepView()
  const nodes = useNodes()
  const edges = useEdges()
  const select = useSelectOnCanvas()
  const graph = useMemo<GraphPayload>(() => ({ nodes: nodes as unknown as WireNode[], edges }), [nodes, edges])
  const go = useCallback((id: string, from: OpenedFrom) => {
    const target = nodes.find(n => n.id === id)
    if (!target) return
    select(target)
    if (target.type === 'pipelineNode') openSubmodule({ ref: id, name: label(target) }, from)
    else openStep({ nodeId: id, functionName: label(target) }, from)
  }, [nodes, select, openStep, openSubmodule])
  return { nodes, graph, go }
}

function StepView() {
  const { step, pathNode, lastRun, openStep, showRun } = useStepView()
  const { nodes, graph, go } = useCanvasStep()
  const { breadcrumb, openPath } = useScope()

  // The step's node on the open canvas. A refresh can re-key it
  // (followSelection). A Runs card names only the function: its node, when
  // the canvas has exactly one.
  const last = useRef<Node | null>(null)
  const node = useMemo(() => {
    if (!step || step.via) return null
    const fns = nodes.filter(n => n.type === 'functionNode')
    if (step.nodeId) {
      const known = last.current?.id === step.nodeId ? last.current : null
      return fns.find(n => isNode(n, step.nodeId!)) ?? (known ? followSelection(known, fns) : null)
    }
    const same = fns.filter(n => label(n) === step.functionName)
    return same.length === 1 ? same[0] : null
  }, [step, nodes])
  useEffect(() => { if (node) last.current = node }, [node])

  // Not drawn here: a step of a submodule that is (its list, a run summary).
  const found = useInside(node ? null : step?.nodeId ?? null, step?.via)
  const inside = !node && found?.entry.kind === 'step' ? { step: found.entry, around: found.around } : null
  const goInside = useGoTo(inside?.around[0].ref)

  const openOnCanvas = () => {
    if (!inside) return
    const crumbs = inside.around.map((s): Crumb => (
      { use_id: s.ref, pipeline_id: s.pipeline_id, name: s.label, binding: (s.binding ?? null) as BindingSpec | null }))
    openPath(crumbs.reduce(descendInto<Crumb>, breadcrumb), inside.step.ref, 'step view')
    openStep({ nodeId: inside.step.ref, functionName: inside.step.label, runId: step?.runId }, 'canvas')
  }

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

  if (!step) return null
  const functionName = node ? label(node) : step.functionName
  // What the arrows walk: the path on the canvas, or the submodule's steps.
  const walk = inside
    ? stepsOf(inside.around[0]).map(s => ({ id: s.ref, name: s.title, open: () => goInside(s.ref, s.label, 'step') }))
    : order.map(n => ({ id: n.id, name: label(n), open: () => go(n.id, 'arrow') }))
  const at = walk.findIndex(w => w.id === (inside ? inside.step.ref : node?.id))
  const prev = at > 0 ? walk[at - 1] : undefined
  const next = at >= 0 ? walk[at + 1] : undefined
  const data = node?.data as { judged_as?: { outputs?: string[] }; output_types?: string[] } | undefined
  const judgedAs = inside ? inside.step.judged_as : data?.judged_as ?? null
  const top = inside?.around[0].ref
  const sourceOf = inside
    ? (v: string) => madeInside(inside.around, v) ?? inputSource(graph, top!, v)
    : node ? (v: string) => inputSource(graph, node.id, v) : null
  // A step without a stored run, reached from the run summary: say why.
  const why = lastRun?.find(r => !r.runId && (step.nodeId ? r.nodeId === step.nodeId : r.functionName === functionName))?.reason
  const key = node?.id ?? step.nodeId ?? step.functionName
  return (
    <>
      <div style={styles.header}>
        {inside && <WayBack around={inside.around} />}
        <button type="button" style={styles.arrow} disabled={!prev} data-testid="step-prev"
          onClick={() => prev?.open()} title={prev ? `Previous step: ${prev.name}` : `The first step of this ${inside ? 'submodule' : 'path'}`}
        >◂ {prev?.name ?? ''}</button>
        <span style={report.fnName} data-testid="step-name">{inside ? inside.step.title : functionName}</span>
        <button type="button" style={styles.arrow} disabled={!next} data-testid="step-next"
          onClick={() => next?.open()} title={next ? `Next step: ${next.name}` : `The last step of this ${inside ? 'submodule' : 'path'}`}
        >{next?.name ?? ''} ▸</button>
        {inside && at >= 0 && (
          <span style={report.dim} data-testid="step-path" title={walk.map(w => w.name).join(', ')}>{at + 1} of {walk.length} in {inside.around[0].label}</span>
        )}
        {inside && (
          <button type="button" style={report.linkBtn} data-testid="open-on-canvas" onClick={openOnCanvas}
            title="Go into the submodule and select this step, to change its settings">Open on the canvas ▸</button>
        )}
        {!inside && at >= 0 && (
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
          judgedAs={judgedAs}
          sourceOf={sourceOf}
          outputs={judgedAs?.outputs ?? data?.output_types}
          runId={step.runId ?? null}
          why={why}
          states={step.states}
          onGoTo={s => {
            if (s.kind === 'elsewhere') return
            if (inside && findInside(nodes, s.node.id, top)) goInside(s.node.id, label(s.node), s.kind)
            else go(s.node.id, 'input')
          }}
        />
      </div>
    </>
  )
}

interface BoxesProps {
  functionName: string
  nodeId: string | null
  judgedAs: Record<string, unknown> | null
  sourceOf: ((variable: string) => InputSource) | null
  outputs?: string[]
  runId: string | null
  why?: string | null
  states?: string[]
  onGoTo: (source: InputSource) => void
}

/** One step's two boxes (its parent keys it) and what they share: the run
 *  shown, and which of its outcomes are switched on. */
function StepBoxes({ functionName, nodeId, judgedAs, sourceOf, outputs, runId, why, states, onGoTo }: BoxesProps) {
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
        <StepNow functionName={functionName} nodeId={nodeId} judgedAs={judgedAs} sourceOf={sourceOf} onGoTo={onGoTo} states={states} run={run} />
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
}
