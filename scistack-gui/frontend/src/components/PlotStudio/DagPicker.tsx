/**
 * The shell both DAG pickers are built on: the pipeline canvas in a modal.
 *
 * Two pickers now draw the same graph to ask different questions — "which
 * variant of this variable?" (`VariantDagPopup`) and "which variable, and which
 * of its columns, groups this figure?" (`GroupingDagPopup`). What they share is
 * all mechanism: fetch the pipeline and its layout, run dagre, draw it in a
 * dialog you can leave with Escape. What differs is the node components and the
 * sidebar, which is exactly what stays in each caller.
 *
 * **Split as a hook plus a presentational dialog, not one component with
 * twenty props.** Both callers need the loaded `nodes` for their own logic —
 * the variant picker maps function labels to a backend call, the grouping
 * picker marks which variable nodes are clickable — so a shell that owned the
 * nodes privately would have to hand them back out through callbacks and take
 * decorated ones back in. A hook returns them; a dialog takes children.
 *
 * Why a modal at all: selection is a decision you come back from, and the state
 * being edited belongs to the panel underneath. Covering it is the point.
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import {
  ReactFlow,
  ReactFlowProvider,
  Background,
  Controls,
  Handle,
  Position,
  type Edge,
  type Node,
  type NodeTypes,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'

import { applyDagreLayout } from '../../layout'
import ResizeHandle, { useResizablePanel } from '../ResizeHandle'
import { callBackend } from '../../api'
import {
  VariantSelectionProvider,
  type VariantSelectionValue,
} from '../../context/VariantSelectionContext'

/** One step of the path taken into nested pipelines; the root is first. */
export interface PickerCrumb {
  pipeline_id: string
  name: string
}

const ROOT_PICKER_CRUMB: PickerCrumb = { pipeline_id: 'main', name: 'main' }

interface PickerCanvas {
  /** The pipeline these nodes are the canvas of. One object with the nodes,
   *  so a reader can never pair one canvas's nodes with another's id. */
  scope: string
  nodes: Node[]
  edges: Edge[]
}

const EMPTY_CANVAS: PickerCanvas = { scope: ROOT_PICKER_CRUMB.pipeline_id, nodes: [], edges: [] }

/**
 * The project's pipeline graph, laid out and ready to draw, ONE CANVAS AT A
 * TIME: the root first, then whichever nested pipeline (submodule) the user
 * opens (`open`, which `NestedPipelineNode` calls) or goes back to
 * (`ascendTo`). `path` is the way taken, for `PickerDialog`'s breadcrumb.
 *
 * Until 2026-12-10 a picker drew the root canvas only: a variable inside a
 * submodule could not be picked, and a variant axis in there had no node.
 * One canvas at a time, like the Pipeline tab, rather than every submodule
 * unfolded into one graph: it is the picture the user already knows.
 *
 * Independent of whatever the picker is asking about, so the canvas can render
 * while the question's own data is still loading — and so picking something
 * costs one RPC rather than re-fetching the pipeline. A canvas already
 * fetched is kept for the life of the popup, so going back is instant.
 */
export function usePipelineCanvas() {
  const [path, setPath] = useState<PickerCrumb[]>([ROOT_PICKER_CRUMB])
  const [canvas, setCanvas] = useState<PickerCanvas>(EMPTY_CANVAS)
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(true)
  const fetched = useRef(new Map<string, PickerCanvas>())
  const scope = path[path.length - 1].pipeline_id
  // The project's top-level canvases (its hypothesis tabs), root first.
  // Until 2026-12-15 a picker began at 'main' and offered no way to any
  // other tab, so a variable drawn only on a second tab could not be picked
  // (ROM_df, wanted as a derived key's column names).
  const [roots, setRoots] = useState<PickerCrumb[]>([ROOT_PICKER_CRUMB])
  useEffect(() => {
    let cancelled = false
    callBackend('list_hypotheses')
      .then(res => {
        if (cancelled) return
        const next = pickerRoots((res as { hypotheses?: PickerCrumb[] }).hypotheses)
        console.info('[dag picker] top-level canvases', next.map(r => r.pipeline_id))
        setRoots(next)
      })
      .catch(err => console.warn('[dag picker] could not list the hypothesis tabs; only main is offered', err))
    return () => { cancelled = true }
  }, [])
  const openRoot = useCallback((pipeline_id: string) => {
    setPath(prev => {
      const root = roots.find(r => r.pipeline_id === pipeline_id)
      if (!root || (prev.length === 1 && prev[0].pipeline_id === pipeline_id)) return prev
      console.info('[dag picker] tab', root.pipeline_id, root.name)
      return [root]
    })
  }, [roots])

  const open = useCallback((pipeline_id: string, name: string) => {
    console.info('[dag picker] open nested pipeline', pipeline_id, name)
    setPath(prev => [...prev, { pipeline_id, name }])
  }, [])
  const ascendTo = useCallback((index: number) => {
    setPath(prev => {
      console.info('[dag picker] back to', prev[index]?.name)
      return prev.slice(0, index + 1)
    })
  }, [])

  useEffect(() => {
    const kept = fetched.current.get(scope)
    if (kept) {
      setCanvas(kept)
      setLoading(false)
      return
    }
    let cancelled = false
    setLoading(true)
    ;(async () => {
      try {
        // Without run states: a picker draws none, and the state check is
        // most of what a graph build costs (~6 s of 11 s on a real database,
        // cleanup-audit F15) — the popup would wait for colours it never shows.
        const pipeline = (await callBackend('get_pipeline', {
          pipeline_id: scope,
          run_states: false,
        })) as { nodes: Node[]; edges: Edge[] }
        const layout = (await callBackend('get_layout', {
          pipeline_id: scope,
        })) as Record<string, unknown>
        const saved = (layout.positions ?? layout) as Record<
          string,
          { x: number; y: number }
        >
        if (cancelled) return
        const laidOut = applyDagreLayout(pipeline.nodes, pipeline.edges, saved)
        const next: PickerCanvas = {
          scope,
          // A nested pipeline is told how to open itself; nothing else on the
          // canvas knows about scopes.
          nodes: laidOut.map(node => {
            const data = node.data as { child_pipeline_id?: string; label?: string }
            return node.type === 'pipelineNode' && data.child_pipeline_id
              ? {
                  ...node,
                  data: {
                    ...node.data,
                    onOpen: () => open(data.child_pipeline_id!, data.label ?? data.child_pipeline_id!),
                  },
                }
              : node
          }),
          edges: pipeline.edges,
        }
        console.info('[dag picker] canvas', scope, next.nodes.length, 'node(s)', next.edges.length, 'edge(s)')
        fetched.current.set(scope, next)
        setCanvas(next)
      } catch (err) {
        if (!cancelled) setError((err as Error).message)
      } finally {
        if (!cancelled) setLoading(false)
      }
    })()
    return () => {
      cancelled = true
    }
  }, [scope, open])

  return {
    nodes: canvas.nodes,
    edges: canvas.edges,
    /** The pipeline `nodes` are the canvas of (it trails `path` while the next
     *  canvas loads). */
    scope: canvas.scope,
    loading,
    error,
    path,
    ascendTo,
    /** Every top-level canvas (hypothesis tab), and the way to one. */
    roots,
    openRoot,
  }
}

/** The top-level canvases a picker offers, from `list_hypotheses`: 'main'
 *  alone when the project has no tab (or the list could not be read). */
export function pickerRoots(hypotheses: { pipeline_id: string; name: string }[] | null | undefined): PickerCrumb[] {
  const listed = (hypotheses ?? []).map(h => ({ pipeline_id: h.pipeline_id, name: h.name || h.pipeline_id }))
  return listed.length > 0 ? listed : [ROOT_PICKER_CRUMB]
}

/**
 * A nested pipeline (a placed submodule): click to see its canvas.
 *
 * Not the canvas's `PipelineNode`: that one reaches for `usePlanRun` and
 * `useScope` to run and descend, and the Plot Studio tab mounts neither.
 * `data.onOpen` comes from `usePipelineCanvas`, the owner of which canvas a
 * picker shows.
 */
export function NestedPipelineNode({
  data,
}: {
  data: { label?: string; inputs?: string[]; outputs?: string[]; onOpen?: () => void }
}) {
  // One handle per port, with the ids the canvas's PipelineNode gives them
  // (`in__<name>`, `out__<name>`): an edge to a placement names its port, and
  // React Flow draws no edge whose handle it cannot find.
  const inputs = data.inputs ?? []
  const outputs = data.outputs ?? []
  const at = (index: number, total: number) => ({ top: `${((index + 1) / (total + 1)) * 100}%` })
  return (
    <div
      data-testid="picker-node-submodule"
      data-label={data.label ?? ''}
      style={pickerStyles.nestedNode}
      onClick={data.onOpen}
      title="A nested pipeline — click to open it and see the variables and variants inside"
    >
      {inputs.map((name, i) => (
        <Handle key={name} id={`in__${name}`} type="target" position={Position.Left} style={at(i, inputs.length)} title={name} />
      ))}
      <div style={pickerStyles.inertNodeLabel}>{data.label ?? 'pipeline'}</div>
      <div style={pickerStyles.inertNodeHint}>nested pipeline · click to open ▸</div>
      {outputs.map((name, i) => (
        <Handle key={name} id={`out__${name}`} type="source" position={Position.Right} style={at(i, outputs.length)} title={name} />
      ))}
    </div>
  )
}

/** A submodule's input or output node, where nothing is selectable on it. */
export function InertPortNode({ data, type }: { data: { label?: string }; type?: string }) {
  const input = type === 'inputPortNode'
  return (
    <div
      style={pickerStyles.inertNode}
      title={`${data.label ?? ''} — ${input ? 'comes in from' : 'goes out to'} the canvas this pipeline is placed on`}
    >
      {!input && <Handle type="target" position={Position.Left} />}
      <div style={pickerStyles.inertNodeLabel}>{data.label ?? ''}</div>
      <div style={pickerStyles.inertNodeHint}>{input ? 'input' : 'output'}</div>
      {input && <Handle type="source" position={Position.Right} />}
    </div>
  )
}

/** The modal chrome: header, canvas, optional sidebar, optional strip, footer. */
export function PickerDialog({
  title,
  subtitle,
  headerExtra,
  nodes,
  edges,
  nodeTypes,
  loading,
  error,
  sidebar,
  below,
  footer,
  selection,
  path,
  onAscend,
  roots,
  onRoot,
  onCancel,
}: {
  title: string
  subtitle: string
  /** Inline with the title — a name field, the chosen variable. */
  headerExtra?: React.ReactNode
  nodes: Node[]
  edges: Edge[]
  nodeTypes: NodeTypes
  loading: boolean
  error: string
  /** Beside the canvas. The grouping picker's column checkboxes live here. */
  sidebar?: React.ReactNode
  /** Under the canvas, full width — the variant picker's unmapped axes. */
  below?: React.ReactNode
  footer: React.ReactNode
  /** What the node controls mean on this canvas. REQUIRED, and provided here
   *  rather than by each caller, because the DAG node components branch on the
   *  PRESENCE of this context: without it a function node mounts its pipeline
   *  body, which reaches for `useScope`/`useRunLog` and throws in the Plot
   *  Studio tab (`PlotRoot` mounts no providers). The grouping picker's first
   *  step did exactly that on 2026-09-15 and the whole tab went blank. A step
   *  with nothing to select passes `INERT_VARIANT_SELECTION`.
   *
   *  Around the CANVAS and not around the dialog, deliberately: only the nodes
   *  consume it, and a provider mounted higher would be one more thing the
   *  chrome depends on. */
  selection: VariantSelectionValue
  /** The way taken into nested pipelines and the way back
   *  (`usePipelineCanvas`). REQUIRED: a picker without them leaves its user
   *  inside a submodule with no way out. */
  path: PickerCrumb[]
  onAscend: (index: number) => void
  /** The project's top-level canvases (hypothesis tabs) and the way to one
   *  (`usePipelineCanvas`). REQUIRED: without them a variable drawn on
   *  another tab than the first cannot be reached. */
  roots: PickerCrumb[]
  onRoot: (pipeline_id: string) => void
  onCancel: () => void
}) {
  // Escape cancels — a modal that traps you is worse than one you can leave.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCancel()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onCancel])
  // The sidebar drags from its left edge; both pickers share one width.
  const sidebarResize = useResizablePanel({ panel: 'dagPicker.sidebar', edge: 'left', min: 200, reserve: 320 })

  return (
    <div style={pickerStyles.backdrop} onClick={onCancel}>
      <div data-testid="dag-picker" style={pickerStyles.dialog} onClick={e => e.stopPropagation()}>
        <div style={pickerStyles.header}>
          <div style={pickerStyles.headerLeft}>
            <span style={pickerStyles.title}>{title}</span>
            {headerExtra}
          </div>
          <span style={pickerStyles.subtitle}>{subtitle}</span>
        </div>

        {/* One tab per top-level canvas, as the Pipeline view has them.
            Only when there is more than one. */}
        {roots.length > 1 && (
          <div data-testid="dag-picker-tabs" role="tablist" style={pickerStyles.breadcrumb}>
            {roots.map(root => {
              const current = path[0]?.pipeline_id === root.pipeline_id
              return (
                <button
                  key={root.pipeline_id}
                  type="button"
                  role="tab"
                  data-testid="dag-picker-tab"
                  data-pipeline={root.pipeline_id}
                  aria-selected={current}
                  style={current ? pickerStyles.crumbCurrent : pickerStyles.crumb}
                  onClick={() => onRoot(root.pipeline_id)}
                  title={current ? 'The tab shown' : `Show the ${root.name} tab's canvas`}
                >
                  {root.name}
                </button>
              )
            })}
          </div>
        )}

        {/* Only once a nested pipeline is open: at the root there is nowhere
            to go back to, and the dialog looks as it did before submodules. */}
        {path.length > 1 && (
          <div data-testid="dag-picker-breadcrumb" style={pickerStyles.breadcrumb}>
            {path.map((crumb, i) => {
              const current = i === path.length - 1
              return (
                <span key={`${crumb.pipeline_id}-${i}`}>
                  {i > 0 && <span style={pickerStyles.crumbSeparator}>▸</span>}
                  <button
                    type="button"
                    data-testid="dag-picker-crumb"
                    aria-current={current ? 'location' : undefined}
                    disabled={current}
                    style={current ? pickerStyles.crumbCurrent : pickerStyles.crumb}
                    onClick={() => onAscend(i)}
                    title={current ? 'The pipeline shown' : `Back to ${crumb.name}`}
                  >
                    {crumb.name}
                  </button>
                </span>
              )
            })}
          </div>
        )}

        <div style={pickerStyles.body}>
          <div style={pickerStyles.canvas}>
            {loading && <div style={pickerStyles.note}>Loading the pipeline…</div>}
            {error && (
              <div style={pickerStyles.error}>
                Could not load the pipeline: {error}
              </div>
            )}
            {!loading && !error && (
              <VariantSelectionProvider value={selection}>
              {/* Keyed by canvas: opening a nested pipeline mounts a fresh flow,
                  so `fitView` frames the new nodes. */}
              <ReactFlowProvider key={path[path.length - 1].pipeline_id}>
                <ReactFlow
                  nodes={nodes}
                  edges={edges}
                  nodeTypes={nodeTypes}
                  nodesDraggable={false}
                  nodesConnectable={false}
                  // MUST stay true. React Flow gives a node wrapper
                  // `pointer-events: none` unless it is selectable, draggable,
                  // or carries a mouse handler — so turning all three off made
                  // every control in these popups unclickable, checkboxes as
                  // well as the version dropdowns. Selection is inert here
                  // anyway (nothing reads node.selected); it exists to keep the
                  // nodes reachable by the mouse.
                  elementsSelectable
                  fitView
                  fitViewOptions={{ padding: 0.2 }}
                  proOptions={{ hideAttribution: true }}
                >
                  <Background />
                  <Controls showInteractive={false} />
                </ReactFlow>
              </ReactFlowProvider>
              </VariantSelectionProvider>
            )}
          </div>
          {sidebar && <ResizeHandle {...sidebarResize.handleProps} />}
          {sidebar && (
            <div ref={sidebarResize.panelRef} style={{ ...pickerStyles.sidebar, ...sidebarResize.widthStyle }}>
              {sidebar}
            </div>
          )}
        </div>

        {below}

        <div style={pickerStyles.footer}>
          <button type="button" style={pickerStyles.button} onClick={onCancel}>
            Cancel
          </button>
          {footer}
        </div>
      </div>
    </div>
  )
}

export const pickerStyles: Record<string, React.CSSProperties> = {
  backdrop: {
    position: 'fixed', inset: 0, background: 'var(--ps-scrim-strong)',
    display: 'flex', alignItems: 'center', justifyContent: 'center', zIndex: 1100,
  },
  dialog: {
    width: '82vw', height: '80vh', background: 'var(--ps-bg)',
    border: '1px solid var(--ps-accent)', borderRadius: 8,
    display: 'flex', flexDirection: 'column', overflow: 'hidden',
    boxShadow: '0 12px 40px var(--ps-shadow)',
  },
  header: {
    padding: '10px 14px', borderBottom: '1px solid var(--ps-border)', background: 'var(--ps-surface)',
    display: 'flex', flexDirection: 'column', gap: 4, flexShrink: 0,
  },
  headerLeft: { display: 'flex', alignItems: 'center', gap: 10 },
  title: { color: 'var(--ps-text)', fontSize: 14, fontWeight: 600 },
  subtitle: { color: 'var(--ps-text-muted-purple)', fontSize: 11, fontStyle: 'italic' },
  // Canvas and sidebar side by side; the canvas takes whatever is left.
  body: { flex: 1, minHeight: 0, display: 'flex', flexDirection: 'row' },
  canvas: { flex: 1, minWidth: 0, position: 'relative' },
  sidebar: {
    width: 280, flexShrink: 0, borderLeft: '1px solid var(--ps-border)',
    background: 'var(--ps-surface)', overflowY: 'auto', padding: '10px 12px',
  },
  footer: {
    display: 'flex', justifyContent: 'flex-end', gap: 8,
    padding: '10px 14px', borderTop: '1px solid var(--ps-border)', flexShrink: 0,
  },
  button: {
    padding: '5px 14px', background: 'var(--ps-control)', color: 'var(--ps-text-control)',
    border: '1px solid var(--ps-border-strong)', borderRadius: 4, cursor: 'pointer', fontSize: 12,
  },
  primaryButton: {
    padding: '5px 14px', background: 'var(--ps-accent)', color: 'var(--ps-accent-fg)',
    border: 'none', borderRadius: 4, cursor: 'pointer', fontSize: 12, fontWeight: 600,
  },
  note: { fontSize: 12, color: 'var(--ps-text-faint)', fontStyle: 'italic', padding: 12 },
  error: { fontSize: 12, color: 'var(--ps-error)', padding: 12 },
  // The chosen variable, beside the title in step two.
  chosenVariable: {
    fontFamily: 'monospace', fontSize: 12, color: 'var(--ps-accent-text)',
    background: 'var(--ps-control)', border: '1px solid var(--ps-accent-border)', borderRadius: 4,
    padding: '2px 8px',
  },
  inertNode: {
    background: 'var(--ps-drop-bg)', border: '2px dashed var(--ps-drop-border)', borderRadius: 6,
    padding: '8px 12px', minWidth: 150, opacity: 0.55,
  },
  inertNodeLabel: {
    fontWeight: 600, color: 'var(--ps-accent-text-light)', fontFamily: 'monospace',
    textAlign: 'center', fontSize: 13,
  },
  inertNodeHint: {
    fontSize: 10, color: 'var(--ps-text-muted-purple)', fontStyle: 'italic', textAlign: 'center',
  },
  // Drawn like the inert nodes it sits among, but solid and clickable: it
  // selects nothing, it leads somewhere.
  nestedNode: {
    background: 'var(--ps-drop-bg)', border: '2px solid var(--ps-accent-border)', borderRadius: 6,
    padding: '8px 12px', minWidth: 150, cursor: 'pointer',
  },
  breadcrumb: {
    display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: 2, padding: '4px 12px',
    borderBottom: '1px solid var(--ps-border)', background: 'var(--ps-surface)', flexShrink: 0,
  },
  crumbSeparator: { color: 'var(--ps-text-faint)', fontSize: 11, padding: '0 4px' },
  crumb: {
    background: 'transparent', border: 'none', color: 'var(--ps-accent-text)', fontSize: 12,
    fontFamily: 'monospace', cursor: 'pointer', padding: '2px 4px', borderRadius: 3,
  },
  crumbCurrent: {
    background: 'var(--ps-control)', border: 'none', color: 'var(--ps-text)', fontSize: 12,
    fontFamily: 'monospace', padding: '2px 4px', borderRadius: 3,
  },
  pickNode: {
    borderRadius: 6, padding: '8px 12px', minWidth: 150, textAlign: 'center',
  },
  pickNodeReady: {
    background: 'var(--ps-target-bg)', border: '2px solid var(--ps-target-border)', cursor: 'pointer',
  },
  // Drawn, not hidden, and not merely dim: the reason is the content. A node
  // the user expected to click has to say why it cannot be, in place.
  pickNodeRefused: {
    background: 'var(--ps-control)', border: '2px dashed var(--ps-border-strong)', opacity: 0.6,
    cursor: 'not-allowed',
  },
  pickNodeLabel: {
    fontWeight: 600, color: 'var(--ps-text-body)', fontFamily: 'monospace', fontSize: 13,
  },
  pickNodeHint: {
    fontSize: 9, color: 'var(--ps-text-muted-purple)', fontStyle: 'italic', marginTop: 2,
    maxWidth: 200, whiteSpace: 'normal', lineHeight: 1.3,
  },
}
