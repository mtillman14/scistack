/**
 * PipelineDAG — the main React Flow canvas.
 *
 * Fetches GET /api/pipeline for the CURRENT SCOPE (nested pipelines: the
 * canvas shows one pipeline_id at a time, root 'main' by default), applies
 * dagre layout, and renders the interactive pipeline graph.
 *
 * React Flow concepts used here:
 *   - ReactFlow component: the canvas itself
 *   - useNodesState / useEdgesState: React state hooks that React Flow provides
 *     for tracking the node/edge arrays (including position changes from dragging)
 *   - nodeTypes: maps the "type" string from our backend data to a React component
 *   - Background / Controls / Panel: built-in UI chrome from React Flow
 */

import { followSelection } from './followSelection'
import { allMeasured } from './fitWhenMeasured'
import { isNode, useSelectOnCanvas } from './useSelectOnCanvas'
import { showMessage, askConfirm, askText } from '../dialogs'
import { useEffect, useLayoutEffect, useCallback, useMemo, useRef, useState } from 'react'
import {
  ReactFlow,
  addEdge,
  useNodesState,
  useEdgesState,
  useReactFlow,
  Background,
  Controls,
  Panel,
  type Node,
  type Edge,
  type EdgeChange,
  type Connection,
  type FinalConnectionState,
  type OnSelectionChangeParams,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'

import VariableNode from './VariableNode'
import FunctionNode from './FunctionNode'
import ParameterNode, { type ParameterNodeData } from './ParameterNode'
import PathInputNode from './PathInputNode'
import MergeNode from './MergeNode'
import PipelineNode, { type PipelineNodeData } from './PipelineNode'
import PortNode from './PortNode'
import RunsDock from '../RunsDock'
import GlueNode from './GlueNode'
import { glueConsumers, type GlueConsumer } from './glueConsumers'
import PlotStudio from '../PlotStudio/PlotStudio'
import PlotNodeGate from '../NodeFigure/NodeFigureView'
import SchemaLocationPicker, { type PathStep } from '../PlotStudio/SchemaLocationPicker'
import VariantsPopup from '../Variants/VariantsPopup'
import DataPreviewPopup from '../DataPreview/DataPreviewPopup'
import ExpectedLocationsPopup, { type ExpectedFilter } from '../Expectation/ExpectedLocationsPopup'
import { SHOW_EXPECTED_LOCATIONS } from '../Expectation/expectationTypes'
import { SHOW_LEGACY_DATA_ENTRIES, OPEN_PLOT_AT_EVENT, openDataView, type PlotAtRequest } from '../DataView/openDataView'
import TryPopup, { type TryTarget } from '../DataView/TryPopup'
import { ExpectationBadgesProvider, useExpectationBadgeFetch } from '../../context/ExpectationBadgesContext'
import { useStepView } from '../../context/StepViewContext'
import type { Crumb } from '../../context/ScopeContext'
import { OPEN_DATA_PREVIEW_EVENT, type DataPreviewTarget } from '../DataPreview/dataPreview'
import { OptionalArgumentPicker } from './OptionalArgumentPicker'
import { optionalPorts, OPTIONAL_ARGS_ATTR, type OptionalPort } from './inputPorts'
import { SourceLocationDialog } from '../SourceLocationDialog'
import type { SourceLocation } from '../SourceLocationDialog'
import { formatLocation } from '../Sidebar/sourceLocation'
import { applyDagreLayout } from '../../layout'
import { positionSources } from '../../positionSources'
import { CanvasRefreshLog, edgeMatchKey, nodeMatchKey, overlayEdges, overlayNodes } from './canvasRefreshLog'
import { LatestOnly } from './latestOnly'
import { callBackend, isVSCodeMode, pageUndo, seedUndo } from '../../api'
import { newChange, type Change } from '../../undo'
import { useUndoShortcuts } from '../../hooks/useUndo'
import UndoButtons from '../UndoButtons'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { useSelectedNode } from '../../context/SelectedNodeContext'
import { useSidebarSelection } from '../../context/SidebarSelectionContext'
import { useScope } from '../../context/ScopeContext'
import { readDismissed, storeDismissed } from './dismissedNotices'
import { pasteNote, type PasteResult } from './pasteNote'
import { usePlanRun } from '../../context/PlanRunContext'
import { useClipboard } from '../../context/ClipboardContext'
import { SELECTION_CSS, carrySelection, opensSidebarPanel } from './nodeSelection'
import { publishRootGraph } from '../../sidePanel/rootGraphStore'

// Tell React Flow which React component to render for each node "type" string.
// These match the "type" field we set in GET /api/pipeline.
const nodeTypes = {
  variableNode: VariableNode,
  functionNode: FunctionNode,
  // A glue node is a function-node variant (same in__/out__ handles), given
  // its own component only so it can render inert: no Run button, no state
  // badge. See GlueNode.tsx.
  glueNode: GlueNode,
  parameterNode: ParameterNode,
  pathInputNode: PathInputNode,
  mergeNode: MergeNode,
  pipelineNode: PipelineNode,
  // A submodule's generic input / output nodes (domain/ports.py).
  inputPortNode: PortNode,
  outputPortNode: PortNode,
}

/** One place a Variable is made (`origin_service.variable_origins`). */
interface Origin {
  node_id: string
  function: string
  path: Crumb[]
}

interface ContextMenuState {
  x: number
  y: number
  nodeType: 'functionNode' | 'variableNode' | 'parameterNode' | 'glueNode' | 'pipelineNode'
  /** A submodule's placement and name, for its Step view. */
  useId?: string
  useLabel?: string
  /** A glue node's name and the function nodes it feeds, for "Test glue". */
  glueLabel?: string
  glueConsumers?: GlueConsumer[]
  fnLabel?: string
  /** The function node's own id, for "Open in Plot Studio" on a plot_ node. */
  fnNodeId?: string
  /** The function node's output variable types, for its run report. */
  fnOutputs?: string[]
  varType?: string
  /** "Show origin" found several: the menu lists them instead. */
  origins?: Origin[]
  paramLabel?: string
  paramSourceFile?: string | null
  paramSourceLine?: number | null
  paramDeclaredInEntitiesFile?: boolean
}

/**
 * A warning the graph build wants the user to see.
 *
 * Two kinds:
 * - `wiring_ambiguity`: two or more function nodes in one scope state
 *   identical wiring, so they compute the same thing and runs are attributed
 *   to one of them. Never auto-merged — silently collapsing two nodes a
 *   person created is a worse failure than a message they can act on
 *   (docs/claude/node-identity.md §7b).
 * - `adopted`: steps a script or MATLAB-terminal run recorded were added to
 *   the canvas as stored nodes and edges (canvas adoption, user decision Q1:
 *   automatic, with a notification). Sent once, by the build that adopted.
 */
interface GraphWarning {
  kind: string
  signature: string
  message: string
  function_name?: string
  chosen?: string
  others?: string[]
  scope?: string
}

export default function PipelineDAG() {
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([])
  const [edges, setEdges, onEdgesChangeBase] = useEdgesState<Edge>([])
  const { screenToFlowPosition, fitView, setCenter, getZoom, getViewport, setViewport, getNodes, getEdges } = useReactFlow()
  const { selectedNode, setSelectedNode } = useSelectedNode()
  const { setSelectedItem: setSidebarSelectedItem } = useSidebarSelection()
  const { currentScope, breadcrumb, descend, graphVersion, bumpGraph, getDirtyPatch, openPath, arrival, arrived, viewOf } = useScope()
  const selectOnCanvas = useSelectOnCanvas()
  const { requestPlan } = usePlanRun()
  const { openStep, openSubmodule, view: stepView } = useStepView()
  const { clipboard, setClipboard } = useClipboard()
  const isFirstLoad = useRef(true)
  // A load that wants the viewport fitted, until its nodes have sizes.
  const fitWanted = useRef(false)
  // Last mouse position over the canvas (screen coords) — Cmd/Ctrl+V has
  // no drop point of its own, so it pastes wherever the cursor currently
  // is, same idea as the existing drag-and-drop's screenToFlowPosition use.
  const lastMousePosRef = useRef({ x: 0, y: 0 })
  // The scope the on-screen nodes belong to — on a scope switch, on-screen
  // positions must NOT carry over to the new canvas.
  const loadedScope = useRef<string | null>(null)
  // The scope open right now. A response compares against this, not against the
  // `currentScope` its own closure captured, which is the one it was asked for.
  const openScope = useRef(currentScope)
  openScope.current = currentScope
  // Nodes dropped onto the canvas, keyed by id, waiting for React Flow to
  // measure their rendered size so the DROP POINT can be re-centered under
  // the node (dropped nodes start pinned by their top-left corner, since
  // their eventual width/height isn't known until they've rendered once).
  const pendingCenterRef = useRef<Map<string, { x: number; y: number }>>(new Map())
  // The in-flight create for each pending node, so its re-center waits for it.
  // Both calls are put_layout on the same node id ~1ms apart, and the backend
  // handles every RPC on its own thread — fired independently they raced on
  // the layout file and the create lost, so the node was never persisted.
  const pendingCreateRef = useRef<Map<string, Promise<unknown>>>(new Map())
  // The undo step each pending drop belongs to: the create and the re-centre
  // are two requests in two tasks but ONE gesture, so they share a change.
  const pendingChangeRef = useRef<Map<string, Change>>(new Map())
  const wrapperRef = useRef<HTMLDivElement>(null)
  const [contextMenu, setContextMenu] = useState<ContextMenuState | null>(null)
  // Browser-mode fallback only: in the extension the studio is its own tab.
  const [plotTarget, setPlotTarget] = useState<
    { variable: string; csvPath?: string; location?: PathStep[]; figureAt?: PathStep[]; plotNode?: string } | null
  >(null)
  // Which variable's schema locations are being inspected, or null. Separate
  // from plotTarget: looking at integrity is not the same act as opening a
  // figure, and one leads to the other rather than replacing it.
  const [locationTarget, setLocationTarget] = useState<string | null>(null)
  // "▶ Try on…" (GitHub #28): one function, some locations, nothing saved.
  const [tryTarget, setTryTarget] = useState<TryTarget | null>(null)
  // The variable the Variants popup is open on: every variant as a card, with
  // Make current / Delete, and what defines each (.claude/plan-variants-popup.md).
  // It replaced the separate Provenance and Variants panels; the question
  // arises AT a node, so this is where it opens.
  const [variantsTarget, setVariantsTarget] = useState<string | null>(null)
  // The variable or input port the data preview is open on (scidb.inspect.preview).
  const [previewTarget, setPreviewTarget] = useState<DataPreviewTarget | null>(null)
  // The variable the Expected locations popup is open on, and the badge that
  // opened it (scidb.provenance.expectation; docs/claude/expected-locations.md).
  const [expectedTarget, setExpectedTarget] = useState<{ variable: string; filter: ExpectedFilter } | null>(null)
  const variableLabels = useMemo(
    () => nodes.filter(n => n.type === 'variableNode').map(n => String((n.data as { label?: unknown }).label ?? '')).filter(Boolean),
    [nodes],
  )
  const expectationBadges = useExpectationBadgeFetch(variableLabels)
  const badgeContext = useMemo(
    () => ({ badges: expectationBadges, open: (variable: string, filter: ExpectedFilter) => setExpectedTarget({ variable, filter }) }),
    [expectationBadges],
  )
  useEffect(() => {
    const open = (e: Event) => setPreviewTarget((e as CustomEvent<DataPreviewTarget>).detail)
    window.addEventListener(OPEN_DATA_PREVIEW_EVENT, open)
    return () => window.removeEventListener(OPEN_DATA_PREVIEW_EVENT, open)
  }, [])
  const [sourceLoc, setSourceLoc] = useState<SourceLocation | null>(null)
  const [selectedIds, setSelectedIds] = useState<string[]>([])
  const [extractDraft, setExtractDraft] = useState<{ open: boolean; name: string; error: string }>(
    { open: false, name: '', error: '' }
  )
  const [portDraft, setPortDraft] = useState<{ nodeType: 'inputPortNode' | 'outputPortNode'; name: string; error: string } | null>(null)
  // Whether the open canvas takes input/output nodes: a submodule does, a
  // hypothesis tab does not. The backend owns the rule (scope_service.
  // accepts_ports) and says so on every graph reply; kept with the scope it
  // answered for, so a tab switch never shows the last canvas's answer.
  const [portScope, setPortScope] = useState<{ scope: string; accepts: boolean } | null>(null)
  const acceptsPorts = portScope?.scope === currentScope && portScope.accepts
  // Build-time warnings the backend wants the user to SEE, not just log.
  // Kinds: `wiring_ambiguity`, `adopted`, `stale_settings`; the shape is
  // deliberately generic so the next one does not need a second channel.
  const [graphWarnings, setGraphWarnings] = useState<GraphWarning[]>([])
  const dismissedWarnings = useRef<Set<string>>(readDismissed())

  // Which refresh dropped a just-placed node/edge (canvasRefreshLog.ts):
  // one report per refresh into scistack.log via report_canvas_refresh.
  const refreshLog = useRef(new CanvasRefreshLog())
  // "Show history": off, the canvas shows the live database; on, each
  // function node also lists its recorded calls that hold no data now
  // (deleted, cleared or superseded). A ref beside the state because
  // fetchPipeline reads it without being rebuilt (a rebuilt fetchPipeline
  // refetches on its own). Per session: history is something to look at,
  // not a way to leave the canvas.
  const [showHistory, setShowHistory] = useState(false)
  const showHistoryRef = useRef(false)

  const fetchPipelineNow = useCallback(async (trigger: string, coalesced: number) => {
    const refresh = refreshLog.current.start(trigger, performance.now(), coalesced)
    const requestedScope = currentScope
    // Checked after each await and before anything takes effect, because the
    // canvas may have moved on while this was out. Report it, so a dropped
    // refresh still shows in scistack.log.
    const discardedAfter = (getPipelineMs: number, getLayoutMs: number) => {
      const reason = refreshLog.current.whyDiscard(refresh, requestedScope, openScope.current)
      if (reason === null) return false
      const report = refreshLog.current.discard(
        refresh, requestedScope, reason,
        { get_pipeline_ms: getPipelineMs, get_layout_ms: getLayoutMs }, performance.now(),
      )
      callBackend('report_canvas_refresh', { ...report }).catch(() => {})
      return true
    }
    // Fetch pipeline first — _build_graph has a side effect (graduate_manual_node)
    // that writes to layout.json. Layout must be read AFTER that write, otherwise
    // savedPositions will have stale keys and dagre will recalculate positions.
    const data = await callBackend('get_pipeline', {
      pipeline_id: currentScope,
      ...(showHistoryRef.current ? { include_history: true } : {}),
    }) as { nodes: Node[]; edges: Edge[]; warnings?: GraphWarning[]; accepts_ports?: boolean }
    const tPipeline = performance.now()
    if (discardedAfter(tPipeline - refresh.startedAt, 0)) return
    const accepts = data.accepts_ports === true
    setPortScope(prev => {
      if (prev?.scope === requestedScope && prev.accepts === accepts) return prev
      console.info('[scope] port buttons', { scope: requestedScope, accepts_ports: accepts })
      return { scope: requestedScope, accepts }
    })
    // The browser left panel reads the open hypothesis's graph from here (VS
    // Code relays it from extension/src/dagPanel.ts instead). The backend
    // marks which replies those are (`whole_pipeline`); a submodule's is not.
    publishRootGraph(data)
    // §7b of docs/claude/node-identity.md: two nodes wired identically
    // compute the same thing, so runs are attributed to one of them until
    // they differ. That is surprising and recoverable, so it is a popup and
    // not a log line — but only once per distinct pair per tab, since the
    // build repeats it on every refresh.
    setGraphWarnings(prev => {
      const fresh = (data.warnings ?? []).filter(
        w => !dismissedWarnings.current.has(w.signature)
      )
      const sameAsBefore =
        fresh.length === prev.length &&
        fresh.every((w, i) => w.signature === prev[i]?.signature)
      return sameAsBefore ? prev : fresh
    })
    const layoutData = await callBackend('get_layout', { pipeline_id: currentScope }) as Record<string, unknown>
    const tLayout = performance.now()
    if (discardedAfter(tPipeline - refresh.startedAt, tLayout - tPipeline)) return
    const savedPositions =
      (layoutData.positions ?? layoutData) as Record<string, { x: number; y: number }>  // handle both new and legacy format
    // Diagnostics (2026-11-19, "main's nodes shift after leaving a submodule"):
    // where each node's position comes from below. A node laid out fresh by
    // dagre on a scope switch, or a saved key no node has, is the suspect.
    const placement = positionSources(
      data.nodes.map(n => n.id),
      savedPositions,
      loadedScope.current !== currentScope ? [] : getNodes().map(n => n.id),
    )
    const report = refreshLog.current.apply(
      refresh,
      {
        scope: currentScope,
        nodeIds: data.nodes.map(n => n.id),
        edgeIds: data.edges.map(e => e.id),
        matchKeys: [
          ...data.nodes.map(n => nodeMatchKey(n.type, (n.data as { label?: unknown }).label)),
          ...data.edges.map(e => edgeMatchKey(e.source, e.target, e.targetHandle)),
        ].filter((k): k is string => k !== null),
      },
      { get_pipeline_ms: tPipeline - refresh.startedAt, get_layout_ms: tLayout - tPipeline },
      tLayout,
    )
    callBackend('report_canvas_refresh', { ...report, ...placement }).catch(() => {})

    // Parameter values already carry backend-computed `checked` (what this
    // tab uses — see
    // graph_builder.build_parameter_nodes) — no client-side default here
    // anymore. `checked: true` only backfills a value the backend somehow
    // omitted it for (defensive, shouldn't happen).
    const initialised = data.nodes.map((node: Node) => {
      if (node.type !== 'parameterNode') return node
      return {
        ...node,
        data: {
          ...node.data,
          values: ((node.data as { values?: unknown[] }).values ?? []).map(
            (v: unknown) => ({ checked: true, ...(v as object) })
          ),
        },
      }
    })

    const scopeChanged = loadedScope.current !== currentScope
    loadedScope.current = currentScope
    // #23: a snapshot that started before the user's latest add/delete was
    // confirmed must not undo it on screen (canvasRefreshLog.overlayNodes).
    // On a scope switch nothing on screen belongs to this canvas.
    const overlay = scopeChanged ? { kept: [], suppressed: [] } : report
    const snapshotEdges = overlayEdges(data.edges, [], overlay)

    // On refreshes, use current on-screen positions so nodes never jump.
    // Only fall back to saved/dagre positions for nodes not already on screen.
    // On a SCOPE SWITCH the previous nodes belong to another canvas, so
    // saved/dagre positions win unconditionally.
    setNodes(prev => {
      const currentPositions: Record<string, { x: number; y: number }> = {}
      if (!scopeChanged) {
        for (const n of prev) {
          currentPositions[n.id] = n.position
        }
      }
      const merged = { ...savedPositions, ...currentPositions }
      const laidOut = applyDagreLayout(overlayNodes(initialised, prev, overlay), snapshotEdges, merged)
      // Re-apply any not-yet-persisted sidebar edit (see ScopeContext's
      // markNodeDirty doc) on top of the freshly fetched node -- otherwise
      // an unrelated dag_updated broadcast (e.g. another node's put_layout
      // from dragging a new node onto the canvas) would silently revert an
      // in-progress, unsaved draft back to the last-saved value.
      if (scopeChanged) return laidOut
      return carrySelection(prev, laidOut.map(n => {
        const patch = getDirtyPatch(n.id, refresh.startedAt)
        if (!patch) return n
        console.info(`[canvas] refresh #${refresh.seq} keeps the unsaved/just-saved edit to ${n.id}: ${Object.keys(patch).join(', ')}`)
        return { ...n, data: { ...n.data, ...patch } }
      }))
    })
    setEdges(prev => overlayEdges(data.edges, prev, overlay))

    // Fit the viewport on the very first load and on every scope switch.
    if (isFirstLoad.current || scopeChanged) {
      isFirstLoad.current = false
      // An empty canvas has nothing to fit: left wanted, the first node dropped
      // on it would jump the view.
      fitWanted.current = initialised.length > 0
      if (initialised.length === 0) arrived()
    }

  }, [setNodes, setEdges, currentScope, getDirtyPatch, arrived])

  // What Back returns to. Nothing while a canvas is still on its way: what is
  // in view is then the one before it.
  useLayoutEffect(() => {
    viewOf.current = () => ({
      viewport: loadedScope.current === openScope.current && !fitWanted.current ? getViewport() : null,
      node: selectedNode?.id ?? null,
    })
    return () => { viewOf.current = null }
  }, [viewOf, getViewport, selectedNode])

  // Arriving somewhere asked for (Back, "Show origin", the step view), once it
  // is drawn: in place of fitting the whole canvas.
  useEffect(() => {
    if (!arrival || arrival.scope !== loadedScope.current || !allMeasured(nodes)) return
    const target = arrival.node ? nodes.find(n => isNode(n, arrival.node!)) : undefined
    if (arrival.node && !target) console.warn(`[canvas] arrived, but ${arrival.node} is not on ${arrival.scope}`)
    if (arrival.viewport) {
      fitWanted.current = false
      void setViewport(arrival.viewport)
    }
    if (target) {
      fitWanted.current = false
      selectOnCanvas(target, !arrival.viewport)
    }
    arrived()
  }, [arrival, arrived, nodes, setViewport, selectOnCanvas])

  useEffect(() => {
    if (!fitWanted.current || !allMeasured(nodes)) return
    fitWanted.current = false
    console.info(`[canvas] fitted to ${nodes.length} nodes`)
    void fitView({ padding: 0.2 })
  }, [nodes, fitView])

  // One refresh out at a time, one more waiting (latestOnly.ts): quick tab
  // switches and dag_updated bursts used to send a get_pipeline each. The
  // waiting one runs the fetch current THEN, so it draws the open scope.
  // fetchPipeline is still rebuilt with fetchPipelineNow, because the effect
  // below refetches on a scope switch by watching it.
  const fetchNowRef = useRef(fetchPipelineNow)
  fetchNowRef.current = fetchPipelineNow
  const refreshGate = useRef<LatestOnly | null>(null)
  if (refreshGate.current === null) {
    refreshGate.current = new LatestOnly((trigger, coalesced) => fetchNowRef.current(trigger, coalesced))
  }
  const fetchPipeline = useCallback((trigger: string = 'unknown') => {
    refreshGate.current!.request(trigger)
  }, [fetchPipelineNow])  // eslint-disable-line react-hooks/exhaustive-deps

  // Leaving a canvas takes its nodes off the screen straight away. Until the new
  // canvas loads (about a second in the 2026-11-04 log) they would otherwise stay
  // draggable, deletable and double-clickable while every write already names the
  // new scope, and a position written there moves the node, since position is
  // what says which canvas a node is on.
  useLayoutEffect(() => {
    if (loadedScope.current === null || loadedScope.current === currentScope) return
    setNodes([])
    setEdges([])
    setSelectedIds([])
    setContextMenu(null)
  }, [currentScope, setNodes, setEdges])

  useEffect(() => {
    // Mount, scope switch, or bumpGraph() (graph_version counts the bumps).
    fetchPipeline(`effect:graph_version=${graphVersion}`)
  }, [fetchPipeline, graphVersion])

  // Refresh DAG whenever the backend signals that data changed. `source`
  // labels it in scistack.log: db_watcher / matlab_run_end / server_restart
  // (extension), put_layout / put_edge (layout_service); absent = server.
  // VS Code nests it in params; the WebSocket keeps it at the top level.
  useBackendMessage(useCallback((msg) => {
    if (msg.type === 'dag_updated' || msg.method === 'dag_updated') {
      const params = (msg.params ?? msg) as { source?: string; graph_changed?: boolean }
      // Only the side panels have something new (api/handlers.py).
      if (params.graph_changed === false) return
      fetchPipeline(`dag_updated:${params.source ?? 'server'}`)
    }
  }, [fetchPipeline]))

  // In VS Code the studio is its own editor tab, so the canvas stays visible
  // beside it; a plain browser has no tabs, so it falls back to the modal.
  // `location` is one schema location to open on — what the location picker
  // hands over when a row is clicked. It rides the same single funnel as every
  // other way of opening a plot, so "click a location, see that location" needs
  // no second path through the extension.
  const openPlot = useCallback((variable: string, location?: PathStep[], from = 'variable-menu') => {
    if (isVSCodeMode) {
      callBackend('open_plot_panel', { variable, location, from }).catch(() =>
        setPlotTarget({ variable, location })
      )
    } else {
      setPlotTarget({ variable, location })
    }
  }, [])

  // "Plot…" on a Data view cell: one figure per the selected level, opened ON
  // that location (DataView/openDataView.ts openPlotAt). Same funnel.
  useEffect(() => {
    const open = (e: Event) => {
      const { variable, figureAt } = (e as CustomEvent<PlotAtRequest>).detail
      if (isVSCodeMode) {
        callBackend('open_plot_panel', { variable, figureAt, from: 'data-view' }).catch(() =>
          setPlotTarget({ variable, figureAt })
        )
      } else {
        setPlotTarget({ variable, figureAt })
      }
    }
    window.addEventListener(OPEN_PLOT_AT_EVENT, open)
    return () => window.removeEventListener(OPEN_PLOT_AT_EVENT, open)
  }, [])

  // A plot_ node: the user's own function draws the figure, its edges bind the
  // inputs (docs/claude/custom-plot-kinds.md). Same funnel as openPlot.
  const openPlotNode = useCallback((plotNode: string, plotFunction: string) => {
    if (isVSCodeMode) {
      callBackend('open_plot_panel', { plotNode, plotFunction, from: 'plot-node' }).catch(() =>
        setPlotTarget({ variable: '', plotNode })
      )
    } else {
      setPlotTarget({ variable: '', plotNode })
    }
  }, [])

  // StatStudio, by the same ways in as Plot Studio (docs/claude/studio-unification.md):
  // a variable, or a stat_ node (the settings its generated code embeds). It
  // is its own tab, so VS Code only; the menu item says so in a browser.
  const openStats = useCallback((target: { variable?: string; statNode?: string }, from: string) => {
    if (!isVSCodeMode) return
    callBackend('open_plot_panel', { view: 'stat', ...target, from })
      .catch(err => console.warn('[DAG] StatStudio did not open', err))
  }, [])

  // Re-center nodes queued by onDrop once React Flow has measured their
  // rendered size (fit-content width/height isn't known until then).
  useEffect(() => {
    if (pendingCenterRef.current.size === 0) return
    for (const [id, center] of pendingCenterRef.current) {
      const node = nodes.find(n => n.id === id)
      const { width, height } = node?.measured ?? {}
      if (!width || !height) continue
      pendingCenterRef.current.delete(id)
      const newX = center.x - width / 2
      const newY = center.y - height / 2
      setNodes(prev => prev.map(n => n.id === id ? { ...n, position: { x: newX, y: newY } } : n))
      const change = pendingChangeRef.current.get(id)
      pendingChangeRef.current.delete(id)
      const sendPosition = () => callBackend(
        'put_layout', { node_id: id, x: newX, y: newY, pipeline_id: currentScope }, { change },
      )
      // Wait for the create so the two writes can't overlap. On a failed
      // create there is no node to position, so drop this write entirely.
      const create = pendingCreateRef.current.get(id)
      pendingCreateRef.current.delete(id)
      if (create) create.then(sendPosition, () => {})
      else sendPosition()
    }
  }, [nodes, setNodes, currentScope])

  // Keep selectedNode data fresh after DAG refreshes, following a node the
  // server re-keyed (`followSelection`): dropping it closed the sidebar, and
  // the Plot Studio open inside it, under the user's cursor.
  useEffect(() => {
    if (!selectedNode) return
    const updated = followSelection(selectedNode, nodes)
    if (updated && updated.id !== selectedNode.id) {
      console.info('[sidebar] selection follows re-keyed node', selectedNode.id, '->', updated.id)
    }
    if (updated && updated !== selectedNode) setSelectedNode(updated)
    else if (!updated) setSelectedNode(null)
  }, [nodes])  // eslint-disable-line react-hooks/exhaustive-deps

  const onNodeClick = useCallback((_: unknown, node: Node) => {
    setContextMenu(null)
    // The panel below follows a submodule like a step, while it is open on one.
    if ((stepView === 'step' || stepView === 'submodule') && node.type === 'pipelineNode') {
      openSubmodule({ ref: node.id, name: String((node.data as { label?: unknown }).label ?? '') }, 'canvas')
    }
    if (opensSidebarPanel(node.type)) {
      setSelectedNode(node)
      setSidebarSelectedItem(null)
      // While the step view is open it follows every click on a step, also on
      // the one it already shows: its path starts again from there.
      if ((stepView === 'step' || stepView === 'submodule') && node.type === 'functionNode') {
        openStep({ nodeId: node.id, functionName: String((node.data as { label?: unknown }).label ?? '') }, 'canvas')
      }
    } else {
      // Not a bug by itself (port nodes have no panel), but a node kind that
      // was meant to have one and is missing from SIDEBAR_NODE_TYPES shows up
      // here as "the click did nothing".
      console.debug(`[sidebar] ${node.type ?? '(no type)'} node ${node.id} has no settings panel; selection cleared`)
      setSelectedNode(null)
    }
  }, [setSelectedNode, setSidebarSelectedItem, stepView, openStep, openSubmodule])

  const onPaneClick = useCallback(() => {
    setSelectedNode(null)
    setSidebarSelectedItem(null)
    setContextMenu(null)
  }, [setSelectedNode, setSidebarSelectedItem])

  // Box-select (shift+drag, react-flow's default) tracked here so a
  // multi-node selection can offer "extract to submodule" — the app never
  // read node.selected before this.
  const onSelectionChange = useCallback(({ nodes: selected }: OnSelectionChangeParams) => {
    setSelectedIds(selected.map(n => n.id))
  }, [])

  // Copy/paste (to-do #5) — the clipboard holds a REFERENCE (source scope
  // + node ids), not a data snapshot, so paste always resolves against
  // live current config/wiring (see scope_service.paste_nodes). Works
  // within one scope (paste again = a second copy) and BETWEEN scopes
  // (copy here, switch hypothesis tabs, paste there) with no special
  // casing — target is just whatever currentScope is at paste time.
  const handleCopy = useCallback(() => {
    if (selectedIds.length === 0) return
    setClipboard({ sourcePipelineId: currentScope, nodeIds: selectedIds })
  }, [selectedIds, currentScope, setClipboard])

  const [pasting, setPasting] = useState(false)
  const handlePaste = useCallback(() => {
    if (!clipboard || pasting) return
    const position = screenToFlowPosition(lastMousePosRef.current)
    setPasting(true)
    callBackend('paste_nodes', {
      pipeline_id: currentScope,
      source_pipeline_id: clipboard.sourcePipelineId,
      node_ids: clipboard.nodeIds,
      x: position.x,
      y: position.y,
    })
      .then(res => {
        const { node_id_map, position: at, unconnected } = res as PasteResult
        setSelectedIds(Object.values(node_id_map))
        setClipboard(null)  // one paste consumes the clipboard — the Paste button disappears
        bumpGraph()
        // The copy lands elsewhere when the cursor was over other nodes: go there.
        if (at && (Math.abs(at.x - position.x) > 1 || Math.abs(at.y - position.y) > 1)) {
          void setCenter(at.x + 300, at.y + 200, { zoom: getZoom(), duration: 300 })
        }
        const note = pasteNote(Object.keys(node_id_map).length, unconnected ?? [])
        if (note) void showMessage(note)
      })
      .catch(err => void showMessage(`Could not paste: ${(err as Error).message}`))
      .finally(() => setPasting(false))
  }, [clipboard, pasting, currentScope, screenToFlowPosition, setCenter, getZoom, bumpGraph, setClipboard])

  // Cmd/Ctrl+Z / Shift+Cmd/Ctrl+Z for the whole pipeline page (canvas and
  // sidebar edits share one stack). A Plot Studio opened over the canvas
  // registers its own, which shadows this one while it is open.
  useUndoShortcuts(pageUndo)
  // Undo survives a restart: put back the page's persisted steps once.
  useEffect(() => { void seedUndo(pageUndo) }, [])

  // Cmd/Ctrl+C / Cmd/Ctrl+V, ignored while typing in a text field (so
  // editing a node's name/value keeps using the browser's native copy).
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (!(e.metaKey || e.ctrlKey)) return
      const tag = (document.activeElement as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || (document.activeElement as HTMLElement | null)?.isContentEditable) return
      if (e.key === 'c' && selectedIds.length > 0) {
        e.preventDefault()
        handleCopy()
      } else if (e.key === 'v' && clipboard) {
        e.preventDefault()
        handlePaste()
      }
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [selectedIds, clipboard, handleCopy, handlePaste])

  const handleExtract = useCallback(() => {
    const name = extractDraft.name.trim()
    if (!name) return
    callBackend('extract_to_submodule', {
      pipeline_id: currentScope,
      node_ids: selectedIds,
      name,
    })
      .then(() => {
        setExtractDraft({ open: false, name: '', error: '' })
        setSelectedIds([])
        // Deselect on the canvas too. The box around a selection takes every
        // click inside it, and the new submodule lands inside this one.
        setNodes(prev => prev.map(n => (n.selected ? { ...n, selected: false } : n)))
        bumpGraph()
      })
      .catch(err => setExtractDraft(d => ({ ...d, error: (err as Error).message })))
  }, [extractDraft.name, selectedIds, currentScope, bumpGraph, setNodes])

  // Double-click a pipeline node → descend into the child scope (push the
  // navigation crumb; the crumb carries the binding so the breadcrumb can
  // show why constants display overridden).
  const onNodeDoubleClick = useCallback((_: unknown, node: Node) => {
    if (node.type !== 'pipelineNode') return
    const data = node.data as unknown as PipelineNodeData
    descend({
      use_id: node.id,
      pipeline_id: data.child_pipeline_id,
      name: data.label,
      binding: data.binding,
    })
  }, [descend])

  // Right-click a function node → "Run until here" (pull execution, R2).
  // Right-click a variable node, OUTSIDE root scope → "Show/Hide outside
  // pipeline" (to-do #9) — root is never itself a pipeline node anywhere,
  // so hiding its ports would be a no-op.
  // Right-click a Parameter node → "Refresh from file" / "Open source",
  // when its declaration location is known (see ParameterNodeData).
  const onNodeContextMenu = useCallback((e: React.MouseEvent, node: Node) => {
    if (node.type !== 'functionNode' && node.type !== 'variableNode' && node.type !== 'parameterNode' && node.type !== 'glueNode' && node.type !== 'pipelineNode') return
    e.preventDefault()
    // Menu coordinates are relative to the canvas wrapper (position: relative).
    const bounds = wrapperRef.current?.getBoundingClientRect()
    const base = { x: e.clientX - (bounds?.left ?? 0), y: e.clientY - (bounds?.top ?? 0) }
    if (node.type === 'pipelineNode') {
      setContextMenu({ ...base, nodeType: 'pipelineNode', useId: node.id, useLabel: (node.data as { label: string }).label })
    } else if (node.type === 'glueNode') {
      const consumers = glueConsumers(node.id, getNodes(), getEdges())
      console.info(`[glue-test] menu on ${node.id}: ${consumers.length} consumer(s)`, consumers.map(c => c.functionName))
      setContextMenu({
        ...base,
        nodeType: 'glueNode',
        glueLabel: String((node.data as { label?: unknown }).label ?? node.id),
        glueConsumers: consumers,
      })
    } else if (node.type === 'functionNode') {
      setContextMenu({
        ...base,
        nodeType: 'functionNode',
        fnLabel: (node.data as { label: string }).label,
        fnNodeId: node.id,
        fnOutputs: (node.data as { output_types?: string[] }).output_types,
      })
    } else if (node.type === 'parameterNode') {
      const d = node.data as unknown as ParameterNodeData
      if (!d.source_file) return  // nothing declared to open or refresh
      setContextMenu({
        ...base,
        nodeType: 'parameterNode',
        paramLabel: d.label,
        paramSourceFile: d.source_file,
        paramSourceLine: d.source_line,
        paramDeclaredInEntitiesFile: d.declared_in_entities_file,
      })
    } else {
      setContextMenu({
        ...base,
        nodeType: 'variableNode',
        varType: (node.data as { label: string }).label,
      })
    }
  }, [getNodes, getEdges])

  // "Show origin": the step that makes a Variable, on whichever canvas. Several
  // are offered in the same menu.
  const showOrigin = useCallback((variable: string) => {
    callBackend('variable_origins', { variable }).then(raw => {
      const { origins, text } = raw as { origins: Origin[]; text: string }
      console.info(`[origin] ${variable}: ${origins.length} place(s)`)
      if (origins.length === 0) void showMessage(text)
      if (origins.length > 1) {
        setContextMenu(at => (at?.varType === variable ? { ...at, origins } : at))
        return
      }
      setContextMenu(null)
      if (origins.length === 1) openPath(origins[0].path, origins[0].node_id, 'show origin')
    }).catch(err => {
      setContextMenu(null)
      void showMessage(`Could not find where ${variable} is made: ${(err as Error).message}`)
    })
  }, [openPath])

  const handleRunUntilHere = useCallback(() => {
    if (!contextMenu?.fnLabel) return
    requestPlan({
      pipeline_id: currentScope,
      mode: 'until',
      target: contextMenu.fnLabel,
      label: `${breadcrumb[breadcrumb.length - 1].name} until ${contextMenu.fnLabel}`,
    })
    setContextMenu(null)
  }, [contextMenu, currentScope, breadcrumb, requestPlan])

  // Re-reads the entities file only (registry.reload_entities_file — a
  // single TOML parse) so an externally hand-edited value (e.g. a
  // dict/struct too complex for the sidebar's add-value form) shows up
  // without the ~16.5s full "Refresh Code" rescan. No local optimistic
  // update: the backend broadcasts dag_updated on success, same as
  // hide/unhide, and the canvas refetches from there.
  const handleRefreshParameterSource = useCallback(() => {
    const name = contextMenu?.paramLabel
    setContextMenu(null)
    if (!name) return
    callBackend('refresh_parameter_source', { name })
      .then(res => {
        const r = res as { ok: boolean; error?: string }
        if (!r.ok) void showMessage(`Could not refresh '${name}' from file: ${r.error ?? 'unknown error'}`)
      })
      .catch(err => void showMessage(`Could not refresh '${name}' from file: ${(err as Error).message}`))
  }, [contextMenu])

  // The same for a function or glue node: only the file defining it is re-read.
  const handleRefreshFunctionSource = useCallback(() => {
    const name = contextMenu?.fnLabel ?? contextMenu?.glueLabel
    setContextMenu(null)
    if (!name) return
    callBackend('refresh_function_source', { name })
      .then(res => {
        const r = res as { ok: boolean; error?: string; graph_changed?: boolean }
        if (!r.ok) void showMessage(`Could not refresh '${name}' from file: ${r.error ?? 'unknown error'}`)
        else if (r.graph_changed === false) void showMessage(`No changes found in the file of '${name}'.`)
      })
      .catch(err => void showMessage(`Could not refresh '${name}' from file: ${(err as Error).message}`))
  }, [contextMenu])

  // Location is already on the node's data (unlike functions, no RPC
  // round-trip needed to look it up — see ParameterNodeData).
  const handleOpenParameterSource = useCallback(() => {
    const { paramLabel, paramSourceFile, paramSourceLine } = contextMenu ?? {}
    setContextMenu(null)
    if (!paramLabel || !paramSourceFile) return
    if (isVSCodeMode) {
      callBackend('reveal_in_editor', { file: paramSourceFile, line: paramSourceLine })
        .catch(err => void showMessage(`Failed to open source: ${(err as Error).message}`))
    } else {
      setSourceLoc({ name: paramLabel, file: paramSourceFile, line: paramSourceLine ?? 0 })
    }
  }, [contextMenu])

  // Insert a generic input/output node on this submodule's canvas: left of
  // what's there for an input, right for an output. The backend refuses a
  // duplicate name or a canvas nothing can place (scope_service.check_new_port).
  const handleInsertPort = useCallback(() => {
    if (!portDraft) return
    const label = portDraft.name.trim()
    if (!label) return
    const all = getNodes()
    const xs = all.map(n => n.position.x)
    const isInput = portDraft.nodeType === 'inputPortNode'
    const x = xs.length === 0 ? 0 : isInput ? Math.min(...xs) - 220 : Math.max(...xs) + 220
    // Height is the port's order: a new port goes below its direction's others.
    const ys = all.filter(n => n.type === portDraft.nodeType).map(n => n.position.y)
    const y = ys.length === 0 ? 0 : Math.max(...ys) + 100
    callBackend('put_layout', {
      node_id: `${portDraft.nodeType}__${label}__${Math.random().toString(36).slice(2, 10)}`,
      x,
      y,
      node_type: portDraft.nodeType,
      label,
      pipeline_id: currentScope,
    })
      .then(res => {
        const r = res as { ok?: boolean; error?: string } | undefined
        if (r && r.ok === false) {
          setPortDraft(d => d && { ...d, error: r.error ?? 'Could not add the port.' })
          return
        }
        setPortDraft(null)
        bumpGraph()
      })
      .catch(err => setPortDraft(d => d && { ...d, error: (err as Error).message }))
  }, [portDraft, getNodes, currentScope, bumpGraph])

  const onDragOver = useCallback((e: React.DragEvent) => {
    e.preventDefault()
    e.dataTransfer.dropEffect = 'move'
  }, [])

  const onDrop = useCallback(async (e: React.DragEvent) => {
    e.preventDefault()

    // Pipeline dragged from the sidebar → place a pipeline USE in this scope.
    const rawPipeline = e.dataTransfer.getData('application/scistack-pipeline')
    if (rawPipeline) {
      const { pipeline_id, name, library } = JSON.parse(rawPipeline) as {
        pipeline_id: string; name: string; library?: string
      }
      const position = screenToFlowPosition({ x: e.clientX, y: e.clientY })
      // A LIBRARY pipeline is written in the library's own schema: place it
      // through the key map the backend suggests (scidb.project.schema_map.KeyMap,
      // the Stage 6 owner), stored as the placement's binding.
      const bindingFor = async (): Promise<Record<string, unknown> | null> => {
        if (!library) return null
        const s = await callBackend('library_placement_check', { pipeline_id }) as {
          key_map: Record<string, string>; unmapped: string[]; library_keys: string[] | null
          missing_parameters: { name: string }[]; missing_path_inputs: { name: string }[]
        }
        if (s.unmapped.length > 0 && !(await askConfirm(
          `'${name}' (library ${library}) iterates over ${s.unmapped.join(', ')}, which `
          + `your schema does not have. Place it anyway?`
        ))) throw new Error('cancelled')
        // Parameters / PathInputs resolve by name in THIS project: offer to
        // declare the missing ones from the library's defaults.
        const missing = [...s.missing_parameters, ...s.missing_path_inputs].map(m => m.name)
        if (missing.length > 0 && (await askConfirm(
          `'${name}' uses ${missing.join(', ')}, which this project does not declare. `
          + `Declare them now from the library's defaults? (You can edit them afterwards; `
          + `a PathInput's folder is yours to set.)`
        ))) {
          await callBackend('declare_library_requirements', { pipeline_id, names: null })
        }
        return Object.keys(s.key_map).length > 0 ? { key_map: s.key_map } : null
      }
      bindingFor()
        .then(binding => callBackend('add_pipeline_use', {
          parent_pipeline_id: currentScope,
          child_pipeline_id: pipeline_id,
          binding,
          x: position.x,
          y: position.y,
        }))
        .then(res => {
          const { use_id } = res as { use_id: string }
          pendingCenterRef.current.set(use_id, position)
          bumpGraph()
        })
        .catch(err => {
          if ((err as Error).message === 'cancelled') return
          void showMessage(`Could not place pipeline '${name}': ${(err as Error).message}`)
        })
      return
    }

    const raw = e.dataTransfer.getData('application/scistack-node')
    if (!raw) return
    const parsed = JSON.parse(raw) as { nodeType: string; label: string }
    const { nodeType } = parsed
    let { label } = parsed

    // A Merge is named when it is placed: the name is its identity in history
    // (docs/claude/merge-node.md). The backend refuses a taken name.
    if (nodeType === 'mergeNode') {
      const name = (await askText('Name this Merge (it identifies the joined table in history):', 'merged'))?.trim()
      if (!name) return
      if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
        void showMessage(`'${name}' is not a valid Merge name: use letters, digits and _ (it becomes name="${name}" in code).`)
        return
      }
      label = name
    }

    // A PathInput's name is its identity: one node per PathInput per canvas.
    // The backend refuses too (layout_service.put_layout); this only saves
    // the flash of a node that is about to be taken away.
    if (
      nodeType === 'pathInputNode' &&
      getNodes().some(n => n.type === 'pathInputNode' && (n.data as { label?: string })?.label === label)
    ) {
      void showMessage(`PathInput '${label}' is already on this canvas. Wire the existing node, or declare a new PathInput with its own name.`)
      return
    }

    const position = screenToFlowPosition({ x: e.clientX, y: e.clientY })
    const prefix = nodeType === 'functionNode' ? 'fn' : nodeType === 'parameterNode' ? 'param' : nodeType === 'pathInputNode' ? 'pathInput' : nodeType === 'mergeNode' ? 'merge' : 'var'
    const nodeId = `${prefix}__${label}__${Math.random().toString(36).slice(2, 8)}`
    pendingCenterRef.current.set(nodeId, position)

    const buildFnData = async () => {
      if (nodeType !== 'functionNode' && nodeType !== 'glueNode') return { run_state: 'red' as const }
      try {
        const info = await callBackend('get_function_params', { name: label }) as {
          params: string[]
          // graph_builder.port_visibility with nothing fed: the ports the
          // refetched node will draw, so the drop doesn't redraw them.
          input_ports?: string[]
          optional_ports?: OptionalPort[]
          output_names?: string[]
          language?: string
          endpoint_kind?: 'plot' | 'stat' | null
        }
        // A glue node draws every parameter. It needs them now: a line drawn
        // before the refetch (50 s on a large project) must name its argument.
        if (nodeType === 'glueNode') {
          return { input_params: Object.fromEntries(info.params.map(p => [p, ''])), language: info.language }
        }
        const input_ports = info.input_ports ?? info.params
        const input_params: Record<string, string> = {}
        for (const p of input_ports) input_params[p] = ''
        const output_types = info.output_names ?? []
        const extra: Record<string, unknown> = {}
        if (info.language === 'matlab') extra.language = 'matlab'
        // Endpoint badge/Show button must appear on the freshly dropped
        // node, before any run creates DB history.
        if (info.endpoint_kind) extra.endpoint_kind = info.endpoint_kind
        return { input_params, input_ports: [...input_ports], optional_ports: info.optional_ports ?? [], output_types, constant_params: [] as string[], run_state: 'red' as const, ...extra }
      } catch {
        return { run_state: 'red' as const }
      }
    }

    buildFnData().then(fnExtra => {
      refreshLog.current.addPending(nodeId, 'node', performance.now(), nodeMatchKey(nodeType, label))
      setNodes(prev => {
        // put_layout broadcasts dag_updated, so the refetched graph may
        // already contain this node — never append a duplicate id.
        if (prev.some(n => n.id === nodeId)) return prev
        const newNode: Node = {
          id: nodeId,
          type: nodeType,
          position,
          data: {
            label,
            ...(nodeType === 'variableNode' ? { total_records: 0, run_state: 'red' } : {}),
            ...(nodeType === 'functionNode' || nodeType === 'glueNode' ? fnExtra : {}),
            ...(nodeType === 'parameterNode' ? { values: [], source_kind: 'constant' } : {}),
            ...(nodeType === 'pathInputNode' ? { template: '', root_folder: null, aliases: {}, key_regex: {}, alternate_templates: [] } : {}),
            ...(nodeType === 'mergeNode' ? { how: 'exact', constituents: [], conflict: false, hows: [] } : {}),
          },
        }
        return [...prev, newNode]
      })
    })

    // Persist so it survives a DAG refresh — created IN the current scope.
    // Kept so the re-center write above can chain off it (see pendingCreateRef).
    const change = newChange(`add ${label}`)
    pendingChangeRef.current.set(nodeId, change)
    const create = callBackend(
      'put_layout',
      { node_id: nodeId, x: position.x, y: position.y, node_type: nodeType, label, pipeline_id: currentScope },
      { change },
    )
    // A node that is never measured never gets its re-center, so nothing
    // would attach a rejection handler to this promise.
    create.catch(() => {})
    // The backend is the authority on "already on this canvas" (a node the
    // local list did not show yet): take the optimistic node back and say why.
    create
      .then(res => {
        const r = res as { ok?: boolean; error?: string } | undefined
        if (r && r.ok === false) {
          refreshLog.current.forget(nodeId)
          setNodes(prev => prev.filter(n => n.id !== nodeId))
          void showMessage(r.error ?? `Could not place '${label}'.`)
        } else {
          refreshLog.current.confirm(nodeId, performance.now())
        }
      })
      .catch(() => refreshLog.current.forget(nodeId))
    pendingCreateRef.current.set(nodeId, create)
  }, [screenToFlowPosition, getNodes, setNodes, currentScope, bumpGraph])

  const onNodeDragStop = useCallback((_: unknown, node: Node) => {
    callBackend('put_layout', { node_id: node.id, x: node.position.x, y: node.position.y, pipeline_id: currentScope })
  }, [currentScope])

  const onNodesDelete = useCallback((deleted: Node[]) => {
    for (const node of deleted) {
      // A refresh that started before this delete must not redraw the node (#23).
      refreshLog.current.addRemoval(node.id, 'node', performance.now())
      const removed = () => refreshLog.current.confirmRemoval(node.id, performance.now())
      if (node.type === 'pipelineNode') {
        // Pipeline nodes are use edges — removing one deletes the use row
        // (and its layout positions) but never the child pipeline itself.
        callBackend('remove_pipeline_use', { use_id: node.id })
          .then(removed)
          .catch(err => {
            refreshLog.current.forgetRemoval(node.id)
            void showMessage(`Could not remove pipeline node: ${(err as Error).message}`)
            bumpGraph()  // restore the node — the delete did not happen
          })
      } else {
        callBackend('delete_layout', { node_id: node.id })
          .then(removed)
          .catch(() => refreshLog.current.forgetRemoval(node.id))
      }
    }
  }, [bumpGraph])

  // Would connecting source -> target close a cycle in the graph currently
  // on screen (DB-derived + manual edges)? BFS forward from target — if
  // source is reachable, target already leads back to source.
  const wouldCreateCycle = useCallback((source: string, target: string) => {
    if (source === target) return true
    const adjacency = new Map<string, string[]>()
    for (const e of edges) {
      if (!e.source || !e.target) continue
      if (!adjacency.has(e.source)) adjacency.set(e.source, [])
      adjacency.get(e.source)!.push(e.target)
    }
    const seen = new Set([target])
    const queue = [target]
    while (queue.length) {
      const current = queue.shift() as string
      if (current === source) return true
      for (const next of adjacency.get(current) ?? []) {
        if (!seen.has(next)) {
          seen.add(next)
          queue.push(next)
        }
      }
    }
    return false
  }, [edges])

  // Instant client-side guard — rejects the drag before onConnect fires, no
  // backend round trip. The backend re-checks authoritatively (defense in
  // depth) since it also knows about edges outside the current scope view.
  const isValidConnection = useCallback((connection: Connection | Edge) => {
    const { source, target } = connection
    if (!source || !target) return false
    if (wouldCreateCycle(source, target)) {
      console.warn('[PipelineDAG] rejected connection that would create a cycle', { source, target })
      return false
    }
    return true
  }, [wouldCreateCycle])

  const onConnect = useCallback((connection: Connection) => {
    const edgeId = `manual__${Math.random().toString(36).slice(2, 8)}`
    const edge: Edge = {
      ...connection,
      id: edgeId,
      data: { manual: true },
    }
    refreshLog.current.addPending(
      edgeId, 'edge', performance.now(),
      edgeMatchKey(connection.source, connection.target, connection.targetHandle),
    )
    setEdges(prev => addEdge(edge, prev))
    callBackend('put_edge', {
      edge_id: edgeId,
      source: connection.source,
      target: connection.target,
      source_handle: connection.sourceHandle ?? null,
      target_handle: connection.targetHandle ?? null,
    }).then(() => {
      refreshLog.current.confirm(edgeId, performance.now())
    }).catch(err => {
      refreshLog.current.forget(edgeId)
      void showMessage(`Could not create connection: ${(err as Error).message}`)
      setEdges(prev => prev.filter(e => e.id !== edgeId))
    })
  }, [setEdges])

  // A connection dropped on a function node's "+ argument" control (not on a
  // handle): ask which argument it feeds, then connect to that one. The
  // chosen argument has no port yet, so no optimistic edge — put_edge
  // broadcasts dag_updated and the refetch draws the port and the edge.
  const [argDrop, setArgDrop] = useState<
    { target: string; source: string; sourceHandle: string | null; x: number; y: number; ports: OptionalPort[] } | null
  >(null)
  const onConnectEnd = useCallback((event: MouseEvent | TouchEvent, state: FinalConnectionState) => {
    if (state.isValid || !state.fromNode || state.fromHandle?.type !== 'source') return
    const point = 'changedTouches' in event ? event.changedTouches[0] : event
    const el = document.elementFromPoint(point.clientX, point.clientY)
    const target = el?.closest(`[${OPTIONAL_ARGS_ATTR}]`)?.getAttribute(OPTIONAL_ARGS_ATTR)
    if (!target || target === state.fromNode.id) return
    const node = getNodes().find(n => n.id === target)
    const ports = node ? optionalPorts(node.data as { optional_ports?: OptionalPort[] }) : []
    console.debug('[PipelineDAG] connection dropped on + argument', {
      source: state.fromNode.id, sourceHandle: state.fromHandle?.id, target, optional: ports.length,
    })
    if (ports.length === 0) return
    if (wouldCreateCycle(state.fromNode.id, target)) {
      console.warn('[PipelineDAG] rejected + argument connection that would create a cycle', { source: state.fromNode.id, target })
      return
    }
    // Picker coordinates are relative to the canvas wrapper, like the context menu.
    const bounds = wrapperRef.current?.getBoundingClientRect()
    setArgDrop({
      target,
      source: state.fromNode.id,
      sourceHandle: state.fromHandle?.id ?? null,
      x: point.clientX - (bounds?.left ?? 0),
      y: point.clientY - (bounds?.top ?? 0),
      ports,
    })
  }, [getNodes, wouldCreateCycle])

  const connectToArgument = useCallback((argument: string) => {
    if (!argDrop) return
    const edgeId = `manual__${Math.random().toString(36).slice(2, 8)}`
    const targetHandle = `in__${argument}`
    setArgDrop(null)
    console.debug('[PipelineDAG] + argument connect', { ...argDrop, ports: undefined, targetHandle })
    callBackend('put_edge', {
      edge_id: edgeId,
      source: argDrop.source,
      target: argDrop.target,
      source_handle: argDrop.sourceHandle,
      target_handle: targetHandle,
    }).catch(err => void showMessage(`Could not create connection: ${(err as Error).message}`))
  }, [argDrop])

  const onEdgesChange = useCallback((changes: EdgeChange[]) => {
    for (const change of changes) {
      if (change.type !== 'remove') continue
      // Manual edges hard-delete; DB-derived edges are hidden (never
      // deleted — build_edges excludes them on every rebuild until
      // reconnected or restored). Backend decides which based on the id
      // prefix; the frontend just forwards the removed edge's endpoints so
      // a hidden DB-derived edge keeps a readable record of its endpoints.
      const removed = edges.find(e => e.id === change.id)
      const edgeId = change.id
      refreshLog.current.addRemoval(edgeId, 'edge', performance.now())
      callBackend('delete_edge', {
        edge_id: edgeId,
        source: removed?.source,
        target: removed?.target,
        source_handle: removed?.sourceHandle ?? null,
        target_handle: removed?.targetHandle ?? null,
      }).then(() => {
        refreshLog.current.confirmRemoval(edgeId, performance.now())
      }).catch(err => {
        refreshLog.current.forgetRemoval(edgeId)
        void showMessage(`Could not delete edge: ${(err as Error).message}`)
        bumpGraph()  // restore the edge — the delete did not happen
      })
    }
    onEdgesChangeBase(changes)
  }, [onEdgesChangeBase, edges, bumpGraph])

  return (
    <ExpectationBadgesProvider value={badgeContext}>
    <div
      ref={wrapperRef}
      style={{ width: '100%', height: '100%', position: 'relative' }}
      onDragOver={onDragOver}
      onDrop={onDrop}
      onMouseMove={e => { lastMousePosRef.current = { x: e.clientX, y: e.clientY } }}
    >
      {/* React Flow's default selected-edge color (--xy-edge-stroke-selected-default:
          #555) is a dark gray meant for a light canvas — on this app's dark navy
          background it's nearly invisible, so a click-to-select gives no visible
          feedback. The node and edge highlights come from nodeSelection.ts;
          deselecting (clicking the pane, or Escape) removes the .selected class
          automatically, so the highlight already disappears for free. */}
      <style>{`
        .react-flow__edge-path {
          stroke: #6b6b8f;
        }
        .react-flow__edge:hover .react-flow__edge-path {
          stroke: #9d92f5;
        }
        ${SELECTION_CSS}
      `}</style>
      <ReactFlow
        minZoom={0.1}
        nodes={nodes}
        edges={edges}
        onNodesChange={onNodesChange}
        onEdgesChange={onEdgesChange}
        onNodeDragStop={onNodeDragStop}
        onNodesDelete={onNodesDelete}
        onConnect={onConnect}
        onConnectEnd={onConnectEnd}
        isValidConnection={isValidConnection}
        onNodeClick={onNodeClick}
        onNodeDoubleClick={onNodeDoubleClick}
        onNodeContextMenu={onNodeContextMenu}
        onPaneClick={onPaneClick}
        onSelectionChange={onSelectionChange}
        nodeTypes={nodeTypes}
      >
        <Background />
        <Controls />
        <Panel position="top-center">
          <div style={styles.undoPanel}>
            <UndoButtons stack={pageUndo} />
            <label
              style={styles.historyToggle}
              title={
                'The canvas shows the live database. Turn this on to also list, ' +
                'on each function node, the runs whose data was deleted, cleared ' +
                'or replaced by a later run. They stay in the database either way.'
              }
            >
              <input
                type="checkbox"
                checked={showHistory}
                onChange={e => {
                  const on = e.target.checked
                  showHistoryRef.current = on
                  setShowHistory(on)
                  console.info('[canvas] show history', { on, scope: currentScope })
                  fetchPipeline(`history_toggle:${on ? 'on' : 'off'}`)
                }}
              />
              Show history
            </label>
          </div>
        </Panel>
        {(selectedIds.length > 0 || clipboard) && (
          <Panel position="top-right">
            <div style={styles.clipboardPanel}>
              {selectedIds.length > 0 && (
                <button style={styles.clipboardBtn} onClick={handleCopy} type="button" title="Cmd/Ctrl+C">
                  ⧉ Copy {selectedIds.length}
                </button>
              )}
              {clipboard && (
                <button style={styles.clipboardBtn} onClick={handlePaste} disabled={pasting} type="button" title="Cmd/Ctrl+V — pastes at the cursor">
                  {pasting ? `📋 Pasting ${clipboard.nodeIds.length}…` : `📋 Paste ${clipboard.nodeIds.length}`}
                </button>
              )}
            </div>
          </Panel>
        )}
        {selectedIds.length > 1 && (
          <Panel position="top-left">
            <div style={styles.extractPanel}>
              {!extractDraft.open ? (
                <button
                  style={styles.extractBtn}
                  onClick={() => setExtractDraft({ open: true, name: '', error: '' })}
                  type="button"
                >
                  ⧉ Extract {selectedIds.length} nodes to submodule
                </button>
              ) : (
                <div style={styles.extractForm}>
                  <input
                    style={styles.extractInput}
                    autoFocus
                    value={extractDraft.name}
                    placeholder="submodule name…"
                    onChange={e => setExtractDraft(d => ({ ...d, name: e.target.value, error: '' }))}
                    onKeyDown={e => {
                      if (e.key === 'Enter') handleExtract()
                      if (e.key === 'Escape') setExtractDraft({ open: false, name: '', error: '' })
                    }}
                  />
                  <button style={styles.extractBtn} onClick={handleExtract} type="button">
                    Extract
                  </button>
                </div>
              )}
              {extractDraft.error && <div style={styles.extractError}>{extractDraft.error}</div>}
            </div>
          </Panel>
        )}
        {acceptsPorts && selectedIds.length <= 1 && (
          <Panel position="top-left">
            <div style={styles.extractPanel}>
              {!portDraft ? (
                <div style={styles.extractForm}>
                  <button style={styles.extractBtn} type="button" onClick={() => setPortDraft({ nodeType: 'inputPortNode', name: '', error: '' })}>
                    ⇥ Add input port
                  </button>
                  <button style={styles.extractBtn} type="button" onClick={() => setPortDraft({ nodeType: 'outputPortNode', name: '', error: '' })}>
                    Add output port ⇥
                  </button>
                </div>
              ) : (
                <div style={styles.extractForm}>
                  <input
                    style={styles.extractInput}
                    autoFocus
                    value={portDraft.name}
                    placeholder={portDraft.nodeType === 'inputPortNode' ? 'input port name…' : 'output port name…'}
                    onChange={e => setPortDraft(d => d && { ...d, name: e.target.value, error: '' })}
                    onKeyDown={e => {
                      if (e.key === 'Enter') handleInsertPort()
                      if (e.key === 'Escape') setPortDraft(null)
                    }}
                  />
                  <button style={styles.extractBtn} onClick={handleInsertPort} type="button">
                    Add
                  </button>
                </div>
              )}
              {portDraft?.error && <div style={styles.extractError}>{portDraft.error}</div>}
            </div>
          </Panel>
        )}
        <Panel position="bottom-left">
          <RunsDock />
        </Panel>
      </ReactFlow>
      {argDrop && (
        <OptionalArgumentPicker
          ports={argDrop.ports}
          title="Connect to which argument?"
          onChoose={connectToArgument}
          onClose={() => setArgDrop(null)}
          style={{ position: 'absolute', left: argDrop.x, top: argDrop.y, zIndex: 1000 }}
        />
      )}
      {contextMenu && contextMenu.nodeType === 'pipelineNode' && (
        <div style={{ ...styles.contextMenu, left: contextMenu.x, top: contextMenu.y }}>
          <button
            style={styles.contextMenuItem}
            title="Every step inside, how it stands, and each record that comes out"
            onClick={() => {
              openSubmodule({ ref: contextMenu.useId!, name: contextMenu.useLabel ?? '' }, 'menu')
              setContextMenu(null)
            }}
            type="button"
          >
            📋 Step view…
          </button>
        </div>
      )}
      {contextMenu && contextMenu.nodeType === 'functionNode' && (
        <div style={{ ...styles.contextMenu, left: contextMenu.x, top: contextMenu.y }}>
          {/* Run and Try side by side: the same step, with or without saving. */}
          <button
            style={styles.contextMenuItem}
            onClick={handleRunUntilHere}
            type="button"
            title="Run this step and everything it needs, saving the results"
          >
            ▶ Run until here
          </button>
          <button
            style={styles.contextMenuItem}
            title="Run this one function at locations you pick, saving nothing (not even a run record)"
            onClick={() => {
              const node = getNodes().find(n => n.id === contextMenu.fnNodeId)
              const d = (node?.data ?? {}) as { schemaLevel?: string[] | null; runOptions?: Record<string, unknown> | null; language?: string }
              if (contextMenu.fnNodeId && contextMenu.fnLabel) {
                setTryTarget({
                  nodeId: contextMenu.fnNodeId,
                  functionName: contextMenu.fnLabel,
                  outputs: contextMenu.fnOutputs ?? [],
                  schemaLevel: d.schemaLevel ?? null,
                  runOptions: d.runOptions ?? null,
                  language: d.language,
                })
              }
              setContextMenu(null)
            }}
            type="button"
          >
            🧪 Try on… (saves nothing)
          </button>
          <div style={styles.contextMenuDivider} />
          <button
            style={styles.contextMenuItem}
            title="What this step's last run did, and where its inputs and outputs stand now"
            onClick={() => {
              openStep({ functionName: contextMenu.fnLabel!, nodeId: contextMenu.fnNodeId ?? null }, 'menu')
              setContextMenu(null)
            }}
            type="button"
          >
            📋 Step view…
          </button>
          <button
            style={styles.contextMenuItem}
            title="Every location of this step's outputs, with what is there and why"
            onClick={() => {
              openDataView({ variables: contextMenu.fnOutputs ?? null, functionName: contextMenu.fnLabel ?? null })
              setContextMenu(null)
            }}
            type="button"
          >
            ▦ Data view
          </button>
          <button
            style={styles.contextMenuItem}
            onClick={handleRefreshFunctionSource}
            type="button"
            title="Re-read only this node's file, after editing it outside the GUI. Much faster than Refresh Code."
          >
            🔄 Refresh from file
          </button>
          {contextMenu.fnLabel?.startsWith('plot_') && contextMenu.fnNodeId && (
            <button
              style={styles.contextMenuItem}
              onClick={() => {
                openPlotNode(contextMenu.fnNodeId!, contextMenu.fnLabel!)
                setContextMenu(null)
              }}
              type="button"
            >
              📈 Open in Plot Studio
            </button>
          )}
          {contextMenu.fnLabel?.startsWith('stat_') && (
            <button
              style={styles.contextMenuItem}
              disabled={!isVSCodeMode}
              title={isVSCodeMode ? 'Open the settings this stat_ step was generated with' : 'StatStudio opens in its own VS Code tab'}
              onClick={() => {
                openStats({ statNode: contextMenu.fnLabel!, variable: contextMenu.fnLabel! }, 'stat-node')
                setContextMenu(null)
              }}
              type="button"
            >
              📊 Open in Stat Studio
            </button>
          )}
        </div>
      )}
      {contextMenu && contextMenu.nodeType === 'variableNode' && (() => {
        const varType = contextMenu.varType ?? ''
        if (!varType) return null
        if (contextMenu.origins) {
          return (
            <div style={{ ...styles.contextMenu, left: contextMenu.x, top: contextMenu.y }} data-testid="origin-choices">
              <div style={{ ...styles.contextMenuItem, cursor: 'default', opacity: 0.7 }}>{varType} is made in:</div>
              {contextMenu.origins.map(o => (
                <button
                  key={`${o.path.map(c => c.pipeline_id).join('/')}:${o.node_id}`}
                  style={styles.contextMenuItem}
                  type="button"
                  onClick={() => { setContextMenu(null); openPath(o.path, o.node_id, 'show origin') }}
                >
                  {o.path.map(c => c.name).join(' ▸ ')} ▸ <b>{o.function}</b>
                </button>
              ))}
            </div>
          )
        }
        return (
          <div style={{ ...styles.contextMenu, left: contextMenu.x, top: contextMenu.y }}>
            <button
              style={styles.contextMenuItem}
              onClick={() => { openPlot(varType); setContextMenu(null) }}
              type="button"
            >
              📈 Plot
            </button>
            <button
              style={styles.contextMenuItem}
              disabled={!isVSCodeMode}
              title={isVSCodeMode ? 'Descriptive statistics and tests for this variable' : 'StatStudio opens in its own VS Code tab'}
              onClick={() => { openStats({ variable: varType }, 'variable-menu'); setContextMenu(null) }}
              type="button"
            >
              📊 Statistics
            </button>
            <button
              style={styles.contextMenuItem}
              onClick={() => { openDataView({ variables: [varType] }); setContextMenu(null) }}
              data-testid="menu-data-view"
              type="button"
              title="Every location of this variable: present, outdated, failed, missing input, new, not run or excluded, and why"
            >
              ▦ Data view
            </button>
            <button
              style={styles.contextMenuItem}
              onClick={() => showOrigin(varType)}
              data-testid="menu-show-origin"
              type="button"
              title="Go to the step that makes this variable, on whichever pipeline it is. Back (◂, left of the tabs) returns here."
            >
              ◎ Show origin
            </button>
            {SHOW_LEGACY_DATA_ENTRIES && (
              <button
                style={styles.contextMenuItem}
                onClick={() => { setLocationTarget(varType); setContextMenu(null) }}
                type="button"
              >
                🗂 View Schema Locations
              </button>
            )}
            {SHOW_EXPECTED_LOCATIONS && (
              <button
                style={styles.contextMenuItem}
                onClick={() => { setExpectedTarget({ variable: varType, filter: null }); setContextMenu(null) }}
                data-testid="menu-expected-locations"
                type="button"
                title="Which locations this variable should have, and whether each is present, missing unexpectedly, present unexpectedly, missing as expected or excluded, with why (`scidb expected <name>`)"
              >
                ✅ Expected locations…
              </button>
            )}
            <button
              style={styles.contextMenuItem}
              onClick={() => { setVariantsTarget(varType); setContextMenu(null) }}
              type="button"
              title="Every variant of this variable: what defines each (the whole upstream pipeline and its locations), which is current, and Make current / Delete (`scidb variants <name> --cards`)"
            >
              🧬 Variants…
            </button>
          </div>
        )
      })()}
      {plotTarget && (
        <PlotNodeGate plotNode={plotTarget.plotNode ?? null} onClose={() => setPlotTarget(null)}>
          <PlotStudio
            variable={plotTarget.variable}
            csvPath={plotTarget.csvPath}
            initialLocation={plotTarget.location}
            initialFigure={plotTarget.figureAt}
            plotNode={plotTarget.plotNode}
            onClose={() => setPlotTarget(null)}
          />
        </PlotNodeGate>
      )}

      {/* Integrity first, plot second. The canvas has no spec open, so the
          picker arrives WITHOUT `onChange` — no checkboxes, because there is no
          figure yet to add a location to — and describes the variant a panel
          would open on (`default_selection`, resolved server-side, so the two
          entry points cannot disagree). Clicking a row opens the Plot panel
          already showing that location. */}
      {locationTarget && (
        <SchemaLocationPicker
          variable={locationTarget}
          onPick={path => { openPlot(locationTarget, path, 'location'); setLocationTarget(null) }}
          onClose={() => setLocationTarget(null)}
        />
      )}
      {contextMenu && contextMenu.nodeType === 'glueNode' && (
        <div style={{ ...styles.contextMenu, left: contextMenu.x, top: contextMenu.y }}>
          {(contextMenu.glueConsumers ?? []).length === 0 && (
            <div style={styles.contextMenuItem}>This glue feeds no function yet, so there is nothing to test.</div>
          )}
          {(contextMenu.glueConsumers ?? []).map(c => (
            <button
              key={c.nodeId}
              style={styles.contextMenuItem}
              title="Run this glue on every location, in Python, where breakpoints stop. The function it feeds is not run, and nothing is saved."
              onClick={() => {
                setTryTarget({
                  nodeId: c.nodeId,
                  functionName: c.functionName,
                  outputs: c.outputs,
                  schemaLevel: c.schemaLevel ?? null,
                  runOptions: c.runOptions ?? null,
                  language: c.language,
                  glueName: contextMenu.glueLabel,
                })
                setContextMenu(null)
              }}
              type="button"
            >
              🧪 Test glue{(contextMenu.glueConsumers ?? []).length > 1 ? ` into ${c.functionName}` : ''} (saves nothing)
            </button>
          ))}
          <button
            style={styles.contextMenuItem}
            onClick={handleRefreshFunctionSource}
            type="button"
            title="Re-read only this node's file, after editing it outside the GUI. Much faster than Refresh Code."
          >
            🔄 Refresh from file
          </button>
        </div>
      )}
      {contextMenu && contextMenu.nodeType === 'parameterNode' && contextMenu.paramSourceFile && (
        <div style={{ ...styles.contextMenu, left: contextMenu.x, top: contextMenu.y }}>
          {contextMenu.paramDeclaredInEntitiesFile && (
            <button style={styles.contextMenuItem} onClick={handleRefreshParameterSource} type="button">
              🔄 Refresh from file
            </button>
          )}
          <button style={styles.contextMenuItem} onClick={handleOpenParameterSource} type="button">
            📝 Open source ({formatLocation({ file: contextMenu.paramSourceFile, line: contextMenu.paramSourceLine ?? null })})
          </button>
        </div>
      )}
      {graphWarnings.length > 0 && (
        <GraphWarningDialog
          warnings={graphWarnings}
          onDismiss={() => {
            for (const w of graphWarnings) dismissedWarnings.current.add(w.signature)
            storeDismissed(dismissedWarnings.current)
            setGraphWarnings([])
          }}
        />
      )}
      {variantsTarget && (
        <VariantsPopup
          variable={variantsTarget}
          onClose={() => setVariantsTarget(null)}
        />
      )}
      {previewTarget && (
        <DataPreviewPopup target={previewTarget} onClose={() => setPreviewTarget(null)} />
      )}
      {expectedTarget && (
        <ExpectedLocationsPopup
          variable={expectedTarget.variable}
          initialFilter={expectedTarget.filter}
          onClose={() => setExpectedTarget(null)}
        />
      )}
      {sourceLoc && (
        <SourceLocationDialog location={sourceLoc} onClose={() => setSourceLoc(null)} />
      )}
      {tryTarget && <TryPopup target={tryTarget} onClose={() => setTryTarget(null)} />}
    </div>
    </ExpectationBadgesProvider>
  )
}

/**
 * The §7b popup: "two nodes are wired identically".
 *
 * A dialog rather than a log line because the state is almost certainly
 * unintended (two nodes computing the same thing) and because it is
 * recoverable — rewire one and it resolves itself. Nothing is merged: a
 * silent collapse of two nodes a person created is a worse failure than a
 * message they can act on. "Got it" is remembered per notice, also after a
 * reload (dismissedNotices.ts); a notice about something else still opens.
 */
function GraphWarningDialog({
  warnings,
  onDismiss,
}: {
  warnings: GraphWarning[]
  onDismiss: () => void
}) {
  return (
    <div style={warningStyles.overlay} onClick={onDismiss}>
      <div style={warningStyles.dialog} onClick={e => e.stopPropagation()}>
        <div style={warningStyles.title}>
          {warnings.every(w => w.kind === 'adopted')
            ? 'Added from recorded runs'
            : warnings.every(w => w.kind === 'stale_settings')
              ? 'Saved settings no longer apply'
              : warnings.length === 1
              ? 'Two nodes are wired the same'
              : 'Nodes are wired the same'}
        </div>
        {warnings.map(w => (
          <div key={w.signature} style={warningStyles.item}>
            <div>{w.message}</div>
            {w.others && w.others.length > 0 && (
              <div style={warningStyles.ids}>
                runs go to <code>{w.chosen}</code>; also wired the same:{' '}
                {w.others.map(id => (
                  <code key={id} style={warningStyles.other}>
                    {id}
                  </code>
                ))}
              </div>
            )}
          </div>
        ))}
        <div style={warningStyles.footer}>
          <button type="button" style={warningStyles.button} onClick={onDismiss}>
            Got it
          </button>
        </div>
      </div>
    </div>
  )
}

const warningStyles: Record<string, React.CSSProperties> = {
  overlay: {
    position: 'fixed', inset: 0, background: 'rgba(0,0,0,0.55)',
    display: 'flex', alignItems: 'center', justifyContent: 'center', zIndex: 2000,
  },
  dialog: {
    background: '#1a1a2e', color: '#ddd', border: '1px solid #e0b050',
    borderRadius: 6, padding: '16px 20px', width: 'min(560px, 88vw)',
    boxShadow: '0 8px 32px rgba(0,0,0,0.5)',
  },
  title: { fontSize: 14, fontWeight: 600, color: '#e0b050', marginBottom: 10 },
  item: { fontSize: 12, lineHeight: 1.55, marginBottom: 10 },
  ids: { fontSize: 11, color: '#9a9ab0', marginTop: 4 },
  other: { marginRight: 6 },
  footer: { display: 'flex', justifyContent: 'flex-end' },
  button: {
    padding: '5px 14px', background: '#2a2a4a', color: '#ccc',
    border: '1px solid #3a3a5a', borderRadius: 4, cursor: 'pointer', fontSize: 12,
  },
}

const styles: Record<string, React.CSSProperties> = {
  extractPanel: {
    padding: '4px 8px',
    background: '#1a1a2e',
    border: '1px solid #a21caf',
    borderRadius: 6,
    userSelect: 'none',
  },
  undoPanel: {
    padding: '4px 8px',
    background: '#1a1a2e',
    border: '1px solid #334155',
    borderRadius: 6,
    color: '#e2e8f0',
    userSelect: 'none',
    display: 'flex',
    alignItems: 'center',
    gap: 10,
  },
  historyToggle: {
    display: 'flex',
    alignItems: 'center',
    gap: 4,
    fontSize: 12,
    color: '#94a3b8',
    cursor: 'pointer',
    whiteSpace: 'nowrap',
  },
  clipboardPanel: {
    display: 'flex',
    gap: 4,
    padding: '4px 8px',
    background: '#1a1a2e',
    border: '1px solid #2563eb',
    borderRadius: 6,
    // This floating panel sits on top of the canvas, unlike React Flow's
    // own pane (which disables text selection so shift-drag box-select
    // works cleanly) — without this, a shift-drag gesture starting on or
    // crossing the panel also drags out a native browser text selection
    // alongside React Flow's own selection rectangle.
    userSelect: 'none',
  },
  clipboardBtn: {
    padding: '4px 10px',
    background: '#2563eb',
    color: '#fff',
    border: 'none',
    borderRadius: 4,
    cursor: 'pointer',
    fontWeight: 600,
    fontSize: 12,
    whiteSpace: 'nowrap',
  },
  extractForm: {
    display: 'flex',
    gap: 4,
  },
  extractInput: {
    background: '#0f0f1e',
    border: '1px solid #a21caf',
    borderRadius: 3,
    color: '#ccc',
    fontSize: 12,
    fontFamily: 'monospace',
    padding: '4px 6px',
    outline: 'none',
  },
  extractBtn: {
    padding: '4px 10px',
    background: '#a21caf',
    color: '#fff',
    border: 'none',
    borderRadius: 4,
    cursor: 'pointer',
    fontWeight: 600,
    fontSize: 12,
    whiteSpace: 'nowrap',
  },
  extractError: {
    marginTop: 4,
    fontSize: 11,
    color: '#f87171',
    maxWidth: 240,
    whiteSpace: 'pre-wrap',
  },
  contextMenu: {
    position: 'absolute',
    zIndex: 1000,
    background: '#1a1a2e',
    border: '1px solid #3a3a5a',
    borderRadius: 4,
    boxShadow: '0 4px 12px rgba(0,0,0,0.4)',
    overflow: 'hidden',
  },
  contextMenuItem: {
    display: 'block',
    width: '100%',
    padding: '6px 14px',
    background: 'transparent',
    color: '#eee',
    border: 'none',
    fontSize: 12,
    textAlign: 'left',
    cursor: 'pointer',
    whiteSpace: 'nowrap',
  },
  // Separates the actions (Run / Try) from the read-only entries.
  contextMenuDivider: {
    height: 1,
    margin: '3px 0',
    background: '#3a3a5a',
  },
}
