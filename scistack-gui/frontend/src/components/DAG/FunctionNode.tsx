/**
 * FunctionNode — represents a pipeline function (e.g. compute_rolling_vo2).
 *
 * Features:
 *   - Run button: posts to /api/run with the checked variants from connected
 *     input nodes, then streams output via WebSocket.
 *   - Spinner while running.
 *   - Run output is sent to the sidebar Runs tab via RunLogContext.
 */

import { askConfirm, showMessage } from '../dialogs'
import { chipKind, chipTone, coverageParts, statesForReason, verdictTitle, type CoverageTone, type StepVerdict } from './stepVerdict'
import { columnChipTitle, filterGone, type UnusedSelection } from './columnChipTitle'
import { describeColumnSelection, type SelectionLike } from '../Sidebar/columnSelectionText'
import { withKeep } from '../Sidebar/keepFilter'
import { openDataView } from '../DataView/openDataView'
import { useState, useCallback, useEffect, useRef } from 'react'
import { Handle, Position, useReactFlow, useUpdateNodeInternals } from '@xyflow/react'
import { callBackend, isVSCodeMode } from '../../api'
import { SourceLocationDialog } from '../SourceLocationDialog'
import type { SourceLocation } from '../SourceLocationDialog'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { useRunLog } from '../../context/RunLogContext'
import { useNodeFailures } from '../../context/NodeFailuresContext'
import { useStepView } from '../../context/StepViewContext'
import { failedCount, RERUN_NODE_EVENT } from './runFailures'
import type { RerunNodeDetail, SkipFailure } from './runFailures'
import { useScope } from '../../context/ScopeContext'
import { useVariantSelection } from '../../context/VariantSelectionContext'
import type { VariantSelectionValue } from '../../context/VariantSelectionContext'
import type { Variant } from './VariableNode'
import { movePinsAfterRun, usePinGate } from '../Variants/RunPinGate'
import { inputPorts, optionalPorts, OPTIONAL_ARGS_ATTR } from './inputPorts'
import type { OptionalPort } from './inputPorts'
import { OptionalArgumentPicker } from './OptionalArgumentPicker'
import { describeOutputHandle } from '../Sidebar/columnGroups'
import WhereChips, { type WhereChip } from './WhereChips'
import { STATE_STYLES } from './runStateStyles'
import { historyRowText, variantRowText } from './variantRowText'

interface FnVariantRow {
  constants: Record<string, unknown>
  // Run options that set this row apart from its siblings (scidb's
  // distinguishing_run_options), e.g. "distribute=group".
  distinguishing_options?: string
  // Per-call-site state — nodes group call sites by wiring, so each
  // constant-value variant keeps its own chip (state never blurs).
  state?: 'green' | 'pending' | 'red'
  // True for synthesized rows: a current Parameter value this step has not run.
  staged?: boolean
}

// A recorded call that holds no data now (deleted, cleared or superseded):
// sent only while "Show history" is on (graph_builder.attach_history_rows).
// Display only: it has no state and is never run from here.
interface FnHistoryRow {
  constants: Record<string, unknown>
  run_options?: string | null
  last_saved?: string | null
  record_count?: number | null
}

interface FunctionNodeData {
  label: string
  input_params?: Record<string, string>  // param_name → type_name
  // Every input port, in draw order — owned by the backend (inputPorts.ts).
  input_ports?: string[]
  // Defaulted arguments nothing feeds yet (graph_builder.port_visibility),
  // offered behind "+ argument"; shownArguments are the ones revealed here.
  optional_ports?: OptionalPort[]
  shownArguments?: string[]
  output_types?: string[]
  // for_columns groups each output receives (graph_builder.mark_output_groups):
  // split, the one paired group; combine, every group. The handle tooltip.
  outputGroups?: Record<string, { name: string; columns: string[] }[]>
  constant_params?: string[]
  variants?: FnVariantRow[]
  // Present only while the canvas's "Show history" is on.
  historyVariants?: FnHistoryRow[]
  // Endpoint classification from scidb's _endpoint_kind (plot_/stat_ name
  // prefixes). Endpoint nodes get a kind badge and a Show button.
  endpoint_kind?: 'plot' | 'stat'
  // 'pending' is GUI-only: a current Parameter value not run yet.
  run_state?: 'green' | 'pending' | 'red'
  // True when a required input edge was deleted (hidden, not just stale) —
  // always red, and won't actually run until reconnected (backend refuses
  // with an explicit error rather than silently no-op'ing — see
  // execution_service.disconnected_reason).
  disconnected?: boolean
  // The step verdict (GitHub #28): scidb's words, attached by
  // services/step_status_service. Colour still answers "needs running?";
  // the chip says why (stepVerdict.ts).
  verdict?: StepVerdict
  // Present only when this function's .m file can be put back to the version
  // that last ran (services/step_status_service.restore_offer; scimatlab
  // decides). `text` says what would change.
  restore_code?: { text: string }
  // The picker's pair (include prefixes + exclude_levels rule); null = all.
  schemaSelection?: { include: [string, string][][]; exclude_levels: Record<string, string[]> } | null
  schemaLevel?: string[] | null
  // on_error: 'stop' halts at the first failing combo (not identity —
  // scistack_gui/services/run_failures.on_error_from_config reads it).
  runOptions?: { dry_run: boolean; save: boolean; distribute: boolean | string; as_table: boolean; on_error?: 'continue' | 'stop' }
  // param_name → which columns of its wired variable the function receives.
  // Display only here: editing lives in FunctionSettingsPanel's Inputs
  // section, which is also the only writer of the stored node config.
  columnSelections?: Record<string, { columns: string[]; iterate: boolean; groups?: { name?: string; columns: string[] }[]; keep?: Record<string, string> }>
  // Parameters that receive the current for_columns column name (deferred
  // ColName()). Display only here, like columnSelections; written by the
  // Inputs section's n/a | ColName dropdown.
  colNameInputs?: string[]
  // Parameters that receive an output path (PathOutput): {param: template}.
  // Display only here; written by the Inputs section's output-path field.
  pathOutputs?: Record<string, string>
  pathOutputNames?: Record<string, string>
  // Per-parameter "stated here, not used by the last run" — see
  // FunctionSettingsPanel.UnusedIntent and docs/claude/intent-and-fact.md §7.
  unusedIntent?: Record<string, UnusedSelection>
  // Stored distribute / as_table that the last saved run did not use
  // (graph_builder.mark_unreflected_run_options).
  unreflectedRunOptions?: Record<string, { stated: unknown; recorded: unknown }>
  // Set to 'matlab' for functions backed by a .m file. The extension uses this
  // to intercept start_run and route to handleMatlabRun instead of calling
  // into the Python registry (which doesn't know about MATLAB functions).
  // The where= filters, as stored (the check's rows) and as the backend words
  // them (graph_builder.where_chips: one chip each).
  whereFilters?: { variable: string; column?: string | null; op: string; value: string }[]
  whereChips?: WhereChip[]
  language?: string
}

/** What an input's chip says of its selection; null for the whole variable. */
function describeColumns(sel: SelectionLike | undefined): string | null {
  return sel && withKeep(sel, sel.keep) ? describeColumnSelection(sel) : null
}


/** The reason chip's colours, by chipTone. */
/** The run-state colours of the canvas, as solid fills. */
const COVERAGE_COLORS: Record<CoverageTone, string> = {
  ok: '#16a34a', outdated: '#eab308', failed: '#dc2626', absent: '#cbd5e1',
}

const CHIP_TONES: Record<string, React.CSSProperties> = {
  problem: { background: '#fef2f2', color: '#b91c1c', border: '1px solid #dc2626' },
  warning: { background: '#fffbeb', color: '#92400e', border: '1px solid #d97706' },
  info: { background: '#f3f4f6', color: '#374151', border: '1px solid #9ca3af' },
  none: {},
}

const VARIANT_DOT: Record<string, string> = {
  green:   '#16a34a',
  pending: '#eab308',
  red:     '#dc2626',
}

interface Props {
  id: string
  data: FunctionNodeData
}

/**
 * The node, in whichever of its two roles applies.
 *
 * The split is at the component boundary rather than inside one body, and that
 * is not stylistic. The pipeline node reaches for `useScope`, `useRunLog` and a
 * WebSocket subscription — none of which exist in the Plot Studio's own webview
 * tab (PlotRoot mounts no providers), and all of which would throw the moment
 * the variant popup rendered a function. Hooks cannot be skipped inside a
 * component, so the branch happens before either body runs: the popup mounts
 * *only* selection state, and the canvas mounts *only* execution state.
 */
export default function FunctionNode({ id, data }: Props) {
  const variantSelection = useVariantSelection()
  if (variantSelection) {
    return <VariantFunctionNode data={data} selection={variantSelection} />
  }
  return <PipelineFunctionNode id={id} data={data} />
}

function PipelineFunctionNode({ id, data }: Props) {
  const { getNodes, getEdges } = useReactFlow()
  const updateNodeInternals = useUpdateNodeInternals()
  const { currentScope } = useScope()
  // "+ argument": reveal a defaulted argument's port (OptionalArgumentPicker).
  const [argPickerOpen, setArgPickerOpen] = useState(false)
  const hiddenArgs = optionalPorts(data)
  const revealArgument = useCallback((argument: string) => {
    setArgPickerOpen(false)
    // eslint-disable-next-line no-console
    console.debug(`[FunctionNode ${id}] reveal argument ${argument}`)
    callBackend('set_shown_argument', { node_id: id, argument, shown: true })
      .catch(err => void showMessage(`Could not show '${argument}': ${(err as Error).message}`))
  }, [id])
  const [running, setRunning] = useState(false)
  const [cancelling, setCancelling] = useState(false)
  // Non-null while the "defined at" dialog is open (standalone mode only —
  // in VS Code the source is revealed in the editor instead).
  const [sourceLoc, setSourceLoc] = useState<SourceLocation | null>(null)
  const { startRun, appendLine, finishRun, markCancelling, setRunMeta, updateProgress } = useRunLog()
  // This node's failures from its last run (badge; the step view shows them).
  const { failures, runStarted, comboFailed, runDone } = useNodeFailures()
  const { showFailures } = useStepView()
  const coverage = coverageParts(data.verdict)
  const nodeFailed = failedCount(failures[id])
  // Ref (not state) so the WebSocket handler always sees the current value
  // without waiting for a React re-render — critical when the pipeline
  // finishes before the first render cycle completes.
  const runIdRef = useRef<string | null>(null)
  // Pinned variables this run writes to (plan D6): the before-run question,
  // and the pins to move once it succeeds when the user chose "Move".
  const { gate: pinGate, dialog: pinGateDialog } = usePinGate()
  const pendingPinMoves = useRef<string[]>([])

  useBackendMessage(useCallback((msg) => {
    // Support both WebSocket format (msg.type) and JSON-RPC notification format (msg.method)
    const msgType = (msg.type ?? msg.method) as string
    const params = (msg.params ?? msg) as Record<string, unknown>
    const runId = (msg.run_id ?? (params as Record<string, unknown>)?.run_id) as string | undefined
    if (runId !== runIdRef.current) return
    if (msgType === 'run_output') {
      const text = (msg.text ?? params.text) as string
      appendLine(runId!, text)
    } else if (msgType === 'run_start') {
      setRunMeta(runId!, {
        constants: (params.constants ?? {}) as Record<string, unknown>,
        input_types: (params.input_types ?? {}) as Record<string, string>,
        output_type: (params.output_type ?? '') as string,
        started_at: (params.started_at ?? Date.now() / 1000) as number,
      })
    } else if (msgType === 'run_progress') {
      const failure = params.failure as SkipFailure | null | undefined
      if (params.event === 'combo_skip') comboFailed(id, failure)
      updateProgress(runId!, {
        event: params.event as string,
        current: params.current as number,
        total: params.total as number,
        completed: params.completed as number,
        skipped: params.skipped as number,
        metadata: (params.metadata ?? {}) as Record<string, string>,
        error: failure && !failure.no_data ? failure.reason : undefined,
      })
    } else if (msgType === 'run_done') {
      const success = (params.success ?? true) as boolean
      const durationMs = params.duration_ms as number | undefined
      const cancelled = (params.cancelled ?? false) as boolean
      const error = params.error as string | undefined
      // A terminal MATLAB run whose outcome could not be established. NOT a
      // failure — see RunLogContext.RunEntry.status.
      const unknown = (params.unknown ?? false) as boolean
      finishRun(runId!, success, durationMs, cancelled, error, unknown)
      runDone(params)
      setRunning(false)
      setCancelling(false)
      const moves = pendingPinMoves.current
      pendingPinMoves.current = []
      if (success && !cancelled && moves.length > 0) void movePinsAfterRun(moves, runId!)
    }
  }, [id, appendLine, finishRun, setRunMeta, updateProgress, comboFailed, runDone]))

  // `runOptionsPatch`: options for THIS run on top of the node's own (the
  // remedy popup's "Number the rows" re-run, before the canvas has the
  // newly saved option).
  const runWith = useCallback(async (runOptionsPatch?: Record<string, unknown>) => {
    // A run that writes to a pinned variable asks first (keep / move / cancel).
    const decision = await pinGate({ node_ids: [id] })
    if (!decision.proceed) return
    pendingPinMoves.current = decision.moveVariables
    // Generate run_id on the frontend BEFORE the fetch so the WebSocket
    // handler is already filtering on the correct ID when messages arrive.
    const newRunId = Math.random().toString(36).slice(2, 10)
    runIdRef.current = newRunId   // synchronous — handler sees it immediately
    setRunning(true)
    startRun(newRunId, data.label)
    runStarted(id)

    // Find input variable nodes connected to this function node.
    const edges = getEdges().filter(e => e.target === id)
    const nodes = getNodes()
    const inputNodeIds = edges.map(e => e.source)

    // Collect checked variants from all connected input nodes.
    const checkedVariants: Record<string, unknown>[] = []
    for (const nodeId of inputNodeIds) {
      const node = nodes.find(n => n.id === nodeId)
      if (!node) continue
      const variants = (node.data.variants as Variant[]) ?? []
      if (variants.length <= 1) continue   // no meaningful selection
      for (const v of variants) {
        if (v.checked && Object.keys(v.constants).length > 0) {
          checkedVariants.push(v.constants)
        }
      }
    }

    try {
      await callBackend('start_run', {
        function_name: data.label,
        node_id: id,
        variants: checkedVariants,
        run_id: newRunId,
        schema_selection: data.schemaSelection ?? null,
        schema_level: data.schemaLevel ?? null,
        run_options: runOptionsPatch
          ? { ...(data.runOptions ?? {}), ...runOptionsPatch }
          : (data.runOptions ?? null),
        // where= is not sent: the backend reads the node's stored filters
        // (where_service), the same on every run path.
        // A hint only. The BACKEND decides whether this is a MATLAB run
        // (api/run.route_matlab_single_run asks matlab_registry), so a
        // browser session works the same as the VS Code host.
        language: data.language,
        // Output types for MATLAB command generation when no DB variants exist.
        output_types: data.output_types ?? null,
      })
    } catch (err) {
      // start_run can legitimately fail before any run exists — most often
      // because MATLAB currently holds the DuckDB file lock. Without this
      // the rejection escapes into an unhandled promise and the button
      // stays stuck on "⏳ Running…" with the reason nowhere on screen.
      const message = err instanceof Error ? err.message : String(err)
      appendLine(newRunId, `Error: ${message}\n`)
      finishRun(newRunId, false, 0, false, message)
      setRunning(false)
    }
  }, [id, data, getNodes, getEdges, startRun, appendLine, finishRun, pinGate, runStarted])
  const handleRun = useCallback(() => { void runWith() }, [runWith])

  // Another component asks this node to run again (RERUN_NODE_EVENT).
  useEffect(() => {
    const onRerun = (e: Event) => {
      const detail = (e as CustomEvent<RerunNodeDetail>).detail
      if (!detail || detail.nodeId !== id) return
      // eslint-disable-next-line no-console
      console.debug(`[FunctionNode ${id}] re-run requested`, detail.runOptions ?? {})
      void runWith(detail.runOptions)
    }
    window.addEventListener(RERUN_NODE_EVENT, onRerun)
    return () => window.removeEventListener(RERUN_NODE_EVENT, onRerun)
  }, [id, runWith])

  // Show (endpoint nodes only): draft-run this endpoint + ancestors via
  // the pipeline compiler — zero DB writes; rendered outputs arrive on the
  // show_rendered message and display in the sidebar EndpointPanel. No
  // plan dialog on purpose: this is the everyday "let me look at it" loop.
  const handleShow = useCallback(async (e: React.MouseEvent) => {
    e.stopPropagation()
    const newRunId = Math.random().toString(36).slice(2, 10)
    runIdRef.current = newRunId
    setRunning(true)
    startRun(newRunId, `show ${data.label}`, 'pipeline')
    try {
      await callBackend('start_pipeline_run', {
        pipeline_id: currentScope,
        mode: 'show',
        target: data.label,
        run_id: newRunId,
      })
    } catch (err) {
      appendLine(newRunId, `Error: ${(err as Error).message}\n`)
      finishRun(newRunId, false)
      setRunning(false)
    }
  }, [data.label, currentScope, startRun, appendLine, finishRun])

  const handleCancel = useCallback(async (e: React.MouseEvent) => {
    e.stopPropagation()
    const runId = runIdRef.current
    if (!runId) return
    if (!cancelling) {
      // First click → cooperative cancel
      setCancelling(true)
      markCancelling(runId)
      try {
        await callBackend('cancel_run', { run_id: runId })
      } catch (err) {
        // Re-allow another attempt if the backend call itself failed.
        setCancelling(false)
        // eslint-disable-next-line no-console
        console.warn(`cancel_run failed for ${runId}:`, err)
      }
    } else {
      // Second click → force cancel (ctypes-injected KeyboardInterrupt)
      try {
        await callBackend('force_cancel_run', { run_id: runId })
      } catch (err) {
        // eslint-disable-next-line no-console
        console.warn(`force_cancel_run failed for ${runId}:`, err)
      }
    }
  }, [cancelling, markCancelling])
  /**
   * Stop waiting for a MATLAB terminal run.
   *
   * Not a cancel: nothing here can reach into the MATLAB terminal and stop
   * it. It stops the GUI *waiting* — the node resolves and the watcher is
   * dropped. Needed because the node now genuinely stays on "Running…" for
   * the whole run, so a MATLAB that was killed (or a marker lost to a
   * network share) would otherwise leave it spinning until the ceiling.
   */
  const handleStopWaiting = useCallback(async (e: React.MouseEvent) => {
    e.stopPropagation()
    const runId = runIdRef.current
    if (!runId) return
    try {
      await callBackend('stop_waiting_for_matlab', { run_id: runId })
    } catch (err) {
      // eslint-disable-next-line no-console
      console.warn(`stop_waiting_for_matlab failed for ${runId}:`, err)
      // The user asked to stop waiting; honour that locally even if the
      // host call failed, or the node is stuck for the wrong reason.
      finishRun(runId, false, undefined, true)
      setRunning(false)
    }
  }, [finishRun])

  const handleRestoreCode = useCallback(async (e: React.MouseEvent) => {
    e.stopPropagation()
    const offer = data.restore_code
    if (!offer) return
    const ok = await askConfirm(
      `Replace this function's file with the code that made the stored data?\n\n${offer.text}\n\n` +
      'Use this when this computer\'s copy of the file is behind (edits not pulled). ' +
      'A file that was never run is kept beside it as .bak.',
      'Use last-run code',
    )
    if (!ok) return
    try {
      const res = await callBackend('restore_function_code', { name: data.label }) as {
        ok: boolean; text: string; backup?: string | null
      }
      console.info(`[restore] ${data.label}: ${res.text}`)
      if (!res.ok) void showMessage(`Nothing was changed.\n${res.text}`)
      else if (res.backup) void showMessage(`${res.text}\n\nThe replaced file is at:\n${res.backup}`)
    } catch (err) {
      void showMessage(`Could not restore '${data.label}': ${(err as Error).message}`)
    }
  }, [data.label, data.restore_code])

  const handleOpenSource = useCallback(async (e: React.MouseEvent) => {
    e.stopPropagation()
    try {
      const src = await callBackend('get_function_source', { name: data.label }) as {
        ok: boolean; file?: string; line?: number; error?: string
      }
      if (!src.ok) {
        void showMessage(`Could not locate source for '${data.label}': ${src.error ?? 'unknown error'}`)
        return
      }
      if (isVSCodeMode) {
        await callBackend('reveal_in_editor', { file: src.file, line: src.line })
      } else {
        // In-app dialog rather than window.alert — alert text can't be
        // selected or copied, and the path is the whole message.
        setSourceLoc({ name: data.label, file: src.file ?? '', line: src.line ?? 0 })
      }
    } catch (err) {
      void showMessage(`Failed to open source: ${err}`)
    }
  }, [data.label])

  const stateStyle = data.run_state ? STATE_STYLES[data.run_state] : null

  const inputParams = data.input_params ?? {}
  const outTypes = data.output_types ?? []
  // All left-side handles, in the backend's signature order (inputPorts).
  //
  // Every input port is `in__{argument}`, whatever feeds it (backend
  // ids.in_handle, D-2026-10-01-1 step 2). A Parameter-fed argument used to be
  // `param__{argument}`, so one argument had two port names depending on
  // whether the node had run with the Parameter yet, and an edge drawn onto
  // the one survived deleting the other.
  const columnSelections = data.columnSelections ?? {}
  const colNameInputs = new Set(data.colNameInputs ?? [])
  // What a port carries besides "the whole variable": its column pick, or
  // `ColName` for a parameter fed the current column's name.
  const pathOutputs = data.pathOutputs ?? {}
  const describePort = (param: string): string | null =>
    colNameInputs.has(param)
      ? 'ColName'
      : pathOutputs[param] !== undefined
        ? `\u2192 ${pathOutputs[param]}${data.pathOutputNames?.[param] ? ` (${data.pathOutputNames[param]})` : ''}`
        : describeColumns(columnSelections[param])
  const leftHandles = inputPorts(data).map(({ name: param, type }) => {
    const cols = describePort(param)
    const base = type ? `${param}: ${type}` : param
    return {
      id: `in__${param}`,
      label: param,
      // The selection is on the handle's own tooltip as well as on the chip
      // below, so hovering the wire tells you what it actually carries.
      title: cols ? `${base} ⟨${cols}⟩` : base,
    }
  })
  // Only parameters with a real selection get a chip — an unrestricted input
  // is the default and saying so on every node would bury the ones that are
  // restricted. An input whose filter is gone but whose results still have it
  // gets one too: nothing else on the node would say so.
  const columnChips = Object.entries(inputParams)
    .map(([param]) => [param, describePort(param)
      ?? (filterGone(data.unusedIntent?.[param]) ? 'filter removed' : null)] as const)
    .filter(([, text]) => text !== null) as [string, string][]

  // React Flow caches each handle's measured bounds at mount. A node
  // dropped on the canvas changes its handle set twice afterwards — first
  // when get_function_params resolves asynchronously, then again on the
  // dag_updated refetch (PipelineDAG.onDrop) — and every handle's computed
  // `top` depends on the TOTAL count, so they all move. Without this the
  // cached bounds stay stale until some unrelated interaction forces a
  // re-measure, which is why the handle appeared misplaced until another
  // node was dragged onto the canvas.
  //
  // The console.debug is deliberately NOT gated behind a dev-only flag: the
  // bug is reproduced against built bundles, so a DEV gate would hide the
  // diagnostic exactly when it's wanted. console.debug sits at the console's
  // "verbose" level and is hidden unless explicitly enabled.
  const handleKey = `${leftHandles.map(h => h.id).join('|')}>${outTypes.join('|')}`
  useEffect(() => {
    updateNodeInternals(id)
    // eslint-disable-next-line no-console
    console.debug(
      `[FunctionNode ${id}] handle set changed -> ${leftHandles.length} target(s), `
      + `${outTypes.length} source(s): ${handleKey}`
    )
  }, [id, handleKey])  // eslint-disable-line react-hooks/exhaustive-deps

  // Setting `transform` here overrides React Flow's own rule for the side,
  // so the X component has to be restored explicitly or the dot sits inset
  // instead of straddling the node border:
  //   .react-flow__handle-left  { transform: translate(-50%, -50%) }
  //   .react-flow__handle-right { transform: translate( 50%, -50%) }
  const handleStyle = (
    index: number,
    total: number,
    side: 'left' | 'right',
  ): React.CSSProperties => ({
    top: `${((index + 1) / (total + 1)) * 100}%`,
    transform: `translate(${side === 'left' ? '-50%' : '50%'}, -50%)`,
  })

  return (
    <div data-testid="node-function" data-label={data.label} data-run-state={data.run_state ?? 'none'} style={{
      ...styles.container,
      ...(stateStyle ? { border: `2px solid ${stateStyle.border}`, background: stateStyle.background } : {}),
      ...(data.disconnected ? { borderStyle: 'dashed' } : {}),
    }}>
      {sourceLoc && (
        <SourceLocationDialog location={sourceLoc} onClose={() => setSourceLoc(null)} />
      )}
      {pinGateDialog}

      {/* A function with no arguments has no input ports: an edge can only attach
          to an argument (layout_service.put_edge refuses any other). */}
      {leftHandles.map((h, i) => (
        <Handle
          key={h.id}
          id={h.id}
          type="target"
          position={Position.Left}
          style={handleStyle(i, leftHandles.length, 'left')}
          title={h.title}
        />
      ))}

      {data.disconnected && !data.verdict && (
        <div style={styles.disconnectedBadge} title="A required input's edge was deleted — reconnect it before running">
          🔌 disconnected
        </div>
      )}

      {data.endpoint_kind && (
        <div style={{
          ...styles.kindBadge,
          ...(data.endpoint_kind === 'plot' ? styles.kindPlot : styles.kindStat),
        }}>
          {data.endpoint_kind === 'plot' ? '◫ plot' : 'Σ stat'}
        </div>
      )}

      <div
        style={styles.label}
        onDoubleClick={handleOpenSource}
        title="Double-click to open function source in editor"
      >
        {data.label}
      </div>

      {coverage.length > 0 && (
        <div
          style={styles.coverageBar}
          data-testid="coverage-bar"
          title={`${data.verdict?.coverage_text ?? ''}\nRight-click → Step view… to see where.`}
        >
          {coverage.map(p => (
            <div key={p.tone} data-tone={p.tone} data-count={p.count}
              style={{ flex: p.count, minWidth: 2, background: COVERAGE_COLORS[p.tone] }} />
          ))}
        </div>
      )}

      {data.verdict && (data.verdict.chip || data.verdict.mixed_chip || data.verdict.new_chip) && (
        <div style={styles.verdictRow}>
          {data.verdict.chip && (
            <button
              type="button"
              className="nodrag"
              data-testid="verdict-chip"
              style={{ ...styles.verdictChip, ...CHIP_TONES[chipTone(data.verdict)] }}
              title={verdictTitle(data.verdict) + '\nClick to see where.'}
              onClick={e => {
                e.stopPropagation()
                const states = data.verdict ? statesForReason(chipKind(data.verdict)) : []
                openDataView({ variables: data.output_types ?? null, states, functionName: data.label })
              }}
            >
              {data.verdict.chip}
            </button>
          )}
          {data.verdict.mixed_chip && (
            <button
              type="button"
              className="nodrag"
              data-testid="mixed-chip"
              style={{ ...styles.verdictChip, ...CHIP_TONES.warning }}
              title={verdictTitle(data.verdict) + '\nClick to see them and delete the leftovers.'}
              onClick={e => {
                e.stopPropagation()
                openDataView({ variables: data.verdict?.mixed_variables ?? null, functionName: data.label })
              }}
            >
              {data.verdict.mixed_chip}
            </button>
          )}
          {data.verdict.new_chip && (
            <button
              type="button"
              className="nodrag"
              data-testid="new-chip"
              style={{ ...styles.verdictChip, ...CHIP_TONES.info }}
              title="New input data is waiting; the next run processes it. Click to see where."
              onClick={e => {
                e.stopPropagation()
                openDataView({ variables: data.output_types ?? null, states: ['new'], functionName: data.label })
              }}
            >
              {data.verdict.new_chip}
            </button>
          )}
          {data.restore_code && (
            <button
              type="button"
              className="nodrag"
              data-testid="restore-code-chip"
              style={{ ...styles.verdictChip, ...CHIP_TONES.info }}
              title={`${data.restore_code.text}\nClick to put the file back to the code that last ran.`}
              onClick={handleRestoreCode}
            >
              ↩ Use last-run code
            </button>
          )}
        </div>
      )}

      {nodeFailed > 0 && (
        <button
          type="button"
          className="nodrag"
          style={styles.failedBadge}
          onClick={e => { e.stopPropagation(); showFailures(id, data.label) }}
          title="Show what failed in the last run, with the line that raised"
        >
          ✗ {nodeFailed} combo{nodeFailed === 1 ? '' : 's'} failed{failures[id]?.stopped ? ' (stopped)' : ''}
        </button>
      )}

      {hiddenArgs.length > 0 && (
        // Also a drop target: a connection dropped here opens the same list
        // and connects straight to the chosen argument (PipelineDAG.onConnectEnd).
        <div style={styles.argControl} {...{ [OPTIONAL_ARGS_ATTR]: id }}>
          <button
            type="button"
            className="nodrag"
            style={styles.argButton}
            title="Show another of this function's arguments as an input. Or drop a connection here to choose which argument it feeds."
            onClick={e => { e.stopPropagation(); setArgPickerOpen(o => !o) }}
          >
            ＋ argument
          </button>
          {argPickerOpen && (
            <OptionalArgumentPicker
              ports={hiddenArgs}
              onChoose={revealArgument}
              onClose={() => setArgPickerOpen(false)}
              style={styles.argPicker}
            />
          )}
        </div>
      )}

      {columnChips.length > 0 && (
        <div style={styles.columnChipList}>
          {columnChips.map(([param, text]) => {
            // A chip describing a selection the data does not reflect is the
            // bug class the intent/fact model exists to kill — so the chip
            // says so, rather than looking like every other chip.
            const unused = data.unusedIntent?.[param]
            return (
              <div
                key={param}
                style={unused ? { ...styles.columnChip, ...styles.columnChipUnused } : styles.columnChip}
                title={columnChipTitle(param, text, unused)}
              >
                <span style={styles.columnChipParam}>{param}</span>
                <span style={styles.columnChipCols}>{'⟨'}{text}{'⟩'}</span>
                {unused && <span style={styles.columnChipFlag}>!</span>}
              </div>
            )
          })}
        </div>
      )}

      <WhereChips
        nodeId={id}
        chips={data.whereChips ?? []}
        filters={data.whereFilters ?? []}
      />

      {(() => {
        // Variant rows: one per constant-value call site of this wiring,
        // each with its own state chip. Shown when there is more than one
        // variant or a staged (pending) value to surface.
        const variants = data.variants ?? []
        // A staged row with no constants is the bare "not run" of a node
        // whose every recorded run was cleared, deleted or superseded.
        const withConstants = variants.filter(
          v => Object.keys(v.constants ?? {}).length > 0 || v.staged
        )
        const history = data.historyVariants ?? []
        const showLive = !(withConstants.length <= 1 && !withConstants.some(v => v.staged))
        if (!showLive && history.length === 0) {
          return null
        }
        return (
          <div style={styles.variantList}>
            {history.map((h, i) => {
              const when = h.last_saved ? ` (last saved ${String(h.last_saved).slice(0, 10)})` : ''
              return (
                <div key={`history-${i}`} style={styles.variantRow} title={
                  `History${when}: this run's data was deleted, cleared or replaced ` +
                  'by a later run. It is kept in the database and is not part of the live view.'
                }>
                  <span style={{ ...styles.variantDot, background: 'transparent', border: '1px solid #6b7280' }} />
                  <span style={styles.variantTextHistory}>
                    {historyRowText(h)}
                  </span>
                </div>
              )
            })}
            {showLive && (<>
            {withConstants.map((v, i) => {
              const text = variantRowText(v)
              const dotColor = v.state ? VARIANT_DOT[v.state] : '#9ca3af'
              return (
                <div key={i} style={styles.variantRow} title={
                  v.staged
                    ? (text ? `${text} — not run yet` : 'not run yet')
                    : `${text} — ${v.state ?? 'unknown'}`
                }>
                  <span style={{ ...styles.variantDot, background: dotColor }} />
                  <span style={v.staged ? styles.variantTextStaged : styles.variantText}>
                    {v.staged ? (text ? `${text} (not run)` : 'not run') : text}
                  </span>
                </div>
              )
            })}
            </>)}
          </div>
        )
      })()}

      {(() => {
        const isMatlab = data.language === 'matlab'
        if (!running) {
          // Endpoint nodes: Run (eager, records) + Show (draft, no writes).
          if (data.endpoint_kind && !isMatlab) {
            return (
              <div style={styles.splitButton}>
                <button style={styles.runHalf} onClick={handleRun} type="button" data-testid="run-button">
                  ▶ Run
                </button>
                <button
                  style={styles.showHalf}
                  onClick={handleShow}
                  type="button"
                  title="Draft-run this endpoint (+ ancestors) and preview — nothing is recorded"
                >
                  👁 Show
                </button>
              </div>
            )
          }
          return (
            <button
              style={styles.button}
              onClick={handleRun}
              data-testid="run-button"
              disabled={running}
            >
              ▶ Run
            </button>
          )
        }
        // MATLAB: there is no cancel — the run is in the MATLAB terminal,
        // not in a Python worker thread we control. What there IS now is a
        // real end signal (scidb.run_marker + the database lock), so the
        // node stays here for the actual run instead of flicking green on
        // dispatch. That makes "stop waiting" necessary: a killed MATLAB
        // reports nothing, and only the user knows they gave up on it.
        if (isMatlab) {
          if (!isVSCodeMode) {
            // The browser build runs MATLAB through the sidecar, which
            // Python drives and reports on; there is nothing to wait out.
            return (
              <button style={styles.buttonRunning} disabled>
                ⏳ Running…
              </button>
            )
          }
          return (
            <div style={styles.splitButton}>
              <button style={styles.splitButtonLeft} disabled type="button">
                ⏳ Running in MATLAB…
              </button>
              <button
                style={styles.splitButtonRight}
                onClick={handleStopWaiting}
                title={
                  'Stop waiting for this run. It does NOT stop MATLAB — use the '
                  + 'MATLAB Command Window for that. Use this when MATLAB was '
                  + 'closed or interrupted and will never report back.'
                }
                type="button"
              >
                ✕
              </button>
            </div>
          )
        }
        // Python: split button with cancel / force-cancel segments.
        const leftLabel = cancelling ? '⏳ Cancelling…' : '⏳ Running…'
        const rightLabel = cancelling ? '⚠' : '✕'
        const rightTitle = cancelling
          ? 'Force cancel — best effort. Injects KeyboardInterrupt; if that fails, '
            + 'use the SciStack: Restart Python Process command.'
          : 'Cancel run (cooperative — finishes the current combo, no partial saves).'
        return (
          <div style={styles.splitButton}>
            <button
              style={styles.splitButtonLeft}
              disabled
              type="button"
            >
              {leftLabel}
            </button>
            <button
              style={cancelling ? styles.splitButtonRightForce : styles.splitButtonRight}
              onClick={handleCancel}
              title={rightTitle}
              type="button"
            >
              {rightLabel}
            </button>
          </div>
        )
      })()}

      {outTypes.length > 0
        ? outTypes.map((t, i) => (
            <Handle
              key={t}
              id={`out__${t}`}
              type="source"
              position={Position.Right}
              style={handleStyle(i, outTypes.length, 'right')}
              title={describeOutputHandle(t, data.outputGroups?.[t])}
            />
          ))
        : <Handle type="source" position={Position.Right} title="output (rename or add outputs in the Outputs section)" />
      }
    </div>
  )
}

/**
 * The same node, choosing which recorded version of itself a figure draws.
 *
 * The dropdown always offers "latest" first, and that is not a synonym for the
 * highest ordinal: scidb resolves it per schema location, so a subject nobody
 * re-ran keeps contributing its own newest record instead of dropping out of
 * the figure. Picking a named version deliberately gives that up.
 *
 * A function that has run under exactly one version still gets the dropdown —
 * it is a legitimate (if uninteresting) choice, and hiding the control would
 * make the common case look broken. A function with NO recorded runs renders
 * inert: there is nothing to select.
 *
 * A SECOND dropdown appears only when the function has run under more than one
 * `distribute`/`as_table` setting for the plotted measure (a `Run:<fn>` axis).
 * Those flags are part of scidb's invocation identity, so such re-runs are
 * distinct records at the same locations — a choice of the same shape as a
 * body version, made on the same node. It is absent rather than disabled in
 * the common case because "distribute=false" alone is not a choice.
 */
function VariantFunctionNode({
  data,
  selection,
}: {
  data: FunctionNodeData
  selection: VariantSelectionValue
}) {
  const label = data.label
  const outputs = data.output_types ?? []
  // Same handle set as the pipeline node — derived from `data` alone, so the
  // graph keeps the shape the user knows without any of the canvas's state.
  const leftHandles = inputPorts(data).map(({ name: param, type }) => ({
    id: `in__${param}`,
    title: type ? `${param}: ${type}` : param,
  }))
  const handleStyle = (
    index: number,
    total: number,
    side: 'left' | 'right',
  ): React.CSSProperties => ({
    top: `${((index + 1) / (total + 1)) * 100}%`,
    transform: `translate(${side === 'left' ? '-50%' : '50%'}, -50%)`,
  })

  const axis = selection.axisForFunction(label)
  const runAxis = selection.runAxisForFunction(label)
  const versions = selection.versionsFor(label)
  const inert = versions.length === 0
  // No axis means this function's versions do not distinguish the plotted
  // measure's records — either it is not upstream of it, or it only ever ran
  // one version. Selecting is then meaningless, so say so instead of pretending.
  const effective = axis ? selection.versionFor(axis.column) : 'latest'
  const effectiveRun = runAxis ? selection.versionFor(runAxis.column) : 'latest'
  const hasAxis = !!axis || !!runAxis

  return (
    <div
      style={{ ...styles.container, ...(inert || !hasAxis ? styles.variantInert : null) }}
      title={
        inert
          ? `${label} has no recorded runs.`
          : !hasAxis
            ? `${label}'s version does not distinguish this measure's records.`
            : undefined
      }
    >
      {/* A function with no arguments has no input ports: an edge can only attach
          to an argument (layout_service.put_edge refuses any other). */}
      {leftHandles.map((h, i) => (
        <Handle
          key={h.id}
          id={h.id}
          type="target"
          position={Position.Left}
          style={handleStyle(i, leftHandles.length, 'left')}
          title={h.title}
        />
      ))}
      <div style={{ ...styles.label, cursor: 'default', textDecoration: 'none' }}>
        {label}
      </div>
      {inert ? (
        <div style={styles.variantNone}>never run</div>
      ) : (
        <select
          value={effective}
          disabled={!axis}
          onChange={e => axis && selection.setVersion(axis.column, e.target.value)}
          // React Flow's drag/pan gestures otherwise swallow the pointer before
          // the native menu opens.
          className="nodrag nopan"
          style={styles.versionSelect}
          title={
            axis
              ? 'Which version of this function produced the records to plot'
              : 'Not a variant axis for this measure'
          }
        >
          <option value="latest">latest</option>
          {versions.map(v => {
            // Greyed, not disabled: the user may change another axis next.
            const empty = !!axis && selection.levelHasRecords?.(axis.column, v.version) === false
            return (
              <option key={v.version} value={v.version} style={empty ? { color: '#888' } : undefined}>
                {v.version}
                {v.first_saved ? ` — ${v.first_saved.slice(0, 10)}` : ''}
                {empty ? ' (no records with your other choices)' : ''}
              </option>
            )
          })}
        </select>
      )}
      {!inert && runAxis && (
        <select
          value={effectiveRun}
          onChange={e => selection.setVersion(runAxis.column, e.target.value)}
          className="nodrag nopan"
          style={{ ...styles.versionSelect, marginTop: 4 }}
          title="Which for_each run options (distribute / as_table) produced the records to plot"
        >
          <option value="latest">latest run options</option>
          {runAxis.levels.map(level => (
            <option key={level} value={level}>
              {level}
            </option>
          ))}
        </select>
      )}
      {outputs.length > 0
        ? outputs.map((t, i) => (
            <Handle
              key={t}
              id={`out__${t}`}
              type="source"
              position={Position.Right}
              style={handleStyle(i, outputs.length, 'right')}
              title={describeOutputHandle(t, data.outputGroups?.[t])}
            />
          ))
        : <Handle type="source" position={Position.Right} title="output (rename or add outputs in the Outputs section)" />
      }
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  container: {
    background: '#f0f4ff',
    border: '2px solid #7b68ee',
    borderRadius: 6,
    padding: '8px 12px',
    minWidth: 180,
    fontSize: 13,
    boxShadow: '0 2px 6px rgba(0,0,0,0.10)',
  },
  label: {
    fontWeight: 600,
    color: '#3a1a8e',
    fontFamily: 'monospace',
    marginBottom: 6,
    textAlign: 'center',
    cursor: 'pointer',
    textDecoration: 'underline',
    textDecorationStyle: 'dotted',
    textUnderlineOffset: '2px',
  },
  variantList: {
    display: 'flex',
    flexDirection: 'column',
    gap: 2,
    marginBottom: 6,
    maxHeight: 96,
    overflowY: 'auto',
  },
  // "+ argument" (OptionalArgumentPicker): left-aligned, under the inputs.
  argControl: {
    position: 'relative',
    marginBottom: 6,
  },
  argButton: {
    fontSize: 10,
    fontFamily: 'monospace',
    color: '#6b6b8f',
    background: 'none',
    border: '1px dashed #b8b0e8',
    borderRadius: 4,
    padding: '1px 6px',
    cursor: 'pointer',
  },
  argPicker: {
    position: 'absolute',
    top: '100%',
    left: 0,
    marginTop: 2,
  },
  // Column-selection chips. Left-aligned and in input-handle order so they
  // read as annotations on the inputs down the node's left edge.
  columnChipList: {
    display: 'flex',
    flexDirection: 'column',
    gap: 2,
    marginBottom: 6,
  },
  columnChip: {
    display: 'flex',
    alignItems: 'baseline',
    gap: 4,
    fontSize: 9,
    lineHeight: 1.3,
  },
  columnChipParam: {
    fontFamily: 'monospace',
    color: '#6b6b8f',
  },
  columnChipCols: {
    fontFamily: 'monospace',
    color: '#3a1a8e',
    fontWeight: 600,
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
  },
  // A chip whose selection the last run did not use (see unusedIntent).
  columnChipUnused: {
    background: '#fffbeb',
    borderColor: '#fcd34d',
  },
  columnChipFlag: {
    color: '#b45309',
    fontWeight: 700,
    marginLeft: 3,
  },
  // Variant popup only.
  variantInert: { opacity: 0.4, borderStyle: 'dashed' },
  variantNone: {
    fontSize: 10,
    color: '#6b6b8f',
    fontStyle: 'italic',
    textAlign: 'center',
  },
  versionSelect: {
    width: '100%',
    background: '#fff',
    color: '#3a1a8e',
    border: '1px solid #7b68ee',
    borderRadius: 4,
    fontSize: 11,
    padding: '2px 4px',
  },
  variantRow: {
    display: 'flex',
    alignItems: 'center',
    gap: 5,
  },
  variantDot: {
    width: 7,
    height: 7,
    borderRadius: '50%',
    flexShrink: 0,
  },
  variantText: {
    fontSize: 10,
    fontFamily: 'monospace',
    color: '#444',
    whiteSpace: 'nowrap',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
  },
  variantTextStaged: {
    fontSize: 10,
    fontFamily: 'monospace',
    color: '#a16207',
    fontStyle: 'italic',
    whiteSpace: 'nowrap',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
  },
  // A run that holds no data now: dimmer than any live row.
  variantTextHistory: {
    fontSize: 10,
    fontFamily: 'monospace',
    color: '#6b7280',
    textDecoration: 'line-through',
    whiteSpace: 'nowrap',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
  },
  kindBadge: {
    display: 'block',
    margin: '0 auto 3px',
    padding: '0 8px',
    width: 'fit-content',
    borderRadius: 10,
    fontSize: 9,
    fontWeight: 700,
    textTransform: 'uppercase',
    letterSpacing: 0.6,
  },
  coverageBar: { display: 'flex', height: 4, borderRadius: 2, overflow: 'hidden', margin: '3px 0 1px', gap: 1 },
  verdictRow: { display: 'flex', gap: 4, justifyContent: 'center', margin: '0 auto 4px', flexWrap: 'wrap' },
  verdictChip: {
    padding: '0 8px',
    borderRadius: 10,
    fontSize: 10,
    fontWeight: 600,
    cursor: 'pointer',
    lineHeight: '16px',
  },
  failedBadge: {
    display: 'block',
    margin: '0 auto 6px',
    padding: '1px 8px',
    borderRadius: 10,
    fontSize: 10,
    fontWeight: 700,
    background: '#dc2626',
    color: '#fff',
    border: 'none',
    cursor: 'pointer',
  },
  disconnectedBadge: {
    display: 'block',
    margin: '0 auto 4px',
    padding: '1px 8px',
    width: 'fit-content',
    borderRadius: 10,
    fontSize: 9,
    fontWeight: 700,
    textTransform: 'uppercase',
    letterSpacing: 0.4,
    background: '#fef2f2',
    color: '#dc2626',
    border: '1px solid #dc2626',
  },
  kindPlot: {
    background: '#cffafe',
    color: '#0e7490',
    border: '1px solid #0891b2',
  },
  kindStat: {
    background: '#ede9fe',
    color: '#5b21b6',
    border: '1px solid #6d28d9',
  },
  runHalf: {
    flex: 1,
    padding: '4px 0',
    background: '#7b68ee',
    color: '#fff',
    border: 'none',
    cursor: 'pointer',
    fontWeight: 600,
    fontSize: 12,
  },
  showHalf: {
    flex: 1,
    padding: '4px 0',
    background: '#0891b2',
    color: '#fff',
    border: 'none',
    borderLeft: '1px solid #fff',
    cursor: 'pointer',
    fontWeight: 600,
    fontSize: 12,
  },
  button: {
    width: '100%',
    padding: '4px 0',
    background: '#7b68ee',
    color: '#fff',
    border: 'none',
    borderRadius: 4,
    cursor: 'pointer',
    fontWeight: 600,
    fontSize: 12,
  },
  buttonRunning: {
    width: '100%',
    padding: '4px 0',
    background: '#b0a8f0',
    color: '#fff',
    border: 'none',
    borderRadius: 4,
    cursor: 'not-allowed',
    fontWeight: 600,
    fontSize: 12,
  },
  splitButton: {
    display: 'flex',
    width: '100%',
    borderRadius: 4,
    overflow: 'hidden',
  },
  splitButtonLeft: {
    flex: '0 0 70%',
    padding: '4px 0',
    background: '#b0a8f0',
    color: '#fff',
    border: 'none',
    cursor: 'not-allowed',
    fontWeight: 600,
    fontSize: 12,
  },
  splitButtonRight: {
    flex: '0 0 30%',
    padding: '4px 0',
    background: '#dc2626',
    color: '#fff',
    border: 'none',
    borderLeft: '1px solid #fff',
    cursor: 'pointer',
    fontWeight: 700,
    fontSize: 12,
  },
  splitButtonRightForce: {
    flex: '0 0 30%',
    padding: '4px 0',
    background: '#991b1b',
    color: '#fde68a',
    border: 'none',
    borderLeft: '1px solid #fff',
    cursor: 'pointer',
    fontWeight: 700,
    fontSize: 12,
  },
}
