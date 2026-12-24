/**
 * StepViewContext — what the step view below the canvas (StepPanel) shows, and
 * the one place that decides when it opens by itself.
 *
 * Ways in (docs/claude/run-report.md):
 *  - a run ends: `run_done.reports` names every step it covered. One step
 *    opens on itself, several open on the run summary. The rule is
 *    `opensByItself` (RunReport/runReportTypes.ts);
 *  - a function node's right-click, its red badge, or, while the view is
 *    open, a click on the node or the view's own arrows (`openStep`);
 *  - a card in the left panel's Runs tab (`openRunReport`, or VS Code's
 *    `open_run_report` message);
 *  - VS Code's "Show failures" button (`show_failures`).
 */

import { createContext, useCallback, useContext, useEffect, useRef, useState } from 'react'
import { callBackend } from '../api'
import { OPEN_RUN_REPORT_EVENT, type RunReportRequest } from '../components/RunReport/openRunReport'
import {
  AUTO_OPEN_STORAGE_KEY,
  opensByItself,
  parseAutoOpen,
  readReports,
  runRows,
  type RunRow,
  type RunSummary,
} from '../components/RunReport/runReportTypes'
import { useBackendMessage } from '../hooks/useBackendMessage'
import { useNodeFailures } from './NodeFailuresContext'

export interface StepTarget {
  functionName: string
  /** The canvas node; null when only a stored run is known (a Runs card). */
  nodeId: string | null
  /** The run LAST RUN opens on; absent = the newest. */
  runId?: string | null
}

export type OpenedFrom = 'menu' | 'arrow' | 'input' | 'badge' | 'canvas' | 'run' | 'summary' | 'runs tab'

interface StepViewValue {
  view: 'step' | 'run' | null
  step: StepTarget | null
  /** The node whose path the arrows walk: the one last opened by a click, a
   *  run or a card. The arrows and an input's heading keep it. */
  pathNode: string | null
  /** The last run that ended while this page was open. */
  lastRun: RunRow[] | null
  /** Counts run ends, so LAST RUN reads its list again. */
  runsEnded: number
  /** The stored runs the last run of this node left. */
  endedRunsOf: (nodeId: string) => string[]
  openStep: (target: StepTarget, from: OpenedFrom) => void
  /** The step behind a node's failures; '' = a failure with no node. */
  showFailures: (nodeId: string, functionName?: string) => void
  showRun: () => void
  close: () => void
  autoOpen: boolean
  setAutoOpen: (on: boolean) => void
}

const StepViewContext = createContext<StepViewValue | null>(null)

function readAutoOpen(): boolean {
  try {
    return parseAutoOpen(window.localStorage.getItem(AUTO_OPEN_STORAGE_KEY))
  } catch {
    return true
  }
}

export function StepViewProvider({ children }: { children: React.ReactNode }) {
  const { failures } = useNodeFailures()
  const [view, setView] = useState<'step' | 'run' | null>(null)
  const [step, setStep] = useState<StepTarget | null>(null)
  const [pathNode, setPathNode] = useState<string | null>(null)
  const [lastRun, setLastRun] = useState<RunRow[] | null>(null)
  const [runsEnded, setRunsEnded] = useState(0)
  const [autoOpen, setAutoOpenState] = useState<boolean>(readAutoOpen)
  const autoOpenRef = useRef(autoOpen)
  autoOpenRef.current = autoOpen
  // Which stored runs each node's latest run left.
  const ended = useRef(new Map<string, string[]>())
  const endsSeen = useRef(0)

  const setAutoOpen = useCallback((on: boolean) => {
    setAutoOpenState(on)
    try {
      window.localStorage.setItem(AUTO_OPEN_STORAGE_KEY, on ? 'on' : 'off')
    } catch { /* not remembered */ }
    console.info(`[StepView] open after every run: ${on ? 'on' : 'off'}`)
  }, [])

  const endedRunsOf = useCallback((nodeId: string) => ended.current.get(nodeId) ?? [], [])

  const openStep = useCallback((target: StepTarget, from: OpenedFrom) => {
    console.info(`[StepView] open ${target.nodeId ?? target.functionName} from=${from}${target.runId ? ` run=${target.runId}` : ''}`)
    setStep(target)
    if (from !== 'arrow' && from !== 'input') setPathNode(target.nodeId)
    setView('step')
  }, [])
  const showRun = useCallback(() => setView('run'), [])
  const close = useCallback(() => setView(null), [])

  const showFailures = useCallback((nodeId: string, functionName?: string) => {
    if (nodeId) openStep({ nodeId, functionName: functionName ?? failures[nodeId]?.groups[0]?.fn_name ?? '' }, 'badge')
    else setView('run')
  }, [openStep, failures])

  const openForRun = useCallback((req: Partial<RunReportRequest> | undefined) => {
    if (!req?.functionName || !req.runId) {
      console.warn('[StepView] open run: incomplete request', req)
      return
    }
    openStep({ nodeId: null, functionName: req.functionName, runId: req.runId }, 'runs tab')
  }, [openStep])
  useEffect(() => {
    const onOpen = (e: Event) => openForRun((e as CustomEvent<RunReportRequest>).detail)
    window.addEventListener(OPEN_RUN_REPORT_EVENT, onOpen)
    return () => window.removeEventListener(OPEN_RUN_REPORT_EVENT, onOpen)
  }, [openForRun])

  useBackendMessage(useCallback((msg) => {
    const kind = (msg.type ?? msg.method) as string | undefined
    const params = (msg.params ?? msg) as Record<string, unknown>
    if (kind === 'open_run_report') openForRun(params as Partial<RunReportRequest>)
    if (kind === 'show_failures') showFailures((params.node_id as string | null | undefined) ?? '')
    if (kind !== 'run_done') return
    const entries = readReports(params.reports)
    if (entries.length === 0) return
    for (const e of entries) if (e.node_id) ended.current.set(e.node_id, e.run_ids)
    const seen = ++endsSeen.current
    setRunsEnded(seen)
    const runIds = entries.flatMap(e => e.run_ids)
    const read = runIds.length === 0
      ? Promise.resolve([] as RunSummary[])
      : callBackend('run_report', { part: 'runs', run_ids: runIds })
        .then(r => (r as { runs: RunSummary[] }).runs)
        .catch(err => {
          console.warn(`[StepView] counts of ${runIds.length} run(s) unavailable: ${(err as Error).message}`)
          return [] as RunSummary[]
        })
    void read.then(summaries => {
      if (seen !== endsSeen.current) {
        console.info('[StepView] counts of an earlier run dropped: a newer run has ended')
        return
      }
      const rows = runRows(entries, summaries)
      setLastRun(rows)
      const open = opensByItself(autoOpenRef.current, rows)
      console.info(`[StepView] run_done ${String(params.run_id)}: ${rows.length} line(s), every-run=${autoOpenRef.current}, ${open ? 'opening' : 'not opening'}`)
      if (!open) return
      if (rows.length === 1) openStep(rows[0], 'run')
      else setView('run')
    })
  }, [openForRun, openStep, showFailures]))

  return (
    <StepViewContext.Provider value={{
      view, step, pathNode, lastRun, runsEnded, endedRunsOf, openStep, showFailures, showRun, close, autoOpen, setAutoOpen,
    }}>
      {children}
    </StepViewContext.Provider>
  )
}

export function useStepView() {
  const ctx = useContext(StepViewContext)
  if (!ctx) throw new Error('useStepView must be used within StepViewProvider')
  return ctx
}
