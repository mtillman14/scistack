/**
 * What the left panel (SidePanel.tsx) needs from wherever it is mounted.
 * The panel is the same React code in both GUIs; only its host differs
 * (docs/claude/left-panel.md):
 *
 * | Job                   | VS Code (extension/src/sidePanel.ts) | Browser (App.tsx)            |
 * |-----------------------|--------------------------------------|------------------------------|
 * | session + root graph  | `side_get_state` / `side_state`      | page's db + rootGraphStore   |
 * | open the data view    | `side_reveal_step` → revealStep      | openDataView() directly      |
 * | Open Pipeline button  | `side_open_pipeline`                 | none: the page is a pipeline |
 * | open a run's report   | `side_open_run_report` → canvas      | openRunReport() directly     |
 * | show a pipeline       | `side_show_pipeline` → canvas        | showPipeline() directly      |
 *
 * Every other call (`list_runs`, `list_data_tables`) goes through
 * callBackend in both, which already reaches the right server.
 */

import { addNotificationHandler, callBackend } from '../api'
import { openDataView } from '../components/DataView/openDataView'
import { openRunReport, type RunReportRequest } from '../components/RunReport/openRunReport'
import { showPipeline, type ShowPipelineRequest } from '../components/Pipelines/showPipeline'
import type { GraphPayload } from './pipelineTreeCore'
import { latestRootGraph, subscribeRootGraph } from './rootGraphStore'

export interface SideState {
  session: { id: string; label: string } | null
  graph: GraphPayload | null
}

export interface RevealRequest {
  node_id: string | null
  variables: string[]
  states: string[]
}

export interface SideHost {
  kind: 'vscode' | 'browser'
  getState(): Promise<SideState>
  /** Called with the new state whenever the session or its graph changes. */
  subscribe(fn: (s: SideState) => void): () => void
  reveal(req: RevealRequest): void
  /** The run report window (the canvas owns it) on one stored run. */
  openRunReport(req: RunReportRequest): void
  /** Put a pipeline on the canvas, opening its tab if it is closed. */
  showPipeline(req: ShowPipelineRequest): void
  /** Null where there is nothing to open (the browser page IS the pipeline). */
  openPipeline: (() => void) | null
}

export const vscodeSideHost: SideHost = {
  kind: 'vscode',
  getState: () => callBackend('side_get_state') as Promise<SideState>,
  subscribe: fn =>
    addNotificationHandler(msg => {
      if (msg.method === 'side_state') fn(msg.params as SideState)
    }),
  reveal: req => {
    void callBackend('side_reveal_step', { ...req }).catch(err => console.warn('[side] reveal failed', err))
  },
  openRunReport: req => {
    void callBackend('side_open_run_report', { ...req }).catch(err => console.warn('[side] open run report failed', err))
  },
  showPipeline: req => {
    void callBackend('side_show_pipeline', { ...req }).catch(err => console.warn('[side] show pipeline failed', err))
  },
  openPipeline: () => {
    void callBackend('side_open_pipeline')
  },
}

/** The browser page's host: one server, one database, named `label`. */
export function browserSideHost(label: string): SideHost {
  const state = (): SideState => ({
    session: { id: 'browser', label },
    graph: latestRootGraph() as GraphPayload | null,
  })
  return {
    kind: 'browser',
    getState: () => Promise.resolve(state()),
    subscribe: fn => subscribeRootGraph(() => fn(state())),
    reveal: req => openDataView({ variables: req.variables.length ? req.variables : null, states: req.states }),
    openRunReport,
    showPipeline,
    openPipeline: null,
  }
}
