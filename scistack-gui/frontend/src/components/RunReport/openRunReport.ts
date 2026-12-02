/**
 * Open the run report window on one stored run (the left panel's Runs tab,
 * double-click a card). The same window-event pattern as `openDataView`:
 * RunReportContext owns the window and listens for this event, and for the
 * `open_run_report` message the VS Code extension forwards from its side panel.
 */

export interface RunReportRequest {
  functionName: string
  /** scidb's run id (`list_runs` / `run_report` share it). */
  runId: string
}

export const OPEN_RUN_REPORT_EVENT = 'scistack:open-run-report'

export function openRunReport(req: RunReportRequest): void {
  console.info('[RunReport] open run', req)
  window.dispatchEvent(new CustomEvent(OPEN_RUN_REPORT_EVENT, { detail: req }))
}
