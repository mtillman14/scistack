/**
 * Which runs the canvas's RunsDock lists (docs/claude/left-panel.md).
 *
 * Run HISTORY belongs to the left panel's Runs tab (stored `_run_summary`
 * rows). The dock is for runs in flight: progress, current combo, cancel.
 * It also keeps the ONE run that finished last, because its error text and
 * raw log live only in this in-memory list; drop it and a failure you just
 * caused has nowhere on the canvas to read why.
 *
 * Both GUIs have the left panel (VS Code's Activity Bar view, the browser's
 * left column), so the rule is the same in both.
 *
 * React-free so node --test can run it (tsconfig.test.json).
 */

export type DockStatus = 'running' | 'cancelling' | 'cancelled' | 'done' | 'error' | 'unknown'

export interface DockRun {
  run_id: string
  status: DockStatus
}

export function isInFlight(status: DockStatus): boolean {
  return status === 'running' || status === 'cancelling'
}

/**
 * `runs` is newest first (RunLogContext order); the result keeps that order:
 * every in-flight run, plus the newest finished one.
 */
export function dockRuns<T extends DockRun>(runs: T[]): T[] {
  const lastFinished = runs.find(r => !isInFlight(r.status))
  return runs.filter(r => isInFlight(r.status) || r === lastFinished)
}
