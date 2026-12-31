/**
 * Show one step of the open pipeline in the Step view (the left panel's Steps
 * tab). The same window-event pattern as `showPipeline`: StepPanel listens for
 * this event, and for the `show_step` message the VS Code extension forwards.
 */

export interface ShowStepRequest {
  node_id: string
  /** The function's name. */
  name: string
  /** Show only the rows in these states; [] = every row. */
  states: string[]
}

export const SHOW_STEP_EVENT = 'scistack:show-step'

export function showStep(req: ShowStepRequest): void {
  window.dispatchEvent(new CustomEvent(SHOW_STEP_EVENT, { detail: req }))
}
