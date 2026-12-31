/**
 * Show a pipeline on the canvas, opening its tab if it is closed. The same
 * window-event pattern as `openRunReport`: ScopeContext owns which canvas
 * shows and listens for this event, and for the `show_pipeline` message the VS
 * Code extension forwards from its left panel.
 */

export interface ShowPipelineRequest {
  pipeline_id: string
  name: string
  /** For scistack-debug.log: list, start, new, copy, import, link. */
  source: string
}

export const SHOW_PIPELINE_EVENT = 'scistack:show-pipeline'

export function showPipeline(req: ShowPipelineRequest): void {
  window.dispatchEvent(new CustomEvent(SHOW_PIPELINE_EVENT, { detail: req }))
}
