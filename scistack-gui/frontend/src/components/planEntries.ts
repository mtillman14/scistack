/**
 * The plan-preview dialog's rows (PipelineRunController's PlanPreviewDialog).
 *
 * execution_service.plan_pipeline owns what Run will do: it lists EVERY
 * canvas step with its language, and a step that won't run carries a
 * skip_reason (plan-duckdb-owned-state C4). This module only reads that.
 */

export interface PlanEntry {
  step: string
  pipeline: string
  language: 'python' | 'matlab' | null
  endpoint: boolean
  state: 'green' | 'red' | 'unknown'
  /** null when the route has no dry-run (MATLAB). */
  n_combos: number | null
  skip_reason?: string
}

/** The steps that will run, once each. Run is enabled when this is not
 *  empty, whatever the steps' language (until 2026-12-07 an all-MATLAB
 *  submodule planned zero steps and Run stayed disabled). */
export function runnableSteps(entries: PlanEntry[] | null): string[] {
  return [...new Set((entries ?? []).filter(e => !e.skip_reason).map(e => e.step))]
}
