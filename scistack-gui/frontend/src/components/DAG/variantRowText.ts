/**
 * The text of one variant chip on a Function node: its constants, then the run
 * options that set it apart from the node's other variants.
 *
 * Which options those are is scidb's answer
 * (`provenance.query.distinguishing_run_options`), sent on each row; nothing
 * here compares rows.
 *
 * React-free so `npm test` can run it.
 */

export interface VariantRowText {
  constants: Record<string, unknown>
  /** e.g. "distribute=group"; empty or absent when there is nothing to add. */
  distinguishing_options?: string
}

export function variantRowText(row: VariantRowText): string {
  const parts = Object.entries(row.constants).map(([k, val]) => `${k}=${val}`)
  if (row.distinguishing_options) parts.push(row.distinguishing_options)
  return parts.join(', ')
}

/** A recorded call that holds no data now (graph_builder.attach_history_rows). */
export interface HistoryRowText {
  constants?: Record<string, unknown> | null
  /** The run's options in full, e.g. "distribute=group". */
  run_options?: string | null
}

/**
 * The text of one history row, drawn only while "Show history" is on: the
 * same words a live chip would use, with the run's options in full (a history
 * row is often a run the node was since re-run away from), marked "(history)".
 */
export function historyRowText(row: HistoryRowText): string {
  const text = variantRowText({
    constants: row.constants ?? {},
    distinguishing_options: row.run_options ?? undefined,
  })
  return text ? `${text} (history)` : 'history'
}
