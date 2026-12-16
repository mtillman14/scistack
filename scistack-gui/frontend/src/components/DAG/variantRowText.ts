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
