import { describeKeep, type SelectionLike } from '../Sidebar/columnSelectionText.js'

/**
 * The tooltip on a function node's column-selection chip.
 *
 * Pure (no React) so `npm test` can pin it: from 2026-09-19 (1c9716d4) until
 * 2026-12-20 the template lost its interpolations and every chip read
 * "'' is set to  here", so the one place the canvas explains "the last run
 * did not use this selection" said nothing (.claude/plan-gui-state-one-owner.md,
 * stage 1).
 *
 * `reason` is graph_builder.mark_unused_intent's code: 'script_run',
 * 'never_run', or anything else for "ran before this selection was made".
 */
export function columnChipTitle(
  param: string,
  text: string,
  unused: UnusedSelection | undefined,
): string {
  if (unused && filterGone(unused)) {
    return `'${param}' has no filter now, but the last run kept only ${describeKeep(unused.recorded?.keep)}. Run again to use all of it.`
  }
  if (!unused) {
    return `'${param}' is restricted to ${text}. Change it in the function node’s Inputs section in the sidebar.`
  }
  const why = unused.reason === 'script_run'
    ? 'came from a script (which reads source only) and did not use it.'
    : unused.reason === 'never_run'
      ? 'has not happened yet.'
      : 'ran before this selection was made.'
  return `'${param}' is set to ${text} here, but the last run ${why} See the Inputs section.`
}

export interface UnusedSelection {
  reason: string
  stated?: SelectionLike | null
  recorded?: SelectionLike | null
}

/** The input states nothing, but the last run's results are filtered: the
 *  filter was removed since, or a script applied one. */
export function filterGone(unused: UnusedSelection | undefined): boolean {
  return !!unused && unused.stated === null && !!unused.recorded?.keep
}
