/**
 * The NAME of a node's output path (``PathOutput(template, name=...)``): the
 * figure's identity (``scidb.model.figure_identity``). Renaming makes a new
 * figure; the old records stay. Pure: `npm test` runs it.
 */

/** Why *name* cannot be an output name, or null. Mirrors scifor's
 *  ``validate_path_output_name`` (non-empty, no surrounding whitespace). */
export function outputNameProblem(name: string): string | null {
  if (!name.trim()) return 'A name is required: it is which figure this is.'
  if (name !== name.trim()) return 'No spaces at the start or end.'
  return null
}

/** The name the run uses when none is stated: the function without
 *  ``plot_`` / ``stat_`` (``figure_identity.default_output_name``). */
export function defaultOutputName(functionName: string): string {
  const bare = functionName.split('.').pop() ?? functionName
  return bare.replace(/^(plot_|stat_)/, '') || bare
}

/** A `plot_` node's Output section, as the backend resolves it
 *  (`graph_service._figure_output_setting`, the rules a run uses). */
export interface FigureOutput {
  /** The argument that receives the path; `figure_path` when none does; null
   *  while an argument is unconnected, so nothing is saved yet. */
  param: string | null
  /** The key the setting is stored under. */
  key: string
  default_template: string
  default_name: string
  /** The project's plot folder, as the Paths popup states it. */
  folder: string
}

/** What to store for this path and name: nothing when both are the defaults,
 *  so the node follows the defaults. A blank path is the default one. */
export function figureOutputPatch(output: FigureOutput, template: string, name: string): {
  pathOutputs: Record<string, string>
  pathOutputNames: Record<string, string>
} {
  const path = template.trim() || output.default_template
  const called = name.trim() || output.default_name
  if (path === output.default_template && called === output.default_name) {
    return { pathOutputs: {}, pathOutputNames: {} }
  }
  return { pathOutputs: { [output.key]: path }, pathOutputNames: { [output.key]: called } }
}
