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
