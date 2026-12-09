/**
 * The input handles of a glue node, piped first. React-free so node can test it.
 *
 * A glue node draws one `in__<param>` handle per parameter, in signature order
 * (the backend sends `input_params` in that order). The FIRST parameter is the
 * piped input: the table, constant or path flowing on to the consuming
 * function. Every other parameter is an EXTRA input, a constant fed by a
 * single-valued Parameter node. The backend owns this rule
 * (scistack_gui/domain/glue_extras.py, `piped_param`); this only shows it.
 * docs/claude/free-code-glue-nodes.md §4b.
 */

export interface GlueHandle {
  id: string
  label: string
  title: string
  piped: boolean
}

export function glueHandles(inputParams: Record<string, string>): GlueHandle[] {
  const entries = Object.entries(inputParams)
  return entries.map(([param, type], i) => {
    const piped = i === 0
    const role = piped
      ? 'piped input'
      : 'extra input: wire a single-valued Parameter'
    const typed = type ? `${param}: ${type}` : param
    return {
      id: `in__${param}`,
      label: param,
      title: entries.length > 1 ? `${typed} (${role})` : typed,
      piped,
    }
  })
}

/** "+2 extra inputs", or '' for a one-parameter glue. */
export function extraInputsNote(inputParams: Record<string, string>): string {
  const n = Math.max(Object.keys(inputParams).length - 1, 0)
  if (n === 0) return ''
  return `+${n} extra input${n === 1 ? '' : 's'}`
}
