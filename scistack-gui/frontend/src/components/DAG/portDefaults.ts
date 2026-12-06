/**
 * Display and parsing for submodule input-port defaults
 * (docs/claude/defaults-and-port-defaults.md). The backend decides every fact:
 * which ports have a default (`port_defaults`, the definition) and which
 * defaults actually feed something (`defaults_in_use`, the resolver's answer
 * under one wiring). This file only words them and parses what a person types.
 */

/** What a placement node carries about its ports' defaults. */
export interface PortDefaultsData {
  /** `{port name: value}` for the input ports that have a default. */
  port_defaults?: Record<string, unknown>
  /** Names whose default feeds something now (nothing connected anywhere). */
  defaults_in_use?: string[]
}

/** A short, stable display of a default value. */
export function formatDefault(value: unknown, limit = 40): string {
  let text: string
  if (value === null || value === undefined) text = 'None'
  else if (typeof value === 'boolean') text = value ? 'True' : 'False'
  else if (typeof value === 'string') text = JSON.stringify(value)
  else {
    try {
      text = JSON.stringify(value)
    } catch {
      text = String(value)
    }
  }
  return text.length > limit ? `${text.slice(0, limit - 1)}…` : text
}

/**
 * The value a person typed. JSON first (numbers, lists, tables, quoted text),
 * then Python's spellings of True / False / None, else the text itself as a
 * string. Empty input is `undefined`: nothing to set.
 */
export function parseDefaultText(text: string): { value: unknown } | undefined {
  const t = text.trim()
  if (!t) return undefined
  if (t === 'True') return { value: true }
  if (t === 'False') return { value: false }
  if (t === 'None' || t === 'null') return { value: null }
  try {
    return { value: JSON.parse(t) }
  } catch {
    return { value: t }
  }
}

/** The text typed into the editor to stand for *value* (round-trips). */
export function defaultEditText(value: unknown): string {
  if (typeof value === 'string') {
    // Plain text stays plain unless it would parse as something else.
    const parsed = parseDefaultText(value)
    return parsed && parsed.value === value ? value : JSON.stringify(value)
  }
  return formatDefault(value, Number.POSITIVE_INFINITY)
}

/** The hover text of one input handle on a placement. */
export function inputHandleTitle(name: string, data: PortDefaultsData): string {
  const defaults = data.port_defaults ?? {}
  if (!(name in defaults)) return name
  const shown = formatDefault(defaults[name])
  if ((data.defaults_in_use ?? []).includes(name)) {
    return `${name} = ${shown} (its default: nothing is connected)`
  }
  return `${name}: connected, so its default ${shown} is not used`
}

/** One line per default in use, for under the placement's name. */
export function defaultsInUseLines(data: PortDefaultsData): string[] {
  const defaults = data.port_defaults ?? {}
  return (data.defaults_in_use ?? [])
    .filter(name => name in defaults)
    .map(name => `${name} = ${formatDefault(defaults[name], 24)}`)
}

/** What a port feeds right now, as get_port_default_info reports it. */
export type PortFeeding =
  | { source: 'connected'; from?: string[] }
  | { source: 'default'; port: string; own: boolean }
  | { source: 'open' }
  | { source: 'nothing' }

/** The panel's "Now feeding" sentence. */
export function feedingText(feeding: PortFeeding): string {
  switch (feeding.source) {
    case 'connected':
      return feeding.from?.length
        ? `Connected: ${feeding.from.join(', ')}. The default is kept but not used.`
        : 'Connected on a placement. The default is kept but not used.'
    case 'default':
      return feeding.own
        ? 'Nothing is connected, so this default is used.'
        : `Nothing is connected; an outer submodule's default (${feeding.port}) is used.`
    case 'open':
      return 'Nothing is connected and there is no default: steps fed by this port cannot run.'
    case 'nothing':
      return 'This port does not feed any argument yet.'
  }
}

/** Heading of a suggestion group. */
export const SUGGESTION_SOURCES: Record<string, string> = {
  connected: 'Connected now',
  history: 'Used before',
  signature: 'Function default',
}
