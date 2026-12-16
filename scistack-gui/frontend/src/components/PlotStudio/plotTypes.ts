/**
 * Figure hooks and new code files in Plot Studio: the React-free parts.
 *
 * Every RULE is the backend's: what each option's control is
 * (`custom.inspect_function`), what a hook is (`scidb.figure_hooks`). This
 * module only edits the hook list the way the controls ask.
 */

/** One option control (`scistackplot.OptionInfo.to_dict`). */
export interface OptionControl {
  name: string
  default: unknown
  control: 'toggle' | 'integer' | 'number' | 'choice' | 'text'
  choices: (string | number | boolean)[]
  nullable: boolean
}

/** What an option's control shows: the value set, else the default. */
export function optionValue(control: OptionControl, values: Record<string, unknown> | undefined): unknown {
  return values && control.name in values ? values[control.name] : control.default
}

/** A typed control value as the option's JSON value (or undefined: refuse). */
export function parseOption(control: OptionControl, raw: string | boolean): unknown {
  if (control.control === 'toggle') return Boolean(raw)
  const text = String(raw)
  if (text.trim() === '') return control.nullable ? null : undefined
  if (control.control === 'integer') {
    const n = Number(text)
    return Number.isInteger(n) ? n : undefined
  }
  if (control.control === 'number') {
    const n = Number(text)
    return Number.isFinite(n) ? n : undefined
  }
  if (control.control === 'choice') {
    return control.choices.find(c => String(c) === text)
  }
  return text
}

// ---------------------------------------------------------------------------
// Figure hooks
// ---------------------------------------------------------------------------

/** One ``[[figure_hooks]]`` entry as ``plot_figure_hooks`` takes it. */
export type HookEntry = { function: string } & Record<string, unknown>

/** What ``plot_figure_hooks`` returns for one hook. */
export interface HookInfo {
  function: string
  /** "before": it sets plt.rcParams and the figure is drawn with them.
   *  "after" (the default): it edits the finished figure. */
  when?: string
  options: Record<string, unknown>
  problem: string | null
  label?: string
  description?: string
  controls?: OptionControl[]
  option_values?: Record<string, unknown>
  notes?: string[]
}

/** The list to write back: each hook's function, when it runs ("after" is
 *  left out, as in the config) and the options it has set. */
export function hookEntries(hooks: HookInfo[]): HookEntry[] {
  return hooks.map(h => ({
    function: h.function,
    ...(h.when && h.when !== 'after' ? { when: h.when } : {}),
    ...h.options,
  }))
}

export function addHook(entries: HookEntry[], name: string, when: 'before' | 'after' = 'after'): HookEntry[] {
  return [...entries, { function: name, ...(when === 'before' ? { when } : {}) }]
}

export function removeHook(entries: HookEntry[], index: number): HookEntry[] {
  return entries.filter((_, i) => i !== index)
}

/** Move one hook up (-1) or down (+1); out of range leaves the list as is. */
export function moveHook(entries: HookEntry[], index: number, delta: -1 | 1): HookEntry[] {
  const to = index + delta
  if (to < 0 || to >= entries.length) return entries
  const next = [...entries]
  ;[next[index], next[to]] = [next[to], next[index]]
  return next
}

/** One hook's option set (``undefined``: back to its default). */
export function setHookOption(entries: HookEntry[], index: number, name: string, value: unknown): HookEntry[] {
  return entries.map((entry, i) => {
    if (i !== index) return entry
    const next: HookEntry = { ...entry }
    if (value === undefined) delete next[name]
    else next[name] = value
    return next
  })
}

/** A name the backend would accept for a new file of ``kind``; the reason
 *  otherwise. The backend checks again (`template_source`). */
export function newFileNameProblem(kind: 'plot_function' | 'hook', name: string): string | null {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) return 'Use letters, digits and _ only, not starting with a digit.'
  if (kind === 'plot_function' && !name.startsWith('plot_')) return "A plot function's name starts with plot_ (for example plot_raincloud)."
  if (kind === 'hook' && /^(plot_|stat_|_)/.test(name)) return "A hook's name does not start with plot_, stat_ or _."
  return null
}
