/**
 * User plot types and figure hooks in Plot Studio: the React-free parts.
 * .claude/plan-plot-types-first-class.md.
 *
 * Every RULE is the backend's: which types exist, where they are available
 * and why not (`custom.plot_type_entries`), what each option's control is
 * (`custom.inspect_function`), which slots a type has, what a hook is
 * (`scidb.figure_hooks`). This module only groups what it is given and
 * edits the spec / hook list the way the controls ask.
 */

import type { PlotSpec } from '../../generated/api-types.js'
import { leadLayer, setLayerSetting } from './layers.js'

/** One option control (`scistackplot.OptionInfo.to_dict`). */
export interface OptionControl {
  name: string
  default: unknown
  control: 'toggle' | 'integer' | 'number' | 'choice' | 'text'
  choices: (string | number | boolean)[]
  nullable: boolean
}

/** A plot type's own summary (`CustomSignature.summary`). */
export interface PlotTypeSummary {
  function: string
  label: string
  description: string
  level: 'panel' | 'figure'
  slots: string[]
  options: OptionControl[]
  hidden_options: string[]
  accepts: { shapes: string[]; needs_sample: boolean }
  accepts_context: boolean
  /** The library it comes from, or null for the project's own code. */
  section: string | null
}

/** A slot after the first: the variable it draws (``custom.inputs``) and the
 *  variables it may hold (``custom_plot_service._slot_choices``). */
export interface SlotChoice {
  param: string
  variable: string | null
  choices: string[]
}

/** The fields of a kind-grid entry this module reads. */
export interface GridEntry {
  kind: string
  function?: string
  type?: PlotTypeSummary
}

export interface GridSection<T extends GridEntry> {
  /** Null: the only section, shown without a heading. */
  title: string | null
  entries: T[]
}

/**
 * The Chart grid's sections: the built-in kinds, then the project's own plot
 * types, then each library's. With no user types there is one untitled
 * section, so the grid looks as it always did.
 */
export function gridSections<T extends GridEntry>(entries: T[]): GridSection<T>[] {
  const builtIn = entries.filter(e => !e.function)
  const users = entries.filter(e => e.function)
  if (users.length === 0) return [{ title: null, entries: builtIn }]
  const sections: GridSection<T>[] = [{ title: 'Built-in', entries: builtIn }]
  const own = users.filter(e => !e.type?.section)
  if (own.length) sections.push({ title: 'This project', entries: own })
  const libraries = [...new Set(users.map(e => e.type?.section).filter((s): s is string => !!s))].sort()
  for (const library of libraries) {
    sections.push({ title: library, entries: users.filter(e => e.type?.section === library) })
  }
  return sections
}

type CustomSpec = Pick<PlotSpec, 'layers'>

/** The layer a plot type draws: the lead, when it names a function. */
function customLayer(spec: CustomSpec) {
  const lead = leadLayer(spec)
  return lead?.custom ? lead : null
}

/** ``spec`` with one plot-type option set, or reset to the function's
 *  default (``value === undefined`` removes it from ``custom.options``). */
export function withOption<S extends CustomSpec>(spec: S, name: string, value: unknown): S {
  const layer = customLayer(spec)
  if (!layer?.custom) return spec
  const options = { ...(layer.custom.options ?? {}) }
  if (value === undefined) delete options[name]
  else options[name] = value as string | number | boolean | null
  return setLayerSetting(spec, layer.name, 'custom', { ...layer.custom, options })
}

/** ``spec`` with one data slot of the plot type filled (or cleared): its
 *  data parameters are the layer's slots. */
export function withSlot<S extends CustomSpec>(spec: S, param: string, variable: string | null): S {
  const layer = customLayer(spec)
  if (!layer) return spec
  const slots = { ...(layer.slots ?? {}) }
  if (variable) slots[param] = { variable }
  else delete slots[param]
  return setLayerSetting(spec, layer.name, 'slots', slots)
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
  options: Record<string, unknown>
  problem: string | null
  label?: string
  description?: string
  controls?: OptionControl[]
  option_values?: Record<string, unknown>
  notes?: string[]
}

/** The list to write back: each hook's function and the options it has set. */
export function hookEntries(hooks: HookInfo[]): HookEntry[] {
  return hooks.map(h => ({ function: h.function, ...h.options }))
}

export function addHook(entries: HookEntry[], name: string): HookEntry[] {
  return [...entries, { function: name }]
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
export function newFileNameProblem(kind: 'plot_type' | 'hook', name: string): string | null {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) return 'Use letters, digits and _ only, not starting with a digit.'
  if (kind === 'plot_type' && !name.startsWith('plot_')) return "A plot type's name starts with plot_ (for example plot_raincloud)."
  if (kind === 'hook' && /^(plot_|stat_|_)/.test(name)) return "A hook's name does not start with plot_, stat_ or _."
  return null
}
