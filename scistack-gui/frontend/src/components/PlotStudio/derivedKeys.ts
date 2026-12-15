/**
 * Derived keys: keys the data does not store, read off another key's levels
 * or off a table's column names (`PlotSpec.derived_keys` for one plot,
 * `scidb.store.derived_keys` for the project; what a definition DOES to a
 * table is `scistackplot.reduce.derived_keys`).
 *
 * Here: the edits behind the editors (the project's dialog, a plot's own
 * overrides). Pure, so `npm test` runs them. Every edit works on a plain
 * `{name: {source, levels}}` map, so the project's store and a plot's spec
 * share them.
 */

import type { DerivedKey, FactorVariable, Filter, PlotSpec } from '../../generated/api-types.js'
import { comparisonsOf, groupingInUse, removeComparison } from './keyMatches.js'
import { groupingName, removeGroupingVariable } from './layers.js'

/** One definition (the generated spec type). `source` null: the column
 *  names of a table-valued variable; otherwise the key whose levels are mapped. */
export type { DerivedKey }

export type DerivedKeys = Record<string, DerivedKey>

interface KeyedLayer {
  name?: string
  group_by?: string[] | null
  colour_by?: unknown
  level?: string | null
  /** The layer's own row filters (`Layer.where`): one on a key follows it. */
  where?: Filter[] | null
}

export interface KeyedSpec {
  derived_keys?: DerivedKeys | null
  figure_level?: string | null
  /** The keys that are a figure each (`PlotSpec.figure_by`, the key board's). */
  figure_by?: string[] | null
  key_order?: string[] | null
  layers?: KeyedLayer[]
  /** Key comparisons (`PlotSpec.key_matches`; edited in `keyMatches.ts`). */
  key_matches?: string[][] | null
  factor_variables?: FactorVariable[] | null
  /** Row filters (`PlotSpec.filters`): one on a key follows its rename. */
  filters?: Filter[] | null
  roles?: Record<string, unknown> | null
  groups?: string[] | null
  color?: string | null
  mark_level?: string | null
}

const WHOLE = '*'

const sourceOf = (key: DerivedKey): string | null => key.source ?? null

/** Whether a key is a COMPARISON key: its two levels are read off whether
 *  `source` and `compare_with` agree on a row, not off one key's levels
 *  (`scistackplot.model.derived.DerivedKey.is_comparison`). */
export function isComparison(key: DerivedKey | undefined): boolean {
  return !!key && key.compare_with !== null && key.compare_with !== undefined && key.compare_with !== ''
}

/** The names of the keys read from `source` (null: column names), in the
 *  order they were added. A comparison key maps no level of its first side,
 *  so it is never one of them (its editor is `ComparisonKeysEditor`). */
export function keysFrom(keys: DerivedKeys | null | undefined, source: string | null): string[] {
  return Object.entries(keys ?? {})
    .filter(([, key]) => !isComparison(key) && sourceOf(key) === source)
    .map(([name]) => name)
}

/** Every source some MAPPING key is read from, column names (null) first. */
export function sourcesOf(keys: DerivedKeys | null | undefined): (string | null)[] {
  const all = Object.values(keys ?? {}).filter(key => !isComparison(key)).map(sourceOf)
  return [...new Set(all)].sort((a, b) => (a === null ? -1 : b === null ? 1 : a.localeCompare(b)))
}

/** A name no key has yet: "Key", "Key 2", … */
export function freshKeyName(keys: DerivedKeys | null | undefined, taken: string[] = []): string {
  const used = new Set([...taken, ...Object.keys(keys ?? {})])
  for (let n = 1; ; n += 1) {
    const name = n === 1 ? 'Key' : `Key ${n}`
    if (!used.has(name)) return name
  }
}

/** A new key read from `source`, every one of `levels` its own derived
 *  level to start from (what a variable whose columns already ARE the
 *  levels needs: HIP, KNEE, ANKLE). The same map for an empty or taken name. */
export function addKey(keys: DerivedKeys, name: string, source: string | null, levels: string[]): DerivedKeys {
  if (!name.trim() || name in keys) return keys
  return { ...keys, [name.trim()]: { source, levels: Object.fromEntries(levels.map(l => [l, l])) } }
}

/** One source level's derived level. An empty one leaves the level out of
 *  the key (and so out of the plot). */
export function setLevel(keys: DerivedKeys, name: string, level: string, derived: string): DerivedKeys {
  const key = keys[name]
  if (!key) return keys
  const levels = { ...(key.levels ?? {}) }
  if (derived.trim()) levels[level] = derived.trim()
  else delete levels[level]
  return { ...keys, [name]: { ...key, levels } }
}

/** `key` with a side that named `from` naming `to` instead (a comparison
 *  key follows a rename of the key it compares). */
function followingSide(key: DerivedKey, from: string, to: string): DerivedKey {
  if (!isComparison(key) || (key.source !== from && key.compare_with !== from)) return key
  return {
    ...key,
    source: key.source === from ? to : key.source,
    compare_with: key.compare_with === from ? to : key.compare_with,
  }
}

/** `from` renamed to `to`, in place. The same map for an empty name, an
 *  unknown key, or a name another key has. A comparison key that compares
 *  `from` compares `to` from then on. */
export function renameKey(keys: DerivedKeys, from: string, to: string): DerivedKeys {
  const name = to.trim()
  if (!(from in keys) || !name || name === from || name in keys) return keys
  return Object.fromEntries(
    Object.entries(keys).map(([k, key]) => [k === from ? name : k, followingSide(key, from, name)]),
  )
}

export function removeKey(keys: DerivedKeys, name: string): DerivedKeys {
  if (!(name in keys)) return keys
  const { [name]: _gone, ...rest } = keys
  return rest
}

// --- a plot following its keys ------------------------------------------------

const swapped = (keys: string[], from: string, to: string | null) =>
  keys.flatMap(k => (k !== from ? [k] : to === null ? [] : [to]))

/** Each layer's Group by and Colour by with the key `from` renamed to `to`
 *  (null: taken out). THE one place a layer follows a key that is renamed
 *  or removed: the figure's own colour followed such an edit and a layer's
 *  did not, which left the layer naming a key that no longer existed
 *  (found 2026-12-12). The same array when nothing named it. */
export function layersFollowingKey<L extends KeyedLayer>(layers: L[], from: string, to: string | null): L[] {
  if (!layers.some(l => l.colour_by === from || l.group_by?.includes(from) || l.where?.some(f => f.column === from))) return layers
  return layers.map(layer => {
    const out = { ...layer }
    if (layer.group_by) out.group_by = swapped(layer.group_by, from, to)
    if (layer.where?.some(f => f.column === from)) {
      const where = layer.where.flatMap(f => (f.column !== from ? [f] : to === null ? [] : [{ ...f, column: to }]))
      if (where.length > 0) out.where = where
      else delete out.where
    }
    if (layer.colour_by === from) {
      if (to === null) delete out.colour_by
      else out.colour_by = to
    }
    return out
  })
}

/** The figures' keys (`PlotSpec.figure_by`) following a key: renamed in
 *  place, or taken out (`to` null). The level is written as the backend
 *  lowers the set (`partition.figure_nesting`: its last key, the whole
 *  dataset for none), so the two never disagree on the way there. Nothing
 *  for a plot that stores no set, or whose set does not name the key. */
export function figuresFollowingKey(
  spec: Pick<KeyedSpec, 'figure_by'>, from: string, to: string | null,
): { figure_by?: string[]; figure_level?: string } {
  if (!spec.figure_by?.includes(from)) return {}
  const by = swapped(spec.figure_by, from, to)
  return { figure_by: by, figure_level: by.length > 0 ? by[by.length - 1] : WHOLE }
}

/** Everywhere a plot names a key: the figure level, the grouping order,
 *  each layer's Group by and Colour by, and the pairs that must agree.
 *  `to` null removes it. */
export function specFollowingKey<S extends KeyedSpec>(spec: S, from: string, to: string | null): S {
  const next: S = { ...spec }
  if (spec.figure_level === from) next.figure_level = to ?? WHOLE
  Object.assign(next, figuresFollowingKey(spec, from, to))
  if (spec.key_order) next.key_order = swapped(spec.key_order, from, to)
  if (spec.layers) next.layers = layersFollowingKey(spec.layers, from, to)
  // A comparison's keys are its first two elements (a third says "differ",
  // `keyMatches.ts`): it follows a rename; one that lost a key says nothing.
  const names = (pair: string[]) => pair.slice(0, 2).includes(from)
  if (spec.key_matches?.some(names)) {
    next.key_matches = spec.key_matches
      .filter(pair => to !== null || !names(pair))
      .map(pair => pair.map((k, i) => (i < 2 && k === from && to !== null ? to : k)))
  }
  // A filter on the key follows it too: left behind, it named a column that
  // no longer exists and filtered nothing, in silence (found 2026-12-13).
  if (spec.filters?.some(f => f.column === from)) {
    next.filters = spec.filters.flatMap(f => (f.column !== from ? [f] : to === null ? [] : [{ ...f, column: to }]))
  }
  return next
}

/** The plot's own keys replaced by `keys`, the rest of the spec following a
 *  rename (`renamedFrom` -> `renamedTo`) or a removal (`renamedTo` null). */
export function withOwnKeys<S extends KeyedSpec>(
  spec: S, keys: DerivedKeys, renamedFrom?: string, renamedTo?: string | null,
): S {
  const next: S = { ...spec }
  if (Object.keys(keys).length > 0) next.derived_keys = keys
  else delete next.derived_keys
  return renamedFrom === undefined ? next : specFollowingKey(next, renamedFrom, renamedTo ?? null)
}

// --- the project's keys and a plot's overrides --------------------------------

/** The definitions in effect for a plot: the project's, the plot's own
 *  winning by name (`scistackplot.model.derived.merged`). */
export function effectiveKeys(project: DerivedKeys | null | undefined, own: DerivedKeys | null | undefined): DerivedKeys {
  return { ...(project ?? {}), ...(own ?? {}) }
}

/** Where a key in effect comes from: the project's as it is, the plot's own
 *  change to a project key, or a key only this plot has. */
export type KeyOrigin = 'project' | 'override' | 'plot'

export function originOf(project: DerivedKeys | null | undefined, own: DerivedKeys | null | undefined, name: string): KeyOrigin {
  if (own && name in own) return project && name in project ? 'override' : 'plot'
  return 'project'
}

/** Whether a definition applies to nothing: how a plot switches off a key
 *  its project defines. */
export function switchedOff(key: DerivedKey | undefined): boolean {
  return !key || Object.keys(key.levels ?? {}).length === 0
}

const same = (a: DerivedKey | undefined, b: DerivedKey | undefined) =>
  a !== undefined && b !== undefined && sourceOf(a) === sourceOf(b)
  && (a.compare_with ?? null) === (b.compare_with ?? null)
  && JSON.stringify(Object.entries(a.levels ?? {}).sort()) === JSON.stringify(Object.entries(b.levels ?? {}).sort())

/** A plot's own keys after an edit of the keys IN EFFECT (`next`), THE one
 *  rule of what a plot stores:
 *
 *  - a key the project defines the same way is not stored (it follows the
 *    project from then on);
 *  - a key that differs from the project's, or that the project lacks, is;
 *  - a project key no longer in `next` is stored with no levels: switched
 *    off for this plot (renaming one in a plot is that, plus a new key);
 *  - `reset`: that key goes back to the project's definition. */
export function ownAfter(project: DerivedKeys | null | undefined, next: DerivedKeys, reset?: string): DerivedKeys {
  const base = project ?? {}
  const own: DerivedKeys = {}
  for (const [name, key] of Object.entries(next)) {
    if (name === reset && name in base) continue
    if (!same(base[name], key)) own[name] = key
  }
  for (const [name, key] of Object.entries(base)) {
    if (!(name in next) && name !== reset) own[name] = { source: sourceOf(key), levels: {} }
  }
  return own
}

// --- comparison keys ----------------------------------------------------------

/** The two outcomes a comparison key names, in its level order
 *  (`scistackplot.model.derived.COMPARISON_LEVELS`): the "equal" label takes
 *  the first colour. */
export const EQUAL = 'equal'
export const DIFFER = 'differ'
export type Outcome = typeof EQUAL | typeof DIFFER

/** What a new comparison key calls its outcomes until the user names them:
 *  whether the condition `left = right` holds on the row (user, 2026-12-13;
 *  "Same" / "Different" before). */
export const DEFAULT_OUTCOME_LABELS: Record<Outcome, string> = { equal: 'True', differ: 'False' }

/** The names of the comparison keys, in the order they were added. */
export function comparisonKeyNames(keys: DerivedKeys | null | undefined): string[] {
  return Object.entries(keys ?? {}).filter(([, key]) => isComparison(key)).map(([name]) => name)
}

/** How a comparison key's definition reads: `MuscleSide = side`. `label`
 *  is how a key is called (`keyLabel`). */
export function comparisonKeyText(key: DerivedKey, label: (name: string) => string = name => name): string {
  return `${label(key.source ?? '')} = ${label(key.compare_with ?? '')}`
}

/** Why `name` cannot be a comparison of `left` with `right`, or null. The
 *  backend states the same rules (`DerivedKey.problem`); said here so the
 *  edit is not made at all. */
export function comparisonKeyProblem(keys: DerivedKeys, name: string, left: string, right: string, taken: string[] = []): string | null {
  const own = name.trim()
  if (!own) return 'Give the key a name.'
  if (!left || !right) return 'Choose the two keys to compare.'
  if (left === right) return `${left} compared with itself is the same on every row.`
  if (own === left || own === right) return `${own} cannot be compared with itself.`
  if (taken.includes(own)) return `${own} is already a key of this plot.`
  if (own in keys && !isComparison(keys[own])) return `${own} is already a derived key.`
  return null
}

/** A new comparison key `name`: `left` compared with `right`, its outcomes
 *  called "True" and "False" to start from. The same map when the
 *  definition has a problem (`comparisonKeyProblem`) or the name is taken. */
export function addComparisonKey(keys: DerivedKeys, name: string, left: string, right: string, taken: string[] = []): DerivedKeys {
  const own = name.trim()
  if (own in keys || comparisonKeyProblem(keys, own, left, right, taken) !== null) return keys
  return { ...keys, [own]: { source: left, compare_with: right, levels: { ...DEFAULT_OUTCOME_LABELS } } }
}

/** The two keys a comparison key compares, changed. The same map when
 *  `name` is no comparison key or the pair has a problem. */
export function setComparisonSides(keys: DerivedKeys, name: string, left: string, right: string): DerivedKeys {
  const key = keys[name]
  if (!isComparison(key) || comparisonKeyProblem(keys, name, left, right) !== null) return keys
  if (key.source === left && key.compare_with === right) return keys
  return { ...keys, [name]: { ...key, source: left, compare_with: right } }
}

/** What an outcome of a comparison key is called. An empty name is not
 *  stored for the last named outcome (the key would be switched off: use ×
 *  to remove it), nor a name the other outcome has (nothing would be told
 *  apart). Otherwise an empty name leaves that outcome's rows out. */
export function setOutcomeLabel(keys: DerivedKeys, name: string, outcome: Outcome, text: string): DerivedKeys {
  const key = keys[name]
  if (!isComparison(key)) return keys
  const other = outcome === EQUAL ? DIFFER : EQUAL
  const label = text.trim()
  const levels = { ...(key.levels ?? {}) }
  if (label && label === levels[other]) return keys
  if (!label && !levels[other]) return keys
  if ((levels[outcome] ?? '') === label) return keys
  if (label) levels[outcome] = label
  else delete levels[outcome]
  return { ...keys, [name]: { ...key, levels } }
}

/** Whether anything in `spec` still reads the joined column `name`: a
 *  `where=` condition, or anything `keyMatches.groupingInUse` counts (a
 *  comparison key, a role, colour, level or Group by; the one owner). */
function joinedColumnInUse(spec: KeyedSpec, name: string): boolean {
  if ((spec.key_matches ?? []).some(pair => pair.slice(0, 2).includes(name))) return true
  return groupingInUse(spec as PlotSpec, name)
}

/** `spec` with the comparison key `name` set to `key` (added, or its sides
 *  or outcome names changed). `join`: the grouping its right side is read
 *  from when that is a column of another variable; joined unless a grouping
 *  of that name already is. A column joined for the side it had BEFORE, and
 *  that nothing reads any more, is no longer joined. Comparison keys are a
 *  plot's own (the project stores none), so `derived_keys` holds it as is. */
export function withComparisonKey<S extends KeyedSpec>(spec: S, name: string, key: DerivedKey, join?: FactorVariable | null): S {
  const before = spec.derived_keys?.[name]
  let next: S = { ...spec, derived_keys: { ...(spec.derived_keys ?? {}), [name]: key } }
  next = filtersFollowingOutcomes(next, name, before, key)
  if (join && !(spec.factor_variables ?? []).some(group => groupingName(group) === groupingName(join))) {
    next = { ...next, factor_variables: [...(spec.factor_variables ?? []), join] }
  }
  return droppingUnreadColumns(next, before)
}

/** `spec` without the comparison key `name`: everything that named it
 *  follows (`specFollowingKey`), and a column joined only for it is no
 *  longer joined. The same spec when it has no such key. */
export function withoutComparisonKey<S extends KeyedSpec>(spec: S, name: string): S {
  const key = spec.derived_keys?.[name]
  if (!isComparison(key)) return spec
  const next = withOwnKeys(spec, removeKey(spec.derived_keys ?? {}, name), name, null)
  return droppingUnreadColumns(next, key)
}

/** `spec` with the comparison key `from` renamed to `to`, everything that
 *  named it following. The same spec for a name that is taken or empty. */
export function withComparisonKeyRenamed<S extends KeyedSpec>(spec: S, from: string, to: string, taken: string[] = []): S {
  const keys = spec.derived_keys ?? {}
  const name = to.trim()
  if (!isComparison(keys[from]) || taken.includes(name)) return spec
  if (name === keys[from]?.source || name === keys[from]?.compare_with) return spec
  const renamed = renameKey(keys, from, name)
  return renamed === keys ? spec : withOwnKeys(spec, renamed, from, name)
}

/** `spec` with the joined columns the sides of `was` named un-joined when
 *  nothing reads them any more (`joinedColumnInUse`). */
function droppingUnreadColumns<S extends KeyedSpec>(spec: S, was: DerivedKey | undefined): S {
  let next = spec
  for (const side of [was?.source, was?.compare_with]) {
    if (!side) continue
    const joined = (next.factor_variables ?? []).some(group => groupingName(group) === side)
    if (joined && !joinedColumnInUse(next, side)) next = removeGroupingVariable(next as PlotSpec, side) as S
  }
  return next
}

// --- a named where= -----------------------------------------------------------
//
// A NAMED `where=` is a comparison key plus an ordinary filter on its level:
//
//     IpsiContra = (MuscleSide compared with SegmentedEMG.side): True / False
//     plot only the rows where IpsiContra is True
//
// One owner of the pair (the key), one owner of which rows are kept
// (`PlotSpec.filters`). The unnamed form is `key_matches` (`keyMatches.ts`).

/** A filter on the comparison key `name` whose outcome names changed
 *  follows them (`was` -> `now`): a filter that kept "Ipsi" keeps the same
 *  rows when Ipsi is renamed. An outcome that lost its name leaves the
 *  filter; a filter left keeping nothing is dropped. */
function filtersFollowingOutcomes<S extends KeyedSpec>(spec: S, name: string, was: DerivedKey | undefined, now: DerivedKey): S {
  const named = (filters: Filter[] | null | undefined) => Boolean(filters?.some(f => f.column === name))
  if (!isComparison(was) || !(named(spec.filters) || spec.layers?.some(l => named(l.where)))) return spec
  const renamed = new Map<string, string | undefined>()
  for (const outcome of [EQUAL, DIFFER] as Outcome[]) {
    const old = was?.levels?.[outcome]
    if (old && old !== now.levels?.[outcome]) renamed.set(old, now.levels?.[outcome] || undefined)
  }
  if (renamed.size === 0) return spec
  const follow = (values: unknown[] | null | undefined) =>
    values?.flatMap(v => (!renamed.has(String(v)) ? [v] : renamed.get(String(v)) ? [renamed.get(String(v))] : []))
  const following = (filters: Filter[]) => filters.flatMap(f => {
    if (f.column !== name) return [f]
    const out = { ...f, ...(f.include ? { include: follow(f.include) } : {}), ...(f.exclude ? { exclude: follow(f.exclude) } : {}) } as Filter
    return f.include && (out.include ?? []).length === 0 ? [] : [out]
  })
  const next: S = { ...spec }
  if (named(spec.filters)) next.filters = following(spec.filters ?? [])
  // A layer's own filter on the key (`Layer.where`) follows the same way.
  if (spec.layers?.some(l => named(l.where))) {
    next.layers = spec.layers.map(layer => {
      if (!named(layer.where)) return layer
      const where = following(layer.where ?? [])
      const out: typeof layer = { ...layer, where }
      if (where.length === 0) delete out.where
      return out
    })
  }
  return next
}

/** The outcome of `key` that `filters` keep alone on the column `name`, or
 *  null (every row, or a filter this cannot say in one word). */
function outcomeKept(key: DerivedKey | undefined, filters: Filter[] | null | undefined, name: string): Outcome | null {
  const include = (filters ?? []).find(f => f.column === name)?.include
  if (!isComparison(key) || !include || include.length !== 1) return null
  const only = String(include[0])
  return only === key?.levels?.[EQUAL] ? EQUAL : only === key?.levels?.[DIFFER] ? DIFFER : null
}

/** Which outcome of the comparison key `name` the plot keeps: the one a
 *  filter on the key includes alone, or null. */
export function keptOutcome(spec: Pick<KeyedSpec, 'derived_keys' | 'filters'> | null | undefined, name: string): Outcome | null {
  return outcomeKept(spec?.derived_keys?.[name], spec?.filters, name)
}

/** Which outcome of the comparison key `name` the LAYER `layer` keeps on
 *  its own rows (`Layer.where`), or null. */
export function layerKeptOutcome(spec: Pick<KeyedSpec, 'derived_keys' | 'layers'> | null | undefined, layer: string, name: string): Outcome | null {
  return outcomeKept(spec?.derived_keys?.[name], spec?.layers?.find(l => l.name === layer)?.where, name)
}

/** `spec` with the layer `layer` drawing only the rows of one outcome of
 *  the comparison key `name` (null: every row the figure keeps). Written as
 *  a filter of the layer's own (`Layer.where`); the other layers and the
 *  figure's filters are not touched. The same spec when the key is no
 *  comparison, the outcome has no name or there is no such layer. */
export function withLayerKeptOutcome<S extends KeyedSpec>(spec: S, layer: string, name: string, outcome: Outcome | null): S {
  const key = spec.derived_keys?.[name]
  if (!isComparison(key) || !spec.layers?.some(l => l.name === layer)) return spec
  const label = outcome ? key?.levels?.[outcome] : null
  if (outcome && !label) return spec
  const layers = spec.layers.map(l => {
    if (l.name !== layer) return l
    const others = (l.where ?? []).filter(f => f.column !== name)
    const where = label ? [...others, { column: name, include: [label] }] : others
    const out: typeof l = { ...l, where }
    if (where.length === 0) delete out.where
    return out
  })
  return { ...spec, layers }
}

// --- the project's named comparisons (a library) ---------------------------------

/** A comparison key as the project stores it (`scidb.store.derived_keys`):
 *  its definition, and the variable column its second key is read from
 *  when that is not a key of the data. */
export interface ProjectComparison {
  name: string
  source: string | null
  compare_with: string
  levels: Record<string, string>
  join?: { variable: string; column?: string | null } | null
}

/** The definition a plot holds for a project comparison. */
export const comparisonKeyOf = (stored: ProjectComparison): DerivedKey =>
  ({ source: stored.source, compare_with: stored.compare_with, levels: { ...stored.levels } })

/** Whether the plot's own key `own` is the project's `stored`, unchanged. */
export function sameComparison(own: DerivedKey | undefined, stored: ProjectComparison | undefined): boolean {
  if (!own || !stored || !isComparison(own)) return false
  const levels = (key: { levels?: Record<string, string> | null }) => JSON.stringify([key.levels?.[EQUAL] ?? '', key.levels?.[DIFFER] ?? ''])
  return own.source === stored.source && own.compare_with === stored.compare_with && levels(own) === levels(stored)
}

/** The project's comparisons this plot does not hold (by name): the ones
 *  "Use in this plot" offers. A name the plot uses for anything else (a
 *  key of its data, `taken`) is not offered: it could not be told apart. */
export function comparisonsToUse(project: ProjectComparison[], own: DerivedKeys | null | undefined, taken: string[] = []): ProjectComparison[] {
  return project.filter(stored => !(stored.name in (own ?? {})) && !taken.includes(stored.name))
}

/** `spec` plotting only the rows of one outcome of the comparison key
 *  `name` (null: every row). Written as an ordinary filter on the key. The
 *  same spec when the key is no comparison or that outcome has no name. */
export function withKeptOutcome<S extends KeyedSpec>(spec: S, name: string, outcome: Outcome | null): S {
  const key = spec.derived_keys?.[name]
  if (!isComparison(key)) return spec
  const label = outcome ? key?.levels?.[outcome] : null
  if (outcome && !label) return spec
  const others = (spec.filters ?? []).filter(f => f.column !== name)
  return { ...spec, filters: label ? [...others, { column: name, include: [label] }] : others }
}

/** The `where=` condition at `index` given the name `name`: it becomes a
 *  comparison key of that name (outcomes True / False) and a filter keeping
 *  the rows the condition kept (`=`: True, `≠`: False), and leaves
 *  `key_matches`, so the pair is stored once. A column joined for the
 *  condition stays joined: the key reads it now. The same spec when there
 *  is no such condition or the name has a problem (`comparisonKeyProblem`). */
export function withComparisonNamed<S extends KeyedSpec>(spec: S, index: number, name: string, taken: string[] = []): S {
  const row = comparisonsOf(spec as PlotSpec)[index]
  const own = name.trim()
  const keys = spec.derived_keys ?? {}
  if (!row || own in keys || comparisonKeyProblem(keys, own, row.left, row.right, taken) !== null) return spec
  const key: DerivedKey = { source: row.left, compare_with: row.right, levels: { ...DEFAULT_OUTCOME_LABELS } }
  let next: S = { ...spec, derived_keys: { ...keys, [own]: key } }
  next = removeComparison(next as PlotSpec, index) as S
  return withKeptOutcome(next, own, row.op === 'ne' ? DIFFER : EQUAL)
}
