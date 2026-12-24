/**
 * The project's derived keys as a plot reads them
 * (.claude/plan-derived-keys-window.md). The project is the ONLY owner of a
 * definition (`scidb.store.derived_keys`; the Derived keys window edits
 * them). A plot holds two things and nothing else:
 *
 *  - `spec.uses`: the names of the keys it uses. A key not named is in the
 *    key board's "Not used" row and does nothing to the plot.
 *  - for a where key it uses, WHICH rows it keeps: an ordinary filter on the
 *    key (`spec.filters`, or a layer's own `where`) that includes one
 *    outcome's name.
 *
 * Pure, so `npm test` runs it. What a definition does to a table is
 * `scistackplot.reduce.derived_keys`; which names stand for what is
 * `scistackplot.model.derived.in_use`.
 */

import type { Filter } from '../../generated/api-types.js'

/** The four kinds (`scidb.store.derived_keys.kind_of`, sent as `kind`). */
export type KeyKind = 'columns' | 'typed' | 'where' | 'variable'

export const KEY_KINDS: KeyKind[] = ['columns', 'where', 'variable', 'typed']

/** A where key's two outcomes, as its `levels` names them. */
export type Outcome = 'true' | 'false'
export const OUTCOMES: Outcome[] = ['true', 'false']
export const DEFAULT_OUTCOME_NAMES: Record<Outcome, string> = { true: 'True', false: 'False' }

/** One stored key, as `get_derived_keys` sends it. */
export interface ProjectKey {
  name: string
  kind: KeyKind
  /** What it can be; null for a variable key, whose values are in the data. */
  values?: string[] | null
  /** columns: null. typed: the key whose levels are mapped. */
  source?: string | null
  /** columns / typed: {column name or source level: derived level}.
   *  where: {true, false}: what each outcome's rows are called (null: left out). */
  levels?: Record<string, string | null>
  /** where: the formula as the store prints it (`MuscleSide == side`). */
  formula?: string
  where?: { left: string; op: '==' | '!='; right: string; literal: boolean }
  /** variable: the recorded variable, the column of a table-valued one, its variant. */
  variable?: { variable: string; column: string | null; variant: Record<string, unknown> }
  /** Why it can no longer be read (scidb's `derived_key_problem`); absent when it can. */
  problem?: string
}

interface KeyedLayer { name?: string; where?: Filter[] | null }
interface KeyedSpec { uses?: string[] | null; filters?: Filter[] | null; layers?: KeyedLayer[] }

/** The project's keys as a panel holds them, after a read that returned
 *  `keys`: the same object when nothing differs (no new `version`, so the
 *  panel does not resolve its figure again), else the keys and the next
 *  version. A panel hears of one change twice (the window's event and the
 *  backend's push, `useProjectDerivedKeys`); the second read lands here. */
export function keysRead<T extends { keys: ProjectKey[]; version: number }>(prev: T, keys: ProjectKey[]): T {
  if (prev.version > 0 && JSON.stringify(prev.keys) === JSON.stringify(keys)) return prev
  return { ...prev, keys, version: prev.version + 1 }
}

/** One line that says what a key is, for the window's list and a chip's tooltip. */
export function keyText(key: ProjectKey): string {
  if (key.kind === 'where') return key.formula ?? ''
  if (key.kind === 'variable') {
    const held = key.variable
    return held ? `${held.variable}${held.column ? `.${held.column}` : ''}` : ''
  }
  const pairs = Object.entries(key.levels ?? {})
  const shown = pairs.slice(0, 2).map(([level, derived]) => `${level}→${derived}`).join(', ')
  const from = key.kind === 'typed' ? `${key.source}: ` : ''
  return `${from}${shown}${pairs.length > 2 ? ', …' : ''}`
}

/** A name no key has yet: "Key", "Key 2", … */
export function freshKeyName(taken: string[]): string {
  const used = new Set(taken)
  for (let n = 1; ; n += 1) {
    const name = n === 1 ? 'Key' : `Key ${n}`
    if (!used.has(name)) return name
  }
}

/** The project's keys the plot does NOT use, for the board's "Not used"
 *  row. A key that is on the board is used, whether `uses` names it or a
 *  where key that reads it brought it in. */
export function notUsed(project: ProjectKey[], uses: string[] | null | undefined, onBoard: string[]): ProjectKey[] {
  const used = new Set([...(uses ?? []), ...onBoard])
  return project.filter(key => !used.has(key.name))
}

/** Names in `uses` that the board does not show: a key the project no
 *  longer has, or one that does not apply to this plot's data. */
export function usedButAbsent(uses: string[] | null | undefined, onBoard: string[]): string[] {
  return (uses ?? []).filter(name => !onBoard.includes(name))
}

/** `spec` using the project's key `name` (the same spec when it already
 *  does). A where key brings the project keys its formula reads, named
 *  BEFORE it: each is then used in its own right, so taking the where key
 *  out again leaves them where the user placed them. */
export function withKeyUsed<S extends KeyedSpec>(spec: S, name: string, project: ProjectKey[] = []): S {
  const uses = spec.uses ?? []
  if (uses.includes(name)) return spec
  const where = project.find(key => key.name === name)?.where
  const reads = where ? [where.left, ...(where.literal ? [] : [where.right])] : []
  const brought = reads.filter(read => !uses.includes(read) && project.some(key => key.name === read))
  return { ...spec, uses: [...uses, ...brought, name] }
}

/** `spec` no longer naming `name` in `uses`, and with no filter on it. For
 *  a key the board does not show (so the backend sent no patch for it:
 *  `board.unuse`); a key on the board is taken out by that patch, which
 *  also takes it out of every row. */
export function withoutKeyUsed<S extends KeyedSpec>(spec: S, name: string): S {
  const next: S = { ...spec, uses: (spec.uses ?? []).filter(used => used !== name) }
  if (spec.filters) next.filters = spec.filters.filter(f => f.column !== name)
  if (spec.layers) {
    next.layers = spec.layers.map(layer => {
      if (!layer.where?.some(f => f.column === name)) return layer
      const where = layer.where.filter(f => f.column !== name)
      const out: typeof layer = { ...layer, where }
      if (where.length === 0) delete out.where
      return out
    })
  }
  return next
}

/** The where keys among `project` that the plot uses, in the order of `uses`. */
export function whereKeysInUse(project: ProjectKey[], uses: string[] | null | undefined): ProjectKey[] {
  const byName = new Map(project.map(key => [key.name, key]))
  return (uses ?? []).map(name => byName.get(name)).filter((key): key is ProjectKey => key?.kind === 'where')
}

/** The outcomes of a where key that have a name (the others' rows are left out). */
export function namedOutcomes(key: ProjectKey): Outcome[] {
  return OUTCOMES.filter(outcome => key.levels?.[outcome])
}

function outcomeKept(key: ProjectKey, filters: Filter[] | null | undefined): Outcome | null {
  const include = (filters ?? []).find(f => f.column === key.name)?.include
  if (!include || include.length !== 1) return null
  const only = String(include[0])
  return OUTCOMES.find(outcome => key.levels?.[outcome] === only) ?? null
}

/** Which outcome of the where key the FIGURE keeps (every layer), or null: all rows. */
export function keptOutcome(spec: KeyedSpec | null | undefined, key: ProjectKey): Outcome | null {
  return outcomeKept(key, spec?.filters)
}

/** Which outcome of the where key the layer `layer` keeps on its own rows, or null. */
export function layerKeptOutcome(spec: KeyedSpec | null | undefined, layer: string, key: ProjectKey): Outcome | null {
  return outcomeKept(key, spec?.layers?.find(l => l.name === layer)?.where)
}

/** `spec` plotting only the rows of one outcome of the where key (null:
 *  every row), in every layer. An ordinary filter on the key. The same spec
 *  when that outcome has no name. */
export function withKeptOutcome<S extends KeyedSpec>(spec: S, key: ProjectKey, outcome: Outcome | null): S {
  const label = outcome ? key.levels?.[outcome] : null
  if (outcome && !label) return spec
  const others = (spec.filters ?? []).filter(f => f.column !== key.name)
  return { ...spec, filters: label ? [...others, { column: key.name, include: [label] }] : others }
}

/** `spec` with the layer `layer` drawing only one outcome's rows (null:
 *  every row the figure keeps): the layer's own filter (`Layer.where`). */
export function withLayerKeptOutcome<S extends KeyedSpec>(spec: S, layer: string, key: ProjectKey, outcome: Outcome | null): S {
  if (!spec.layers?.some(l => l.name === layer)) return spec
  const label = outcome ? key.levels?.[outcome] : null
  if (outcome && !label) return spec
  const layers = spec.layers.map(l => {
    if (l.name !== layer) return l
    const others = (l.where ?? []).filter(f => f.column !== key.name)
    const where = label ? [...others, { column: key.name, include: [label] }] : others
    const out: typeof l = { ...l, where }
    if (where.length === 0) delete out.where
    return out
  })
  return { ...spec, layers }
}

/** The keys of the other three kinds among `project` that the plot uses,
 *  in the order of `uses`: the ones whose LEVELS a plot chooses among (a
 *  where key's two outcomes have their own control, `keptOutcome`). */
export function levelKeysInUse(project: ProjectKey[], uses: string[] | null | undefined): ProjectKey[] {
  const byName = new Map(project.map(key => [key.name, key]))
  return (uses ?? []).map(name => byName.get(name)).filter((key): key is ProjectKey => key !== undefined && key.kind !== 'where')
}

/** The levels of the key `name` the FIGURE keeps (every layer), or null:
 *  all of them. The same stored filter a where key's kept outcome is
 *  (`spec.filters`, read by `scistackplot.reduce.reduction.ValueFilter`). */
export function keptLevels(spec: KeyedSpec | null | undefined, name: string): string[] | null {
  const include = (spec?.filters ?? []).find(f => f.column === name)?.include
  return include && include.length > 0 ? include.map(String) : null
}

/** `spec` plotting only the rows where the key `name` is one of `levels`
 *  (in every layer). Null, or every one of `all` (the key's levels in the
 *  data): no filter, so a level the data gains later is plotted too. The
 *  same spec for an empty choice: a plot of no row is not a choice. */
export function withKeptLevels<S extends KeyedSpec>(spec: S, name: string, levels: string[] | null, all: string[]): S {
  if (levels && levels.length === 0) return spec
  const others = (spec.filters ?? []).filter(f => f.column !== name)
  const everyOne = levels === null || all.every(level => levels.includes(level))
  if (everyOne) return others.length === (spec.filters ?? []).length ? spec : { ...spec, filters: others }
  // In the data's order, whatever order they were ticked in.
  const include = [...all.filter(level => levels.includes(level)), ...levels.filter(level => !all.includes(level))]
  return { ...spec, filters: [...others, { column: name, include }] }
}

/** The levels kept after `level` is ticked or unticked: `kept` null means
 *  all of `all`. The last kept level cannot be unticked (the same list). */
export function toggledLevel(all: string[], kept: string[] | null, level: string): string[] {
  const now = kept ?? all
  if (!now.includes(level)) return [...now, level]
  return now.length > 1 ? now.filter(l => l !== level) : now
}

/** `spec` after the project's keys changed: a filter on a where key the
 *  plot uses that includes a name the key no longer gives an outcome (the
 *  outcome was renamed in the window) is removed, from the figure and from
 *  each layer. Left alone it would keep no row and empty the figure. The
 *  same object when nothing is stale. */
export function followingProjectKeys<S extends KeyedSpec>(spec: S, project: ProjectKey[]): S {
  const names = new Map<string, (string | null | undefined)[]>(whereKeysInUse(project, spec.uses).map(key => [key.name, namedOutcomes(key).map(o => key.levels?.[o])]))
  // A column-name or typed key's levels are the project's too (a level
  // renamed in the window); a variable key's are the data's, not known here.
  for (const key of levelKeysInUse(project, spec.uses)) {
    if (key.kind !== 'variable') names.set(key.name, Object.values(key.levels ?? {}))
  }
  const stale = (f: Filter) => {
    const labels = names.get(f.column)
    return labels !== undefined && (f.include ?? []).some(value => !labels.includes(String(value)))
  }
  const figureStale = (spec.filters ?? []).some(stale)
  const layerStale = (spec.layers ?? []).some(l => (l.where ?? []).some(stale))
  if (!figureStale && !layerStale) return spec
  const next: S = { ...spec }
  if (figureStale) next.filters = (spec.filters ?? []).filter(f => !stale(f))
  if (layerStale) {
    next.layers = (spec.layers ?? []).map(l => {
      if (!(l.where ?? []).some(stale)) return l
      const where = (l.where ?? []).filter(f => !stale(f))
      const out: typeof l = { ...l, where }
      if (where.length === 0) delete out.where
      return out
    })
  }
  return next
}
