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

import type { DerivedKey } from '../../generated/api-types.js'

/** One definition (the generated spec type). `source` null: the column
 *  names of a table-valued variable; otherwise the key whose levels are mapped. */
export type { DerivedKey }

export type DerivedKeys = Record<string, DerivedKey>

interface KeyedLayer {
  group_by?: string[] | null
  colour_by?: unknown
}

export interface KeyedSpec {
  derived_keys?: DerivedKeys | null
  figure_level?: string | null
  key_order?: string[] | null
  layers?: KeyedLayer[]
  /** Pairs of keys that must agree (`PlotSpec.key_matches`). */
  key_matches?: string[][] | null
}

const WHOLE = '*'

const sourceOf = (key: DerivedKey): string | null => key.source ?? null

/** The names of the keys read from `source` (null: column names), in the
 *  order they were added. */
export function keysFrom(keys: DerivedKeys | null | undefined, source: string | null): string[] {
  return Object.entries(keys ?? {}).filter(([, key]) => sourceOf(key) === source).map(([name]) => name)
}

/** Every source some key is read from, column names (null) first. */
export function sourcesOf(keys: DerivedKeys | null | undefined): (string | null)[] {
  const all = Object.values(keys ?? {}).map(sourceOf)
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

/** `from` renamed to `to`, in place. The same map for an empty name, an
 *  unknown key, or a name another key has. */
export function renameKey(keys: DerivedKeys, from: string, to: string): DerivedKeys {
  const name = to.trim()
  if (!(from in keys) || !name || name === from || name in keys) return keys
  return Object.fromEntries(Object.entries(keys).map(([k, key]) => [k === from ? name : k, key]))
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
  if (!layers.some(l => l.colour_by === from || l.group_by?.includes(from))) return layers
  return layers.map(layer => {
    const out = { ...layer }
    if (layer.group_by) out.group_by = swapped(layer.group_by, from, to)
    if (layer.colour_by === from) {
      if (to === null) delete out.colour_by
      else out.colour_by = to
    }
    return out
  })
}

/** Everywhere a plot names a key: the figure level, the grouping order,
 *  each layer's Group by and Colour by, and the pairs that must agree.
 *  `to` null removes it. */
export function specFollowingKey<S extends KeyedSpec>(spec: S, from: string, to: string | null): S {
  const next: S = { ...spec }
  if (spec.figure_level === from) next.figure_level = to ?? WHOLE
  if (spec.key_order) next.key_order = swapped(spec.key_order, from, to)
  if (spec.layers) next.layers = layersFollowingKey(spec.layers, from, to)
  if (spec.key_matches?.some(pair => pair.includes(from))) {
    // A pair follows a rename; a pair that lost a key says nothing.
    next.key_matches = spec.key_matches
      .filter(pair => to !== null || !pair.includes(from))
      .map(pair => pair.map(k => (k === from && to !== null ? to : k)))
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

// --- keys that must agree ---------------------------------------------------
//
// `PlotSpec.key_matches`: a row is kept only where a derived key equals
// another key of the plot. LHAM, RHAM recorded per gait cycle, MuscleSide
// (L, R) read from the names, and the cycle's own `side`: "only where
// MuscleSide is side" keeps each muscle on its own leg's cycles. What the
// pair MEANS is Python's (`reduction.MatchKeys`); these are the edits.

/** The key `key` must agree with, or null. The pair is stored key first. */
export function keyMatchOf(spec: KeyedSpec, key: string): string | null {
  return (spec.key_matches ?? []).find(pair => pair[0] === key)?.[1] ?? null
}

/** `key` must agree with `other` (null: with nothing). One pair per key. */
export function setKeyMatch<S extends KeyedSpec>(spec: S, key: string, other: string | null): S {
  const rest = (spec.key_matches ?? []).filter(pair => pair[0] !== key)
  const key_matches = other && other !== key ? [...rest, [key, other]] : rest
  return { ...spec, key_matches }
}

/** The keys `key` can be asked to agree with: every other key of the plot
 *  that is not read from the same source (two keys of one source agree or
 *  not by definition, level by level). */
export function matchChoices(keys: DerivedKeys, key: string, plotKeys: string[]): string[] {
  const source = keys[key] ? sourceOf(keys[key]) : null
  const siblings = new Set(keysFrom(keys, source))
  return plotKeys.filter(name => name !== key && !siblings.has(name))
}
