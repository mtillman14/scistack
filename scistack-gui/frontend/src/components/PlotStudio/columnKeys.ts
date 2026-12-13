/**
 * Keys read from a table-valued variable's column names
 * (`PlotSpec.column_keys`; `scistackplot.reduce.column_keys` owns what they
 * mean). Here: the spec edits behind the rail's "Keys from column names"
 * editor. Pure, so `npm test` runs them.
 */

export type ColumnKeys = Record<string, Record<string, Record<string, string>>>

interface KeyedLayer {
  group_by?: string[] | null
  colour_by?: unknown
}

export interface KeyedSpec {
  column_keys?: ColumnKeys
  figure_level?: string | null
  key_order?: string[] | null
  layers?: KeyedLayer[]
}

const WHOLE = '*'

/** The keys `variable` defines, in the order they were added. */
export function columnKeysOf(spec: KeyedSpec, variable: string): string[] {
  return Object.keys(spec.column_keys?.[variable] ?? {})
}

/** A name no key of the plot has yet: "Key", "Key 2", … */
export function freshKeyName(spec: KeyedSpec, taken: string[] = []): string {
  const used = new Set([...taken, ...Object.values(spec.column_keys ?? {}).flatMap(keys => Object.keys(keys))])
  for (let n = 1; ; n += 1) {
    const name = n === 1 ? 'Key' : `Key ${n}`
    if (!used.has(name)) return name
  }
}

function withKeys<S extends KeyedSpec>(spec: S, variable: string, keys: Record<string, Record<string, string>>): S {
  const all = { ...(spec.column_keys ?? {}) }
  if (Object.keys(keys).length > 0) all[variable] = keys
  else delete all[variable]
  return { ...spec, column_keys: all }
}

/** A new key of `variable`, every column its own level to start from (what
 *  a variable whose columns already ARE the levels needs: HIP, KNEE, ANKLE). */
export function addColumnKey<S extends KeyedSpec>(spec: S, variable: string, name: string, columns: string[]): S {
  const keys = spec.column_keys?.[variable] ?? {}
  if (!name || name in keys) return spec
  return withKeys(spec, variable, { ...keys, [name]: Object.fromEntries(columns.map(c => [c, c])) })
}

/** One column's level of one key. An empty level leaves the column out of
 *  the key (and so out of the plot). */
export function setColumnKeyLevel<S extends KeyedSpec>(
  spec: S, variable: string, key: string, column: string, level: string,
): S {
  const keys = spec.column_keys?.[variable]
  if (!keys || !(key in keys)) return spec
  const mapping = { ...keys[key] }
  if (level.trim()) mapping[column] = level.trim()
  else delete mapping[column]
  return withKeys(spec, variable, { ...keys, [key]: mapping })
}

const swapped = (keys: string[], from: string, to: string | null) =>
  keys.flatMap(k => (k !== from ? [k] : to === null ? [] : [to]))

/** Each layer's Group by and Colour by with the key `from` renamed to `to`
 *  (null: taken out). THE one place a layer follows a key that is renamed,
 *  replaced by a combine or removed: the figure's own colour followed such
 *  an edit and a layer's did not, which left the layer naming a key that
 *  no longer existed (found 2026-12-12). The same array when nothing
 *  named it. */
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

/** Everywhere a plot names a key: the figure level, the grouping order and
 *  each layer's Group by and Colour by. `to` null removes it. */
function renamed<S extends KeyedSpec>(spec: S, from: string, to: string | null): S {
  const next: S = { ...spec }
  if (spec.figure_level === from) next.figure_level = to ?? WHOLE
  if (spec.key_order) next.key_order = swapped(spec.key_order, from, to)
  if (spec.layers) next.layers = layersFollowingKey(spec.layers, from, to)
  return next
}

function definedElsewhere(spec: KeyedSpec, variable: string, key: string): boolean {
  return Object.entries(spec.column_keys ?? {}).some(([v, keys]) => v !== variable && key in keys)
}

/** A key of `variable` renamed. Refused (the spec itself) for an empty name
 *  or one the variable already has. The plot's uses of the name follow,
 *  unless another variable still defines the old name. */
export function renameColumnKey<S extends KeyedSpec>(spec: S, variable: string, from: string, to: string): S {
  const keys = spec.column_keys?.[variable]
  const name = to.trim()
  if (!keys || !(from in keys) || !name || name === from || name in keys) return spec
  const next = withKeys(spec, variable, Object.fromEntries(Object.entries(keys).map(([k, m]) => [k === from ? name : k, m])))
  return definedElsewhere(spec, variable, from) ? next : renamed(next, from, name)
}

/** A key of `variable` removed. The plot stops using the name when no other
 *  variable defines it: one figure per it becomes one figure of everything. */
export function removeColumnKey<S extends KeyedSpec>(spec: S, variable: string, key: string): S {
  const keys = spec.column_keys?.[variable]
  if (!keys || !(key in keys)) return spec
  const { [key]: _gone, ...rest } = keys
  const next = withKeys(spec, variable, rest)
  return definedElsewhere(spec, variable, key) ? next : renamed(next, key, null)
}
