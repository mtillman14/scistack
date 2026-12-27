/**
 * The schema canvas's graph, and its translations.
 *
 * The canvas DRAWS lanes. A lane is one path of schema keys from first to
 * last, stored as a scoped key order (scidb.store.key_orders). Lanes share
 * nodes until they split and stay separate after, so a key can be drawn once
 * per lane: a node has its own id, and several nodes may have one key.
 *
 * Which values use a lane (`task = ROM`) belongs to the LANE, not to an edge.
 * A lane with none yet is stored as it is: scidb gives it a value when saved
 * data fits it (`assign_lanes`). Nothing here matches data to lanes.
 *
 * With no label key the drawing is the key list or its declared branches
 * ("unlabelled lanes": every path applies to all data).
 *
 *   orders  -> graph   graphOfSchema
 *   graph   -> lanes   lanesOfGraph   (every root-to-leaf path is a lane)
 *   lanes   -> writes  savePlan       (which orders to set and to delete)
 * .claude/plan-schema-lanes.md
 */
import { scopeText, type KeyScope } from './keyScope.js'

export interface KeyNode {
  id: string
  key: string
  /** The values that use the lanes below this node; the deepest one on a
   * path that says so wins, so a lane keeps them when it is made longer. */
  values?: KeyScope
}

export interface KeyEdge {
  source: string
  target: string
}

export interface KeyGraph {
  nodes: KeyNode[]
  edges: KeyEdge[]
}

export interface StoredOrder {
  name: string
  scope: Record<string, string | string[]> | null
  keys: string[]
}

export interface Lane {
  /** The stored order's name, or '' for one not stored yet. */
  name: string
  /** `{task: ["ROM"]}`; `{task: []}` while it waits for a value. */
  scope: KeyScope
  keys: string[]
}

const listOf = (v: string | string[]) => (Array.isArray(v) ? v : [v])
const pathText = (keys: string[]) => keys.join(' / ')

/** The scoped orders as lanes (presets and the default are not lanes). */
export function lanesOfOrders(orders: StoredOrder[]): Lane[] {
  return orders
    .filter(o => o.name !== 'default' && o.scope && Object.keys(o.scope).length > 0)
    .map(o => ({
      name: o.name,
      keys: o.keys,
      scope: Object.fromEntries(Object.entries(o.scope ?? {}).map(([k, v]) => [k, listOf(v)])),
    }))
}

/** Both scopes' values, key by key. */
function merged(a: KeyScope, b: KeyScope): KeyScope {
  const out: KeyScope = { ...a }
  for (const [k, vals] of Object.entries(b)) out[k] = [...new Set([...(out[k] ?? []), ...vals])]
  return out
}

/** Equal, a key with no value included (`{task: []}` is not `{}`). */
function sameValues(a: KeyScope, b: KeyScope): boolean {
  const norm = (s: KeyScope) => JSON.stringify(Object.keys(s).sort().map(k => [k, [...s[k]].sort()]))
  return norm(a) === norm(b)
}

/** One lane per path: stored lanes with the same keys are one drawn lane. */
function byKeys(lanes: Lane[]): Map<string, Lane[]> {
  const out = new Map<string, Lane[]>()
  for (const lane of lanes) out.set(pathText(lane.keys), [...(out.get(pathText(lane.keys)) ?? []), lane])
  return out
}

/** The tree of these paths: shared first keys once, then one way per path. */
function treeOf(paths: { keys: string[]; values?: KeyScope }[]): KeyGraph {
  const nodes = new Map<string, KeyNode>()
  const edges: KeyEdge[] = []
  const startsAnother = (keys: string[]) =>
    paths.some(p => p.keys.length > keys.length && keys.every((k, i) => p.keys[i] === k))
  for (const { keys, values } of paths) {
    keys.forEach((key, i) => {
      const last = i === keys.length - 1
      // A path that is the start of another ends in a node of its own.
      const id = pathText(keys.slice(0, i + 1)) + (last && startsAnother(keys) ? ' (end)' : '')
      if (!nodes.has(id)) {
        nodes.set(id, { id, key })
        if (i > 0) edges.push({ source: pathText(keys.slice(0, i)), target: id })
      }
      if (last && values) nodes.set(id, { id, key, values })
    })
  }
  return { nodes: [...nodes.values()], edges }
}

/**
 * The whole schema, drawn: EVERY key is a node. With stored lanes, the lanes
 * (a key no lane uses stands alone); with none, the declared branches.
 */
export function graphOfSchema(orders: StoredOrder[], branches: string[][]): KeyGraph {
  const defaultKeys = orders.find(o => o.name === 'default')?.keys ?? []
  const lanes = [...byKeys(lanesOfOrders(orders)).values()]
  const g = treeOf(
    lanes.length > 0
      ? lanes.map(same => ({ keys: same[0].keys, values: same.map(l => l.scope).reduce(merged) }))
      : (branches.length > 0 ? branches : [defaultKeys]).map(keys => ({ keys })),
  )
  const drawn = new Set(g.nodes.map(n => n.key))
  return { nodes: [...g.nodes, ...defaultKeys.filter(k => !drawn.has(k)).map(k => ({ id: k, key: k }))], edges: g.edges }
}

const parentOf = (g: KeyGraph, id: string) => g.edges.find(e => e.target === id)?.source ?? null
const childrenOf = (g: KeyGraph, id: string) => g.edges.filter(e => e.source === id).map(e => e.target)
const nodeById = (g: KeyGraph, id: string) => g.nodes.find(n => n.id === id)

/** The node ids from the first key down to `id`. */
function idsTo(g: KeyGraph, id: string): string[] {
  const out: string[] = []
  for (let at: string | null = id; at !== null && !out.includes(at); at = parentOf(g, at)) out.unshift(at)
  return out
}

/** The keys from the first key down to node `id`. */
export const pathTo = (g: KeyGraph, id: string): string[] => idsTo(g, id).map(i => nodeById(g, i)?.key ?? '')

/** The last nodes of the lanes that pass through `id`. */
export function lanesThrough(g: KeyGraph, id: string): string[] {
  const below = childrenOf(g, id)
  return below.length === 0 ? [id] : below.flatMap(c => lanesThrough(g, c))
}

/** The values of the lane that ends at `leaf` (`{}`: none said). */
export function valuesOf(g: KeyGraph, leaf: string): KeyScope {
  for (const id of idsTo(g, leaf).reverse()) {
    const said = nodeById(g, id)?.values
    if (said) return said
  }
  return {}
}

/**
 * Where each lane's label goes: `{node id: the lane's last node}`, on the way
 * into the first node only that lane uses.
 */
export function laneLabels(g: KeyGraph): Record<string, string> {
  const out: Record<string, string> = {}
  for (const n of g.nodes) {
    if (childrenOf(g, n.id).length > 0 || parentOf(g, n.id) === null) continue
    const ids = idsTo(g, n.id)
    const own = ids.findIndex(id => lanesThrough(g, id).length === 1)
    out[ids[Math.max(own, 1)]] = n.id
  }
  return out
}

/** Only what `label` says: the values shown after choosing another label key
 * than the stored one. The others are kept, so choosing it back restores them. */
export const valuesFor = (values: KeyScope | undefined, label: string): KeyScope | undefined =>
  values?.[label] ? { [label]: values[label] } : undefined

/** The keys in the order the drawing reads, each once: a key after every key
 * that leads to it; where lanes disagree or do not say, the order of `g.nodes`
 * (the caller lists the stored order first, new keys last). */
export function orderOfGraph(g: KeyGraph): string[] {
  const keyOf = Object.fromEntries(g.nodes.map(n => [n.id, n.key]))
  const keys = [...new Set(g.nodes.map(n => n.key))]
  const before = new Map(keys.map(k => [k, new Set(g.edges.filter(e => keyOf[e.target] === k).map(e => keyOf[e.source]))]))
  const out: string[] = []
  while (out.length < keys.length) {
    const left = keys.filter(k => !out.includes(k))
    out.push(left.find(k => [...(before.get(k) ?? [])].every(b => out.includes(b))) ?? left[0])
  }
  return out
}

const twice = (g: KeyGraph): string[] => {
  const keys = g.nodes.map(n => n.key)
  return [...new Set(keys.filter((k, i) => keys.indexOf(k) !== i))]
}

/** Every path from a first key down, as node ids. A lone node is no path. */
const pathsOf = (g: KeyGraph): string[][] =>
  g.nodes.filter(n => childrenOf(g, n.id).length === 0 && parentOf(g, n.id) !== null).map(n => idsTo(g, n.id))

/** Does the drawing hold lanes? Not without a label key, and one path nobody
 * put a value on is only the key list. */
export function drawsLanes(g: KeyGraph, label: string): boolean {
  if (!label) return false
  const paths = pathsOf(g)
  return paths.length > 1 || paths.some(p => Object.keys(valuesOf(g, p[p.length - 1])).length > 0)
}

/**
 * What the drawing declares, in the form `change_schema_keys` takes: a plain
 * list, or one list per branch when unlabelled paths fork. Every rule is
 * scifor's, on receipt.
 */
export function declarationOfGraph(g: KeyGraph, label: string): string[] | string[][] {
  const order = orderOfGraph(g)
  if (drawsLanes(g, label) || g.edges.length === 0 || twice(g).length > 0) return order
  const rank = (keys: string[]) => keys.map(k => order.indexOf(k))
  const lone = g.nodes.filter(n => parentOf(g, n.id) === null && childrenOf(g, n.id).length === 0).map(n => [n.key])
  const paths = [...pathsOf(g).map(p => p.map(id => nodeById(g, id)?.key ?? '')), ...lone]
    .sort((a, b) => { const x = rank(a), y = rank(b); const i = x.findIndex((v, n) => v !== y[n]); return i < 0 ? 0 : x[i] - (y[i] ?? -1) })
  return paths.length === 1 ? paths[0] : paths
}

export interface LanesResult {
  lanes: Lane[]
  /** What must be fixed before the drawing can be saved. */
  problems: string[]
  /** Something true and worth saying that blocks nothing. */
  notes: string[]
}

/** The lanes a drawing means, labelled by the key `label` ('' for none). */
export function lanesOfGraph(g: KeyGraph, label: string): LanesResult {
  const problems: string[] = []
  const notes: string[] = []
  if (!label) {
    for (const key of twice(g)) {
      problems.push(`${key} is drawn more than once. Unlabelled lanes cannot share a key: choose above which key the lanes are labelled by.`)
    }
    return { lanes: [], problems, notes }
  }
  if (!drawsLanes(g, label)) return { lanes: [], problems, notes }
  const lone = g.nodes.filter(n => parentOf(g, n.id) === null && childrenOf(g, n.id).length === 0).map(n => n.key)
  if (lone.length > 0) notes.push(`Not connected, so in no lane: ${lone.join(', ')}.`)
  const lanes: Lane[] = pathsOf(g).map(ids => {
    const said = valuesOf(g, ids[ids.length - 1])
    return {
      name: '',
      keys: ids.map(id => nodeById(g, id)?.key ?? ''),
      scope: Object.keys(said).length > 0 ? said : { [label]: [] },
    }
  })
  for (const [text, same] of byKeys(lanes)) if (same.length > 1) problems.push(`Two lanes are the same: ${text}.`)
  for (const lane of lanes) {
    if (!lane.keys.includes(label)) notes.push(`${pathText(lane.keys)} has no ${label}, so saved data cannot be matched to it.`)
  }
  return { lanes, problems, notes }
}

/** `task = ROM, MMT` or `no task yet`. */
export function laneLabel(scope: KeyScope, label: string): string {
  return scopeText(scope) || `no ${label} yet`
}

export type Edited = { graph: KeyGraph; copied: boolean } | { refusal: string }

/**
 * Draw `source -> target`. Lanes never rejoin, so when `target` already
 * follows another key, a copy of it (named `newId`) is drawn after `source`.
 */
export function connect(g: KeyGraph, source: string, target: string, newId: string): Edited {
  const from = nodeById(g, source)
  const to = nodeById(g, target)
  if (!from || !to) return { refusal: 'That key is not in the drawing.' }
  if (source === target) return { refusal: 'A key cannot follow itself.' }
  const copied = parentOf(g, target) !== null
  // A loose copy may be connected beside its twin: that is how a lane ends
  // where another goes on (trial beside trial / cycle).
  if (copied && childrenOf(g, source).some(c => nodeById(g, c)?.key === to.key)) {
    return { refusal: `${from.key} → ${to.key} is already drawn. For a lane that ends at ${to.key}, add ${to.key} again above and connect that one.` }
  }
  const above = pathTo(g, source)
  const below: string[] = []
  const collect = (id: string) => { below.push(nodeById(g, id)?.key ?? ''); childrenOf(g, id).forEach(collect) }
  if (copied || above.includes(to.key)) below.push(to.key)
  else collect(target)
  const again = below.find(k => above.includes(k))
  if (again) return { refusal: `${again} is already in this lane: a lane names a key once.` }
  return copied
    ? { graph: { nodes: [...g.nodes, { id: newId, key: to.key }], edges: [...g.edges, { source, target: newId }] }, copied }
    : { graph: { nodes: g.nodes, edges: [...g.edges, { source, target }] }, copied }
}

/** Take one node out; what followed it follows the key before it. */
export function removeNode(g: KeyGraph, id: string): KeyGraph {
  const parent = parentOf(g, id)
  const children = childrenOf(g, id)
  const said = nodeById(g, id)?.values
  const heirs = new Set(children.length > 0 ? children : parent !== null && childrenOf(g, parent).length === 1 ? [parent] : [])
  return {
    nodes: g.nodes.filter(n => n.id !== id).map(n => (said && heirs.has(n.id) && !n.values ? { ...n, values: said } : n)),
    edges: [
      ...g.edges.filter(e => e.source !== id && e.target !== id),
      ...(parent === null ? [] : children.map(target => ({ source: parent, target }))),
    ],
  }
}

export interface SavePlan {
  set: { name: string; keys: string[]; scope: Record<string, string | string[]> }[]
  remove: string[]
}

/**
 * The writes that make the stored lanes equal the drawn ones. Drawn and stored
 * are paired by their KEYS: a lane the user did not touch is not written, so
 * a value scidb gave it while the canvas was open stays. Presets and the
 * default are never touched.
 */
export function savePlan(orders: StoredOrder[], drawn: Lane[]): SavePlan {
  const stored = byKeys(lanesOfOrders(orders))
  const taken = new Set(orders.map(o => o.name))
  const plan: SavePlan = { set: [], remove: [] }
  const kept = new Set(drawn.map(d => pathText(d.keys)))
  for (const [keys, same] of stored) if (!kept.has(keys)) plan.remove.push(...same.map(l => l.name))
  for (const lane of drawn) {
    const text = pathText(lane.keys)
    const had = stored.get(text) ?? []
    if (had.length > 0 && sameValues(had.map(l => l.scope).reduce(merged), lane.scope)) continue
    plan.remove.push(...had.slice(1).map(l => l.name))
    let name = had[0]?.name ?? text
    for (let n = 2; had.length === 0 && taken.has(name); n++) name = `${text} (${n})`
    taken.add(name)
    const scope = Object.fromEntries(Object.entries(lane.scope).map(([k, v]) => [k, v.length === 1 ? v[0] : v]))
    plan.set.push({ name, keys: lane.keys, scope })
  }
  return plan
}
