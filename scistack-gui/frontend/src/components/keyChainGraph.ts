/**
 * The schema canvas's graph, and its two translations.
 *
 * The canvas DRAWS the scoped key orders (scidb.store.key_orders): each
 * scoped order is one chain of keys, and its scope (`task = ROM`) is the
 * condition on the edge where it leaves the shared trunk. A key is one node,
 * however many chains use it. The canvas stores nothing of its own: saving
 * writes scoped orders, opening reads them. scidb owns what a chain means
 * (`chain_for`); this module only turns orders into a graph and back.
 *
 *   orders  -> graph   graphOfOrders
 *   graph   -> chains  chainsOfGraph   (every root-to-leaf path is a chain)
 *   chains  -> writes  savePlan        (which orders to set and to delete)
 */
import { sameScope, scopeText, type KeyScope } from './keyScope.js'

export interface KeyEdge {
  source: string
  target: string
  /** The values the edge is for (`{task: ["ROM"]}`); {} for "always". */
  when: KeyScope
}

export interface KeyGraph {
  nodes: string[]
  edges: KeyEdge[]
}

export interface StoredOrder {
  name: string
  scope: Record<string, string | string[]> | null
  keys: string[]
}

export interface Chain {
  /** The stored order's name, or '' for one not stored yet. */
  name: string
  scope: KeyScope
  keys: string[]
}

const listOf = (v: string | string[]) => (Array.isArray(v) ? v : [v])

/** The scoped orders as chains (presets and the default are not chains). */
export function chainsOfOrders(orders: StoredOrder[]): Chain[] {
  return orders
    .filter(o => o.name !== 'default' && o.scope && Object.keys(o.scope).length > 0)
    .map(o => ({
      name: o.name,
      keys: o.keys,
      scope: Object.fromEntries(Object.entries(o.scope ?? {}).map(([k, v]) => [k, listOf(v)])),
    }))
}

const edgeId = (source: string, target: string) => `${source}->${target}`

/**
 * The graph that draws these chains. A chain's scope sits on the edge that
 * leaves its scope key (`task -> group` for `task = ROM`); a chain that does
 * not pass through its scope key carries it on its first edge. With no
 * chain, the key list itself is drawn as one unconditional chain.
 */
export function graphOfChains(chains: Chain[], defaultKeys: string[]): KeyGraph {
  if (chains.length === 0) {
    return {
      nodes: [...defaultKeys],
      edges: defaultKeys.slice(1).map((k, i) => ({ source: defaultKeys[i], target: k, when: {} })),
    }
  }
  const nodes: string[] = []
  const edges = new Map<string, KeyEdge>()
  for (const chain of chains) {
    for (const k of chain.keys) if (!nodes.includes(k)) nodes.push(k)
    // Each scope key's condition goes on the edge leaving that key.
    const placed: Record<number, KeyScope> = {}
    for (const [key, values] of Object.entries(chain.scope)) {
      const at = chain.keys.indexOf(key)
      const i = at >= 0 && at < chain.keys.length - 1 ? at : 0
      placed[i] = { ...(placed[i] ?? {}), [key]: values }
    }
    chain.keys.slice(1).forEach((target, i) => {
      const source = chain.keys[i]
      const id = edgeId(source, target)
      const had = edges.get(id)
      const cond = placed[i] ?? {}
      if (!had) {
        edges.set(id, { source, target, when: cond })
      } else if (Object.keys(had.when).length > 0 && Object.keys(cond).length > 0) {
        // Two chains share a conditional edge: it is for both their values.
        const when: KeyScope = { ...had.when }
        for (const [k, vals] of Object.entries(cond)) when[k] = [...new Set([...(when[k] ?? []), ...vals])]
        edges.set(id, { source, target, when })
      } else {
        // Shared by a chain that does not condition it: unconditional.
        edges.set(id, { source, target, when: {} })
      }
    })
  }
  return { nodes, edges: [...edges.values()] }
}

export function graphOfOrders(orders: StoredOrder[]): KeyGraph {
  const defaultKeys = orders.find(o => o.name === 'default')?.keys ?? []
  return graphOfChains(chainsOfOrders(orders), defaultKeys)
}

const conditional = (e: KeyEdge) => Object.keys(e.when).length > 0

/** Does the drawing hold a chain (an edge that is for some values only)? */
export const drawsChains = (g: KeyGraph) => g.edges.some(conditional)

/**
 * The whole schema, drawn: EVERY key is a node. With scoped orders, their
 * chains (a key no chain uses stands alone). With none, the declared
 * branches (`brand → category`, `brand → location`): a fork with no
 * condition is the tree.
 */
export function graphOfSchema(orders: StoredOrder[], branches: string[][]): KeyGraph {
  const defaultKeys = orders.find(o => o.name === 'default')?.keys ?? []
  const chains = chainsOfOrders(orders)
  if (chains.length > 0) {
    const g = graphOfChains(chains, defaultKeys)
    return { nodes: [...g.nodes, ...defaultKeys.filter(k => !g.nodes.includes(k))], edges: g.edges }
  }
  const nodes = [...defaultKeys]
  const edges = new Map<string, KeyEdge>()
  for (const branch of branches.length > 0 ? branches : [defaultKeys]) {
    for (const k of branch) if (!nodes.includes(k)) nodes.push(k)
    branch.slice(1).forEach((target, i) => edges.set(edgeId(branch[i], target), { source: branch[i], target, when: {} }))
  }
  return { nodes, edges: [...edges.values()] }
}

/**
 * The keys in the order the drawing reads: a key after every key that leads
 * to it; where the drawing does not say, the order of `g.nodes` (the caller
 * lists the stored order first, new keys last).
 */
export function orderOfGraph(g: KeyGraph): string[] {
  const waiting = new Map(g.nodes.map(k => [k, g.edges.filter(e => e.target === k).length]))
  const out: string[] = []
  while (out.length < g.nodes.length) {
    const next = g.nodes.find(k => !out.includes(k) && waiting.get(k) === 0)
    if (next === undefined) break // a loop: refused when drawn
    out.push(next)
    for (const e of outOf(g, next)) waiting.set(e.target, (waiting.get(e.target) ?? 1) - 1)
  }
  return [...out, ...g.nodes.filter(k => !out.includes(k))]
}

/**
 * What the drawing declares, in the form `change_schema_keys` takes: a
 * plain list, or one list per branch when a key forks with no condition.
 * A drawing with chains declares the list only (its forks are chains, not
 * branches). Every rule (a key with two parents) is scifor's, on receipt.
 */
export function declarationOfGraph(g: KeyGraph): string[] | string[][] {
  const order = orderOfGraph(g)
  if (drawsChains(g) || g.edges.length === 0) return order
  const paths: string[][] = []
  const walk = (key: string, path: string[]) => {
    const outs = outOf(g, key).filter(e => !path.includes(e.target))
    if (outs.length === 0) { paths.push(path); return }
    for (const e of outs) walk(e.target, [...path, e.target])
  }
  for (const root of order.filter(k => !g.edges.some(e => e.target === k))) walk(root, [root])
  return paths.length === 1 ? paths[0] : paths
}

export interface KeyPath {
  keys: string[]
  /** The conditions met on the way ({} for none). */
  scope: KeyScope
}

/** Every way from an origin key (one nothing leads to) down to `key`. */
export function pathsTo(g: KeyGraph, key: string): KeyPath[] {
  const out: KeyPath[] = []
  const walk = (at: string, keys: string[], scope: KeyScope) => {
    const ins = g.edges.filter(e => e.target === at && !keys.includes(e.source))
    if (ins.length === 0) { out.push({ keys, scope }); return }
    for (const e of ins) {
      const next: KeyScope = { ...scope }
      for (const [k, vals] of Object.entries(e.when)) next[k] = k in next ? next[k].filter(v => vals.includes(v)) : [...vals]
      walk(e.source, [e.source, ...keys], next)
    }
  }
  if (g.nodes.includes(key)) walk(key, [key], {})
  return out
}

/** `subject → session → task → speed   (task = 10MWT)`. */
export function pathLine(p: KeyPath): string {
  const when = scopeText(p.scope)
  return p.keys.join(' → ') + (when ? `   (${when})` : '')
}

const outOf = (g: KeyGraph, key: string) => g.edges.filter(e => e.source === key)

/** Would `source -> target` close a loop? (target already leads to source.) */
export function closesLoop(g: KeyGraph, source: string, target: string): boolean {
  const seen = new Set<string>()
  const stack = [target]
  while (stack.length > 0) {
    const k = stack.pop() as string
    if (k === source) return true
    if (seen.has(k)) continue
    seen.add(k)
    for (const e of outOf(g, k)) stack.push(e.target)
  }
  return false
}

/** Why this connection is refused, or null when it may be drawn. */
export function connectRefusal(g: KeyGraph, source: string, target: string): string | null {
  if (source === target) return 'A key cannot follow itself.'
  if (g.edges.some(e => e.source === source && e.target === target)) return `${source} → ${target} is already drawn.`
  if (closesLoop(g, source, target)) return `${target} already leads to ${source}: a chain cannot loop.`
  return null
}

export interface ChainsResult {
  chains: Chain[]
  /** What must be fixed before the drawing can be saved. */
  problems: string[]
  /** Something true and worth saying that blocks nothing. */
  notes: string[]
}

/**
 * The chains a drawing means: every path from a key nothing leads to, down
 * to a key that leads nowhere. A path's scope is the conditions met on the
 * way (two conditions on one key: the values both allow).
 */
export function chainsOfGraph(g: KeyGraph): ChainsResult {
  const problems: string[] = []
  const notes: string[] = []
  // No edge is for some values only: the drawing is the key list (or its
  // branches) and holds no chain.
  if (!drawsChains(g)) return { chains: [], problems, notes }
  const linked = new Set(g.edges.flatMap(e => [e.source, e.target]))
  const loose = g.nodes.filter(k => !linked.has(k))
  if (loose.length > 0) notes.push(`Not connected, so in no chain: ${loose.join(', ')}.`)
  const roots = g.nodes.filter(k => linked.has(k) && !g.edges.some(e => e.target === k))

  // A key that branches must say which values each branch is for.
  for (const key of g.nodes) {
    const outs = outOf(g, key)
    if (outs.length < 2) continue
    for (const e of outs) {
      if (Object.keys(e.when).length === 0) {
        problems.push(`${key} → ${e.target}: ${key} branches here, so say which values this branch is for (click the edge).`)
      }
    }
  }

  const paths: { keys: string[]; scope: KeyScope; empty: string[] }[] = []
  const walk = (key: string, keys: string[], scope: KeyScope, empty: string[]) => {
    const outs = outOf(g, key)
    if (outs.length === 0) { paths.push({ keys, scope, empty }); return }
    for (const e of outs) {
      if (keys.includes(e.target)) continue // a loop: refused when drawn
      const next: KeyScope = { ...scope }
      const nowEmpty = [...empty]
      for (const [k, vals] of Object.entries(e.when)) {
        next[k] = k in next ? next[k].filter(v => vals.includes(v)) : [...vals]
        if (next[k].length === 0) nowEmpty.push(k)
      }
      walk(e.target, [...keys, e.target], next, nowEmpty)
    }
  }
  for (const root of roots) walk(root, [root], {}, [])

  const chains: Chain[] = []
  for (const p of paths) {
    const text = p.keys.join(' / ')
    if (p.empty.length > 0) {
      problems.push(`${text}: its conditions on ${[...new Set(p.empty)].join(', ')} allow no value.`)
      continue
    }
    if (Object.keys(p.scope).length === 0) {
      if (paths.length > 1) problems.push(`${text}: nothing says which values this chain is for. Put a condition on one of its edges.`)
      continue
    }
    const twin = chains.find(c => sameScope(c.scope, p.scope))
    if (twin) {
      problems.push(`Two chains are for ${scopeText(p.scope)}: ${twin.keys.join(' / ')} and ${text}.`)
      continue
    }
    chains.push({ name: '', scope: p.scope, keys: p.keys })
  }
  return { chains, problems, notes }
}

/** `task = ROM: subject / session / task / group` — the drawing, in words. */
export function chainLine(chain: Chain): string {
  return `${scopeText(chain.scope)}: ${chain.keys.join(' / ')}`
}

export interface SavePlan {
  set: { name: string; keys: string[]; scope: Record<string, string | string[]> }[]
  remove: string[]
}

/**
 * The writes that make the stored scoped orders equal the drawn chains. A
 * drawn chain keeps the name of the stored order with its scope; a stored
 * scoped order no drawn chain has is deleted. Presets and the default are
 * never touched. Unchanged orders are not rewritten.
 */
export function savePlan(orders: StoredOrder[], drawn: Chain[]): SavePlan {
  const stored = chainsOfOrders(orders)
  const taken = new Set(orders.map(o => o.name))
  const plan: SavePlan = { set: [], remove: [] }
  for (const s of stored) if (!drawn.some(d => sameScope(d.scope, s.scope))) plan.remove.push(s.name)
  for (const d of drawn) {
    const had = stored.find(s => sameScope(s.scope, d.scope))
    if (had && had.keys.join('\n') === d.keys.join('\n')) continue
    let name = had?.name ?? scopeText(d.scope).replace(/ = /g, '=')
    for (let n = 2; !had && taken.has(name); n++) name = `${scopeText(d.scope).replace(/ = /g, '=')} (${n})`
    taken.add(name)
    const scope = Object.fromEntries(Object.entries(d.scope).map(([k, v]) => [k, v.length === 1 ? v[0] : v]))
    plan.set.push({ name, keys: d.keys, scope })
  }
  return plan
}

/** Do the stored orders survive being drawn? False: saving would change them. */
export function drawsExactly(orders: StoredOrder[]): boolean {
  const stored = chainsOfOrders(orders)
  if (stored.length === 0) return true
  const { chains, problems } = chainsOfGraph(graphOfOrders(orders))
  if (problems.length > 0 || chains.length !== stored.length) return false
  return stored.every(s => chains.some(c => sameScope(c.scope, s.scope) && c.keys.join('\n') === s.keys.join('\n')))
}
