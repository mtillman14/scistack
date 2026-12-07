/**
 * The "Suggest from PathInputs" panel's rows, pure (React-free).
 * .claude/plan-suggest-key-order.md stage D.
 *
 * scidb decides the suggestion (`scidb.store.key_order_suggest`: the rule, the
 * planning groups, conflicts, top/bottom placement) and validates what is
 * applied. This module only turns the reply into editable rows, says which
 * start ticked, and builds the apply body from what the user left in them.
 */

export interface Conflict {
  a: string
  b: string
  kind: 'templates' | 'tree' | 'cycle'
  a_first: string[]
  b_first: string[]
}

export interface OrderSuggestion {
  order: string[]
  conflicts: Conflict[]
  top: string[]
  unnamed: string[]
  unknown_placeholders: Record<string, string[]>
  sources: string[]
}

export interface SuggestionReply {
  default: OrderSuggestion
  groups: Array<{
    scope: Record<string, string>
    name: string
    suggestion: OrderSuggestion
    stored: string[] | null
    same_as_default: boolean
  }>
  planning_keys: string[]
  declared_only: string[]
}

export interface PickRow {
  /** `'default'` or the group's order name (`task=10MWT`). */
  id: string
  scope: Record<string, string> | null
  /** What is stored now: the current key order, or the group's stored order. */
  current: string[] | null
  suggestion: OrderSuggestion
  /** The editable order (starts as the suggestion). */
  keys: string[]
  ticked: boolean
  /** Why the row starts unticked, if it does. */
  note: string | null
}

const same = (a: readonly string[] | null, b: readonly string[]) =>
  !!a && a.length === b.length && a.every((k, i) => k === b[i])

/** The rows: the default first, then one per planning group. A row starts
 *  ticked only when applying it changes something and overwrites no edit. */
export function pickRows(reply: SuggestionReply, currentKeys: readonly string[]): PickRow[] {
  const d = reply.default
  const rows: PickRow[] = [{
    id: 'default',
    scope: null,
    current: [...currentKeys],
    suggestion: d,
    keys: [...d.order],
    ticked: !same(currentKeys, d.order),
    note: same(currentKeys, d.order) ? 'already the current order' : null,
  }]
  for (const g of reply.groups) {
    const edited = g.stored !== null && !same(g.stored, g.suggestion.order)
    rows.push({
      id: g.name,
      scope: g.scope,
      current: g.stored,
      suggestion: g.suggestion,
      keys: [...g.suggestion.order],
      ticked: !g.same_as_default && !edited && !same(g.stored, g.suggestion.order),
      note: edited
        ? 'stored order differs (edited?)'
        : g.same_as_default ? 'same as the default'
        : same(g.stored, g.suggestion.order) ? 'already stored' : null,
    })
  }
  return rows
}

/** `a, b, c` (or `a / b / c`) → keys; blanks dropped. scidb checks the rest. */
export function parseKeys(text: string): string[] {
  return text.split(/[,/]/).map(k => k.trim()).filter(Boolean)
}

/** *keys* with the key at *i* moved one place up (-1) or down (+1). */
export function moveKey(keys: readonly string[], i: number, dir: -1 | 1): string[] {
  const j = i + dir
  if (j < 0 || j >= keys.length) return [...keys]
  const out = [...keys]
  ;[out[i], out[j]] = [out[j], out[i]]
  return out
}

/** The `apply_key_order_suggestion` body from the ticked rows, as edited. */
export function applyBody(rows: readonly PickRow[]): { default: string[] | null; groups: Array<{ scope: Record<string, string>; keys: string[] }> } {
  const def = rows.find(r => r.id === 'default' && r.ticked)
  return {
    default: def ? [...def.keys] : null,
    groups: rows.filter(r => r.ticked && r.scope).map(r => ({ scope: r.scope!, keys: [...r.keys] })),
  }
}

/** One line per conflict, in scidb's terms. */
export function conflictLine(c: Conflict): string {
  if (c.kind === 'tree') return `the tree puts ${c.a} above ${c.b}; ${c.b_first.join(', ')} put it below (the tree wins)`
  if (c.kind === 'cycle') return `${c.a} and ${c.b} order each other in a loop; ${c.a} was placed first`
  return `${c.a} before ${c.b} in ${c.a_first.join(', ')}; after it in ${c.b_first.join(', ')} (kept in the current order)`
}
