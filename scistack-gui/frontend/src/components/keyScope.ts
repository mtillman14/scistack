/**
 * A tab's key scope, as the tab header shows and edits it.
 *
 * The rule and the store are scidb's (`scidb.store.key_scope`): a scope is
 * `{key: [values]}`, and every step run from the tab reads and writes only
 * at those values. This module is the header's wording and its draft rows;
 * it decides nothing about which location is inside a scope.
 */

export type KeyScope = Record<string, string[]>

/** One row of the editor: a key and its values as typed (comma-separated). */
export interface ScopeRow {
  key: string
  text: string
}

/** `task = ROM; session = E01, E02`; empty for no scope. */
export function scopeText(scope: KeyScope | null | undefined): string {
  return Object.entries(scope ?? {})
    .filter(([, values]) => values.length > 0)
    .map(([key, values]) => `${key} = ${values.join(', ')}`)
    .join('; ')
}

/** The chip's label. */
export function chipLabel(scope: KeyScope | null | undefined): string {
  const text = scopeText(scope)
  return text ? `Within: ${text}` : 'Within: all data'
}

/** `"ROM, 6MWT ,ROM"` → `["ROM", "6MWT"]`: trimmed, no blanks, no repeats. */
export function parseValues(text: string): string[] {
  return [...new Set(text.split(',').map(v => v.trim()).filter(v => v !== ''))]
}

/** The editor's rows for a stored scope (none: one empty row to fill in). */
export function rowsOf(scope: KeyScope | null | undefined): ScopeRow[] {
  const rows = Object.entries(scope ?? {}).map(([key, values]) => ({ key, text: values.join(', ') }))
  return rows.length > 0 ? rows : [{ key: '', text: '' }]
}

/**
 * What the rows say: a key with no value, or a row with no key, states
 * nothing. A key named in two rows gets both rows' values.
 */
export function scopeOfRows(rows: ScopeRow[]): KeyScope {
  const scope: KeyScope = {}
  for (const row of rows) {
    const key = row.key.trim()
    const values = parseValues(row.text)
    if (!key || values.length === 0) continue
    scope[key] = [...new Set([...(scope[key] ?? []), ...values])]
  }
  return scope
}

/**
 * `key = value` for each stated value the database does not hold yet. Such a
 * value is legal (it exists after the first save); the editor marks it "new"
 * so a typo ("Rom") is seen before a run creates it.
 */
export function newValues(scope: KeyScope, choices: Record<string, string[]>): string[] {
  const out: string[] = []
  for (const [key, values] of Object.entries(scope)) {
    const known = new Set(choices[key] ?? [])
    for (const value of values) if (!known.has(value)) out.push(`${key} = ${value}`)
  }
  return out
}

/** Same scope? (key order and value order do not matter.) */
export function sameScope(a: KeyScope | null | undefined, b: KeyScope | null | undefined): boolean {
  const norm = (s: KeyScope | null | undefined) =>
    JSON.stringify(Object.entries(s ?? {})
      .filter(([, v]) => v.length > 0)
      .map(([k, v]) => [k, [...v].sort()])
      .sort(([x], [y]) => (x < y ? -1 : x > y ? 1 : 0)))
  return norm(a) === norm(b)
}
