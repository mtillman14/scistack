/**
 * The derived-key filter of one input ("Keep only joint_laterality = Ipsi"),
 * stored inside that input's column selection as `keep: {key: value}`
 * (docs/claude/derived-key-input-filters.md). Pure, so `npm test` runs it.
 * What a key means, and whether a value exists, is the backend's
 * (scidb.run.keep_input refuses the rest).
 */
import type { SelectionLike } from './columnSelectionText.js'

/** *next* (a column pick, or null for the whole variable) with *keep* on it;
 *  null when neither says anything, so no empty entry is stored. */
export function withKeep<T extends SelectionLike>(next: T | null | undefined, keep: Record<string, string> | undefined): T | null {
  const { keep: _old, ...columns } = (next ?? { columns: [], iterate: false }) as T
  if (keep && Object.keys(keep).length > 0) return { ...columns, keep } as T
  return columns.columns.length === 0 && !columns.iterate ? null : (columns as T)
}

/** *keep* with one key's value set, or the key taken out (`null`). */
export function setKept(keep: Record<string, string> | undefined, key: string, value: string | null): Record<string, string> {
  const next = { ...(keep ?? {}) }
  if (value === null) delete next[key]
  else next[key] = value
  return next
}
