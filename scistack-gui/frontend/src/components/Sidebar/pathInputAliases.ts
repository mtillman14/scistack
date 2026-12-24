/**
 * PathInput aliases — several on-disk spellings of one schema-key value, e.g.
 * a `{session}` written "Baseline" in a folder and "BL" in a file name
 * (`scifor.PathInput(aliases=)`, match-only). Shape, exactly as the backend
 * serves and accepts it: `{key: {canonical: [spelling, ...]}}`.
 *
 * Reading only: merging an edit is the backend's
 * (path_input_service.merged_declaration), and so is VALIDATION: an alias key that is not a
 * template placeholder, or a spelling claimed by two canonicals, is refused
 * by scifor's PathInput when the declaration is written, and the panel shows
 * that refusal — one owner for the rule (CLAUDE.md NOTE 4).
 */

export type PathInputAliases = Record<string, Record<string, string[]>>

export interface AliasRow {
  key: string
  canonical: string
  spellings: string[]
}

/** "Baseline, 1. Baseline" -> ["Baseline", "1. Baseline"]: comma-separated,
 * trimmed, blanks and repeats dropped. */
export function parseSpellings(text: string): string[] {
  const out: string[] = []
  for (const part of text.split(',')) {
    const s = part.trim()
    if (s && !out.includes(s)) out.push(s)
  }
  return out
}

/** One display row per canonical, in declaration order. */
export function aliasRows(aliases: PathInputAliases | null | undefined): AliasRow[] {
  const rows: AliasRow[] = []
  for (const [key, canonMap] of Object.entries(aliases ?? {})) {
    for (const [canonical, spellings] of Object.entries(canonMap)) {
      rows.push({ key, canonical, spellings: [...spellings] })
    }
  }
  return rows
}

/** How many canonicals carry aliases — what the node's badge counts. */
export function aliasCount(aliases: PathInputAliases | null | undefined): number {
  return aliasRows(aliases).length
}
