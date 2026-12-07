/**
 * What ⇧ Export (share / publish), Import and ✎ Make my own copy did, as the dialogs show it —
 * the pure half (no React), so `npm test` runs it
 * (.claude/plan-library-fork-chain.md O24/O26).
 *
 * The report is `services/library_authoring.AuthoringReport.to_dict()`; the
 * terminal prints the same report (`scistack library ... --json`).
 */

export interface AuthoringReport {
  action: 'export' | 'share' | 'publish' | 'copy'
  library: string
  folder: string
  pipeline: string | null
  source: string | null
  files: string[]
  functions: Record<string, string>
  kept_labels: string[]
  variables: string[]
  parameters: string[]
  path_inputs: string[]
  dependencies: string[]
  derived_from: string[]
  step_values: string[]
  carried: Record<string, number>
  not_carried: { function: string; reason: string }[]
  warnings: string[]
  install: string
}

/** The report as lines: what happened, every rename, and whether each
 *  renamed step's results carried over (R2) or why not. */
export function reportLines(r: AuthoringReport): string[] {
  if (r.action === 'export') return exportLines(r)
  const verb = r.action === 'publish' ? 'Published to' : r.action === 'copy' ? 'Copied as' : 'Shared as'
  const lines = [`${verb} ${r.library} (${r.files.length} file(s) written) in ${r.folder}`]
  if (r.source) lines.push(`From ${r.source}; it replaces ${r.source} in this project.`)
  for (const [oldName, newName] of Object.entries(r.functions)) {
    const n = r.carried[newName]
    const why = r.not_carried.find(x => x.function === newName)
    const outcome = n !== undefined
      ? `results carried (${n} record(s), nothing re-run)`
      : why ? `needs a run: ${why.reason}` : ''
    lines.push(`${oldName} → ${newName}${outcome ? ` — ${outcome}` : ''}`)
  }
  if (r.kept_labels.length) lines.push(`Kept as they are: ${r.kept_labels.join(', ')}`)
  if (r.step_values.length) {
    lines.push(
      `Step values no Parameter feeds (recipients set them per placement): ${r.step_values.join(', ')}`,
    )
  }
  if (r.dependencies.length) lines.push(`Depends on: ${r.dependencies.join(', ')}`)
  return lines
}

/** ⇧ Export of a project submodule wrote only the file: no rename happened
 *  here, so the names are the ones the recipient will see. */
function exportLines(r: AuthoringReport): string[] {
  const lines = [`Packed as the library ${r.library}. This project is unchanged.`]
  for (const [oldName, newName] of Object.entries(r.functions)) {
    lines.push(`${oldName} → ${newName} (its name in the library)`)
  }
  if (r.kept_labels.length) lines.push(`Kept as they are: ${r.kept_labels.join(', ')}`)
  if (r.step_values.length) {
    lines.push(
      `Step values no Parameter feeds (recipients set them per placement): ${r.step_values.join(', ')}`,
    )
  }
  if (r.dependencies.length) lines.push(`Depends on: ${r.dependencies.join(', ')}`)
  return lines
}

/** A default name for ✎ Make my own copy: `<lib>_mine`. */
export function suggestCopyName(library: string): string {
  return `${library}_mine`
}

/** The same rule the backend applies first (scidb.project.init.validate_project_name):
 *  a Python identifier, lower-case by convention. */
export function isLibraryName(name: string): boolean {
  return /^[A-Za-z_][A-Za-z0-9_]*$/.test(name.trim())
}

/** What ⇧ Export wrote: `scidb.project.library.PackReport.to_dict()`. */
export interface PackedFile {
  path: string
  library: string
  version: string
  files: string[]
  bytes: number
  sha256: string
}

/** The first line of the Export report: which file, how big. */
export function exportedLine(f: PackedFile): string {
  const kb = Math.max(1, Math.round(f.bytes / 1024))
  return `Saved ${f.library}${f.version ? ` ${f.version}` : ''} to ${f.path} `
    + `(${f.files.length} file(s), ${kb.toLocaleString('en-US')} KB)`
}

/** What Import would do: `library_service.describe_library_file`. */
export interface LibraryFileInfo {
  library: string
  version: string
  derived_from: string[]
  exported_at: string
  files: number
  target: string
  exists: boolean
  /** Why the import would be refused (the folder exists), else null. */
  problem: string | null
  /** The project finds a library in that folder without adding it to `modules`. */
  in_scope: boolean
}

/** The question asked before Import writes anything. Unzipping runs no code,
 *  but the project then loads the library, which does: hence "trust". */
export function importQuestion(info: LibraryFileInfo, intoDir: string): string {
  const what = `${info.library}${info.version ? ` ${info.version}` : ''}`
  const from = info.derived_from.length ? ` (copied from ${info.derived_from.join(' ← ')})` : ''
  const scope = info.in_scope
    ? ''
    : ` ${intoDir} is not one of this project's code folders yet: it will be added, so the project finds the library there.`
  return `Import ${what}${from} into ${info.target}?${scope} The project then loads the library's `
    + `code, so only import a library file you trust.`
}

/** The Import result: `library_service.import_library_file`. */
export interface ImportResult {
  report: { folder: string; library: string; version: string; files: string[] }
  used: boolean
  added_to_modules: string | null
  warnings: string[]
}

export function importLines(r: ImportResult): string[] {
  const lines = [`Imported ${r.report.library} into ${r.report.folder} (${r.report.files.length} file(s))`]
  if (r.added_to_modules) lines.push(`Added ${r.added_to_modules} to the project's code folders`)
  lines.push(r.used
    ? 'The project uses it now: its pipelines are under Libraries, editable here.'
    : 'The project does not use it yet (see below).')
  return [...lines, ...r.warnings]
}
