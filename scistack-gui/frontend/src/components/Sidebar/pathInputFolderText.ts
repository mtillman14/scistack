/** What the "Root Folder" box says; the rules are the backend's
 *  (`path_input_service.data_folder` / `set_data_folder`). */

/** `get_path_input_folder`'s answer. */
export interface DataFolder {
  /** As declared: a root ("{lab}"), a full path, a folder in the
   *  project ("data"), or null = the project folder. */
  written: string | null
  root: string | null
  folder: string | null
  /** Why the folder is not on this computer, or null. */
  missing: string | null
  shared_with: string[]
  editable: boolean
}

export interface SetFolderResult {
  ok: boolean
  error?: string
  moved?: string[]
  locked?: string[]
}

/** The saved folder as the box shows it: the real folder, its name when this
 *  computer has none for it, or nothing for the project folder. */
export function boxText(f: DataFolder): string {
  return f.folder ?? f.written ?? ''
}

/** The grey line under the box: its name, when it has one. */
export function rootLine(f: DataFolder): string | null {
  if (f.written === null) return null
  if (f.root === null && f.folder === null) return null // in the project
  if (f.root === null) return 'Written out in full in the project, so it is the same on every computer.'
  return `{${f.root}}, saved for this computer only`
}

export function sharedLine(others: string[]): string {
  return `Also moves: ${others.join(', ')}`
}

/** What was left behind by a save that worked, or null. */
export function lockedLine(result: SetFolderResult): string | null {
  const locked = result.locked ?? []
  return locked.length ? `Declared in code, so not moved: ${locked.join(', ')}` : null
}
