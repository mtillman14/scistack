/** What the "Data location" section says; the rules are the backend's
 *  (`path_input_service.data_folder` / `set_data_folder`). */

/** `get_path_input_folder`'s answer. */
export interface DataFolder {
  /** As declared: a root ("{lab}"), a full path, or null = the project folder. */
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

export function folderLine(f: DataFolder): string {
  if (f.written === null) return 'In the project folder'
  if (f.folder === null) return 'Not set on this computer'
  return f.folder
}

/** The grey line under the folder: its name, when it has one. */
export function rootLine(f: DataFolder): string | null {
  if (f.written === null) return null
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
