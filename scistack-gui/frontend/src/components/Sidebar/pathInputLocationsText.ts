/** What `path_input_locations` returns (path_input_service.save_locations). */
export interface SaveLocations {
  keys: string[]
  rows: string[][]
  total: number
  files: number
  /** Those inside this tab's Within; the rest belong to other tabs. */
  files_inside: number
  /** Keys this tab's Within gives, not the path. */
  from_tab: Record<string, string[]>
  /** Schema keys neither the path nor the tab gives. */
  not_in_path: string[]
}

const s = (n: number) => (n === 1 ? '' : 's')

/** The lines above the list. */
export function locationsSummary(res: SaveLocations): string[] {
  if (res.files === 0) return ['No file matches this path.']
  const outside = res.files - res.files_inside
  const lines = [`${res.files_inside} file${s(res.files_inside)} → ${res.total} location${s(res.total)}`]
  if (outside > 0) {
    lines.push(`${outside} more file${s(outside)} found, outside this tab's Within: not read here`)
  }
  const tab = Object.entries(res.from_tab).map(([k, v]) => `${k} = ${v.join(', ')}`)
  if (tab.length > 0) lines.push(`From this tab, not the path: ${tab.join('; ')}`)
  if (res.not_in_path.length > 0) {
    lines.push(`Not in the path, so left blank: ${res.not_in_path.join(', ')}`)
  }
  return lines
}
