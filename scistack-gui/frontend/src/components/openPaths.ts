/**
 * Open the Paths popup from anywhere. App mounts the one popup; the same
 * window-event pattern as `openDataView`.
 */

export type PathsSection = 'hooks'

export const OPEN_PATHS_EVENT = 'scistack:open-paths'

export function openPaths(section?: PathsSection): void {
  console.info('[Paths] open', section ?? '')
  window.dispatchEvent(new CustomEvent(OPEN_PATHS_EVENT, { detail: section }))
}
