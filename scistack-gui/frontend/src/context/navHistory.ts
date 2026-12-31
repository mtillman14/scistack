/**
 * Back and forward, as a browser has them: the places left by moving to
 * another canvas, or to a step far away on the same one. Apart from undo:
 * going back changes nothing in the project.
 *
 * Pure: no React, no requests. ScopeProvider owns the state and does the
 * moving.
 */

export interface NavCrumb {
  use_id: string | null
  pipeline_id: string
  name: string
}

export interface Place<C extends NavCrumb = NavCrumb> {
  /** The breadcrumb; its first crumb is the tab. */
  path: C[]
  /** What part of the canvas was in view; null when it was still loading. */
  viewport: { x: number; y: number; zoom: number } | null
  /** The selected node. */
  node: string | null
}

export interface NavHistory<C extends NavCrumb = NavCrumb> {
  /** Oldest first: the last one is where Back goes. */
  back: Place<C>[]
  /** Nearest last, too. */
  forward: Place<C>[]
}

export const EMPTY_HISTORY: NavHistory<never> = { back: [], forward: [] }

const MOST_KEPT = 50

export function samePath(a: NavCrumb[], b: NavCrumb[]): boolean {
  return a.length === b.length && a.every((c, i) => c.pipeline_id === b[i].pipeline_id && c.use_id === b[i].use_id)
}

/** The user went somewhere new from *here*: what was ahead is forgotten. */
export function leave<C extends NavCrumb>(h: NavHistory<C>, here: Place<C>): NavHistory<C> {
  // The start screen is not a place to go back to.
  if (here.path.length === 0) return { back: h.back, forward: [] }
  return { back: [...h.back, here].slice(-MOST_KEPT), forward: [] }
}

/**
 * Back or forward from *here*: the nearest place that is still there, and the
 * history after going to it. Places that are gone are dropped on the way;
 * `place` is null when none is left.
 */
export function step<C extends NavCrumb>(
  h: NavHistory<C>, direction: 'back' | 'forward', here: Place<C>, isThere: (p: Place<C>) => boolean,
): { place: Place<C> | null; history: NavHistory<C> } {
  const from = [...h[direction]]
  let place: Place<C> | null = null
  while (from.length > 0 && place === null) {
    const next = from.pop()!
    if (isThere(next)) place = next
  }
  const other = direction === 'back' ? 'forward' : 'back'
  const kept = place && here.path.length > 0 ? [...h[other], here] : h[other]
  return { place, history: { ...h, [direction]: from, [other]: kept } as NavHistory<C> }
}

/** Its tab is open, and each submodule on the way is still placed there. */
export function stillThere(
  path: NavCrumb[],
  openTabs: ReadonlySet<string>,
  pipelines: ReadonlySet<string>,
  uses: { use_id: string; parent_pipeline_id: string; child_pipeline_id: string }[],
): boolean {
  return path.length > 0 && openTabs.has(path[0].pipeline_id) && path.every((c, i) =>
    pipelines.has(c.pipeline_id) && (i === 0 || c.use_id === null || uses.some(u =>
      u.use_id === c.use_id && u.child_pipeline_id === c.pipeline_id && u.parent_pipeline_id === path[i - 1].pipeline_id)))
}

/** "ROM ▸ preprocess_emg", for a button's title. */
export function placeName(p: Place | undefined): string {
  return p ? p.path.map(c => c.name).join(' ▸ ') : ''
}
