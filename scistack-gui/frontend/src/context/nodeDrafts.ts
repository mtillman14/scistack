/**
 * Sidebar edits to a node's data that a canvas snapshot may not show yet.
 * The one owner of "does a refetched node keep the user's edit?"
 * (ScopeContext exposes it; PipelineDAG's fetch-merge consumes it).
 *
 * Regression (Best Player J1 e2e, CI 2026-12-08): ticking a schema level
 * updated the canvas node and saved it (put_node_config). A canvas refresh
 * already in flight, started by the edge connected just before, came back
 * with the pre-save node (schemaLevel null) and overwrote the tick. The
 * save sends no dag_updated, so nothing fetched again: the server held
 * ["player"] while ▶ Run sent the canvas copy, null, and ran per game.
 *
 * So a draft lives until a snapshot that STARTED after its save landed:
 * - mark(): an edit, saved or not yet; returns its version.
 * - saved(): that version's save landed (or failed): from now on, a refresh
 *   started later reads the server's own value, so the draft can go.
 * - patchFor(): the draft to lay over a snapshot that started at
 *   *refreshStartedAt*, or undefined. Clock: performance.now(), the one
 *   canvasRefreshLog uses.
 */

interface Draft {
  patch: Record<string, unknown>
  version: number
  savedAt: number | null
}

export class NodeDrafts {
  private drafts = new Map<string, Draft>()
  private version = 0

  mark(nodeId: string, patch: Record<string, unknown>): number {
    this.version += 1
    const existing = this.drafts.get(nodeId)
    this.drafts.set(nodeId, {
      patch: { ...(existing?.patch ?? {}), ...patch },
      version: this.version,
      savedAt: null,
    })
    return this.version
  }

  /** Only the newest edit's save settles the draft: an older save landing
   *  while a newer edit is still unsaved leaves it pending. */
  saved(nodeId: string, version: number, now: number): void {
    const d = this.drafts.get(nodeId)
    if (d && d.version === version) d.savedAt = now
  }

  patchFor(nodeId: string, refreshStartedAt: number): Record<string, unknown> | undefined {
    const d = this.drafts.get(nodeId)
    if (!d) return undefined
    if (d.savedAt !== null && refreshStartedAt > d.savedAt) {
      this.drafts.delete(nodeId)
      return undefined
    }
    return d.patch
  }
}
