/**
 * One refresh at a time, with at most one more waiting. Used by the canvas
 * (PipelineDAG) and the Data view (DataViewPopup), one gate each.
 *
 * 2026-12-18 (scistack-debug.log): switching hypothesis tabs took minutes.
 * Each tab switch and each `dag_updated` sent its own get_pipeline while the
 * earlier ones were still being built, 22 at once, all sharing the server's
 * one database connection; 21 of the replies were for a canvas the user had
 * left. Now a refresh asked for while one is out waits for it, and a later
 * ask replaces the waiting one: N asks cost at most 2 builds.
 *
 * The waiting refresh starts AFTER the one in flight ends, so it reads
 * everything that changed in between (the same rule as requestCoalescer:
 * never answer with a read sent before the change). It runs through the
 * caller's `run`, which PipelineDAG points at its current fetch, so it draws
 * the scope that is open then.
 *
 * Pure: no React, no DOM, no RPC. Plan: .claude/plan-get-pipeline-pileup.md.
 */

export class LatestOnly {
  private running = false
  private waiting: string | null = null
  private folded = 0

  /** `run(trigger, coalesced)`: one refresh; `coalesced` is how many earlier
   *  asks this one stands in for. */
  constructor(private run: (trigger: string, coalesced: number) => Promise<void>) {}

  /** Ask for a refresh: now if none is out, else once the one out has ended. */
  request(trigger: string): void {
    if (this.running) {
      if (this.waiting !== null) this.folded += 1
      this.waiting = trigger
      return
    }
    void this.start(trigger, 0)
  }

  get busy(): boolean {
    return this.running
  }

  private async start(trigger: string, coalesced: number): Promise<void> {
    this.running = true
    try {
      await this.run(trigger, coalesced)
    } catch (err) {
      console.warn(`[refresh] ${trigger} failed`, err)
    } finally {
      this.running = false
      const next = this.waiting
      if (next !== null) {
        const folded = this.folded
        this.waiting = null
        this.folded = 0
        void this.start(next, folded)
      }
    }
  }
}
