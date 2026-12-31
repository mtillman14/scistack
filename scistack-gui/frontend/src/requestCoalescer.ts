/**
 * Concurrent identical reads share one request (api.ts COALESCABLE_METHODS),
 * but never across a change the server announced.
 *
 * Regression (xsens e2e journey, 2026-12-08): a canvas refresh sent while a
 * step was still running was in flight when the run's `dag_updated` arrived.
 * The refresh that `dag_updated` started JOINED it, got the pre-run graph,
 * and the node stayed red until something else rebuilt the canvas. A change
 * notice therefore ends sharing: reads sent before it finish for their own
 * callers, and every later caller sends a fresh request.
 */

/** Server notices meaning "what you read before this may be stale". */
export const CHANGE_NOTICES: ReadonlySet<string> = new Set(['dag_updated', 'run_done', 'pipelines_changed'])

export class RequestCoalescer {
  private inFlight = new Map<string, Promise<unknown>>()

  /** *send*'s promise, or the in-flight one for the same *key*. */
  run(key: string, send: () => Promise<unknown>): Promise<unknown> {
    const existing = this.inFlight.get(key)
    if (existing) return existing
    // Cleared on settle, and only if still the current entry: a request a
    // change notice detached must not remove the fresh one that replaced it.
    const request: Promise<unknown> = send().finally(() => {
      if (this.inFlight.get(key) === request) this.inFlight.delete(key)
    })
    this.inFlight.set(key, request)
    return request
  }

  /** A server message arrived: on a change notice, stop sharing every read
   *  sent before it. Returns the detached keys (for the log). */
  noteServerMessage(kind: string | undefined): string[] {
    if (!kind || !CHANGE_NOTICES.has(kind) || this.inFlight.size === 0) return []
    const detached = [...this.inFlight.keys()]
    this.inFlight.clear()
    return detached
  }
}
