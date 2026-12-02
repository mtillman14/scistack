/**
 * RunsDock shows runs in flight plus the last finished one; the left panel's
 * Runs tab owns run history (both GUIs).
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import { dockRuns, isInFlight, type DockRun } from './runsDockCore.js'

// Newest first, as RunLogContext stores them.
const runs: DockRun[] = [
  { run_id: 'r5', status: 'running' },
  { run_id: 'r4', status: 'error' },
  { run_id: 'r3', status: 'cancelling' },
  { run_id: 'r2', status: 'done' },
  { run_id: 'r1', status: 'unknown' },
]
const ids = (r: DockRun[]) => r.map(x => x.run_id)

test('in-flight runs plus the newest finished one, in order', () => {
  assert.deepEqual(ids(dockRuns(runs)), ['r5', 'r4', 'r3'])
})

test('nothing running: only the last finished run', () => {
  const finished = runs.filter(r => !isInFlight(r.status))
  assert.deepEqual(ids(dockRuns(finished)), ['r4'])
})

test('no runs, no rows', () => {
  assert.deepEqual(dockRuns([]), [])
})
