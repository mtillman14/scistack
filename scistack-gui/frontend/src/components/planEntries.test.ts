/**
 * The plan dialog enables Run from the backend's plan rows
 * (scistack-gui/tests/test_plan_has_one_owner.py pins the backend half).
 */
import assert from 'node:assert/strict'
import { test } from 'node:test'

import { runnableSteps, type PlanEntry } from './planEntries.js'

const row = (step: string, extra: Partial<PlanEntry> = {}): PlanEntry => ({
  step, pipeline: 'p', language: 'python', endpoint: false, state: 'red', n_combos: 1, ...extra,
})

test('MATLAB steps are runnable', () => {
  assert.deepEqual(
    runnableSteps([row('a', { language: 'matlab', n_combos: null, state: 'unknown' })]),
    ['a'],
  )
})

test('skipped steps are listed but never run', () => {
  assert.deepEqual(
    runnableSteps([
      row('a'),
      row('b', { language: null, skip_reason: 'not found in the Python or MATLAB registry' }),
      row('a'),
    ]),
    ['a'],
  )
})

test('a plan of only skipped steps cannot run', () => {
  assert.deepEqual(runnableSteps([row('b', { skip_reason: 'x' })]), [])
  assert.deepEqual(runnableSteps(null), [])
})
