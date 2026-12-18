/**
 * Tests for latestOnly — run with `npm test` in frontend/.
 *
 * 2026-12-18: 22 get_pipeline builds in flight at once after quick switches
 * between hypothesis tabs; each took 4-8 minutes.
 */

import { test } from 'node:test'
import * as assert from 'node:assert'
import { LatestOnly } from './latestOnly.js'

function harness() {
  const runs: { trigger: string; coalesced: number; finish: () => void; fail: () => void }[] = []
  const gate = new LatestOnly((trigger, coalesced) => new Promise<void>((resolve, reject) => {
    runs.push({ trigger, coalesced, finish: resolve, fail: () => reject(new Error('boom')) })
  }))
  const settle = () => new Promise<void>(r => setTimeout(r, 0))
  return { runs, gate, settle }
}

test('six quick asks send two refreshes, the last ask second', async () => {
  const { runs, gate, settle } = harness()
  for (const scope of ['a', 'b', 'c', 'd', 'e', 'f']) gate.request(`switch:${scope}`)
  assert.deepStrictEqual(runs.map(r => r.trigger), ['switch:a'])
  runs[0].finish()
  await settle()
  assert.deepStrictEqual(runs.map(r => r.trigger), ['switch:a', 'switch:f'])
  assert.strictEqual(runs[1].coalesced, 4)
  runs[1].finish()
  await settle()
  assert.strictEqual(runs.length, 2)
  assert.strictEqual(gate.busy, false)
})

test('an ask while idle runs at once and stands in for nothing', async () => {
  const { runs, gate, settle } = harness()
  gate.request('first')
  runs[0].finish()
  await settle()
  gate.request('second')
  assert.deepStrictEqual(runs.map(r => [r.trigger, r.coalesced]), [['first', 0], ['second', 0]])
})

test('an ask made during a refresh starts only after it ends', async () => {
  const { runs, gate, settle } = harness()
  gate.request('first')
  gate.request('dag_updated:server')
  await settle()
  assert.strictEqual(runs.length, 1)
  runs[0].finish()
  await settle()
  assert.strictEqual(runs.length, 2)
})

test('a failed refresh does not block the next', async () => {
  const { runs, gate, settle } = harness()
  const warn = console.warn
  console.warn = () => {}
  try {
    gate.request('first')
    gate.request('second')
    runs[0].fail()
    await settle()
    assert.deepStrictEqual(runs.map(r => r.trigger), ['first', 'second'])
    runs[1].fail()
    await settle()
    assert.strictEqual(gate.busy, false)
    gate.request('third')
    assert.strictEqual(runs.length, 3)
  } finally {
    console.warn = warn
  }
})
