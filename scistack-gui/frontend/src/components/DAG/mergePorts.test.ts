/**
 * Tests for mergePorts — run with `npm test` in frontend/.
 * Rule: docs/claude/merge-node.md (one empty trailing port, two on a fresh node,
 * slot ids never reused).
 */

import { test } from 'node:test'
import * as assert from 'node:assert'
import { describeMergeWrapper, mergeClashMessage, mergeInputsWith, mergePortLabel, mergePorts, mergeSlotKey, mergeSlotOf, withoutMergeWrapper } from './mergePorts.js'

const slots = (ports: ReturnType<typeof mergePorts>) => ports.map(p => [p.slot, p.connected])

test('a fresh Merge shows two empty ports', () => {
  assert.deepStrictEqual(slots(mergePorts([])), [[0, false], [1, false]])
})

test('one wired port still shows two, the second empty', () => {
  assert.deepStrictEqual(slots(mergePorts([0])), [[0, true], [1, false]])
})

test('two wired ports grow a third, empty', () => {
  assert.deepStrictEqual(slots(mergePorts([0, 1])), [[0, true], [1, true], [2, false]])
})

test('a disconnected middle port closes up without renaming', () => {
  // Slot 1 disconnected: 0 and 2 stay, the empty one is 3 (1 is never reused).
  assert.deepStrictEqual(slots(mergePorts([2, 0])), [[0, true], [2, true], [3, false]])
})

test('duplicate slots count once', () => {
  assert.deepStrictEqual(slots(mergePorts([0, 0, 1])), [[0, true], [1, true], [2, false]])
})

test('slot handles parse back', () => {
  assert.strictEqual(mergeSlotOf('in__m12'), 12)
  assert.strictEqual(mergeSlotOf('in__data'), null)
  assert.strictEqual(mergeSlotOf(undefined), null)
})

test('a port label names its columns and pins', () => {
  assert.strictEqual(mergePortLabel(0, 'Gait', undefined), '1. Gait')
  assert.strictEqual(mergePortLabel(0, 'Gait', {}), '1. Gait')
  assert.strictEqual(mergePortLabel(1, 'Gait', { columns: ['stride'] }), '2. Gait ⟨"stride"⟩')
  assert.strictEqual(mergePortLabel(0, 'Gait', { columns: ['stride', 'cadence'] }), '1. Gait ⟨2 columns⟩')
  assert.strictEqual(mergePortLabel(0, 'Force', { excl: ['cadence'] }), '1. Force ⟨all except cadence⟩')
  assert.strictEqual(
    mergePortLabel(0, 'Gait', {
      columns: ['stride'],
      wrappers: [{ kind: 'fixed', values: { session: 'BL' } }, { kind: 'variant', values: { m: 'a' } }],
    }),
    '1. Gait ⟨"stride"⟩ · Fixed · Variant',
  )
  assert.strictEqual(mergePortLabel(2, 'Gait', { unreproducible: "DataFrame['x']" }), '3. Gait ⚠')
})

test('a pin chip spells its values', () => {
  assert.strictEqual(describeMergeWrapper({ kind: 'fixed', values: { trial: 1, session: 'BL' } }), 'Fixed session=BL, trial=1')
  assert.strictEqual(describeMergeWrapper({ kind: 'variant', values: { 'bandpass.low_hz': 20 } }), 'Variant bandpass.low_hz=20')
  assert.strictEqual(describeMergeWrapper({ kind: 'across_variants' }), 'pooled across variants')
})

test('removing a pin and rewriting mergeInputs keeps the other ports', () => {
  const port = { columns: ['a'], wrappers: [{ kind: 'fixed', values: { s: 1 } }, { kind: 'across_variants' }] }
  assert.deepStrictEqual(withoutMergeWrapper(port, 0), { columns: ['a'], wrappers: [{ kind: 'across_variants' }] })
  const current = { m0: port, m1: { excl: ['c'] } }
  assert.deepStrictEqual(mergeInputsWith(current, 'm0', { wrappers: [] }), { m1: { excl: ['c'] } })
  assert.deepStrictEqual(mergeInputsWith(current, 'm2', { columns: ['x'] }).m2, { columns: ['x'] })
})

test('the slot key is the backend mergeColumns spelling', () => {
  assert.strictEqual(mergeSlotKey(3), 'm3')
})

test('a clash names the ports that deliver the column', () => {
  assert.strictEqual(
    mergeClashMessage({ column: 'cadence', slots: ['m0', 'm2'], ports: [1, 2] }),
    "'cadence' comes from ports 1 and 2: untick it on one, or the run fails.",
  )
  assert.strictEqual(
    mergeClashMessage({ column: 'x', slots: ['m0', 'm1', 'm2'], ports: [1, 2, 3] }),
    "'x' comes from ports 1, 2 and 3: untick it on all but one, or the run fails.",
  )
})
