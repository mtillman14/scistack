import { test } from 'node:test'
import assert from 'node:assert/strict'
import { describeColumnSelection } from './columnSelectionText.js'
import { setKept, withKeep } from './keepFilter.js'

const IPSI = { joint_laterality: 'Ipsi' }

test('a filter survives a column pick, and a column pick survives the filter', () => {
  assert.deepEqual(withKeep({ columns: ['a'], iterate: false }, IPSI), { columns: ['a'], iterate: false, keep: IPSI })
  assert.deepEqual(withKeep(null, IPSI), { columns: [], iterate: false, keep: IPSI })
  assert.deepEqual(withKeep({ columns: ['a'], iterate: false, keep: IPSI }, {}), { columns: ['a'], iterate: false })
})

test('nothing picked and nothing kept stores no entry', () => {
  assert.equal(withKeep(null, {}), null)
  assert.equal(withKeep({ columns: [], iterate: false, keep: IPSI }, undefined), null)
  assert.deepEqual(withKeep({ columns: [], iterate: true }, {}), { columns: [], iterate: true })
})

test('setKept sets, replaces and removes one key', () => {
  assert.deepEqual(setKept(undefined, 'side', 'L'), { side: 'L' })
  assert.deepEqual(setKept({ side: 'L', a: 'x' }, 'side', 'R'), { side: 'R', a: 'x' })
  assert.deepEqual(setKept({ side: 'L' }, 'side', null), {})
})

test('the text names the key and value, beside any column pick', () => {
  assert.equal(describeColumnSelection({ columns: [], iterate: false, keep: IPSI }), 'joint_laterality = Ipsi')
  assert.equal(describeColumnSelection({ columns: ['a'], iterate: false, keep: { b: '2', a: '1' } }), '"a", a = 1, b = 2')
  assert.equal(describeColumnSelection({ columns: [], iterate: true, keep: IPSI }), 'per column, joint_laterality = Ipsi')
})
