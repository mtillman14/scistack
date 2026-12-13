import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  addColumnKey, columnKeysOf, layersFollowingKey, freshKeyName, removeColumnKey, renameColumnKey, setColumnKeyLevel,
  type KeyedSpec,
} from './columnKeys.js'

const COLUMNS = ['LHIP', 'RHIP', 'LKNEE', 'RKNEE']
const base: KeyedSpec = { figure_level: '*', layers: [{ group_by: ['subject'] }] }

test('a new key starts with every column as its own level', () => {
  const spec = addColumnKey(base, 'JointAngles', 'Joint', COLUMNS)
  assert.deepEqual(spec.column_keys, { JointAngles: { Joint: { LHIP: 'LHIP', RHIP: 'RHIP', LKNEE: 'LKNEE', RKNEE: 'RKNEE' } } })
  assert.deepEqual(columnKeysOf(spec, 'JointAngles'), ['Joint'])
  assert.equal(addColumnKey(spec, 'JointAngles', 'Joint', COLUMNS), spec, 'a name it already has: nothing')
  assert.equal(freshKeyName(base), 'Key')
  assert.equal(freshKeyName(addColumnKey(base, 'A', 'Key', ['a'])), 'Key 2')
})

test('a level is typed per column; an empty one leaves the column out', () => {
  let spec = addColumnKey(base, 'JointAngles', 'Joint', COLUMNS)
  spec = setColumnKeyLevel(spec, 'JointAngles', 'Joint', 'LHIP', ' HIP ')
  spec = setColumnKeyLevel(spec, 'JointAngles', 'Joint', 'RKNEE', '')
  assert.deepEqual(spec.column_keys!.JointAngles.Joint, { LHIP: 'HIP', RHIP: 'RHIP', LKNEE: 'LKNEE' })
  assert.equal(setColumnKeyLevel(spec, 'JointAngles', 'Side', 'LHIP', 'L'), spec, 'no such key')
})

test('renaming a key renames it wherever the plot uses it', () => {
  const used: KeyedSpec = {
    ...addColumnKey(base, 'JointAngles', 'Key', COLUMNS),
    figure_level: 'Key', key_order: ['Key', 'subject'], layers: [{ group_by: ['Key', 'subject'], colour_by: 'Key' }],
  }
  const spec = renameColumnKey(used, 'JointAngles', 'Key', 'Joint')
  assert.deepEqual(columnKeysOf(spec, 'JointAngles'), ['Joint'])
  assert.equal(spec.figure_level, 'Joint')
  assert.deepEqual(spec.key_order, ['Joint', 'subject'])
  assert.deepEqual(spec.layers, [{ group_by: ['Joint', 'subject'], colour_by: 'Joint' }])
  assert.equal(renameColumnKey(spec, 'JointAngles', 'Joint', ' '), spec)
})

test('removing a key: the plot stops using it, unless another variable defines it', () => {
  const one: KeyedSpec = {
    ...addColumnKey(base, 'JointAngles', 'Joint', COLUMNS),
    figure_level: 'Joint', key_order: ['Joint', 'subject'], layers: [{ group_by: ['Joint'], colour_by: 'Joint' }],
  }
  const gone = removeColumnKey(one, 'JointAngles', 'Joint')
  assert.deepEqual(gone.column_keys, {})
  assert.equal(gone.figure_level, '*')
  assert.deepEqual(gone.key_order, ['subject'])
  assert.deepEqual(gone.layers, [{ group_by: [] }])

  const two = addColumnKey(one, 'SPM', 'Joint', ['HIP'])
  const kept = removeColumnKey(two, 'JointAngles', 'Joint')
  assert.deepEqual(Object.keys(kept.column_keys!), ['SPM'])
  assert.equal(kept.figure_level, 'Joint', 'SPM still defines Joint')
})

test('a layer follows a key that is renamed or removed, as the figure colour does', () => {
  const layers = [{ group_by: ['subject', 'Side'], colour_by: 'Side' }, { group_by: ['subject'] }]
  assert.deepEqual(layersFollowingKey(layers, 'Side', 'Leg'), [{ group_by: ['subject', 'Leg'], colour_by: 'Leg' }, { group_by: ['subject'] }])
  assert.deepEqual(layersFollowingKey(layers, 'Side', null), [{ group_by: ['subject'] }, { group_by: ['subject'] }])
  assert.equal(layersFollowingKey(layers, 'trial', 'x'), layers, 'nothing named it: the same array')
})
