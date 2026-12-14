// Key comparisons (`PlotSpec.key_matches`): the Filters section's edits.
// The user's case: MuscleSide (L, R) read from LHAM, RHAM, and the gait
// cycle's side in SegmentedEMG.side, a column of another variable.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import type { FactorVariable, PlotSpec } from '../../generated/api-types.js'
import {
  comparisonText,
  comparisonsOf,
  groupingInUse,
  joinedFor,
  removeComparison,
  setComparison,
} from './keyMatches.js'

const SIDE: FactorVariable = { variable: 'SegmentedEMG', column: 'side', variant: { 'Code:split': 'latest' } }
const LAYER = { name: 'EMG', kind: 'line', group_by: ['Muscle', 'MuscleSide'], colour_by: 'MuscleSide' }
const SPEC = { figure_level: 'Muscle', layers: [LAYER] } as unknown as PlotSpec

test('a comparison with a column of another variable joins the column and stores the pair', () => {
  const next = setComparison(SPEC, 0, { left: 'MuscleSide', op: 'eq', right: 'side' }, SIDE)
  assert.deepEqual(next.key_matches, [['MuscleSide', 'side']], 'agree is stored as two elements')
  assert.deepEqual(next.factor_variables, [SIDE])
  assert.equal(joinedFor(next, 'side'), SIDE)
  assert.equal(joinedFor(next, 'MuscleSide'), undefined)
  // Nothing else changed: the marks are still split and coloured by MuscleSide.
  assert.deepEqual(next.layers, SPEC.layers)
  assert.equal(next.roles, undefined)
  assert.equal(comparisonText(comparisonsOf(next)[0]), 'MuscleSide = side')
})

test('differ is stored with a third element, and changing the comparison keeps the join', () => {
  const agree = setComparison(SPEC, 0, { left: 'MuscleSide', op: 'eq', right: 'side' }, SIDE)
  const differ = setComparison(agree, 0, { left: 'MuscleSide', op: 'ne', right: 'side' })
  assert.deepEqual(differ.key_matches, [['MuscleSide', 'side', 'ne']])
  assert.deepEqual(differ.factor_variables, [SIDE], 'joined once, not twice')
  assert.deepEqual(comparisonsOf(differ), [{ left: 'MuscleSide', op: 'ne', right: 'side' }])
  assert.equal(comparisonText(comparisonsOf(differ)[0]), 'MuscleSide ≠ side')
})

test('several comparisons are kept in order, and one is edited by its position', () => {
  let spec = setComparison(SPEC, 0, { left: 'MuscleSide', op: 'eq', right: 'side' }, SIDE)
  spec = setComparison(spec, 1, { left: 'Muscle', op: 'ne', right: 'task' })
  assert.deepEqual(spec.key_matches, [['MuscleSide', 'side'], ['Muscle', 'task', 'ne']])
  spec = setComparison(spec, 1, { left: 'Muscle', op: 'eq', right: 'task' })
  assert.deepEqual(spec.key_matches, [['MuscleSide', 'side'], ['Muscle', 'task']])
  assert.deepEqual(setComparison(spec, 99, { left: 'trial', op: 'eq', right: 'cycle' }).key_matches?.length, 3, 'past the end adds')
})

test('a key compared with itself, or with nothing, is not stored', () => {
  assert.equal(setComparison(SPEC, 0, { left: 'side', op: 'eq', right: 'side' }), SPEC)
  assert.equal(setComparison(SPEC, 0, { left: 'side', op: 'eq', right: '' }), SPEC)
})

test('removing the last comparison that names a joined column un-joins it', () => {
  const one = setComparison(SPEC, 0, { left: 'MuscleSide', op: 'eq', right: 'side' }, SIDE)
  const gone = removeComparison(one, 0)
  assert.deepEqual(gone.key_matches, [])
  assert.deepEqual(gone.factor_variables, [])
  // Still named by another comparison: stays joined.
  const two = setComparison(one, 1, { left: 'Muscle', op: 'ne', right: 'side' })
  assert.deepEqual(removeComparison(two, 0).factor_variables, [SIDE])
  // Pointing the comparison at another key un-joins it too.
  assert.deepEqual(setComparison(one, 0, { left: 'MuscleSide', op: 'eq', right: 'cycle' }).factor_variables, [])
  assert.equal(removeComparison(one, 5), one, 'no such row')
})

test('a joined column something else uses stays when its comparison goes', () => {
  const one = setComparison(SPEC, 0, { left: 'MuscleSide', op: 'eq', right: 'side' }, SIDE)
  const grouped = { ...one, layers: [{ ...LAYER, group_by: ['Muscle', 'MuscleSide', 'side'] }] } as unknown as PlotSpec
  assert.equal(groupingInUse(grouped, 'side'), true)
  assert.deepEqual(removeComparison(grouped, 0).factor_variables, [SIDE])
  const coloured = { ...one, layers: [{ ...LAYER, colour_by: SIDE }] } as unknown as PlotSpec
  assert.deepEqual(removeComparison(coloured, 0).factor_variables, [SIDE])
  const figure = { ...one, figure_level: 'side' } as PlotSpec
  assert.deepEqual(removeComparison(figure, 0).factor_variables, [SIDE])
  assert.equal(groupingInUse(one, 'side'), false, 'the comparison alone is not a use')
  // A grouping the user joined that no comparison ever named is left alone.
  const other: FactorVariable = { variable: 'Gender', column: null }
  const withOther = { ...one, factor_variables: [SIDE, other] } as PlotSpec
  assert.deepEqual(removeComparison(withOther, 0).factor_variables, [other])
})

test('removing a where= keeps a column a comparison key still reads', () => {
  // IpsiContra (a derived key with `compare_with`) names both halves of the
  // same comparison: the filter going must not un-join the column under it.
  const keyed = {
    ...setComparison(SPEC, 0, { left: 'MuscleSide', op: 'eq', right: 'side' }, SIDE),
    derived_keys: { IpsiContra: { source: 'MuscleSide', compare_with: 'side', levels: { equal: 'Ipsi', differ: 'Contra' } } },
  } as PlotSpec
  assert.equal(groupingInUse(keyed, 'side'), true)
  assert.equal(groupingInUse(keyed, 'MuscleSide'), true, 'either side')
  const gone = removeComparison(keyed, 0)
  assert.deepEqual(gone.key_matches, [])
  assert.deepEqual(gone.factor_variables, [SIDE], 'still joined')
  // A mapping key whose source is the column is not a comparison key ...
  const mapped = { ...SPEC, derived_keys: { Leg: { source: 'side', levels: { L: 'left' } } } } as PlotSpec
  assert.equal(groupingInUse(mapped, 'side'), false)
})
