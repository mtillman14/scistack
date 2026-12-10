import assert from 'node:assert/strict'
import { test } from 'node:test'

import { followSelection } from './followSelection.js'

const temp = { id: 'var__SeasonAvg__or1squ', type: 'variableNode', data: { label: 'SeasonAvg' } }
const canonical = { id: 'var__SeasonAvg::main', type: 'variableNode', data: { label: 'SeasonAvg' } }
const other = { id: 'var__ShootingPct::main', type: 'variableNode', data: { label: 'ShootingPct' } }

test('the same id is kept', () => {
  assert.equal(followSelection(canonical, [other, canonical]), canonical)
})

test('a node re-keyed by the server stays selected', () => {
  assert.equal(followSelection(temp, [other, canonical]), canonical)
})

test('a node that is gone, or ambiguous, clears the selection', () => {
  assert.equal(followSelection(temp, [other]), null)
  const twice = [
    { id: 'fn__f__a', type: 'functionNode', data: { label: 'f' } },
    { id: 'fn__f__b', type: 'functionNode', data: { label: 'f' } },
  ]
  assert.equal(followSelection({ id: 'fn__f__old', type: 'functionNode', data: { label: 'f' } }, twice), null)
  assert.equal(
    followSelection(temp, [{ ...canonical, type: 'functionNode' }]),
    null,
    'same label, another kind of node',
  )
})
