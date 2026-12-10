import { test } from 'node:test'
import assert from 'node:assert/strict'

import { effectiveChoice, levelHasRecords } from './variantCombinations.js'

// low_hz 20 ran at v1 and v2; low_hz 50 only at v1.
const combos = [
  { 'bandpass.low_hz': '20', 'Code:bandpass': 'v1' },
  { 'bandpass.low_hz': '20', 'Code:bandpass': 'v2' },
  { 'bandpass.low_hz': '50', 'Code:bandpass': 'v1' },
]
const defaults = { 'bandpass.low_hz': '20', 'Code:bandpass': 'v2' }

test('a level is empty when, with the other choices, nothing ran at it', () => {
  const chosen = effectiveChoice({}, defaults)
  assert.equal(levelHasRecords(combos, chosen, 'bandpass.low_hz', '20'), true)
  assert.equal(levelHasRecords(combos, chosen, 'bandpass.low_hz', '50'), false, '50 never ran at v2')
  assert.equal(levelHasRecords(combos, chosen, 'Code:bandpass', 'v1'), true)
})

test('changing another axis changes what is empty', () => {
  const chosen = effectiveChoice({ 'Code:bandpass': 'v1' }, defaults)
  assert.equal(levelHasRecords(combos, chosen, 'bandpass.low_hz', '50'), true)
  const at50 = effectiveChoice({ 'bandpass.low_hz': '50' }, defaults)
  assert.equal(levelHasRecords(combos, at50, 'Code:bandpass', 'v2'), false)
})

test('latest means the default version; unknown combinations grey nothing', () => {
  assert.deepEqual(effectiveChoice({ 'Code:bandpass': 'latest' }, defaults), defaults)
  assert.equal(levelHasRecords(undefined, {}, 'x', 'y'), true)
  assert.equal(levelHasRecords([], {}, 'x', 'y'), true)
})
