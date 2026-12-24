import assert from 'node:assert/strict'
import { test } from 'node:test'
import { allMeasured } from './fitWhenMeasured'

const size = { measured: { width: 100, height: 40 } }

test('the canvas is fitted only once every shown node has a size', () => {
  assert.equal(allMeasured([]), false, 'nothing drawn yet')
  assert.equal(allMeasured([{}, {}]), false)
  assert.equal(allMeasured([size, {}]), false, 'one batch measured, one to come')
  assert.equal(allMeasured([size, size]), true)
  assert.equal(allMeasured([size, { hidden: true }]), true, 'a hidden node never gets a size')
})
