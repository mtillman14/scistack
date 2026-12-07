import assert from 'node:assert/strict'
import { test } from 'node:test'

import { distributeChoices, distributeFromSelect, distributeSelectValue } from './distributeTarget.js'

test('reads true and false as automatic, a key as itself', () => {
  assert.equal(distributeSelectValue(true), '')
  assert.equal(distributeSelectValue(false), '')
  assert.equal(distributeSelectValue(undefined), '')
  assert.equal(distributeSelectValue('trial'), 'trial')
})

test('stores automatic as true and a key as its name', () => {
  assert.equal(distributeFromSelect(''), true)
  assert.equal(distributeFromSelect('trial'), 'trial')
})

test('lists the offered keys, plus a stored target that is not offered', () => {
  assert.deepEqual(distributeChoices(true, ['speed', 'trial']), ['speed', 'trial'])
  assert.deepEqual(distributeChoices('cycle', ['speed', 'trial']), ['speed', 'trial', 'cycle'])
  assert.deepEqual(distributeChoices('trial', ['speed', 'trial']), ['speed', 'trial'])
  assert.deepEqual(distributeChoices(undefined, undefined), [])
})
