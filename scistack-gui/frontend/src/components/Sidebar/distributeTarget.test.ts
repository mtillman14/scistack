import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  CHOOSE_A_KEY,
  distributeChoices,
  distributeFromSelect,
  distributeSelectValue,
} from './distributeTarget.js'

test('reads false as off, a key as itself, an old true as "choose a key"', () => {
  assert.equal(distributeSelectValue(false), '')
  assert.equal(distributeSelectValue(undefined), '')
  assert.equal(distributeSelectValue('trial'), 'trial')
  assert.equal(distributeSelectValue(true), CHOOSE_A_KEY)
})

test('stores off as false and a key as its name; never true', () => {
  assert.equal(distributeFromSelect(''), false)
  assert.equal(distributeFromSelect('trial'), 'trial')
  assert.equal(distributeFromSelect(CHOOSE_A_KEY), false)
})

test('lists the offered keys, plus a stored target that is not offered', () => {
  assert.deepEqual(distributeChoices(true, ['speed', 'trial']), ['speed', 'trial'])
  assert.deepEqual(distributeChoices('cycle', ['speed', 'trial']), ['speed', 'trial', 'cycle'])
  assert.deepEqual(distributeChoices('trial', ['speed', 'trial']), ['speed', 'trial'])
  assert.deepEqual(distributeChoices(undefined, undefined), [])
})
