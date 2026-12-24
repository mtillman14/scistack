import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  aliasCount,
  aliasRows,
  parseSpellings,
} from './pathInputAliases.js'

test('parseSpellings splits on commas, trims, drops blanks and repeats', () => {
  assert.deepEqual(parseSpellings(' Baseline, 1. Baseline ,, Baseline'), ['Baseline', '1. Baseline'])
  assert.deepEqual(parseSpellings('   '), [])
})

test('aliasRows lists one row per canonical; aliasCount counts them', () => {
  const a = { session: { BL: ['Baseline'], '01': ['1. Pre'] } }
  // "01" is not an array-index key, so declaration order is kept.
  assert.deepEqual(aliasRows(a), [
    { key: 'session', canonical: 'BL', spellings: ['Baseline'] },
    { key: 'session', canonical: '01', spellings: ['1. Pre'] },
  ])
  assert.equal(aliasCount(a), 2)
  assert.equal(aliasCount(undefined), 0)
})
