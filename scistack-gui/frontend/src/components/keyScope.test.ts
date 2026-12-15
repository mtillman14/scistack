import test from 'node:test'
import assert from 'node:assert/strict'
import { chipLabel, newValues, parseValues, rowsOf, sameScope, scopeOfRows, scopeText } from './keyScope.js'

test('the chip says what the tab runs within', () => {
  assert.equal(chipLabel({ task: ['ROM'] }), 'Within: task = ROM')
  assert.equal(chipLabel({ task: ['6MWT', '10MWT'], session: ['E01'] }), 'Within: task = 6MWT, 10MWT; session = E01')
  assert.equal(chipLabel({}), 'Within: all data')
  assert.equal(chipLabel(null), 'Within: all data')
  assert.equal(scopeText({ task: [] }), '', 'a key with no value states nothing')
})

test('typed values are trimmed and listed once', () => {
  assert.deepEqual(parseValues(' ROM, 6MWT ,ROM,, '), ['ROM', '6MWT'])
  assert.deepEqual(parseValues(''), [])
})

test('rows round-trip a scope; an empty scope offers one row to fill in', () => {
  const scope = { task: ['6MWT', '10MWT'] }
  assert.deepEqual(scopeOfRows(rowsOf(scope)), scope)
  assert.deepEqual(rowsOf({}), [{ key: '', text: '' }])
  assert.deepEqual(scopeOfRows(rowsOf({})), {})
})

test('a row with no key or no value states nothing; two rows of one key add up', () => {
  assert.deepEqual(
    scopeOfRows([
      { key: 'task', text: 'ROM' },
      { key: '', text: 'x' },
      { key: 'session', text: ' ' },
      { key: 'task', text: 'ROM, ROM2' },
    ]),
    { task: ['ROM', 'ROM2'] },
  )
})

test('a value the database does not hold yet is marked new', () => {
  const choices = { task: ['6MWT', '10MWT'], session: [] }
  assert.deepEqual(newValues({ task: ['ROM', '6MWT'] }, choices), ['task = ROM'])
  assert.deepEqual(newValues({ task: ['Rom'] }, { task: ['ROM'] }), ['task = Rom'], 'values are case-sensitive: a typo shows')
  assert.deepEqual(newValues({ joint: ['Knee'] }, choices), ['joint = Knee'])
})

test('two scopes are the same whatever the order', () => {
  assert.ok(sameScope({ task: ['a', 'b'], s: ['1'] }, { s: ['1'], task: ['b', 'a'] }))
  assert.ok(sameScope({}, null))
  assert.ok(sameScope({ task: [] }, {}))
  assert.ok(!sameScope({ task: ['a'] }, { task: ['b'] }))
})
