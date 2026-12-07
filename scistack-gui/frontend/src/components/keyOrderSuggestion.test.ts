import test from 'node:test'
import assert from 'node:assert/strict'
import { applyBody, conflictLine, moveKey, parseKeys, pickRows, type OrderSuggestion, type SuggestionReply } from './keyOrderSuggestion.js'

const sug = (order: string[]): OrderSuggestion => ({
  order, conflicts: [], top: [], unnamed: [], unknown_placeholders: {}, sources: [],
})

const KEYS = ['subject', 'task', 'speed', 'trial']

const reply = (stored6: string[] | null): SuggestionReply => ({
  default: sug(KEYS),
  groups: [
    { scope: { task: '10MWT' }, name: 'task=10MWT', suggestion: sug(['task', 'subject', 'speed', 'trial']), stored: null, same_as_default: false },
    { scope: { task: '6MWT' }, name: 'task=6MWT', suggestion: sug(['task', 'subject', 'trial', 'speed']), stored: stored6, same_as_default: false },
    { scope: { task: 'X' }, name: 'task=X', suggestion: sug(KEYS), stored: null, same_as_default: true },
  ],
  planning_keys: ['task'],
  declared_only: [],
})

test('rows start ticked only where applying changes something and overwrites no edit', () => {
  const rows = pickRows(reply(['trial', 'task', 'subject', 'speed']), KEYS)
  const by = Object.fromEntries(rows.map(r => [r.id, r]))
  assert.equal(by['default'].ticked, false)
  assert.equal(by['default'].note, 'already the current order')
  assert.equal(by['task=10MWT'].ticked, true)
  assert.equal(by['task=6MWT'].ticked, false)
  assert.equal(by['task=6MWT'].note, 'stored order differs (edited?)')
  assert.equal(by['task=X'].ticked, false)
})

test('the apply body carries the rows as edited', () => {
  const rows = pickRows(reply(null), ['trial', 'subject', 'task', 'speed'])
  rows[0].keys = moveKey(rows[0].keys, 3, -1)
  const body = applyBody(rows)
  assert.deepEqual(body.default, ['subject', 'task', 'trial', 'speed'])
  assert.deepEqual(body.groups.map(g => g.scope.task), ['10MWT', '6MWT'])
})

test('parseKeys and moveKey', () => {
  assert.deepEqual(parseKeys(' task, subject / trial ,'), ['task', 'subject', 'trial'])
  assert.deepEqual(moveKey(['a', 'b'], 0, -1), ['a', 'b'])
  assert.deepEqual(moveKey(['a', 'b'], 0, 1), ['b', 'a'])
})

test('conflict lines name both sides', () => {
  assert.match(conflictLine({ a: 'speed', b: 'trial', kind: 'templates', a_first: ['old'], b_first: ['new'] }), /old.*new/)
  assert.match(conflictLine({ a: 'subject', b: 'task', kind: 'tree', a_first: ['tree'], b_first: ['flipped'] }), /tree wins/)
})
