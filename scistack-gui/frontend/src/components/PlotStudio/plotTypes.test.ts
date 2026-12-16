import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  addHook,
  hookEntries,
  moveHook,
  newFileNameProblem,
  optionValue,
  parseOption,
  removeHook,
  setHookOption,
  type OptionControl,
} from './plotTypes.js'

const number: OptionControl = { name: 'size', default: 1.5, control: 'number', choices: [], nullable: false }
const count: OptionControl = { name: 'count', default: 3, control: 'integer', choices: [], nullable: true }
const side: OptionControl = { name: 'side', default: 'right', control: 'choice', choices: ['left', 'right'], nullable: false }

test('the control shows the value set, else the default', () => {
  assert.equal(optionValue(number, { size: 4 }), 4)
  assert.equal(optionValue(number, {}), 1.5)
})

test('typed text becomes the option type, or is refused', () => {
  assert.equal(parseOption(number, '2.5'), 2.5)
  assert.equal(parseOption(number, 'big'), undefined)
  assert.equal(parseOption(count, '2'), 2)
  assert.equal(parseOption(count, '2.5'), undefined)
  assert.equal(parseOption(count, ''), null) // nullable
  assert.equal(parseOption(number, ''), undefined)
  assert.equal(parseOption(side, 'left'), 'left')
  assert.equal(parseOption(side, 'up'), undefined)
})

test('the hook list is edited in order', () => {
  const list = hookEntries([
    { function: 'a', options: { footer: 'X' }, problem: null },
    { function: 'b', options: {}, problem: null },
  ])
  assert.deepEqual(list, [{ function: 'a', footer: 'X' }, { function: 'b' }])
  assert.deepEqual(moveHook(list, 1, -1).map(h => h.function), ['b', 'a'])
  assert.deepEqual(moveHook(list, 0, -1), list)
  assert.deepEqual(removeHook(list, 0).map(h => h.function), ['b'])
  assert.deepEqual(addHook(list, 'c').map(h => h.function), ['a', 'b', 'c'])
  assert.deepEqual(setHookOption(list, 0, 'footer', undefined), [{ function: 'a' }, { function: 'b' }])
  assert.deepEqual(setHookOption(list, 1, 'size', 6), [{ function: 'a', footer: 'X' }, { function: 'b', size: 6 }])
})

test('a before hook stays a before hook through an edit', () => {
  const list = hookEntries([
    { function: 'fonts', when: 'before', options: { size: 8 }, problem: null },
    { function: 'logo', when: 'after', options: {}, problem: null },
  ])
  assert.deepEqual(list, [{ function: 'fonts', when: 'before', size: 8 }, { function: 'logo' }])
  assert.deepEqual(setHookOption(moveHook(list, 0, 1), 1, 'size', 9)[1], { function: 'fonts', when: 'before', size: 9 })
  assert.deepEqual(addHook([], 'fonts', 'before'), [{ function: 'fonts', when: 'before' }])
  assert.deepEqual(addHook([], 'logo'), [{ function: 'logo' }])
})

test('a new file name is checked for its kind', () => {
  assert.equal(newFileNameProblem('plot_function', 'plot_rain'), null)
  assert.match(newFileNameProblem('plot_function', 'rain') ?? '', /plot_/)
  assert.equal(newFileNameProblem('hook', 'apply_branding'), null)
  assert.match(newFileNameProblem('hook', 'plot_brand') ?? '', /plot_/)
  assert.match(newFileNameProblem('hook', '9x') ?? '', /letters/)
})
