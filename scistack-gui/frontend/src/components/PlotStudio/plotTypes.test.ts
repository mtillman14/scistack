import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  addHook,
  gridSections,
  hookEntries,
  moveHook,
  newFileNameProblem,
  optionValue,
  parseOption,
  removeHook,
  setHookOption,
  withOption,
  withSlot,
  type OptionControl,
  type PlotTypeSummary,
} from './plotTypes.js'
import type { Layer, PlotSpec } from '../../generated/api-types.js'

const summary = (fn: string, section: string | null): PlotTypeSummary => ({
  function: fn, label: fn, description: '', level: 'panel', slots: ['y'], options: [],
  hidden_options: [], accepts: { shapes: [], needs_sample: false }, accepts_context: false, section,
})

test('with no user types the grid is one untitled section', () => {
  const sections = gridSections([{ kind: 'bar' }, { kind: 'box' }])
  assert.equal(sections.length, 1)
  assert.equal(sections[0].title, null)
})

test('user types are grouped after the built-ins: project, then each library', () => {
  const sections = gridSections([
    { kind: 'bar' },
    { kind: 'custom', function: 'zlib.plot_b', type: summary('zlib.plot_b', 'zlib') },
    { kind: 'custom', function: 'plot_a', type: summary('plot_a', null) },
    { kind: 'custom', function: 'alib.plot_c', type: summary('alib.plot_c', 'alib') },
  ])
  assert.deepEqual(sections.map(s => s.title), ['Built-in', 'This project', 'alib', 'zlib'])
  assert.deepEqual(sections[1].entries.map(e => e.function), ['plot_a'])
})

// A plot type is drawn by the lead layer: its options on `custom`, its data
// parameters as the layer's slots.
const typed = (custom: Layer['custom'], slots: Layer['slots'] = { y: { variable: 'Force' } }): Pick<PlotSpec, 'layers'> => ({
  layers: [{ name: 'plot_a', kind: 'custom', custom, slots }],
})

test('an option is set and reset to the default', () => {
  const spec = typed({ function: 'plot_a', options: { size: 3 } })
  assert.deepEqual(withOption(spec, 'side', 'left').layers?.[0].custom?.options, { size: 3, side: 'left' })
  assert.deepEqual(withOption(spec, 'size', undefined).layers?.[0].custom?.options, {})
  const builtIn: Pick<PlotSpec, 'layers'> = { layers: [{ name: 'A', kind: 'bar' }] }
  assert.equal(withOption(builtIn, 'size', 1), builtIn)
})

test('a slot is filled and cleared', () => {
  const spec = typed({ function: 'plot_pairs' })
  assert.deepEqual(withSlot(spec, 'x', 'Mass').layers?.[0].slots, { y: { variable: 'Force' }, x: { variable: 'Mass' } })
  assert.deepEqual(withSlot(withSlot(spec, 'x', 'Mass'), 'x', null).layers?.[0].slots, { y: { variable: 'Force' } })
})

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

test('a new file name is checked for its kind', () => {
  assert.equal(newFileNameProblem('plot_type', 'plot_rain'), null)
  assert.match(newFileNameProblem('plot_type', 'rain') ?? '', /plot_/)
  assert.equal(newFileNameProblem('hook', 'apply_branding'), null)
  assert.match(newFileNameProblem('hook', 'plot_brand') ?? '', /plot_/)
  assert.match(newFileNameProblem('hook', '9x') ?? '', /letters/)
})
