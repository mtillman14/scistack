import assert from 'node:assert/strict'
import { test } from 'node:test'

import { defaultOutputName, figureOutputPatch, outputNameProblem, shownFormats, toggleFormat } from './outputName.js'

test('an output name must be non-empty and trimmed', () => {
  assert.equal(outputNameProblem('my_thing_2'), null)
  assert.match(outputNameProblem('  ') ?? '', /required/)
  assert.match(outputNameProblem(' x') ?? '', /spaces/)
})

test('the default is the function without its prefix', () => {
  assert.equal(defaultOutputName('plot_my_thing'), 'my_thing')
  assert.equal(defaultOutputName('lib.stat_ttest'), 'ttest')
})

test('the Output section stores only what differs from the defaults', () => {
  const output = { param: 'figure_path', key: 'figure_path', default_template: '{name}/{auto}.png', default_name: 'joint', folder: 'plots' }
  assert.deepEqual(figureOutputPatch(output, '', 'joint'), { pathOutputs: {}, pathOutputNames: {}, pathOutputFormats: {} })
  assert.deepEqual(figureOutputPatch(output, ' {name}/{auto}.png ', ''), { pathOutputs: {}, pathOutputNames: {}, pathOutputFormats: {} })
  // A name of its own needs a path to be stated beside it: the default one.
  assert.deepEqual(figureOutputPatch(output, '', 'mine'), {
    pathOutputs: { figure_path: '{name}/{auto}.png' }, pathOutputNames: { figure_path: 'mine' }, pathOutputFormats: {},
  })
  assert.deepEqual(figureOutputPatch({ ...output, key: 'filename' }, 'a.pdf', 'joint'), {
    pathOutputs: { filename: 'a.pdf' }, pathOutputNames: { filename: 'joint' }, pathOutputFormats: {},
  })
})

test('file types: the chosen ones, else the path\'s own', () => {
  assert.deepEqual(shownFormats([], '{name}/{auto}.png'), ['png'])
  assert.deepEqual(shownFormats([], 'a.pdf'), ['pdf'])
  assert.deepEqual(shownFormats([], 'cutoff_0.5'), [])
  assert.deepEqual(shownFormats(['svg'], 'a.png'), ['svg'])
})

test('ticking a file type stores only what differs from the path', () => {
  const png = '{name}/{auto}.png'
  assert.deepEqual(toggleFormat([], png, 'eps', true), ['png', 'eps'])
  assert.deepEqual(toggleFormat(['png', 'eps'], png, 'eps', false), [])
  assert.deepEqual(toggleFormat(['png', 'eps'], png, 'png', false), ['eps'])
  // A .pdf path has no checkbox of its own: ticking PNG means PNG.
  assert.deepEqual(toggleFormat([], 'a.pdf', 'png', true), ['png'])
  assert.deepEqual(toggleFormat(['png'], 'a.pdf', 'png', false), [])
})

test('file types are stored beside a path, the default one when none is stated', () => {
  const output = { param: 'figure_path', key: 'figure_path', default_template: '{name}/{auto}.png', default_name: 'joint', folder: 'plots' }
  assert.deepEqual(figureOutputPatch(output, '', 'joint', ['png', 'svg']), {
    pathOutputs: { figure_path: '{name}/{auto}.png' }, pathOutputNames: { figure_path: 'joint' },
    pathOutputFormats: { figure_path: ['png', 'svg'] },
  })
})
