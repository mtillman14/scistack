import assert from 'node:assert/strict'
import { test } from 'node:test'

import { defaultOutputName, figureOutputPatch, outputNameProblem } from './outputName.js'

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
  assert.deepEqual(figureOutputPatch(output, '', 'joint'), { pathOutputs: {}, pathOutputNames: {} })
  assert.deepEqual(figureOutputPatch(output, ' {name}/{auto}.png ', ''), { pathOutputs: {}, pathOutputNames: {} })
  // A name of its own needs a path to be stated beside it: the default one.
  assert.deepEqual(figureOutputPatch(output, '', 'mine'), {
    pathOutputs: { figure_path: '{name}/{auto}.png' }, pathOutputNames: { figure_path: 'mine' },
  })
  assert.deepEqual(figureOutputPatch({ ...output, key: 'filename' }, 'a.pdf', 'joint'), {
    pathOutputs: { filename: 'a.pdf' }, pathOutputNames: { filename: 'joint' },
  })
})
