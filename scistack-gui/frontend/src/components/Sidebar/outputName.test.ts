import assert from 'node:assert/strict'
import { test } from 'node:test'

import { defaultOutputName, outputNameProblem } from './outputName.js'

test('an output name must be non-empty and trimmed', () => {
  assert.equal(outputNameProblem('my_thing_2'), null)
  assert.match(outputNameProblem('  ') ?? '', /required/)
  assert.match(outputNameProblem(' x') ?? '', /spaces/)
})

test('the default is the function without its prefix', () => {
  assert.equal(defaultOutputName('plot_my_thing'), 'my_thing')
  assert.equal(defaultOutputName('lib.stat_ttest'), 'ttest')
})
