import { test } from 'node:test'
import assert from 'node:assert/strict'
import { drawnFrom, keepChoice, suggestedName, type NodeFigureInfo } from './figureChoices.js'

const figure: NodeFigureInfo = {
  location: { subject: 'S1' }, inputs: {}, variables: { y: 'StepA' }, variant: { low_hz: 20 }, path: '/out/S1_StepA.png',
}

test('a redraw stays on the figure that was shown', () => {
  assert.equal(keepChoice(['a', 'b', 'c'], 'c', 0), 2)
  assert.equal(keepChoice(['a', 'b'], 'gone', 5), 1)
  assert.equal(keepChoice([], 'a', 3), 0)
  assert.equal(keepChoice(['a', 'b'], null, 1), 1)
})

test('Save as offers the name the run gives the file', () => {
  assert.equal(suggestedName(figure, 'plot_x'), 'S1_StepA.png')
  assert.equal(suggestedName({ ...figure, path: 'C:\\out\\S1.svg' }, 'plot_x'), 'S1.svg')
  assert.equal(suggestedName(null, 'plot_x'), 'plot_x.png')
})

test('what drew the figure is said in lines', () => {
  assert.deepEqual(drawnFrom(figure), ['subject = S1', 'y ← StepA', 'low_hz = 20'])
  assert.deepEqual(drawnFrom(null), [])
})
