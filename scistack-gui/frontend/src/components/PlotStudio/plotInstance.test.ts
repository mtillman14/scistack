/**
 * Plot Studio on a plot instance: canvas-set text is read-only, and a save
 * targets the instance it was opened from.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import { canvasFieldState, instanceLabel, instanceSaveParams, type PlotInstance } from './plotInstance.js'

const instance: PlotInstance = {
  plot_id: 'p1',
  node_id: 'fn__plot_my_thing__abcd1234',
  names: { filename: 'my_thing_2' },
  read_only: ['title', 'y_label'],
  notes: [],
}

test('a field the canvas sets is read-only, with the reason', () => {
  const title = canvasFieldState(instance, 'title')
  assert.equal(title.readOnly, true)
  assert.match(title.hint ?? '', /Set on the canvas/)
  assert.deepEqual(canvasFieldState(instance, 'x_label'), { readOnly: false, hint: null })
})

test('outside an instance every field is editable', () => {
  assert.deepEqual(canvasFieldState(null, 'title'), { readOnly: false, hint: null })
})

test('a save from an instance targets that node and its saved plot', () => {
  assert.deepEqual(instanceSaveParams(instance), {
    node_id: 'fn__plot_my_thing__abcd1234',
    current_plot_id: 'p1',
    add_to_pipeline: true,
  })
  assert.deepEqual(instanceSaveParams(undefined), {})
})

test('the header names the instance', () => {
  assert.equal(instanceLabel(instance), 'my_thing_2')
  assert.equal(instanceLabel(null), null)
})
