/** Back and forward: what is kept, what a new move forgets, what is skipped. */

import assert from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY_HISTORY, leave, placeName, samePath, step, stillThere, type NavHistory, type Place } from './navHistory.js'

const place = (...ids: string[]): Place => ({
  path: ids.map((id, i) => ({ use_id: i === 0 ? null : `use_${id}`, pipeline_id: id, name: id.toUpperCase() })),
  viewport: { x: 1, y: 2, zoom: 1 },
  node: null,
})
const names = (h: NavHistory) => [h.back.map(placeName), h.forward.map(placeName)]
const all = () => true

test('back and forward walk the places left, and return to where you were', () => {
  let h: NavHistory = leave(leave(EMPTY_HISTORY, place('a')), place('b'))
  const one = step(h, 'back', place('c'), all)
  assert.equal(placeName(one.place!), 'B')
  assert.deepEqual(one.place!.viewport, { x: 1, y: 2, zoom: 1 })
  const two = step(one.history, 'back', one.place!, all)
  assert.equal(placeName(two.place!), 'A')
  assert.deepEqual(names(two.history), [[], ['C', 'B']])
  const again = step(two.history, 'forward', two.place!, all)
  assert.equal(placeName(again.place!), 'B')
  h = again.history
  assert.deepEqual(names(h), [['A'], ['C']])
})

test('going somewhere new forgets what was ahead', () => {
  const { history, place: at } = step(leave(EMPTY_HISTORY, place('a')), 'back', place('b'), all)
  assert.deepEqual(names(leave(history, at!)), [['A'], []])
})

test('a place that is gone is skipped; with none left nothing moves', () => {
  const h = leave(leave(EMPTY_HISTORY, place('a')), place('closed'))
  const r = step(h, 'back', place('c'), p => p.path[0].pipeline_id !== 'closed')
  assert.equal(placeName(r.place!), 'A')
  const none = step(h, 'back', place('c'), () => false)
  assert.equal(none.place, null)
  assert.deepEqual(names(none.history), [[], []])
})

test('the start screen is never a place to go back to', () => {
  assert.deepEqual(names(leave(EMPTY_HISTORY, place())), [[], []])
  const r = step(leave(EMPTY_HISTORY, place('a')), 'back', place(), all)
  assert.deepEqual(names(r.history), [[], []])
})

test('only so many are kept, the newest', () => {
  let h: NavHistory = EMPTY_HISTORY
  for (let i = 0; i < 60; i++) h = leave(h, place(`p${i}`))
  assert.equal(h.back.length, 50)
  assert.equal(placeName(h.back[49]), 'P59')
})

test('still there: the tab is open and each submodule is placed where it was', () => {
  const uses = [{ use_id: 'use_sub', parent_pipeline_id: 'tab', child_pipeline_id: 'sub' }]
  const known = new Set(['tab', 'sub', 'other'])
  const path = place('tab', 'sub').path
  assert.equal(stillThere(path, new Set(['tab']), known, uses), true)
  assert.equal(stillThere(path, new Set(), known, uses), false, 'its tab is closed')
  assert.equal(stillThere(path, new Set(['tab']), known, []), false, 'no longer placed')
  assert.equal(stillThere(path, new Set(['tab']), new Set(['tab']), uses), false, 'removed')
  // Opened by name, not through a placement.
  assert.equal(stillThere([path[0], { ...path[1], use_id: null }], new Set(['tab']), known, []), true)
})

test('the same path is the same canvases by the same placements', () => {
  assert.equal(samePath(place('a', 'b').path, place('a', 'b').path), true)
  assert.equal(samePath(place('a', 'b').path, place('a').path), false)
  assert.equal(samePath(place('a').path, place('b').path), false)
})
