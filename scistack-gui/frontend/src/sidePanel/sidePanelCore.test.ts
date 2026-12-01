/**
 * The left panel's Runs/Data rules: run colour, the table ↔ canvas join for
 * out-of-date, and the four sort orders.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  DEFAULT_SORT,
  dataCards,
  isSortMode,
  runTone,
  shortTime,
  sortCards,
  type DataTableRow,
} from './sidePanelCore.js'

const rows: DataTableRow[] = [
  { name: 'b', record_count: 1, variant_count: 1, last_saved: '2026-11-02T00:00:00' },
  { name: 'A', record_count: 1, variant_count: 1, last_saved: '2026-11-03T00:00:00' },
  { name: 'c', record_count: 0, variant_count: 0, last_saved: null },
  { name: 'd', record_count: 1, variant_count: 1, last_saved: '2026-11-01T00:00:00' },
]

const names = (r: DataTableRow[]) => r.map(x => x.name)

test('alphabetical is the default and ignores case', () => {
  assert.equal(DEFAULT_SORT, 'name-asc')
  assert.deepEqual(names(sortCards(rows, 'name-asc')), ['A', 'b', 'c', 'd'])
  assert.deepEqual(names(sortCards(rows, 'name-desc')), ['d', 'c', 'b', 'A'])
})

test('modified orders put a never-saved table last both ways', () => {
  assert.deepEqual(names(sortCards(rows, 'modified-desc')), ['A', 'b', 'd', 'c'])
  assert.deepEqual(names(sortCards(rows, 'modified-asc')), ['d', 'b', 'A', 'c'])
})

test('sorting never mutates its input', () => {
  const before = names(rows)
  sortCards(rows, 'name-desc')
  assert.deepEqual(names(rows), before)
})

test('isSortMode rejects a stale stored value', () => {
  assert.equal(isSortMode('modified-asc'), true)
  assert.equal(isSortMode('newest'), false)
})

test('run tone: ok green, failed or partial red, the rest neutral', () => {
  assert.equal(runTone('ok'), 'ok')
  assert.equal(runTone('failed'), 'failed')
  assert.equal(runTone('partial'), 'failed')
  assert.equal(runTone('cancelled'), 'neutral')
  assert.equal(runTone('nothing_ran'), 'neutral')
})

test('freshness comes from the canvas; off-canvas tables are unknown', () => {
  const graph = {
    nodes: [
      { id: 'v1', type: 'variableNode', data: { label: 'A', outdated_variants: 2 } },
      { id: 'v2', type: 'variableNode', data: { label: 'b', outdated_variants: 0 } },
      { id: 'f', type: 'functionNode', data: { label: 'c' } },
    ],
  }
  const cards = Object.fromEntries(dataCards(rows, graph).map(c => [c.name, c]))
  assert.equal(cards.A.freshness, 'outdated')
  assert.equal(cards.A.outdated_variants, 2)
  assert.equal(cards.b.freshness, 'current')
  assert.equal(cards.c.freshness, 'unknown')
  assert.equal(dataCards(rows, null)[0].freshness, 'unknown')
})

test('shortTime trims to the minute', () => {
  assert.equal(shortTime('2026-11-30T14:05:09.123'), '2026-11-30 14:05')
  assert.equal(shortTime(null), '')
})
