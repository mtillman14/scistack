/**
 * The left panel's Runs/Data rules: run colour, the table ↔ canvas join for
 * out-of-date (submodules included), "this pipeline only", and the four
 * sort orders.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  DEFAULT_SORT,
  dataCards,
  pipelineCards,
  pipelineRuns,
  recordsText,
  isSortMode,
  runTone,
  shortTime,
  sortCards,
  type DataTableRow,
  type RunRow,
} from './sidePanelCore.js'

const rows: DataTableRow[] = [
  { name: 'b', record_count: 1, current_record_count: 1, variant_count: 1, last_saved: '2026-11-02T00:00:00' },
  { name: 'A', record_count: 1, current_record_count: 1, variant_count: 1, last_saved: '2026-11-03T00:00:00' },
  { name: 'c', record_count: 0, current_record_count: 0, variant_count: 0, last_saved: null },
  { name: 'd', record_count: 1, current_record_count: 1, variant_count: 1, last_saved: '2026-11-01T00:00:00' },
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

test('freshness comes from pipeline_members, submodule variables included', () => {
  // Only the root canvas draws A; b sits inside a placed submodule, so it is
  // not a node here but is still a member (regression: "not in pipeline").
  const graph = {
    nodes: [{ id: 'v1', type: 'variableNode', data: { label: 'A', outdated_variants: 2 } }],
    pipeline_members: { variables: { A: 2, b: 0 }, functions: ['f'] },
  }
  const cards = Object.fromEntries(dataCards(rows, graph).map(c => [c.name, c]))
  assert.equal(cards.A.freshness, 'outdated')
  assert.equal(cards.A.outdated_variants, 2)
  assert.equal(cards.b.freshness, 'current')
  assert.equal(cards.c.freshness, 'unknown')
  assert.equal(dataCards(rows, null)[0].freshness, 'unknown')
})

test('this pipeline only: data cards and runs of its members; all otherwise', () => {
  const graph = { nodes: [], pipeline_members: { variables: { A: 0, b: 1 }, functions: ['inner_fn'] } }
  const cards = dataCards(rows, graph)
  const only = pipelineCards(cards, graph, true)
  assert.equal(only.filtered, true)
  assert.deepEqual(names(only.shown).sort(), ['A', 'b'])
  assert.equal(pipelineCards(cards, graph, false).shown.length, rows.length)

  const run = (id: string, fn: string): RunRow => ({
    run_id: id, function_name: fn, started_at: null, duration_ms: null,
    verdict: 'ok', status_line: '', language: null, non_default: [],
  })
  const runs = [run('1', 'inner_fn'), run('2', 'elsewhere')]
  assert.deepEqual(pipelineRuns(runs, graph, true).shown.map(r => r.run_id), ['1'])
  assert.equal(pipelineRuns(runs, graph, false).shown.length, 2)
})

test('this pipeline only shows everything when the graph does not say', () => {
  // No canvas open (null), or a build without run states (no members).
  for (const graph of [null, { nodes: [] }]) {
    const r = pipelineCards(dataCards(rows, graph), graph, true)
    assert.equal(r.filtered, false)
    assert.equal(r.shown.length, rows.length)
  }
})

test('shortTime trims to the minute', () => {
  assert.equal(shortTime('2026-11-30T14:05:09.123'), '2026-11-30 14:05')
  assert.equal(shortTime(null), '')
})

test('a card counts current records, and names the total only when re-runs left more', () => {
  assert.equal(recordsText({ record_count: 44, current_record_count: 44 }), '44 record(s)')
  // Regression 2026-12-13: 44 locations run twice read as "88 record(s)".
  assert.equal(recordsText({ record_count: 88, current_record_count: 44 }), '44 record(s) (88 in all)')
})
