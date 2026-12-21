import test from 'node:test'
import assert from 'node:assert/strict'
import {
  attentionOf,
  columnShapeText,
  legendText,
  shapeLines,
  verdictTone,
  bytesText,
  durationText,
  locationsText,
  parseAutoOpen,
  readReports,
  shouldAutoRead,
  tabTone,
  tabsOf,
  tabsToOpen,
  type RunReport,
  type RunReportData,
  type RunSummary,
} from './runReportTypes.js'

function summary(over: Partial<RunSummary> = {}): RunSummary {
  return {
    run_id: 'r1', group_id: null, function_name: 'f', output_types: ['Out'], started_at: null,
    duration_ms: 10, total: 4, computed: 4, up_to_date: 0, failed: 0, no_data: 0, saved_records: 4,
    cancelled: false, stopped: false, language: 'python', verdict: 'ok', status_line: '', ...over,
  }
}

function report(attention: RunReport['attention']): RunReport {
  return { summary: summary(), attention } as unknown as RunReport
}

test('run_done.reports is read defensively and an entry without a run is dropped', () => {
  assert.deepEqual(readReports(undefined), [])
  assert.deepEqual(readReports('x'), [])
  assert.deepEqual(
    readReports([
      { node_id: 'n1', function_name: 'load', run_ids: ['a', 'b'] },
      { node_id: 'n2', function_name: 'skip', run_ids: [] },
      { node_id: '', function_name: 'loose', run_ids: ['c', null] },
      null,
    ]),
    [
      { node_id: 'n1', function_name: 'load', run_ids: ['a', 'b'] },
      { node_id: null, function_name: 'loose', run_ids: ['c'] },
    ],
  )
})

test('a tab opens on the last stored run of its node, in run order', () => {
  const tabs = tabsOf([
    { node_id: 'n1', function_name: 'load', run_ids: ['a', 'b'] },
    { node_id: 'n2', function_name: 'filter', run_ids: ['c'] },
  ])
  assert.deepEqual(tabs.map(t => [t.functionName, t.runId]), [['load', 'b'], ['filter', 'c']])
})

const tab = (runId: string) => ({ nodeId: null, functionName: runId, runId })
const opened = (enabled: boolean, summaries: RunSummary[]) =>
  tabsToOpen(enabled, summaries.map(s => tab(s.run_id)), summaries).map(t => t.runId)

test('ticked, the window opens when something was computed or up to date', () => {
  assert.deepEqual(opened(true, [summary()]), ['r1'])
  assert.deepEqual(opened(true, [summary({ computed: 0, up_to_date: 3 })]), ['r1'])
  assert.deepEqual(opened(true, [summary({ computed: 0, failed: 4, verdict: 'failed' })]), [])
  assert.deepEqual(opened(true, []), [])
  // One clean step is enough for a pipeline run with a failed step.
  assert.deepEqual(
    opened(true, [summary({ run_id: 'bad', computed: 0, failed: 4, verdict: 'failed' }), summary()]),
    ['bad', 'r1'],
  )
})

test('a step where nothing ran always opens the window, first', () => {
  const zero = summary({ run_id: 'zero', total: 0, computed: 0, saved_records: 0, verdict: 'nothing_ran' })
  const failed = summary({ run_id: 'bad', computed: 0, failed: 4, verdict: 'failed' })
  assert.deepEqual(opened(false, [zero]), ['zero'])
  // Unticked: only the steps where nothing ran. Ticked: they come first.
  assert.deepEqual(opened(false, [summary(), zero, failed]), ['zero'])
  assert.deepEqual(opened(true, [summary(), zero]), ['zero', 'r1'])
  assert.deepEqual(opened(false, [summary(), failed]), [])
  // A summary that could not be read opens nothing.
  assert.deepEqual(tabsToOpen(false, [tab('gone')], []), [])
})

test('opening after every run is off until it is ticked', () => {
  assert.equal(parseAutoOpen(null), false)
  assert.equal(parseAutoOpen('on'), true)
  assert.equal(parseAutoOpen('off'), false)
})

test('a tab is flagged by a problem from either part, and pending until read', () => {
  assert.equal(tabTone(undefined), 'pending')
  assert.equal(tabTone(report([])), 'ok')
  assert.equal(tabTone(report([{ severity: 'note', kind: 'no_data', text: '', variable: null }])), 'ok')
  const data = { attention: [{ severity: 'problem', kind: 'cells', text: 'NaN', variable: 'Out' }] } as unknown as RunReportData
  assert.equal(tabTone(report([]), data), 'problem')
})

test('attention lists problems before notes across both parts', () => {
  const data = { attention: [{ severity: 'problem', kind: 'cells', text: 'p', variable: null }] } as unknown as RunReportData
  const items = attentionOf(report([{ severity: 'note', kind: 'no_data', text: 'n', variable: null }]), data)
  assert.deepEqual(items.map(a => a.text), ['p', 'n'])
})

test('records are read without asking only for a modest run', () => {
  assert.equal(shouldAutoRead(summary({ computed: 500 })), true)
  assert.equal(shouldAutoRead(summary({ computed: 501 })), false)
  assert.equal(shouldAutoRead(summary({ computed: 0 })), false)
})

test('formatting', () => {
  assert.equal(durationText(950), '950 ms')
  assert.equal(durationText(1500), '1.5 s')
  assert.equal(durationText(125_000), '2 min 5 s')
  assert.equal(durationText(null), '?')
  assert.equal(bytesText(512), '512 B')
  assert.equal(bytesText(2048), '2.0 kB')
  assert.equal(bytesText(null), '')
  assert.equal(locationsText(null), 'every location')
  assert.equal(
    locationsText({ include: [[['subject', 'S01'], ['trial', '2']]], exclude_levels: { minute: ['6'] } }),
    'subject=S01 / trial=2; without minute in [6]',
  )
})

test('the banner tone follows the run verdict', () => {
  assert.equal(verdictTone('ok'), 'ok')
  assert.equal(verdictTone('partial'), 'warn')
  assert.equal(verdictTone('stopped'), 'warn')
  assert.equal(verdictTone('failed'), 'bad')
  assert.equal(verdictTone('cancelled'), 'bad')
  assert.equal(verdictTone('nothing_ran'), 'neutral')
})

test('the banner legend lists every verdict from the wire', () => {
  const text = legendText([
    { verdict: 'ok', glyph: '✓', label: 'Succeeded', meaning: 'All good.' },
    { verdict: 'failed', glyph: '✗', label: 'Failed', meaning: 'Nothing computed.' },
  ])
  assert.equal(text, '✓  Succeeded: All good.\n✗  Failed: Nothing computed.')
  assert.equal(legendText(undefined), '')
})

const cells = (min: number | null, max: number | null) => ({
  cells: 3, nan_elements: 0, problems: 0, min_length: min, max_length: max, description: '',
})

test('a column\'s shapes in a few words', () => {
  assert.equal(columnShapeText({ dtypes: [], shapes: [{ shape: '3×1200', count: 4 }], distinct_shapes: 1, cells: cells(null, null) }), 'all 3×1200')
  assert.equal(
    columnShapeText({ dtypes: [], shapes: [{ shape: '900', count: 2 }, { shape: '1200', count: 1 }], distinct_shapes: 2, cells: cells(900, 1200) }),
    'lengths 900–1,200',
  )
  assert.equal(
    columnShapeText({ dtypes: [], shapes: [{ shape: '9×2', count: 2 }, { shape: '9×5', count: 1 }], distinct_shapes: 2, cells: cells(null, null) }),
    '9×2 ×2, 9×5 ×1',
  )
})

test('a dict output groups fields with the same shape', () => {
  const vec = { dtypes: [], shapes: [{ shape: '900', count: 1 }, { shape: '1200', count: 1 }], distinct_shapes: 2, cells: cells(900, 1200) }
  const lines = shapeLines({
    role: 'output', records: 2, records_with_data: 2, nbytes: null,
    columns: { Fx: vec, Fy: vec, name: { dtypes: [], shapes: [{ shape: 'text (3 chars)', count: 2 }], distinct_shapes: 1, cells: cells(null, null) } },
  })
  assert.deepEqual(lines, ['Fx, Fy: lengths 900–1,200', 'name: all text (3 chars)'])
  assert.deepEqual(shapeLines(undefined), [])
})
