import test from 'node:test'
import assert from 'node:assert/strict'
import {
  attentionOf,
  feedsOf,
  columnShapeText,
  legendText,
  shapeLines,
  switchesOf,
  verdictTone,
  bytesText,
  durationText,
  locationsText,
  opensByItself,
  parseAutoOpen,
  readReports,
  shouldAutoRead,
  runRows,
  startedMinute,
  type RunReport,
  type RunReportData,
  type RunSummary, diffTitle, settingLines } from './runReportTypes.js'

function summary(over: Partial<RunSummary> = {}): RunSummary {
  return {
    run_id: 'r1', group_id: null, function_name: 'f', output_types: ['Out'], started_at: null,
    duration_ms: 10, total: 4, computed: 4, up_to_date: 0, failed: 0, no_data: 0, saved_records: 4,
    cancelled: false, stopped: false, language: 'python', verdict: 'ok', status_line: '', short_count: '4 computed', ...over,
  }
}

function report(attention: RunReport['attention']): RunReport {
  return { summary: summary(), attention } as unknown as RunReport
}

test('run_done.reports is read defensively, and a step without a run keeps its reason', () => {
  assert.deepEqual(readReports(undefined), [])
  assert.deepEqual(readReports('x'), [])
  assert.deepEqual(
    readReports([
      { node_id: 'n1', function_name: 'load', run_ids: ['a', 'b'], reason: null },
      { node_id: 'n2', function_name: 'skip', run_ids: [], reason: 'Not started' },
      { node_id: '', function_name: 'loose', run_ids: ['c', null] },
      null,
    ]),
    [
      { node_id: 'n1', function_name: 'load', run_ids: ['a', 'b'], reason: null },
      { node_id: 'n2', function_name: 'skip', run_ids: [], reason: 'Not started' },
      { node_id: null, function_name: 'loose', run_ids: ['c'], reason: null },
    ],
  )
})

const entry = (id: string, run_ids: string[], reason: string | null = null) =>
  ({ node_id: id, function_name: id, run_ids, reason })

test('the run summary has a line per stored run, and one for a step that left none', () => {
  const rows = runRows(
    [entry('load', ['a', 'b']), entry('late', [], 'Not started'), entry('filter', ['gone'])],
    [summary({ run_id: 'b' }), summary({ run_id: 'a' })],
  )
  assert.deepEqual(rows.map(r => [r.functionName, r.runId, r.summary?.run_id ?? null, r.reason]), [
    ['load', 'a', 'a', null], ['load', 'b', 'b', null],
    ['late', null, null, 'Not started'], ['filter', 'gone', null, null],
  ])
})

test('ticked, the step view opens after every run', () => {
  const rows = (...s: RunSummary[]) => runRows(s.map(x => entry(x.run_id, [x.run_id])), s)
  assert.equal(opensByItself(true, rows(summary())), true)
  assert.equal(opensByItself(true, rows(summary({ computed: 0, failed: 4, verdict: 'failed' }))), true)
  assert.equal(opensByItself(true, runRows([entry('late', [], 'Not started')], [])), true)
  assert.equal(opensByItself(true, []), false)
})

test('unticked, only a step where nothing ran opens it', () => {
  const rows = (...s: RunSummary[]) => runRows(s.map(x => entry(x.run_id, [x.run_id])), s)
  const zero = summary({ run_id: 'zero', total: 0, computed: 0, saved_records: 0, verdict: 'nothing_ran' })
  const failed = summary({ run_id: 'bad', computed: 0, failed: 4, verdict: 'failed' })
  assert.equal(opensByItself(false, rows(summary(), zero, failed)), true)
  assert.equal(opensByItself(false, rows(summary(), failed)), false)
  assert.equal(opensByItself(false, runRows([entry('refused', [], 'no value yet')], [])), true, 'it never started')
  // A summary that could not be read opens nothing.
  assert.equal(opensByItself(false, runRows([entry('f', ['gone'])], [])), false)
})

test('opening after every run is on until it is unticked', () => {
  assert.equal(parseAutoOpen(null), true)
  assert.equal(parseAutoOpen('on'), true)
  assert.equal(parseAutoOpen('off'), false)
})

test('attention lists problems before notes', () => {
  const items = attentionOf(report([
    { severity: 'note', kind: 'no_data', text: 'n', variable: null },
    { severity: 'problem', kind: 'mixed_saves', text: 'p', variable: null },
  ]))
  assert.deepEqual(items.map(a => a.text), ['p', 'n'])
})

test('a tile with parts is switched by its parts', () => {
  const tile = (name: string, parts: string[]) => ({
    tile: name, label: name, glyph: '', tone: 'ok', meaning: '', count: 0, recorded: true, saved: '',
    parts: parts.map(part => ({ part, label: part, count: 0 })),
  })
  const outcomes = {
    tiles: [tile('new', []), tile('changed_inputs', ['differ', 'same'])],
    total: { count: 0, unaccounted: 0, text: '', others: '' }, column: { keys: [], cells: {} },
    differ: { label: '', title: '' },
  }
  assert.deepEqual(switchesOf(outcomes), ['new', 'changed_inputs/differ', 'changed_inputs/same'])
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

test("a run's start, stored in UTC, shows in the viewer's time", () => {
  // Regression 2026-12-23: Runs cards showed the UTC clock beside the step view's local one.
  const tz = process.env.TZ
  process.env.TZ = 'America/Los_Angeles'
  try {
    assert.equal(startedMinute('2026-12-24T01:15:53.120'), '2026-12-23 17:15')
    assert.equal(startedMinute(null), '')
  } finally {
    if (tz === undefined) delete process.env.TZ
    else process.env.TZ = tz
  }
})

test('settings at their default share a line; the rest get their own', () => {
  const settings = {
    function_versions: [], run_options: [], constants: { cutoff: ['20'] }, declared_names: {}, path_inputs: {}, selectors: {},
    where: null, locations: null, on_error: 'stop', skip_computed: true, save: true,
    non_default: ['on_error=stop', 'cutoff=20'],
  }
  assert.deepEqual(settingLines(settings), {
    shown: ['on_error = stop'],
    atDefault: ['locations = every location', 'where = none', 'skip_computed = true', 'save = true'],
  })
})

test('the diff is titled by its run', () => {
  assert.equal(diffTitle('2026-12-21T14:05:00Z', true), 'The Diff: Latest Run')
  assert.match(diffTitle('2026-12-21T14:05:00Z', false), /^The Diff: Run of 2026-12-2\d \d\d:05$/)
})

test('an input lists the arguments it fed', () => {
  const card = (param: string, variable?: string) => ({ param, variable, kind: 'variable' as const, kind_label: '' })
  assert.deepEqual(feedsOf([card('hr', 'Walk'), card('k'), card('distance', 'Walk')]), { Walk: ['hr', 'distance'] })
})
