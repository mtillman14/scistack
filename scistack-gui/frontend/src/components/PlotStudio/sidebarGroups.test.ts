/**
 * The controls rail's groups: stored open state, width classes, and the
 * one-line summaries a collapsed group shows.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  DEFAULT_OPEN,
  GROUP_ORDER,
  appearanceSummary,
  chartSummary,
  dataSummary,
  parseOpenGroups,
  railWidthClass,
  serializeOpenGroups,
  statisticsSummary,
  structureSummary,
  textSizeColumns,
  paintedBy,
} from './sidebarGroups.js'

test('open state: nothing stored gives the defaults', () => {
  assert.deepEqual(parseOpenGroups(null), DEFAULT_OPEN)
  assert.deepEqual(parseOpenGroups(''), DEFAULT_OPEN)
  assert.equal(DEFAULT_OPEN.appearance, false)
})

test('open state: garbage and wrong shapes give the defaults', () => {
  assert.deepEqual(parseOpenGroups('{not json'), DEFAULT_OPEN)
  assert.deepEqual(parseOpenGroups('[true]'), DEFAULT_OPEN)
  assert.deepEqual(parseOpenGroups('42'), DEFAULT_OPEN)
})

test('open state: stored booleans win, per group; unknown keys ignored', () => {
  const open = parseOpenGroups('{"data": false, "appearance": true, "chart": "yes", "bogus": true}')
  assert.equal(open.data, false)
  assert.equal(open.appearance, true)
  assert.equal(open.chart, DEFAULT_OPEN.chart)
  assert.equal('bogus' in open, false)
})

test('open state round-trips', () => {
  const open = { ...DEFAULT_OPEN, structure: false, appearance: true }
  assert.deepEqual(parseOpenGroups(serializeOpenGroups(open)), open)
})

test('rail width classes and text-size columns', () => {
  assert.equal(railWidthClass(256), 'narrow')
  assert.equal(railWidthClass(299), 'narrow')
  assert.equal(railWidthClass(300), 'normal')
  assert.equal(railWidthClass(419), 'normal')
  assert.equal(railWidthClass(420), 'wide')
  assert.equal(textSizeColumns('narrow'), 1)
  assert.equal(textSizeColumns('normal'), 2)
  assert.equal(textSizeColumns('wide'), 2)
})

test('data summary', () => {
  assert.equal(dataSummary({ variantCount: 1, locations: null, filterCount: 0 }), 'All data')
  assert.equal(
    dataSummary({ variantCount: 3, locations: '12 of 14 subjects', filterCount: 1 }),
    '3 variants · 12 of 14 subjects · 1 filter'
  )
  assert.equal(dataSummary({ variantCount: 0, locations: null, filterCount: 2 }), '2 filters')
})

test('chart summary', () => {
  assert.equal(chartSummary({ kindLabel: 'Bar + error', perRecord: null }), 'Bar + error')
  assert.equal(chartSummary({ kindLabel: 'Box', perRecord: 'median' }), 'Box · per-record median')
  assert.equal(chartSummary({ kindLabel: null, perRecord: null }), 'No plot type')
})

test('structure summary: grouping order, colour, then roles', () => {
  assert.equal(structureSummary({ grouped: [], color: null, roles: {} }), 'Ungrouped')
  assert.equal(
    structureSummary({
      grouped: ['Side', 'Condition'],
      color: 'Side',
      roles: { Side: 'group', Condition: 'group', Muscle: 'facet', Subject: 'collapse', Trial: 'collapse' },
    }),
    'group Side › Condition · colour Side · subplots Muscle · collapse Subject, Trial'
  )
  assert.equal(
    structureSummary({ grouped: [], color: null, roles: { Session: 'iterate' } }),
    'figures Session'
  )
})

test('statistics summary', () => {
  assert.equal(
    statisticsSummary({ summarizing: false, centre: 'mean', spread: 'sd', pooled: false, shown: [] }),
    'Raw values'
  )
  assert.equal(
    statisticsSummary({ summarizing: true, centre: 'mean', spread: 'sem', pooled: false, shown: ['Subject'] }),
    'mean ± SEM · sample Subject'
  )
  assert.equal(
    statisticsSummary({ summarizing: true, centre: 'median', spread: 'none', pooled: true, shown: [] }),
    'median · weighted by N'
  )
})

test('appearance summary counts per-panel overrides', () => {
  const base = { width: 8, height: 6, font: 14, yMin: null, yMax: null }
  assert.equal(appearanceSummary({ ...base, panelOverrides: 0 }), '8×6 in · 14 pt · y auto')
  assert.equal(appearanceSummary({ ...base, panelOverrides: 1 }), '8×6 in · 14 pt · y auto · 1 panel set')
  assert.equal(appearanceSummary({ ...base, panelOverrides: 3 }), '8×6 in · 14 pt · y auto · 3 panels set')
})

test('appearance summary', () => {
  assert.equal(
    appearanceSummary({ width: 7.2, height: 4.45, font: 9, yMin: null, yMax: null }),
    '7.2×4.45 in · 9 pt · y auto'
  )
  assert.equal(
    appearanceSummary({ width: 8, height: 6, font: 14, yMin: 0, yMax: null }),
    '8×6 in · 14 pt · y 0–auto'
  )
  assert.equal(
    appearanceSummary({ width: 3.5, height: 2.1633, font: 8, yMin: -1.23456, yMax: 2 }),
    '3.5×2.163 in · 8 pt · y -1.235–2'
  )
})

test('the Statistics summary counts the difference bars', () => {
  assert.equal(
    statisticsSummary({
      summarizing: true, centre: 'mean', spread: 'sd', pooled: false, shown: [], differenceBars: 2,
    }),
    statisticsSummary({ summarizing: true, centre: 'mean', spread: 'sd', pooled: false, shown: [] }) +
      ' · 2 difference bars',
  )
  assert.match(
    statisticsSummary({
      summarizing: false, centre: 'mean', spread: 'sd', pooled: false, shown: [], differenceBars: 1,
    }),
    /^1 difference bar$/,
  )
})

test('structure summary names the comparison after the grouping', () => {
  assert.equal(
    structureSummary({
      grouped: ['session'],
      color: null,
      roles: { session: 'group' },
      compare: 'vs session s1 (%)',
    }),
    'group session · vs session s1 (%)'
  )
})

test('appearance summary says when the text is auto, and for where', () => {
  assert.equal(
    appearanceSummary({ width: 8, height: 6, font: null, yMin: null, yMax: null }),
    '8×6 in · auto text (print) · y auto'
  )
  assert.equal(
    appearanceSummary({ width: 13.33, height: 7.5, font: null, fontTarget: 'slide', yMin: null, yMax: null }),
    '13.33×7.5 in · auto text (slide) · y auto'
  )
})

test('the rail is Layer, Figure, then what is not yet redesigned, closed (rail plan, Stage 4)', () => {
  assert.deepEqual(GROUP_ORDER.slice(0, 3), ['layer', 'figure', 'parked'])
  assert.deepEqual([DEFAULT_OPEN.layer, DEFAULT_OPEN.figure, DEFAULT_OPEN.parked], [true, true, false])
  assert.equal(parseOpenGroups('{"parked": true}').parked, true)
  assert.equal(parseOpenGroups('{"figure": false}').figure, false)
})

test('what paints the marks is the backend\'s answer per layer, not the figure setting', () => {
  const mark = (color: string | null, reference = false) => ({ color, reference })
  assert.equal(paintedBy({ grouping: { color: 'trial' }, marks: [mark('session')] }), 'session', 'the layer has its own')
  assert.equal(paintedBy({ grouping: { color: 'trial' }, marks: [mark('trial'), mark('session')] }), 'trial / session')
  assert.equal(paintedBy({ marks: [mark('trial'), mark('trial'), mark('side', true)] }), 'trial', 'axis lines are not marks')
  assert.equal(paintedBy({ grouping: { color: 'trial' }, marks: [] }), 'trial', 'no figure level yet')
  assert.equal(paintedBy({ marks: [mark(null)] }), '')
  assert.equal(paintedBy(null), '')
})

test('the two halves of the key board fold on their own, and start open', () => {
  assert.equal(DEFAULT_OPEN.boardFigure, true)
  assert.equal(DEFAULT_OPEN.boardLayer, true)
  const stored = parseOpenGroups('{"boardFigure": false}')
  assert.equal(stored.boardFigure, false)
  assert.equal(stored.boardLayer, true, 'a state stored before the halves folded keeps the default')
  assert.deepEqual(parseOpenGroups(serializeOpenGroups(stored)), stored)
})
