/**
 * The Plot Studio spec reducer (plotSpecReducer.ts): each action edits only
 * its own field, merges where the control sends a patch, and leaves "no spec
 * loaded" alone. Guards the extraction of these edits out of PlotStudio.tsx
 * (design review 07 G7): before it, each was an inline updater, untested.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import { plotSpecReducer, type PlotSpecFields } from './plotSpecReducer.js'

const BASE: PlotSpecFields = {
  layers: [{ name: 'StepLength', kind: 'bar', slots: { value: { variable: 'StepLength' } } }],
  facet: { n_rows: 2, share_x: true },
  style: { width: 6, not_plotted_note: true },
}

const TWO: PlotSpecFields = plotSpecReducer(BASE, {
  type: 'addLayer',
  layer: { name: 'StepWidth', kind: 'bar', slots: { value: { variable: 'StepWidth' } } },
})!

test('no spec loaded stays null', () => {
  assert.equal(plotSpecReducer(null, { type: 'setColor', factor: 'subject' }), null)
})

test('a field edit leaves every other field alone and does not mutate', () => {
  const next = plotSpecReducer(BASE, { type: 'setColor', factor: 'session' })
  assert.equal(next?.color, 'session')
  assert.deepEqual(next?.layers, BASE.layers)
  assert.equal(BASE.color, undefined)
})

test('patch actions merge into the existing options', () => {
  const next = plotSpecReducer(BASE, { type: 'setFacet', patch: { n_cols: 3 } })
  assert.deepEqual(next?.facet, { n_rows: 2, share_x: true, n_cols: 3 })
  const styled = plotSpecReducer(BASE, { type: 'setStyle', patch: { height: 4 } })
  assert.deepEqual(styled?.style, { width: 6, not_plotted_note: true, height: 4 })
})

test('aggregate fills its defaults on first edit, on the lead layer', () => {
  const next = plotSpecReducer(BASE, { type: 'setAggregate', patch: { pooled: true } })
  assert.deepEqual(next?.layers?.[0].aggregate, { statistic: 'mean', error: 'sd', pooled: true })
})

test('a layer setting names its layer; without one it edits the lead', () => {
  const lead = plotSpecReducer(TWO, { type: 'setCellStatistic', statistic: 'median' })!
  assert.deepEqual(lead.layers?.map(l => l.cell_statistic), ['median', undefined])
  const second = plotSpecReducer(TWO, { type: 'setCellStatistic', statistic: 'median', layer: 'StepWidth' })!
  assert.deepEqual(second.layers?.map(l => l.cell_statistic), [undefined, 'median'])
  const sample = plotSpecReducer(TWO, { type: 'setShowSample', name: 'subject', on: true, layer: 'StepWidth' })!
  assert.deepEqual(sample.layers?.[1].show_sample, ['subject'])
  assert.equal(plotSpecReducer({ layers: [] }, { type: 'setCellStatistic', statistic: 'median' })?.layers?.length, 0,
    'an empty plot has no layer to edit')
})

test('layer actions add, rename, re-type, re-point and remove a layer', () => {
  let spec = plotSpecReducer(TWO, { type: 'renameLayer', from: 'StepWidth', to: 'Width' })!
  assert.deepEqual(spec.layers?.map(l => l.name), ['StepLength', 'Width'])
  spec = plotSpecReducer(spec, { type: 'setSlotVariant', layer: 'Width', slot: 'value', variant: { 'Code:f': 'v1' } })!
  assert.deepEqual(spec.layers?.[1].slots?.value, { variable: 'StepWidth', variant: { 'Code:f': 'v1' } })
  spec = plotSpecReducer(spec, { type: 'setSlotVariable', layer: 'Width', slot: 'value', variable: 'Cadence' })!
  assert.deepEqual(spec.layers?.[1].slots?.value, { variable: 'Cadence' }, 'a new variable starts at its default')
  spec = plotSpecReducer(spec, { type: 'setLayerKind', layer: 'Width', kind: 'point', slots: ['value'] })!
  assert.equal(spec.layers?.[1].kind, 'point')
  spec = plotSpecReducer(spec, { type: 'setLayerColour', layer: 'Width', colour: '#123456' })!
  assert.equal(spec.layers?.[1].colour, '#123456')
  spec = plotSpecReducer(spec, { type: 'removeLayer', name: 'Width' })!
  assert.deepEqual(spec.layers?.map(l => l.name), ['StepLength'])
})

test('the not-plotted note is removed, not stored as false', () => {
  const off = plotSpecReducer(BASE, { type: 'setNotPlottedNote', on: false })
  assert.equal('not_plotted_note' in (off?.style ?? {}), false)
  const on = plotSpecReducer(off, { type: 'setNotPlottedNote', on: true })
  assert.equal(on?.style?.not_plotted_note, true)
})

test('an x variable fills the layer x slot and moves its kind to an x–y kind', () => {
  const pinned = plotSpecReducer(BASE, { type: 'setSlotVariant', layer: 'StepLength', slot: 'value', variant: { 'Code:f': 'v1' } })
  const next = plotSpecReducer(pinned, { type: 'setXMeasure', name: 'Speed' })!
  assert.equal(next.layers?.[0].kind, 'regression')
  assert.deepEqual(next.layers?.[0].slots, {
    y: { variable: 'StepLength', variant: { 'Code:f': 'v1' } },
    x: { variable: 'Speed' },
  }, 'y keeps its variant')
  const cleared = plotSpecReducer(next, { type: 'setXMeasure', name: null })!
  assert.equal(cleared.layers?.[0].kind, 'point')
  assert.deepEqual(cleared.layers?.[0].slots, { value: { variable: 'StepLength', variant: { 'Code:f': 'v1' } } })
})

test('comparison undefined is stored as null (raw values)', () => {
  const next = plotSpecReducer(BASE, { type: 'setComparison', comparison: undefined })
  assert.equal(next?.layers?.[0].comparison, null)
})

test('Figure actions edit the mode, shade, panels and axis lines (layers.ts)', () => {
  let spec = plotSpecReducer(BASE, { type: 'setSummary', summary: true })!
  assert.equal(spec.layers?.[0].summary, true)
  spec = plotSpecReducer(spec, { type: 'setShade', shade: 'gradient' })!
  assert.equal(spec.layers?.[0].shade, 'gradient')
  spec = plotSpecReducer(spec, { type: 'addAxisLine', variable: 'PeakTime' })!
  spec = plotSpecReducer(spec, { type: 'setAxisLineAxis', layer: 'PeakTime', axis: 'y' })!
  assert.deepEqual(spec.layers?.[1], { name: 'PeakTime', kind: 'axis_line', axis: 'y', slots: { value: { variable: 'PeakTime' } } })
  spec = plotSpecReducer(spec, { type: 'removeLayer', name: 'PeakTime' })!
  assert.equal(spec.layers?.length, 1)
  spec = plotSpecReducer({ ...spec, layers: TWO.layers }, { type: 'setLayerPanel', layer: 'StepWidth', anchor: 'StepLength' })!
  assert.equal(spec.layers?.[1].panel, 'StepLength')
})

test('the Layers list and Layer settings edits are reducer actions', () => {
  const spec = {
    layers: [
      { name: 'A', kind: 'line', slots: { value: { variable: 'Knee' } } },
      { name: 'B', kind: 'line', slots: { value: { variable: 'Hip' } } },
    ],
  } as unknown as Parameters<typeof plotSpecReducer>[0]
  const names = (s: typeof spec) => (s?.layers ?? []).map(l => l.name)
  assert.deepEqual(names(plotSpecReducer(spec, { type: 'moveLayer', layer: 'B', index: 0 })), ['B', 'A'])
  assert.equal(plotSpecReducer(spec, { type: 'setLayerVisible', layer: 'A', visible: false })?.layers?.[0].visible, false)
  assert.equal(names(plotSpecReducer(spec, { type: 'duplicateLayer', layer: 'A' })).length, 3)
  const styled = plotSpecReducer(spec, { type: 'setLayerStyle', layer: 'A', field: 'alpha', value: 0.4 })
  assert.equal(styled?.layers?.[0].alpha, 0.4)
  assert.equal('alpha' in (plotSpecReducer(styled, { type: 'setLayerStyle', layer: 'A', field: 'alpha', value: null })?.layers?.[0] ?? {}), false)
  const fn = plotSpecReducer(spec, { type: 'setLayerFunction', layer: 'A', entry: { kind: 'band', slots: ['value'], summary: true, level: 'session' } })
  assert.deepEqual([fn?.layers?.[0].kind, fn?.layers?.[0].summary, fn?.layers?.[0].level], ['band', true, 'session'])
})

test('a key board move applies the backend\'s patch and nothing else', () => {
  const spec = {
    ...({} as PlotSpecFields),
    name: 'p', figure_level: 'cycle', style: { width: 4 },
    layers: [{ name: 'A', kind: 'line', level: 'trial', slots: {} }, { name: 'B', kind: 'line', slots: {} }],
  } as unknown as PlotSpecFields
  const next = plotSpecReducer(spec, {
    type: 'applyBoardMove',
    patch: {
      figure_by: ['subject'], figure_level: 'subject', key_order: ['subject'], roles: { side: 'facet' }, groups: [],
      mark_level: null, layers: { A: { group_by: ['subject', 'side'], level: null, summary: false } },
    },
  }) as unknown as Record<string, unknown>
  assert.deepEqual(next.figure_by, ['subject'])
  assert.equal(next.figure_level, 'subject')
  assert.deepEqual(next.roles, { side: 'facet' })
  assert.deepEqual(next.style, { width: 4 }, 'what the move does not name is kept')
  const [a, b] = next.layers as Record<string, unknown>[]
  assert.deepEqual(a, { name: 'A', kind: 'line', slots: {}, group_by: ['subject', 'side'], summary: false })
  assert.deepEqual(b, { name: 'B', kind: 'line', slots: {} })
})
