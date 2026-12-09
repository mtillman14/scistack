/**
 * The Figure group's edits (layers plan, Stage 9). What the fields MEAN is
 * Python's (scistackplot/tests/test_figure_level.py, test_panel_assignment.py,
 * test_reference_lines.py); these pin the edits the panel sends.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import type { PlotSpec } from '../../generated/api-types.js'
import {
  WHOLE_DATASET,
  addReference,
  figureLevelOptions,
  figureSummary,
  layerNames,
  removeReference,
  setFigureLevel,
  setLayerPanel,
  setReferenceAxis,
  setShade,
  setSummary,
} from './layers.js'

const base: PlotSpec = {
  measures: ['Knee'],
  kind: 'line',
  roles: { subject: 'iterate', trial: 'group' },
  groups: ['trial'],
}

test('the level dropdown offers not-set, the whole dataset, then each key', () => {
  assert.deepEqual(
    figureLevelOptions(['subject', 'trial']).map(o => o.value),
    [null, WHOLE_DATASET, 'subject', 'trial'],
  )
})

test('choosing a level hands the roles to the backend; clearing keeps them', () => {
  const leveled = setFigureLevel(base, 'subject')
  assert.equal(leveled.figure_level, 'subject')
  assert.deepEqual(leveled.roles, {})
  assert.deepEqual(leveled.groups, [])
  const cleared = setFigureLevel({ ...leveled, roles: { subject: 'facet' } }, null)
  assert.equal('figure_level' in cleared, false)
  assert.deepEqual(cleared.roles, { subject: 'facet' })
})

test('summary swaps a vector line for a band and back', () => {
  assert.equal(setSummary(base, true).kind, 'band')
  assert.equal(setSummary({ ...base, kind: 'band' }, false).kind, 'line')
  assert.equal(setSummary({ ...base, kind: 'bar' }, true).kind, 'bar')
})

test('shade is written as chosen', () => {
  assert.equal(setShade(base, 'gradient').shade, 'gradient')
})

test('layers are the variant rows, or the variable alone', () => {
  assert.deepEqual(layerNames(base), ['Knee'])
  const two = { ...base, variant_sets: [{ name: 'Knee', variable: 'Knee' }, { name: null, variable: 'Hip' }] }
  assert.deepEqual(layerNames(two), ['Knee', 'Hip'])
})

test('a layer shares another panel, and back to its own', () => {
  const two: PlotSpec = { ...base, variant_sets: [{ name: 'Knee' }, { name: 'Hip' }] }
  const shared = setLayerPanel(two, 1, 'Knee')
  assert.equal(shared.variant_sets?.[1].panel, 'Knee')
  assert.equal('panel' in (setLayerPanel(shared, 1, null).variant_sets?.[1] ?? {}), false)
})

test('axis lines are added once, re-pointed, and removed', () => {
  const one = addReference(base, 'PeakTime')
  assert.deepEqual(one.references, [{ variable: 'PeakTime', axis: 'x' }])
  assert.equal(addReference(one, 'PeakTime'), one, 'no duplicate')
  assert.equal(setReferenceAxis(one, 0, 'y').references?.[0].axis, 'y')
  assert.deepEqual(removeReference(one, 0).references, [])
})

test('the collapsed summary restates the spec', () => {
  assert.equal(figureSummary(base), 'Per-key roles')
  const spec = addReference(setSummary(setFigureLevel(base, 'subject'), true), 'PeakTime')
  assert.equal(figureSummary(spec), 'one figure per subject · summary · 1 axis line')
  assert.equal(figureSummary(setFigureLevel(base, WHOLE_DATASET)), 'one figure · individual')
})

test('shelves show where the backend put each key; the rest are on x', async () => {
  const { shelvesOf, insideKeys, SHELF_ROLE } = await import('./layers.js')
  assert.deepEqual(insideKeys(['subject', 'condition', 'trial'], 'subject'), ['condition', 'trial'])
  assert.deepEqual(insideKeys(['subject', 'trial'], WHOLE_DATASET), ['subject', 'trial'])
  assert.deepEqual(insideKeys(['subject'], null), [])
  assert.deepEqual(
    shelvesOf(['subject', 'condition', 'trial'], { panels: [], averaged: ['subject', 'trial'] }),
    { x: ['condition'], panels: [], average: ['subject', 'trial'] },
  )
  assert.equal(SHELF_ROLE.average, 'collapse')
})

test('Colour by names the colour the backend paints with when none is chosen', async () => {
  const { automaticColourLabel, layerColourNote } = await import('./layers.js')
  const variant = [{ factor: 'Variant', role: 'colour', name: 'Variant' }]
  assert.equal(automaticColourLabel(null, variant), 'Automatic: Variant')
  assert.equal(automaticColourLabel(null, [{ factor: null, role: 'marks', name: 'Marks' }]), 'Nothing')
  assert.equal(automaticColourLabel('condition', variant), 'Nothing')
  assert.equal(layerColourNote(null, 2), null)
  assert.equal(layerColourNote('condition', 1), null)
  assert.match(layerColourNote('condition', 2) ?? '', /replaces each layer's own colour/)
})
