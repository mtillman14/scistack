/**
 * The Figure group's edits (layers plan, Stage 9). What the fields MEAN is
 * Python's (scistackplot/tests/test_figure_level.py, test_panel_assignment.py,
 * test_reference_lines.py); these pin the edits the panel sends.
 */

import { toggledGroupBy } from './groupBy.js'
import assert from 'node:assert/strict'
import { test } from 'node:test'

import type { PlotSpec } from '../../generated/api-types.js'
import {
  WHOLE_DATASET,
  keyLabel,
  addAxisLine,
  addLayer,
  newLayer,
  axisLines,
  figureAtRequest,
  figureLevelOptions,
  levelOf,
  openedAtFigure,
  figureSummary,
  layerNames,
  leadKind,
  leadVariable,
  plottedVariables,
  removeLayer,
  renameLayer,
  setAxisLineAxis,
  setLayerColourBy,
  setFigureLevel,
  setLayerKind,
  setLayerVisible,
  setLayerGroupBy,
  setLayerSpan,
  moveLayer,
  duplicateLayer,
  chooseLayerFunction,
  selectedLayerName,
  neighbourAfterRemoval,
  setLayerPanel,
  setLayerSetting,
  setShade,
  setSlotVariable,
  setSlotVariant,
  setSummary,
  uniqueLayerName,
  emptyLayer,
  fillSlot,
  isFilled,
  leadLayer,
} from './layers.js'
import { colourByLabel, colourByValue } from './colourBy.js'

const base: PlotSpec = {
  layers: [{ name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee' } } }],
  roles: { subject: 'iterate', trial: 'group' },
  groups: ['trial'],
}

const two: PlotSpec = addLayer(base, { name: 'Hip', kind: 'line', slots: { value: { variable: 'Hip' } } })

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

test('summary swaps each vector line for a band and back', () => {
  assert.equal(leadKind(setSummary(base, true)), 'band')
  assert.equal(leadKind(setSummary(setSummary(base, true), false)), 'line')
  const bar = setLayerKind(base, 'Knee', 'bar', ['value'])
  assert.equal(leadKind(setSummary(bar, true)), 'bar')
  assert.deepEqual(setSummary(two, true).layers?.map(l => l.kind), ['band', 'band'])
})

test('summary and shade are each layer\'s own; axis lines are left alone', () => {
  assert.equal(setSummary(base, true).layers?.[0].summary, true)
  assert.equal('summary' in (setSummary(setSummary(base, true), false).layers?.[0] ?? {}), false)
  // One layer named: only it changes.
  const one = setSummary(two, true, 'Hip').layers ?? []
  assert.deepEqual(one.map(l => [l.name, l.kind, l.summary ?? false]), [['Knee', 'line', false], ['Hip', 'band', true]])
  assert.equal(setShade(base, 'gradient').layers?.[0].shade, 'gradient')
  assert.equal('shade' in (setShade(setShade(base, 'gradient'), 'mono').layers?.[0] ?? {}), false)
  const withLine = setSummary(addAxisLine(base, 'PeakTime'), true)
  assert.equal('summary' in (withLine.layers?.[1] ?? {}), false)
})

test('layers are named; axis lines are not layers of marks', () => {
  assert.deepEqual(layerNames(two), ['Knee', 'Hip'])
  assert.deepEqual(layerNames(addAxisLine(two, 'PeakTime')), ['Knee', 'Hip'])
  assert.equal(leadVariable(two), 'Knee')
  assert.deepEqual(plottedVariables(addAxisLine(two, 'PeakTime')), ['Knee', 'Hip', 'PeakTime'])
})

test('a new layer takes the first free name, in the plot-name style', () => {
  assert.equal(uniqueLayerName(base, 'Hip'), 'Hip')
  assert.equal(uniqueLayerName(base, 'Knee'), 'Knee (2)')
  const again = addLayer(base, { name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee' } } })
  assert.deepEqual(layerNames(again), ['Knee', 'Knee (2)'], 'the same variable twice: two layers')
  assert.equal(uniqueLayerName(again, 'Knee (2)'), 'Knee (3)')
})

test('another layer of a variable is named by what differs in its variant', () => {
  // The words come from the backend (`plot_layer_label`); the name is composed here.
  assert.equal(uniqueLayerName(base, 'Knee', 'low_hz=50'), 'Knee · low_hz=50')
  assert.equal(uniqueLayerName(base, 'Knee', ''), 'Knee (2)', 'the same variant: no words, so (2)')
  assert.equal(uniqueLayerName(base, 'Hip', 'low_hz=50'), 'Hip', 'a free name needs no label')
  const labelled = addLayer(base, { name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee' } } }, 'low_hz=50')
  assert.deepEqual(layerNames(labelled), ['Knee', 'Knee · low_hz=50'])
  assert.equal(uniqueLayerName(labelled, 'Knee', 'low_hz=50'), 'Knee (2)', 'that label taken too: (2)')
})

test('removing the last layer leaves an empty plot; a shared panel is freed', () => {
  const shared = setLayerPanel(two, 'Hip', 'Knee')
  assert.equal(shared.layers?.[1].panel, 'Knee')
  const removed = removeLayer(shared, 'Knee')
  assert.deepEqual(layerNames(removed), ['Hip'])
  assert.equal('panel' in (removed.layers?.[0] ?? {}), false, 'its anchor is gone')
  assert.deepEqual(removeLayer(base, 'Knee').layers, [])
})

test('a layer is on top of the first by default; its own name is a panel of its own (D1)', () => {
  assert.equal('panel' in (two.layers?.[1] ?? {}), false, 'no anchor: on top of the first layer')
  const own = setLayerPanel(two, 'Hip', 'Hip')
  assert.equal(own.layers?.[1].panel, 'Hip')
  assert.equal('panel' in (setLayerPanel(own, 'Hip', null).layers?.[1] ?? {}), false, 'back on top')
  // Renaming keeps a panel of its own its own.
  assert.equal(renameLayer(own, 'Hip', 'Left hip').layers?.[1].panel, 'Left hip')
})

test('renaming a layer follows its panel references and colour; a taken name is refused', () => {
  const coloured = { ...setLayerPanel(two, 'Hip', 'Knee'), colors: { Layer: { Knee: '#ff0000' } } }
  const renamed = renameLayer(coloured, 'Knee', 'Left knee')
  assert.deepEqual(layerNames(renamed), ['Left knee', 'Hip'])
  assert.equal(renamed.layers?.[1].panel, 'Left knee')
  assert.deepEqual(renamed.colors?.Layer, { 'Left knee': '#ff0000' })
  assert.equal(renameLayer(two, 'Knee', 'Hip'), two)
  assert.equal(renameLayer(two, 'Knee', '  '), two)
})

test('a new kind re-keys the slots onto the ones the backend named', () => {
  const xy = setLayerKind(base, 'Knee', 'scatter', ['x', 'y'])
  assert.deepEqual(xy.layers?.[0].slots, { y: { variable: 'Knee' } }, 'x is left for the user to fill')
  const withX = setSlotVariable(xy, 'Knee', 'x', 'Time')
  const back = setLayerKind(withX, 'Knee', 'point', ['value'])
  assert.deepEqual(back.layers?.[0].slots, { value: { variable: 'Knee' } }, 'x dropped, y kept')
  const typed = setLayerKind(base, 'Knee', 'custom', ['steps', 'force'], { function: 'plot_gait' })
  assert.deepEqual(typed.layers?.[0].slots, { steps: { variable: 'Knee' } })
  assert.equal(typed.layers?.[0].custom?.function, 'plot_gait')
  assert.equal('custom' in (setLayerKind(typed, 'Knee', 'line', ['value']).layers?.[0] ?? {}), false)
})

test('a slot starts at its default variant; a pin is kept per slot', () => {
  const pinned = setSlotVariant(base, 'Knee', 'value', { 'Code:filter': 'v2' })
  assert.deepEqual(pinned.layers?.[0].slots?.value, { variable: 'Knee', variant: { 'Code:filter': 'v2' } })
  assert.deepEqual(setSlotVariable(pinned, 'Knee', 'value', 'Hip').layers?.[0].slots?.value, { variable: 'Hip' })
})

test('a layer setting is written on that layer only, and cleared with undefined', () => {
  const coloured = setLayerSetting(two, 'Hip', 'colour', '#00ff00')
  assert.equal(coloured.layers?.[1].colour, '#00ff00')
  assert.equal(coloured.layers?.[0].colour, undefined)
  assert.equal('colour' in (setLayerSetting(coloured, 'Hip', 'colour', undefined).layers?.[1] ?? {}), false)
})

test('axis lines are layers: added once, re-pointed, and removed', () => {
  const one = addAxisLine(base, 'PeakTime')
  assert.deepEqual(axisLines(one), [{ name: 'PeakTime', kind: 'axis_line', axis: 'x', slots: { value: { variable: 'PeakTime' } } }])
  assert.equal(addAxisLine(one, 'PeakTime'), one, 'no duplicate')
  assert.equal(axisLines(setAxisLineAxis(one, 'PeakTime', 'y'))[0].axis, 'y')
  assert.deepEqual(axisLines(removeLayer(one, 'PeakTime')), [])
})

test('the collapsed summary restates the spec', () => {
  assert.equal(figureSummary(base), 'Per-key roles')
  const spec = addAxisLine(setSummary(setFigureLevel(base, 'subject'), true), 'PeakTime')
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

// --- opening ON a location (Data view "Plot…") -------------------------------

test('the level is the selected location’s deepest key', () => {
  assert.equal(levelOf([['subject', '3']]), 'subject')
  assert.equal(levelOf([['subject', '3'], ['trial', '2']]), 'trial')
  assert.equal(levelOf([]), WHOLE_DATASET)
})

test('opening at a location sets the level and hands the roles to it, with no filter', () => {
  const spec: PlotSpec = {
    layers: [{ name: 'Angles', kind: 'line', slots: { value: { variable: 'Angles' } } }],
    roles: { subject: 'iterate', trial: 'collapse' },
    groups: ['trial'],
  }
  const opened = openedAtFigure(spec, [['subject', '3']])
  assert.equal(opened.figure_level, 'subject')
  assert.deepEqual(opened.roles, {})
  assert.deepEqual(opened.groups, [])
  assert.equal(opened.location_filter, undefined)
})

test('figure_at is the location as a dict, or null when there is none', () => {
  assert.deepEqual(figureAtRequest([['subject', '3'], ['trial', '2']]), { subject: '3', trial: '2' })
  assert.equal(figureAtRequest([]), null)
  assert.equal(figureAtRequest(undefined), null)
})

// --- Stage 8 of plan-plot-per-layer-reduction: the type first, settings per row

test('a new layer takes the type chosen first, its variable in the value / y slot', () => {
  const band = { name: 'Mean signal', kind: 'band', slots: { value: { variable: 'Signal' } }, summary: true } as const
  // Workflow 1: a scatter on top of a band; the band has no x to lend.
  const scatter = newLayer(band, 'scatter', ['x', 'y'], 'Scaled', {}, 'Steps')
  assert.deepEqual(scatter, { name: 'Steps', kind: 'scatter', slots: { y: { variable: 'Scaled', variant: {} } } })
  // Another y against the same x: an x–y lead lends its x.
  const xy = { name: 'A', kind: 'scatter', slots: { x: { variable: 'Mass' }, y: { variable: 'Speed' } } } as const
  assert.deepEqual(newLayer(xy, 'regression', ['x', 'y'], 'Force', { v: '1' }, 'B').slots, {
    y: { variable: 'Force', variant: { v: '1' } },
    x: { variable: 'Mass' },
  })
  // A one-variable type never takes an x.
  assert.deepEqual(newLayer(xy, 'line', ['value'], 'Knee', {}, 'C').slots, { value: { variable: 'Knee', variant: {} } })
})

test('Individual / Summary and shade are set on one layer, not the figure', () => {
  const spec = {
    layers: [
      { name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee' } } },
      { name: 'Hip', kind: 'line', slots: { value: { variable: 'Hip' } } },
    ],
  } as unknown as PlotSpec
  const summarised = setSummary(spec, true, 'Hip')
  assert.deepEqual(summarised.layers!.map(l => [l.kind, Boolean(l.summary)]), [['line', false], ['band', true]])
  const shaded = setShade(spec, 'gradient', 'Knee')
  assert.deepEqual(shaded.layers!.map(l => l.shade ?? 'mono'), ['gradient', 'mono'])
})

// --- The Layers list (plan-plot-studio-three-section-rail, Stage 3) ---------

const threeLayers = {
  layers: [
    { name: 'Raw', kind: 'line', slots: { value: { variable: 'Knee' } } },
    { name: 'Mean', kind: 'band', summary: true, panel: 'Mean', slots: { value: { variable: 'Knee' } } },
    { name: 'Hip', kind: 'line', slots: { value: { variable: 'Hip' } } },
  ],
} as PlotSpec

test('a hidden layer keeps every setting, and never leads', () => {
  const hidden = setLayerVisible(threeLayers, 'Raw', false)
  assert.deepEqual(hidden.layers![0], { ...threeLayers.layers![0], visible: false })
  assert.equal(leadVariable(hidden), 'Knee')
  assert.equal(selectedLayerName(hidden, null), 'Mean', 'the first SHOWN layer')
  assert.deepEqual(setLayerVisible(hidden, 'Raw', true), threeLayers, 'shown is the default: the key is dropped')
})

test('dragging a row moves the layer; the list order is the draw order', () => {
  assert.deepEqual(layerNames(moveLayer(threeLayers, 'Hip', 0)), ['Hip', 'Raw', 'Mean'])
  assert.deepEqual(layerNames(moveLayer(threeLayers, 'Raw', 2)), ['Mean', 'Hip', 'Raw'])
  assert.equal(moveLayer(threeLayers, 'Raw', 0), threeLayers)
  assert.equal(moveLayer(threeLayers, 'Raw', 3), threeLayers)
  assert.equal(moveLayer(threeLayers, 'Nope', 1), threeLayers)
})

test('a duplicate sits after its source under a new name, its own panel its own', () => {
  const { spec, name } = duplicateLayer(threeLayers, 'Mean')
  assert.deepEqual(layerNames(spec), ['Raw', 'Mean', name, 'Hip'])
  assert.notEqual(name, 'Mean')
  const copy = spec.layers![2]
  assert.equal(copy.panel, name)
  assert.deepEqual({ ...copy, name: 'Mean', panel: 'Mean' }, threeLayers.layers![1])
  assert.deepEqual(duplicateLayer(threeLayers, 'Nope'), { spec: threeLayers, name: null })
})

test('the selection survives while its layer does, then falls to a neighbour', () => {
  assert.equal(selectedLayerName(threeLayers, 'Hip'), 'Hip')
  assert.equal(selectedLayerName(threeLayers, 'Gone'), 'Raw')
  assert.equal(selectedLayerName({ layers: [] } as PlotSpec, 'Gone'), null)
  assert.equal(neighbourAfterRemoval(threeLayers, 'Mean'), 'Hip')
  assert.equal(neighbourAfterRemoval(threeLayers, 'Hip'), 'Mean')
  assert.equal(neighbourAfterRemoval({ layers: [threeLayers.layers![0]] } as PlotSpec, 'Raw'), null)
})

test('choosing a function sets the type, whether it summarises and its level as one choice', () => {
  const mean = chooseLayerFunction(threeLayers, 'Raw', { kind: 'band', slots: ['value'], summary: true, level: 'session' })
  assert.deepEqual(mean.layers![0], { name: 'Raw', kind: 'band', summary: true, level: 'session', slots: { value: { variable: 'Knee' } } })
  // Back to a drawing function: no summary; the level is the user's and stays.
  const line = chooseLayerFunction(mean, 'Raw', { kind: 'line', slots: ['value'], summary: false, level: null })
  assert.deepEqual(line.layers![0], { name: 'Raw', kind: 'line', level: 'session', slots: { value: { variable: 'Knee' } } })
  const mine = chooseLayerFunction(threeLayers, 'Raw', { kind: 'custom', slots: ['value'], function: 'plot_mine' })
  assert.deepEqual(mine.layers![0].custom, { function: 'plot_mine' })
})

test('a Group by is one field: writing it drops the older level and Summary switch', () => {
  const mean = chooseLayerFunction(threeLayers, 'Raw', { kind: 'band', slots: ['value'], summary: true, level: 'session' })
  const grouped = setLayerGroupBy(mean, 'Raw', ['subject', 'trial'])
  assert.deepEqual(grouped.layers![0], { name: 'Raw', kind: 'band', group_by: ['subject', 'trial'], slots: { value: { variable: 'Knee' } } })
  // One mark per figure is the empty set, kept (absent means "not said").
  assert.deepEqual(setLayerGroupBy(threeLayers, 'Hip', []).layers![2].group_by, [])
  assert.equal(setLayerGroupBy(threeLayers, 'Hip', []).layers![0].group_by, undefined)
})

test('toggling a Group by key keeps the figure keys in front and the offers in order', () => {
  const info = {
    keys: ['session'], stored: false, figure_keys: ['subject'], averages: ['trial'], every_record: false,
    label: 'One line per', marks_text: '', offers: [
      { key: 'session', chosen: true, available: true, reason: null },
      { key: 'trial', chosen: false, available: true, reason: null },
    ],
  }
  assert.deepEqual(toggledGroupBy(info, 'trial'), ['subject', 'session', 'trial'])
  assert.deepEqual(toggledGroupBy(info, 'session'), ['subject'])
  // The figure's panel keys stay in the set whatever is toggled: they always split.
  assert.deepEqual(toggledGroupBy({ ...info, panel_keys: ['ColName'] }, 'session'), ['subject', 'ColName'])
})


// --- "+ Add layer" adds an EMPTY layer (user, 2026-12-10) --------------------
// Its inputs are "+ Variable Variant" buttons; what an empty layer MEANS to
// the figure is Python's (scistackplot/tests/test_layer_visibility.py).

test('a new layer has no inputs and is named after its type', () => {
  const spec: PlotSpec = { layers: [{ name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee' } } }] }
  const first = emptyLayer(spec, 'line', 'Line')
  assert.deepEqual(first, { name: 'Line', kind: 'line', slots: {} })
  const second = emptyLayer(addLayer(spec, first), 'line', 'Line')
  assert.equal(second.name, 'Line (2)')
})

test('a layer with no value is not filled and never leads', () => {
  const empty = { name: 'Scatter', kind: 'scatter' as const, slots: {} }
  assert.equal(isFilled(empty), false)
  assert.equal(isFilled({ ...empty, slots: { x: { variable: 'Mass' } } }), false, 'an x alone draws nothing')
  assert.equal(isFilled({ ...empty, slots: { y: { variable: 'Height' } } }), true)
  const knee = { name: 'Knee', kind: 'line' as const, slots: { value: { variable: 'Knee' } } }
  assert.equal(leadLayer({ layers: [empty, knee] })?.name, 'Knee')
  assert.equal(leadLayer({ layers: [empty] }), null)
})

test('the first variable of a layer names it; a later one does not', () => {
  const spec: PlotSpec = { layers: [{ name: 'Line', kind: 'line', slots: {} }] }
  const filled = fillSlot(spec, 'Line', 'value', 'Knee', { 'f.cutoff': '10' }, 'Line')
  assert.deepEqual(filled.layers, [{ name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee', variant: { 'f.cutoff': '10' } } } }])
  const again = fillSlot(filled, 'Knee', 'value', 'Hip', {}, 'Line')
  assert.equal(again.layers![0].name, 'Knee', 'a layer that had a variable keeps its name')
  assert.equal(again.layers![0].slots!.value.variable, 'Hip')
})

test('a renamed empty layer keeps the name it was given', () => {
  const spec: PlotSpec = { layers: [{ name: 'Baseline', kind: 'line', slots: {} }] }
  assert.equal(fillSlot(spec, 'Baseline', 'value', 'Knee', {}, 'Line').layers![0].name, 'Baseline')
})

test('a second layer of one variable is named by what differs, and panels follow the rename', () => {
  const spec: PlotSpec = {
    layers: [
      { name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee' } } },
      { name: 'Line (2)', kind: 'line', slots: {} },
      { name: 'Other', kind: 'line', slots: { value: { variable: 'Hip' } }, panel: 'Line (2)' },
    ],
  }
  const filled = fillSlot(spec, 'Line (2)', 'value', 'Knee', {}, 'Line', 'cutoff=10')
  assert.deepEqual(filled.layers!.map(l => l.name), ['Knee', 'Knee · cutoff=10', 'Other'])
  assert.equal(filled.layers![2].panel, 'Knee · cutoff=10')
})

test('an x chosen first does not name an x-y layer; its y does', () => {
  const spec: PlotSpec = { layers: [{ name: 'Scatter', kind: 'scatter', slots: {} }] }
  const withX = fillSlot(spec, 'Scatter', 'x', 'Mass', {}, 'Scatter')
  assert.equal(withX.layers![0].name, 'Scatter')
  assert.equal(fillSlot(withX, 'Scatter', 'y', 'Height', {}, 'Scatter').layers![0].name, 'Height')
})

// --- Colour by on a layer (plan-axis-line-columns-events-colour, stage 3) ---

test('colour by is set on one layer and removed with null', () => {
  const base = addAxisLine(
    { layers: [{ name: 'Emg', kind: 'line', slots: { value: { variable: 'Emg' } } }] } as never,
    'Segmented',
  )
  const side = { variable: 'Segmented', column: 'Side' }
  const coloured = setLayerColourBy(base, 'Segmented', side)
  const line = (coloured as { layers: { name: string; colour_by?: unknown }[] }).layers.find(l => l.name === 'Segmented')!
  assert.deepEqual(line.colour_by, side)
  assert.equal(colourByLabel(side), 'Segmented.Side')
  assert.equal(colourByLabel('cycle'), 'cycle')
  assert.notEqual(colourByValue(side), colourByValue({ variable: 'Segmented', column: null }))
  assert.equal(colourByValue(null), '')
  const cleared = setLayerColourBy(coloured, 'Segmented', null)
  assert.ok(!('colour_by' in (cleared as { layers: object[] }).layers[1]))
})

test('one figure per a key read from column names: the key moves outermost', () => {
  const spec = threeLayers
  const keys = ['subject', 'trial', 'Joint']
  assert.deepEqual(setFigureLevel(spec, 'Joint', keys, ['Joint']).key_order, ['Joint', 'subject', 'trial'])
  assert.equal(setFigureLevel(spec, 'trial', keys, ['Joint']).key_order, spec.key_order, 'a schema key: the order is left alone')
  assert.equal(setFigureLevel(spec, 'Joint', keys).key_order, spec.key_order, 'not told it is read from column names: left alone')
})

test('an axis line drawn as shaded regions: the reading is a field, lines drop it', () => {
  const spec = addAxisLine(threeLayers, 'Differs')
  const shaded = setLayerSpan(spec, 'Differs', 'mask')
  assert.equal(shaded.layers!.find(l => l.name === 'Differs')!.span, 'mask')
  assert.equal('span' in setLayerSpan(shaded, 'Differs', null).layers!.find(l => l.name === 'Differs')!, false)
})

test('a key is called what the backend says, and its own name otherwise', () => {
  const capabilities = { key_labels: { side: 'SegmentedEMG.side' } }
  assert.equal(keyLabel(capabilities, 'side'), 'SegmentedEMG.side', 'a joined column, in full')
  assert.equal(keyLabel(capabilities, 'trial'), 'trial', 'a key the backend names nothing else')
  assert.equal(keyLabel({}, 'side'), 'side', 'a report from before key_labels')
  assert.equal(keyLabel(null, 'side'), 'side', 'no report yet')
  assert.equal(keyLabel(undefined, 'side'), 'side')
})
