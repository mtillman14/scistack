/**
 * The levels-first rail's spec edits
 * (.claude/plan-plot-studio-levels-first-rail.md). What a level, a column
 * selection and a key order MEAN is Python's (scistackplot/tests/
 * test_layer_level.py, test_blank_layers.py, test_key_order.py;
 * scistackplotdb/tests/test_slot_columns.py); these pin the fields the
 * rail writes.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import type { PlotSpec } from '../../generated/api-types.js'
import {
  WHOLE_DATASET,
  arrangedKeys,
  arrangementOf,
  groupedKeys,
  panelFields,
  blankLayer,
  chooseLayerFunction,
  fillSlot,
  isFilled,
  leadLayer,
  moveKey,
  moveKeyTo,
  removeGroupingVariable,
  groupingName,
  LAYER_ROW,
  setArrangement,
  setFigureLevel,
  setKeyOrder,
  setLayerKind,
  setSlotColumns,
  toggleColumn,
  BLANK_LAYER_NAME,
} from './layers.js'
import { plotSpecReducer } from './plotSpecReducer.js'

const KEYS = ['subject', 'session', 'trial']

test('a blank layer has a name, no type and no variable, and is not part of the figure', () => {
  const spec: PlotSpec = { layers: [{ name: 'Knee', kind: 'line', slots: { value: { variable: 'Knee' } } }] }
  const blank = blankLayer(spec)
  assert.deepEqual(blank, { name: 'Layer', slots: {} })
  assert.equal('kind' in blank, false)
  assert.equal(isFilled(blank), false)
  const added = plotSpecReducer(spec, { type: 'addBlankLayer', layer: blank })!
  assert.deepEqual(added.layers!.map(l => l.name), ['Knee', 'Layer'])
  assert.equal(leadLayer(added)!.name, 'Knee')
  // A second blank layer gets its own name.
  assert.equal(blankLayer(added).name, 'Layer (2)')
})

test('a blank layer is never filled, even with a variable, until it has a type', () => {
  assert.equal(isFilled({ name: 'Layer', slots: { value: { variable: 'Knee' } } }), false)
})

test('its variable gives a blank layer its type, its slot and its name', () => {
  const spec: PlotSpec = { layers: [blankLayer({ layers: [] })] }
  // What useLayers.fillLayerInput does with plot_layer_label's answer.
  const typed = setLayerKind(spec, 'Layer', 'bar', ['value'])
  const filled = fillSlot(typed, 'Layer', 'value', 'StepLength', { 'Code:f': 'v2' }, BLANK_LAYER_NAME)
  assert.deepEqual(filled.layers, [
    { name: 'StepLength', kind: 'bar', slots: { value: { variable: 'StepLength', variant: { 'Code:f': 'v2' } } } },
  ])
})

test('a renamed blank layer keeps its name when its variable is chosen', () => {
  const spec: PlotSpec = { layers: [{ name: 'My traces', slots: {} }] }
  const filled = fillSlot(setLayerKind(spec, 'My traces', 'line', ['value']), 'My traces', 'value', 'Knee', {}, BLANK_LAYER_NAME)
  assert.equal(filled.layers![0].name, 'My traces')
})

test('choosing a plot type no longer writes a summary or a level: the level alone decides', () => {
  const spec: PlotSpec = {
    layers: [{ name: 'Knee', kind: 'line', level: 'session', slots: { value: { variable: 'Knee' } } }],
  }
  const next = chooseLayerFunction(spec, 'Knee', { kind: 'bar', slots: ['value'], summary: false, level: null })
  assert.deepEqual(next.layers![0], { name: 'Knee', kind: 'bar', level: 'session', slots: { value: { variable: 'Knee' } } })
})

test('a layer becomes an axis line and back, keeping its variable', () => {
  const spec: PlotSpec = { layers: [{ name: 'HeelStrike', kind: 'bar', slots: { value: { variable: 'HeelStrike' } } }] }
  const line = chooseLayerFunction(spec, 'HeelStrike', { kind: 'axis_line', slots: ['value'] })
  assert.equal(line.layers![0].kind, 'axis_line')
  assert.equal(line.layers![0].slots!.value.variable, 'HeelStrike')
  const directed = plotSpecReducer(line, { type: 'setAxisLineAxis', layer: 'HeelStrike', axis: 'y' })!
  assert.equal(directed.layers![0].axis, 'y')
  const back = chooseLayerFunction(directed, 'HeelStrike', { kind: 'point', slots: ['value'] })
  assert.equal(back.layers![0].kind, 'point')
  assert.equal('axis' in back.layers![0], false, "the direction is an axis line's alone")
})

// ---- columns -------------------------------------------------------------------

const EMG: PlotSpec = { layers: [{ name: 'Emg', kind: 'line', slots: { value: { variable: 'Emg' } } }] }
const ALL = ['RHAM', 'RTA', 'LMG']

test('the columns a slot draws are written in the variable\'s order; every column is no field', () => {
  const two = setSlotColumns(EMG, 'Emg', 'value', ['LMG', 'RHAM'], ALL)
  assert.deepEqual(two.layers![0].slots!.value, { variable: 'Emg', columns: ['RHAM', 'LMG'] })
  assert.equal('columns' in setSlotColumns(two, 'Emg', 'value', ALL, ALL).layers![0].slots!.value, false)
  assert.equal('columns' in setSlotColumns(two, 'Emg', 'value', null).layers![0].slots!.value, false)
  assert.equal('columns' in setSlotColumns(two, 'Emg', 'value', [], ALL).layers![0].slots!.value, false)
  // No such slot: unchanged.
  assert.deepEqual(setSlotColumns(EMG, 'Emg', 'x', ['RHAM'], ALL).layers, EMG.layers)
})

test('ticking and unticking a column; the last one stays ticked', () => {
  assert.deepEqual(toggleColumn(null, ALL, 'RTA', false), ['RHAM', 'LMG'])
  assert.deepEqual(toggleColumn(['RHAM', 'LMG'], ALL, 'RTA', true), ALL)
  assert.deepEqual(toggleColumn(['LMG'], ALL, 'RHAM', true), ['RHAM', 'LMG'])
  assert.deepEqual(toggleColumn(['LMG'], ALL, 'LMG', false), ['LMG'])
})

test('another variant of the same variable keeps its columns; another variable does not', () => {
  const two = setSlotColumns(EMG, 'Emg', 'value', ['RHAM'], ALL)
  const variant = fillSlot(two, 'Emg', 'value', 'Emg', { low_hz: '50' })
  assert.deepEqual(variant.layers![0].slots!.value, { variable: 'Emg', variant: { low_hz: '50' }, columns: ['RHAM'] })
  const other = fillSlot(two, 'Emg', 'value', 'Force', {})
  assert.deepEqual(other.layers![0].slots!.value, { variable: 'Force', variant: {} })
})

test('the reducer writes a slot\'s columns', () => {
  const next = plotSpecReducer(EMG, { type: 'setSlotColumns', layer: 'Emg', slot: 'value', columns: ['RTA'], all: ALL })!
  assert.deepEqual(next.layers![0].slots!.value.columns, ['RTA'])
})

// ---- the figure's default mark level (read from older plots only) ----------------

test('a figure level below the default mark level drops that default; one above keeps it', () => {
  const spec: PlotSpec = { figure_level: 'subject', mark_level: 'session', layers: [] }
  assert.equal(setFigureLevel(spec, WHOLE_DATASET, KEYS).mark_level, 'session')
  assert.equal(setFigureLevel(spec, 'session', KEYS).mark_level, 'session')
  assert.equal('mark_level' in setFigureLevel(spec, 'trial', KEYS), false)
  const whole: PlotSpec = { figure_level: WHOLE_DATASET, mark_level: WHOLE_DATASET, layers: [] }
  assert.equal('mark_level' in setFigureLevel(whole, 'subject', KEYS), false)
  // Without the keys nothing can be judged: kept.
  assert.equal(setFigureLevel(spec, 'trial').mark_level, 'session')
})

// ---- arranged as ---------------------------------------------------------------

test('the keys to arrange are the ones between the figure and the marks', () => {
  assert.deepEqual(arrangedKeys(KEYS, 'subject', 'trial'), ['session', 'trial'])
  assert.deepEqual(arrangedKeys(KEYS, 'subject', 'session'), ['session'])
  assert.deepEqual(arrangedKeys(KEYS, WHOLE_DATASET, 'session'), ['subject', 'session'])
  assert.deepEqual(arrangedKeys(KEYS, 'trial', 'trial'), [])
  // A mark above the figure, no figure level, an unknown level: nothing.
  assert.deepEqual(arrangedKeys(KEYS, 'session', 'subject'), [])
  assert.deepEqual(arrangedKeys(KEYS, null, 'trial'), [])
  assert.deepEqual(arrangedKeys(KEYS, 'nope', 'trial'), [])
  // No mark level reported yet: every key inside the figure.
  assert.deepEqual(arrangedKeys(KEYS, 'subject', null), ['session', 'trial'])
})

test('arranging a key stores a role only for the choice that is not its default', () => {
  const spec: PlotSpec = { figure_level: 'subject', layers: [] }
  // A key shares the axes unless made a panel (Group by splits within the
  // panel by default).
  assert.equal(arrangementOf(spec, 'session'), 'axes')

  const panels = setArrangement(spec, 'session', 'panels', KEYS)
  assert.deepEqual([panels.roles, panels.groups], [{ session: 'facet' }, []])
  assert.equal(arrangementOf(panels, 'session'), 'panels')

  // Back to the default: nothing is stored.
  const axes = setArrangement(panels, 'session', 'axes', KEYS)
  assert.deepEqual([axes.roles, axes.groups], [{}, []])

  // Several keys between panels at once.
  const two = setArrangement(panels, 'trial', 'panels', KEYS)
  assert.deepEqual(two.roles, { session: 'facet', trial: 'facet' })
})

test('a table\'s columns are a panel each by default, and share the axes when told', () => {
  const spec: PlotSpec = { figure_level: 'subject', layers: [] }
  assert.equal(arrangementOf(spec, 'ColName', 'panels'), 'panels')
  const axes = setArrangement(spec, 'ColName', 'axes', [...KEYS, 'ColName'], 'panels')
  assert.deepEqual([axes.roles, axes.groups], [{ ColName: 'group' }, ['ColName']])
  assert.equal(arrangementOf(axes, 'ColName', 'panels'), 'axes')
  const back = setArrangement(axes, 'ColName', 'panels', [...KEYS, 'ColName'], 'panels')
  assert.deepEqual([back.roles, back.groups], [{}, []])
})

test('a role saved as "same axes" still reads as that, and arranging never touches the colour', () => {
  const spec: PlotSpec = { figure_level: 'subject', roles: { session: 'group' }, groups: ['session'], color: 'session', layers: [] }
  assert.equal(arrangementOf(spec, 'session'), 'axes')
  const panels = setArrangement(spec, 'session', 'panels', KEYS)
  assert.deepEqual([panels.roles, panels.groups, panels.color], [{ session: 'facet' }, [], 'session'])
})

test('only a key some layer is grouped by can be placed', () => {
  assert.deepEqual(groupedKeys(KEYS, [['trial'], null, ['session', 'trial']]), ['session', 'trial'])
  assert.deepEqual(groupedKeys(KEYS, [[], undefined]), [])
})

test('arranging one key leaves another key\'s colour alone', () => {
  const spec: PlotSpec = { figure_level: 'subject', roles: { trial: 'group' }, groups: ['trial'], color: 'trial', layers: [] }
  const next = setArrangement(spec, 'session', 'panels', KEYS)
  assert.deepEqual([next.roles, next.groups, next.color], [{ trial: 'group', session: 'facet' }, ['trial'], 'trial'])
})

// ---- key order -----------------------------------------------------------------

test('reordering the keys keeps where each key inside the figure was placed', () => {
  // Seen in the browser (2026-12-12): session and trial both panels, trial
  // moved above session, and both were back on the axes.
  const spec: PlotSpec = {
    figure_level: 'subject', layers: [],
    roles: { session: 'facet', trial: 'facet', ColName: 'group', subject: 'collapse' }, groups: ['ColName'],
  }
  const moved = setKeyOrder(spec, ['subject', 'trial', 'session'], KEYS)
  assert.deepEqual(moved.key_order, ['subject', 'trial', 'session'])
  // Placements kept (a table's columns too: not a key of the order); the
  // older per-key role is cleared as before.
  assert.deepEqual(moved.roles, { session: 'facet', trial: 'facet', ColName: 'group' })
  assert.deepEqual(moved.groups, ['ColName'])
  // A key lifted above the figure's level makes figures: its placement goes.
  const lifted = setKeyOrder(spec, ['session', 'subject', 'trial'], KEYS)
  assert.deepEqual(lifted.roles, { trial: 'facet', ColName: 'group' })
  // The whole dataset in one figure: every key is inside it.
  const whole = setKeyOrder({ ...spec, figure_level: '*' }, ['session', 'subject', 'trial'], KEYS)
  assert.deepEqual(whole.roles, { session: 'facet', trial: 'facet', ColName: 'group' })
  // No plot level: no key is inside a figure, so no key's placement is kept.
  assert.deepEqual(setKeyOrder({ ...spec, figure_level: null }, ['session', 'subject', 'trial'], KEYS).roles, { ColName: 'group' })
})

test('moving a key up or down', () => {
  assert.deepEqual(moveKey(KEYS, 'session', -1), ['session', 'subject', 'trial'])
  assert.deepEqual(moveKey(KEYS, 'session', 1), ['subject', 'trial', 'session'])
  assert.equal(moveKey(KEYS, 'subject', -1), KEYS)
  assert.equal(moveKey(KEYS, 'trial', 1), KEYS)
  assert.equal(moveKey(KEYS, 'nope', 1), KEYS)
})

test('the plot\'s own key order is written only when it differs from the dataset\'s, and clears the older roles', () => {
  const spec: PlotSpec = { figure_level: 'session', roles: { trial: 'facet', subject: 'iterate' }, groups: ['x'], layers: [] }
  const own = setKeyOrder(spec, ['session', 'subject', 'trial'], KEYS)
  assert.deepEqual([own.key_order, own.roles, own.groups], [['session', 'subject', 'trial'], { trial: 'facet' }, []])
  assert.equal('key_order' in setKeyOrder(own, KEYS, KEYS), false)
  assert.equal('key_order' in setKeyOrder(own, [], KEYS), false)
  const viaReducer = plotSpecReducer(spec, { type: 'setKeyOrder', order: moveKey(KEYS, 'session', -1), dataset: KEYS })!
  assert.deepEqual(viaReducer.key_order, ['session', 'subject', 'trial'])
})

// ---- grouping variables and layers in the one order -----------------------------

test('a grouping variable and the layers move through the order like any key', () => {
  const rows = ['subject', 'task', 'Side', 'trial', LAYER_ROW]
  assert.deepEqual(moveKey(rows, 'Side', -1), ['subject', 'Side', 'task', 'trial', LAYER_ROW])
  assert.deepEqual(moveKey(rows, LAYER_ROW, -1), ['subject', 'task', 'Side', LAYER_ROW, 'trial'])
  const spec: PlotSpec = { figure_level: '*', layers: [], factor_variables: [{ variable: 'Side' }] }
  const own = setKeyOrder(spec, ['Side', 'task', 'subject', 'trial'], ['subject', 'task', 'trial'])
  assert.deepEqual(own.key_order, ['Side', 'task', 'subject', 'trial'])
})

test('a grouping variable is named by its column, else by the variable', () => {
  assert.equal(groupingName({ variable: 'Side' }), 'Side')
  assert.equal(groupingName({ variable: 'Demographics', column: 'Sex' }), 'Sex')
})

test('removing a grouping variable takes everything that named it', () => {
  const spec: PlotSpec = {
    figure_level: 'Side',
    mark_level: 'Side',
    key_order: ['Side', 'task', 'subject', 'trial'],
    roles: { Side: 'group', task: 'facet' },
    groups: ['Side'],
    color: 'Side',
    factor_variables: [{ variable: 'Side' }, { variable: 'Demographics', column: 'Sex' }],
    layers: [
      { name: 'A', kind: 'bar', level: 'Side', slots: { value: { variable: 'StepLength' } } },
      { name: 'B', kind: 'bar', level: 'task', slots: { value: { variable: 'StepLength' } } },
    ],
  }
  const next = plotSpecReducer(spec, { type: 'removeGroupingVariable', name: 'Side' })!
  assert.deepEqual(next.factor_variables, [{ variable: 'Demographics', column: 'Sex' }])
  assert.deepEqual(next.key_order, ['task', 'subject', 'trial'])
  assert.deepEqual([next.roles, next.groups, next.color], [{ task: 'facet' }, [], null])
  assert.equal(next.figure_level, WHOLE_DATASET, 'a figure per Side falls back to the whole dataset')
  assert.equal('mark_level' in next, false)
  assert.deepEqual(next.layers!.map(l => l.level ?? null), [null, 'task'])
  // The other variable, by its column name.
  assert.deepEqual(removeGroupingVariable(next, 'Sex').factor_variables, [])
  // Not a grouping variable: unchanged.
  assert.equal(removeGroupingVariable(spec, 'task'), spec)
})

test('dragging a row onto another puts it in that place', () => {
  const rows = ['subject', 'task', 'Side', 'trial', LAYER_ROW]
  // Up: it takes the target's place and the rest shift down.
  assert.deepEqual(moveKeyTo(rows, 'Side', 0), ['Side', 'subject', 'task', 'trial', LAYER_ROW])
  // Down: likewise, the rows in between shift up.
  assert.deepEqual(moveKeyTo(rows, 'subject', 3), ['task', 'Side', 'trial', 'subject', LAYER_ROW])
  assert.deepEqual(moveKeyTo(rows, LAYER_ROW, 1), ['subject', LAYER_ROW, 'task', 'Side', 'trial'])
  // Onto itself, out of range, or no such row: the same list.
  assert.equal(moveKeyTo(rows, 'task', 1), rows)
  assert.equal(moveKeyTo(rows, 'task', 5), rows)
  assert.equal(moveKeyTo(rows, 'task', -1), rows)
  assert.equal(moveKeyTo(rows, 'nope', 0), rows)
  // One step agrees with the arrows.
  assert.deepEqual(moveKeyTo(rows, 'Side', 1), moveKey(rows, 'Side', -1))
})

test("removing a grouping variable takes it out of each layer's Group by and Colour by", () => {
  const spec = {
    figure_level: '*',
    factor_variables: [{ variable: 'Side' }],
    layers: [
      { name: 'A', kind: 'bar', group_by: ['Side', 'subject'], colour_by: 'Side', slots: { value: { variable: 'StepLength' } } },
    ],
  }
  const next = removeGroupingVariable(spec as never, 'Side') as typeof spec
  assert.deepEqual(next.layers[0].group_by, ['subject'])
  assert.equal('colour_by' in next.layers[0], false)
})

test('a table\'s columns are a panel row, except while keys read from their names average them', () => {
  // No derived key: ColName is always placed (a panel each by default).
  assert.deepEqual(panelFields(['ColName'], [null, undefined], [['trial']]), ['ColName'])
  assert.deepEqual(panelFields(['ColName'], [], []), ['ColName'])
  // Muscle is read from the column names and no layer ticks ColName: averaged, nothing to place.
  assert.deepEqual(panelFields(['ColName'], [null, 'ColName'], [['Muscle']]), [])
  assert.deepEqual(panelFields(['ColName'], ['ColName'], [null, undefined]), [])
  // Some layer's "One line per" ticks ColName: the row is back.
  assert.deepEqual(panelFields(['ColName'], ['ColName'], [['Muscle'], ['ColName', 'Muscle']]), ['ColName'])
  // A key read from another key (Cohort from subject) says nothing about the columns.
  assert.deepEqual(panelFields(['ColName'], ['subject'], [[]]), ['ColName'])
  assert.deepEqual(panelFields([], ['ColName'], [['ColName']]), [])
})
