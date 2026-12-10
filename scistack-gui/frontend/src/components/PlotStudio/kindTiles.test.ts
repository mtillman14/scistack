import { test } from 'node:test'
import assert from 'node:assert/strict'
import type { Layer } from '../../generated/api-types.js'
import { applyTile, isTileSelected, tileKey, type KindTile, type TileSpec } from './kindTiles.js'

const count: KindTile = { kind: 'bar', id: 'bar:count', available: true, categorical: { stat: 'count' }, selected: true }
const proportion: KindTile = {
  kind: 'bar',
  id: 'bar:proportion',
  available: true,
  categorical: { stat: 'proportion' },
  selected: false,
  assignment: { roles: { Level: 'group', subject: 'collapse' }, groups: ['Level'], color: 'Level' },
}
// A tile acts on the lead layer (layers.setLayerKind).
const spec: TileSpec = {
  layers: [{ name: 'Answer', kind: 'bar', slots: { value: { variable: 'Answer' } }, categorical: { stat: 'count', level: 'fall' } }],
  roles: { Level: 'group', subject: 'collapse', trial: 'collapse' },
  groups: ['Level'],
  color: 'Level',
}
const lead = (s: TileSpec) => s.layers![0]
const withLead = (patch: Partial<Layer>): TileSpec => ({ ...spec, layers: [{ ...lead(spec), ...patch }] })

test('two tiles of one kind have different keys', () => {
  assert.notEqual(tileKey(count), tileKey(proportion))
  assert.equal(tileKey({ kind: 'box', available: true }), 'box')
})

test('the backend decides which of two bar tiles is selected', () => {
  assert.equal(isTileSelected(count, spec), true)
  assert.equal(isTileSelected(proportion, spec), false)
})

test('a plain tile is selected by its kind', () => {
  assert.equal(isTileSelected({ kind: 'bar', available: true }, spec), true)
  assert.equal(isTileSelected({ kind: 'box', available: true }, spec), false)
  assert.equal(isTileSelected({ kind: 'bar', available: true }, null), false)
})

test('a proportion tile sets the stat and keeps the chosen category', () => {
  const next = applyTile(spec, proportion, false)
  assert.equal(lead(next).kind, 'bar')
  assert.deepEqual(lead(next).categorical, { stat: 'proportion', level: 'fall' })
  // A stale report: the user's roles are kept.
  assert.deepEqual(next.roles, spec.roles)
})

test('a fresh report applies the tile assignment', () => {
  const next = applyTile(spec, proportion, true)
  assert.deepEqual(next.roles, proportion.assignment!.roles)
  assert.deepEqual(next.groups, ['Level'])
})

test('a numeric tile leaves the categorical options alone', () => {
  const next = applyTile(spec, { kind: 'box', available: true }, true)
  assert.equal(lead(next).kind, 'box')
  assert.deepEqual(lead(next).categorical, lead(spec).categorical)
  assert.deepEqual(lead(next).slots, { value: { variable: 'Answer' } })
})

// User plot types share the grid with the built-ins
// (.claude/plan-plot-types-first-class.md).
const raincloud: KindTile = {
  kind: 'custom',
  id: 'custom:plot_raincloud',
  available: true,
  selected: false,
  custom: { function: 'plot_raincloud' },
}

test('a plot type tile selects its function', () => {
  const next = applyTile(withLead({ kind: 'box' }), { ...raincloud, slots: ['y'] }, false)
  assert.equal(lead(next).kind, 'custom')
  assert.deepEqual(lead(next).custom, { function: 'plot_raincloud' })
  // The layer's variable moves onto the type's first data slot.
  assert.deepEqual(lead(next).slots, { y: { variable: 'Answer' } })
})

test('clicking the type already shown keeps its options', () => {
  const shown = withLead({ kind: 'custom', custom: { function: 'plot_raincloud', options: { bandwidth: 0.2 } } })
  assert.deepEqual(lead(applyTile(shown, raincloud, false)).custom, lead(shown).custom)
})

test('a built-in tile clears the plot type', () => {
  const shown = withLead({ kind: 'custom', custom: { function: 'plot_raincloud' } })
  const next = applyTile(shown, { kind: 'box', available: true }, false)
  assert.equal(lead(next).kind, 'box')
  assert.equal(lead(next).custom ?? null, null)
})

test('two plot types have different keys', () => {
  assert.notEqual(tileKey(raincloud), tileKey({ ...raincloud, id: 'custom:plot_other' }))
})

test('a suggestion under a plot level moves the level and clears the roles', () => {
  const fresh: TileSpec = { ...withLead({ kind: 'line' }), roles: {}, groups: [], color: null, figure_level: 'trial' }
  const violin: KindTile = {
    kind: 'violin',
    available: true,
    assignment: { roles: {}, groups: [], color: null, figure_level: 'subject' },
  }
  const next = applyTile(fresh, violin, true)
  assert.equal(next.figure_level, 'subject')
  assert.deepEqual(next.roles, {})
  assert.equal(lead(next).kind, 'violin')
  // A stale report applies nothing but the kind.
  assert.equal(applyTile(fresh, violin, false).figure_level, 'trial')
})
