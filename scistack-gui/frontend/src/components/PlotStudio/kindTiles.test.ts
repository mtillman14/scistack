import { test } from 'node:test'
import assert from 'node:assert/strict'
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
const spec: TileSpec = { kind: 'bar', roles: { Level: 'group', subject: 'collapse', trial: 'collapse' }, groups: ['Level'], color: 'Level', categorical: { stat: 'count', level: 'fall' } }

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
  assert.equal(next.kind, 'bar')
  assert.deepEqual(next.categorical, { stat: 'proportion', level: 'fall' })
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
  assert.equal(next.kind, 'box')
  assert.deepEqual(next.categorical, spec.categorical)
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
  const next = applyTile({ ...spec, kind: 'box' }, raincloud, false)
  assert.equal(next.kind, 'custom')
  assert.deepEqual(next.custom, { function: 'plot_raincloud' })
})

test('clicking the type already shown keeps its options', () => {
  const shown: TileSpec = { ...spec, kind: 'custom', custom: { function: 'plot_raincloud', options: { bandwidth: 0.2 } } }
  assert.deepEqual(applyTile(shown, raincloud, false).custom, shown.custom)
})

test('a built-in tile clears the plot type', () => {
  const shown: TileSpec = { ...spec, kind: 'custom', custom: { function: 'plot_raincloud' } }
  const next = applyTile(shown, { kind: 'box', available: true }, false)
  assert.equal(next.kind, 'box')
  assert.equal(next.custom, null)
})

test('two plot types have different keys', () => {
  assert.notEqual(tileKey(raincloud), tileKey({ ...raincloud, id: 'custom:plot_other' }))
})
