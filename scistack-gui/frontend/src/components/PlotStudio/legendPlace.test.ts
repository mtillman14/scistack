import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  LEGEND_PLACES,
  LEGEND_PLACE_LABELS,
  isInsidePlace,
  legendPanelId,
  legendPanelMatch,
  offersLegendPanel,
} from './legendPlace.js'
import { matchId, type MetaPanel } from './panelOverrides.js'

const panel = (match: Record<string, string>): MetaPanel => ({
  match,
  display_title: Object.values(match).join(' · '),
  y_title: '',
  grid_row: 0,
  grid_col: 0,
  y_limits: null,
  override: null,
})
const PANELS = [panel({ joint: 'hip' }), panel({ joint: 'knee' })]

test('every place Python lists is worded, and nothing else (user 2026-12-15: legend placement)', () => {
  // LEGEND_PLACE_LABELS is a Record over the generated type, so the type
  // check is what holds it to Python's list; this pins the count.
  assert.equal(LEGEND_PLACES.length, 9)
  for (const place of LEGEND_PLACES) assert.ok(LEGEND_PLACE_LABELS[place])
  // Four outside places and four corners, plus automatic.
  assert.equal(LEGEND_PLACES.filter(isInsidePlace).length, 4)
  assert.equal(isInsidePlace('auto'), false)
  assert.equal(isInsidePlace('above'), false)
})

test('the panel is asked for only inside the axes of a figure with several panels', () => {
  assert.equal(offersLegendPanel('upper_right', PANELS), true)
  assert.equal(offersLegendPanel('upper_right', [PANELS[0]]), false)
  assert.equal(offersLegendPanel('right', PANELS), false)
  assert.equal(offersLegendPanel(undefined, PANELS), false)
})

test('the panel shown is the stored one, else the first (what the engine draws in)', () => {
  assert.equal(legendPanelId({ joint: 'knee' }, PANELS), matchId({ joint: 'knee' }))
  assert.equal(legendPanelId(undefined, PANELS), matchId({ joint: 'hip' }))
  // A panel this figure does not have: the first.
  assert.equal(legendPanelId({ joint: 'ankle' }, PANELS), matchId({ joint: 'hip' }))
  assert.deepEqual(legendPanelMatch(matchId({ joint: 'knee' }), PANELS), { joint: 'knee' })
  assert.deepEqual(legendPanelMatch('nonsense', PANELS), {})
})
