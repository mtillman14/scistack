/**
 * The key board's pure half. The rules (what a row means, what a move
 * writes, what it draws) are Python's and tested there
 * (`scistackplot/tests/test_board.py`); here only: the move a drop names is
 * the backend's, its patch is applied verbatim, and the counts read as the
 * rail shows them. The report below is the gait table's
 * (`scistackplot/tests/gait_helpers.py`) at its wanted placement.
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  applyBoardPatch, boardLayerName, halfSummary, neighbourInRow, notUsedOffer, placedBeside, placingStep, chipCountText, countsText, memberTitle, moveOf, namedText, rowCountText, rowsWith,
  type BoardReport,
} from './keyBoardCore.js'

const COUNTS = { figures: 3, panels: 1, marks: 2, records_min: 21, records_max: 23, too_many: false }

const BOARD: BoardReport = {
  available: true,
  reason: null,
  keys: {
    trial: { label: 'trial', kind: 'schema', text: 'Schema key' },
    joint_side: { label: 'joint_side', kind: 'derived', text: 'Derived key, from column names' },
  },
  layers: {
    Events: { available: false, reason: 'This layer draws nothing yet.' },
    Angles: {
      available: true, reason: null, mark: 'line',
      rows: { figure: ['subject', 'joint'], panel: [], mark: ['joint_side'], average: ['trial', 'cycle', 'side'] },
      counts: COUNTS,
      values: { subject: 1, joint: 3, joint_side: 2, trial: 5, cycle: 10, side: 2 },
      constant: ['side'],
    },
  },
  moves: [
    {
      layer: 'Angles', key: 'trial', row: 'figure', available: true, reason: null,
      counts: { ...COUNTS, figures: 15, records_min: 4, records_max: 5 },
      patch: {
        figure_by: ['subject', 'joint', 'trial'], figure_level: 'trial', key_order: ['subject', 'joint', 'trial'],
        roles: {}, groups: [], mark_level: null,
        layers: { Angles: { group_by: ['subject', 'joint', 'trial', 'joint_side'], level: null, summary: false } },
      },
    },
  ],
}

test('the move a drop names is the one the backend offers', () => {
  assert.equal(moveOf(BOARD, 'Angles', 'trial', 'figure')?.counts.figures, 15)
  assert.equal(moveOf(BOARD, 'Angles', 'trial', 'panel'), undefined)
  assert.equal(moveOf(null, 'Angles', 'trial', 'figure'), undefined)
})

test('the board shows the selected layer, or the first that has rows', () => {
  assert.equal(boardLayerName(BOARD, 'Angles'), 'Angles')
  assert.equal(boardLayerName(BOARD, 'Events'), 'Angles')
  assert.equal(boardLayerName(BOARD, null), 'Angles')
  assert.equal(boardLayerName({ ...BOARD, layers: { Events: BOARD.layers.Events } }, 'Events'), null)
})

test('a patch is applied verbatim: null removes a field, the rest are set', () => {
  const spec = {
    name: 'p', figure_level: 'cycle', mark_level: 'trial', roles: { joint: 'facet' },
    layers: [
      { name: 'Angles', kind: 'line', level: 'trial', summary: true, colour: 'red' },
      { name: 'Events', kind: 'axis_line' },
    ],
  }
  const next = applyBoardPatch(spec, moveOf(BOARD, 'Angles', 'trial', 'figure')!.patch!)
  assert.deepEqual(next, {
    name: 'p', figure_level: 'trial', figure_by: ['subject', 'joint', 'trial'],
    key_order: ['subject', 'joint', 'trial'], roles: {}, groups: [],
    layers: [
      { name: 'Angles', kind: 'line', summary: false, colour: 'red', group_by: ['subject', 'joint', 'trial', 'joint_side'] },
      { name: 'Events', kind: 'axis_line' },
    ],
  })
  assert.equal(spec.figure_level, 'cycle', 'the spec it was given is not changed')
})

test('counts read as the rail shows them', () => {
  assert.equal(countsText(COUNTS, 'line'), '3 figures × 1 panel × 2 lines, 21–23 records each')
  assert.equal(countsText({ ...COUNTS, marks: 1, records_min: 1, records_max: 1 }, 'bar'), '3 figures × 1 panel × 1 bar')
  assert.equal(rowCountText('figure', COUNTS, 'line'), '3 figures')
  assert.equal(rowCountText('panel', COUNTS, 'line'), '1 panel per figure')
  assert.equal(rowCountText('mark', COUNTS, 'line'), '2 lines per panel')
  assert.equal(rowCountText('average', COUNTS, 'line'), '21–23 records per line')
  assert.equal(rowCountText('average', { ...COUNTS, records_min: 1, records_max: 1 }, 'line'), 'nothing averaged')
})

test('a chip says how many values its key has, or that it cannot vary in a mark', () => {
  const layer = BOARD.layers.Angles
  assert.equal(chipCountText(layer, 'trial', 'average'), '5')
  assert.equal(chipCountText(layer, 'side', 'average'), '1 per line')
  assert.equal(chipCountText(layer, 'joint', 'figure'), '3')
})

test('a dropped key shows in its new row at once', () => {
  const rows = rowsWith(BOARD.layers.Angles.rows!, 'trial', 'figure')
  assert.deepEqual(rows.figure, ['subject', 'joint', 'trial'])
  assert.deepEqual(rows.average, ['cycle', 'side'])
})

test('a mark in the list is named by its values and says what it averages', () => {
  const entry = { panel: { task: '6MWT' }, mark: { joint_side: 'R' }, records: 23, rows: [], truncated: false }
  assert.equal(memberTitle(entry, 'line'), 'task 6MWT · joint_side R: mean of 23 records')
  assert.equal(memberTitle({ ...entry, panel: {}, mark: {}, records: 1 }, 'line'), 'the line: 1 record, drawn as is')
  assert.equal(namedText({ side: null }, key => key.toUpperCase()), 'SIDE —')
})

test('a key is reordered within its row by moving its name in the one order', () => {
  const order = ['subject', 'joint', 'trial', 'cycle', 'side']
  // cycle before trial: only those two change places, the rest keep their neighbours.
  assert.deepEqual(placedBeside(order, 'cycle', 'trial', false), ['subject', 'joint', 'cycle', 'trial', 'side'])
  assert.deepEqual(placedBeside(order, 'trial', 'side', true), ['subject', 'joint', 'cycle', 'side', 'trial'])
  // Nothing would move, the key itself, a key the order does not name: no edit.
  assert.equal(placedBeside(order, 'trial', 'cycle', false), null)
  assert.equal(placedBeside(order, 'trial', 'trial', false), null)
  assert.equal(placedBeside(order, 'rep', 'trial', false), null)
  assert.equal(neighbourInRow(['trial', 'cycle', 'side'], 'cycle', -1), 'trial')
  assert.equal(neighbourInRow(['trial', 'cycle', 'side'], 'side', 1), null)
  assert.equal(neighbourInRow(['trial'], 'rep', 1), null)
})

test('what dropping a key on "Not used" does is the backend\'s offer, for a derived key and for a key of the data', () => {
  const patch = { figure_by: ['subject'], figure_level: 'subject', key_order: ['subject', 'trial'], roles: {}, groups: [], mark_level: null, layers: { Angles: { group_by: ['subject'] } } }
  const board: BoardReport = {
    ...BOARD,
    unuse: { joint_side: { ...patch, uses: [] } },
    aside: {
      trial: { available: true, reason: null, patch: { ...patch, set_aside: ['trial'] } },
      ColName: { available: false, reason: 'ColName is the table\'s columns, and no derived key names them: there is nothing to average them into.', patch: null },
    },
    set_aside: { cycle: { ...patch, set_aside: [] } },
  }
  assert.deepEqual(notUsedOffer(board, 'joint_side'), { patch: board.unuse!.joint_side, reason: null, derived: true })
  const aside = notUsedOffer(board, 'trial')!
  assert.equal(aside.derived, false)
  assert.deepEqual(aside.patch!.set_aside, ['trial'])
  // Refused: no patch, and the reason to show.
  const refused = notUsedOffer(board, 'ColName')!
  assert.equal(refused.patch, null)
  assert.match(refused.reason!, /nothing to average them into/)
  // Already there, unknown, or nothing held: no offer.
  assert.equal(notUsedOffer(board, 'cycle'), undefined)
  assert.equal(notUsedOffer(board, null), undefined)
  assert.equal(notUsedOffer(BOARD, 'trial'), undefined)
  // The patch is applied verbatim: the list is stored, the layer's set replaced.
  const after = applyBoardPatch({ layers: [{ name: 'Angles', group_by: ['subject', 'trial'] }] }, aside.patch!) as { set_aside?: string[]; layers: { group_by: string[] }[] }
  assert.deepEqual(after.set_aside, ['trial'])
  assert.deepEqual(after.layers[0].group_by, ['subject'])
})

test('a key dragged from "Not used" to a row is placed when a report shows it on the board', () => {
  // User, 2026-12-15: a click used the key, which then had to be found in
  // the row its default gave. BOARD shows trial (averaged) and joint_side.
  assert.deepEqual(placingStep(BOARD, 'Angles', 'Gender', 'panel'), { step: 'wait' }, 'no report shows it yet')
  assert.deepEqual(placingStep(null, 'Angles', 'trial', 'figure'), { step: 'wait' })
  assert.deepEqual(placingStep(BOARD, null, 'trial', 'figure'), { step: 'wait' })
  assert.deepEqual(placingStep(BOARD, 'Angles', 'joint_side', 'mark'), { step: 'done' }, 'its default was the row asked for')
  const next = placingStep(BOARD, 'Angles', 'trial', 'figure')
  assert.equal(next.step, 'move')
  assert.equal(next.step === 'move' && next.move, moveOf(BOARD, 'Angles', 'trial', 'figure'), "the backend's own move")
  // A row the backend refuses, or offers no move to: it stays where it is.
  const refused = placingStep(BOARD, 'Angles', 'joint_side', 'figure')
  assert.equal(refused.step, 'refused')
})

test('a folded half of the board says its rows in one line', () => {
  const rows = BOARD.layers.Angles.rows!
  assert.equal(halfSummary(rows, ['figure', 'panel'], 'line'), 'Separate figures: subject, joint · Separate panels: none')
  assert.equal(halfSummary(rows, ['mark', 'average'], 'line', key => key.toUpperCase()), 'Separate lines: JOINT_SIDE · Averaged together: TRIAL, CYCLE, SIDE')
})
