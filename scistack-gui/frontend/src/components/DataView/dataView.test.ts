import test from 'node:test'
import assert from 'node:assert/strict'
import { buildRows, deletePlanText, cellFor, inheritedFrom, isRollUp, plotAtCell, plotAtLabel, columnHeader, dataKindText, dataKindTitle, filterRows, judgedColumns, notInRun, outcomeFor, runOnlyLocations, stateCounts, footerTitle, legendEntries, locationKey, parseKey, sortTableRows, searchTableRows, filterTableRows, tableCellText, type Column, type OutcomeCell, type OutcomeColumn, type TableRow } from './dataView.js'

const KEYS = ['subject', 'trial']

function column(variable: string, keys: string[], cells: Record<string, string>): Column {
  return {
    variable, keys, resolved: true, counts: {}, footer: '', present: 0, counted: 0, unchecked: 0, notes: [],
    cells: Object.fromEntries(Object.entries(cells).map(([k, s]) => [k, { state: s as never, glyph: '', detail: '', record_ids: [] }])),
  }
}

test('locationKey is the Python spelling and round-trips', () => {
  assert.equal(locationKey([['subject', '01'], ['trial', '3']], KEYS), 'subject=01|trial=3')
  assert.equal(locationKey({ trial: '3' }, KEYS), 'trial=3')
  assert.deepEqual(parseKey('subject=01|trial=a=b'), { subject: '01', trial: 'a=b' })
})

test('rows follow the hierarchy, numbers in numeric order', () => {
  const rows = buildRows(['subject=2|trial=10', 'subject=2|trial=9', 'subject=10|trial=1'], KEYS)
  assert.deepEqual(rows.map(r => r.value), ['2', '10'])
  assert.deepEqual(rows[0].children.map(r => r.value), ['9', '10'])
})

test('a trial-level column: leaf cell, and the worst state on the subject row', () => {
  const c = column('Filt', KEYS, { 'subject=1|trial=1': 'present', 'subject=1|trial=2': 'failed' })
  assert.equal(cellFor(c, [['subject', '1'], ['trial', '1']])?.state, 'present')
  assert.equal(cellFor(c, [['subject', '1']])?.state, 'failed')
})

test('a subject-level column shows its cell on every trial row', () => {
  const c = column('Mean', ['subject'], { 'subject=1': 'outdated' })
  assert.equal(cellFor(c, [['subject', '1'], ['trial', '7']])?.state, 'outdated')
})

test('filtering keeps the bad leaves and their parents', () => {
  const rows = buildRows(['subject=1|trial=1', 'subject=1|trial=2', 'subject=2|trial=1'], KEYS)
  const c = column('Filt', KEYS, {
    'subject=1|trial=1': 'present', 'subject=1|trial=2': 'failed', 'subject=2|trial=1': 'present',
  })
  const kept = filterRows(rows, [c], ['failed'])
  assert.deepEqual(kept.map(r => r.value), ['1'])
  assert.deepEqual(kept[0].children.map(r => r.value), ['2'])
  // Regression: nothing switched on used to show every row; "Hide all" hides them.
  assert.deepEqual(filterRows(rows, [c], []), [])
})

const RANK: Record<string, number> = { new_result: 4, up_to_date: 2, user_code: 20 }
function ran(keys: string[], cells: Record<string, string[]>): OutcomeColumn {
  return {
    keys,
    cells: Object.fromEntries(Object.entries(cells).map(([k, outcomes]) => [k, {
      state: outcomes[0], glyph: '', label: '', tone: '', detail: '', note: '', rank: RANK[outcomes[0]] ?? 1, outcomes,
    } as OutcomeCell])),
  }
}

test('a row shows when an outcome of the run AND a state of today are both on', () => {
  const rows = buildRows(['subject=1|trial=1', 'subject=1|trial=2', 'subject=2|trial=1'], KEYS)
  const c = column('Filt', KEYS, {
    'subject=1|trial=1': 'present', 'subject=1|trial=2': 'failed', 'subject=2|trial=1': 'present',
  })
  const run = ran(KEYS, { 'subject=1|trial=1': ['new_result'], 'subject=1|trial=2': ['user_code', 'new_result'] })
  const kept = (on: string[], states: string[]) =>
    filterRows(rows, [c], states, { column: run, on: new Set(on) }).flatMap(r => r.children.map(l => l.id)).length
  assert.equal(kept(['new_result', 'user_code', 'not_in_run'], ['present', 'failed']), 3)
  assert.equal(kept(['user_code'], ['present', 'failed']), 1)
  assert.equal(kept(['user_code'], ['present']), 0)
  assert.equal(kept(['new_result'], ['failed']), 1, 'a location with two outcomes answers to both')
  assert.equal(kept(['not_in_run'], ['present', 'failed']), 1)
  assert.equal(kept([], ['present', 'failed']), 0)
  assert.equal(notInRun(rows, run), 1)
})

test('the run column follows the row: its own, a coarser one, or the worst below', () => {
  const run = ran(KEYS, { 'subject=1|trial=1': ['new_result'], 'subject=1|trial=2': ['user_code'] })
  assert.equal(outcomeFor(run, [['subject', '1'], ['trial', '1']])?.state, 'new_result')
  assert.equal(outcomeFor(run, [['subject', '1']])?.state, 'user_code')
  assert.equal(outcomeFor(run, [['subject', '2']]), null)
  assert.equal(outcomeFor(ran(['subject'], { 'subject=1': ['up_to_date'] }), [['subject', '1'], ['trial', '7']])?.state, 'up_to_date')
})

test('places only the run knows are added, inside the tab scope', () => {
  const run = ran(KEYS, { 'subject=1|trial=1': ['new_result'], 'subject=1|trial=9': ['new_result'], 'subject=3|trial=1': ['new_result'] })
  assert.deepEqual(runOnlyLocations(run, ['subject=1|trial=1'], { subject: ['1'] }), ['subject=1|trial=9'])
  // A step per subject over rows per trial: the subject is already there.
  assert.deepEqual(runOnlyLocations(ran(['subject'], { 'subject=1': ['new_result'] }), ['subject=1|trial=1']), [])
})

test('a step is judged by what it writes, not by its finer inputs', () => {
  // User, 2026-12-24: one outdated result per subject, read from many trials,
  // showed "Outdated 44" under "0 of 1 up to date".
  const rows = buildRows(['subject=1|trial=1', 'subject=1|trial=2', 'subject=1|trial=3', 'subject=2'], KEYS)
  const input = { ...column('In', KEYS, { 'subject=1|trial=1': 'outdated', 'subject=1|trial=2': 'outdated', 'subject=1|trial=3': 'outdated' }), role: 'input' as const }
  const output = { ...column('Out', ['subject'], { 'subject=1': 'present', 'subject=2': 'excluded' }), role: 'output' as const }
  const judged = judgedColumns([input, output])
  assert.deepEqual(judged.map(c => c.variable), ['Out'])
  assert.deepEqual(filterRows(rows, judged, ['outdated']), [], 'a stale input is not a stale result')
  assert.deepEqual(filterRows(rows, judged, ['present']).map(r => r.children.length), [3])
  assert.deepEqual(judgedColumns([input]).map(c => c.variable), ['In'], 'a step that writes no variable')
})

test('what a run did not cover is counted at the keys it ran per', () => {
  const rows = buildRows(['subject=1|trial=1', 'subject=2|trial=1', 'subject=2|trial=2', 'subject=2|trial=3'], KEYS)
  assert.equal(notInRun(rows, ran(['subject'], { 'subject=1': ['new_result'] })), 1)
})

test('a state counts the locations that have it in any column', () => {
  const rows = buildRows(['subject=1|trial=1', 'subject=1|trial=2'], KEYS)
  const a = column('A', KEYS, { 'subject=1|trial=1': 'present', 'subject=1|trial=2': 'present' })
  const b = column('B', KEYS, { 'subject=1|trial=1': 'failed', 'subject=1|trial=2': 'present' })
  assert.deepEqual(stateCounts(rows, [a, b]), { present: 2, failed: 1 })
})

test('focused on one variable the column says "status"; otherwise its variable', () => {
  const a = column('LoadedEMG', KEYS, {})
  assert.equal(columnHeader(a, true), 'status')
  // Regression: the full ("All variables") view headed its column "status".
  assert.equal(columnHeader(a, false), 'LoadedEMG')
})

test('the footer tooltip says what present/expected counts', () => {
  const a = { ...column('Filt', KEYS, {}), present: 12, counted: 15 }
  assert.equal(footerTitle(a), '12 of 15 expected location(s) have Filt saved (excluded ones not counted)')
  assert.equal(footerTitle({ ...a, resolved: false }), '')
})

test('the legend is every state in the reply order, with its meaning', () => {
  const reply = {
    states: ['present', 'failed'] as const,
    glyphs: { present: '✓', failed: '✕' },
    labels: { present: 'present', failed: 'failed' },
    meanings: { present: 'Saved.', failed: 'Raised an error.' },
  }
  const legend = legendEntries(reply as never)
  assert.deepEqual(legend.map(e => e.state), ['present', 'failed'])
  assert.deepEqual(legend[1], { state: 'failed', glyph: '✕', label: 'failed', meaning: 'Raised an error.' })
})

test('the legend falls back to the glyph order without states/meanings (older backend)', () => {
  const legend = legendEntries({ glyphs: { present: '✓', new: '＋' }, labels: { present: 'present', new: 'new' } } as never)
  assert.deepEqual(legend.map(e => e.state), ['present', 'new'])
  assert.equal(legend[0].meaning, '')
})

test('the data kind line names a dict\'s fields; one value is just its kind', () => {
  const vec = { name: 'value', kind: 'vector', duckdb_type: 'DOUBLE[]' }
  assert.equal(dataKindText({ summary: 'vector', columns: [vec] }), 'vector')
  const dict = {
    summary: 'dict of vectors',
    columns: ['Fx', 'Fy', 'Fz'].map(name => ({ name, kind: 'vector', duckdb_type: 'DOUBLE[]' })),
  }
  assert.equal(dataKindText(dict), 'dict of vectors (Fx, Fy, Fz)')
  assert.equal(dataKindText(dict, 2), 'dict of vectors (Fx, Fy, +1 more)')
  assert.equal(dataKindTitle(dict).split('\n')[0], 'Fx: vector (DOUBLE[])')
  assert.equal(dataKindText({ summary: 'unknown', columns: [] }), '')
  assert.equal(dataKindText(undefined), '')
})

test('each location nests in its own key order (a planning group\'s scoped order)', () => {
  const keys = ['subject', 'task', 'trial']
  const orders = [keys, ['task', 'subject', 'trial']]
  const locations = ['subject=S1|task=6MWT|trial=1', 'subject=S1|task=10MWT|trial=1']
  const which = [0, 1]
  const rows = buildRows(locations, keys, i => orders[which[i]])
  assert.deepEqual(rows.map(r => `${r.key}=${r.value}`).sort(), ['subject=S1', 'task=10MWT'])
  const ten = rows.find(r => r.key === 'task')!
  assert.deepEqual(ten.children[0].children[0].path, [['task', '10MWT'], ['subject', 'S1'], ['trial', '1']])
  // Without orders the schema order is used, as before.
  assert.deepEqual(buildRows(locations, keys).map(r => r.key), ['subject'])
})

test('a subject-level cell on a trial row is inherited; its own and roll-up cells are not', () => {
  const mean = column('Mean', ['subject'], { 'subject=1': 'present' })
  const filt = column('Filt', KEYS, { 'subject=1|trial=1': 'present' })
  assert.deepEqual(inheritedFrom(mean, [['subject', '1'], ['trial', '7']]), [['subject', '1']])
  assert.equal(inheritedFrom(mean, [['subject', '1']]), null, 'its own row')
  assert.equal(inheritedFrom(filt, [['subject', '1'], ['trial', '1']]), null, 'its own row')
  assert.equal(inheritedFrom(filt, [['subject', '1']]), null, 'a roll-up')
  assert.equal(inheritedFrom(mean, [['subject', '2'], ['trial', '1']]), null, 'no cell: nothing to inherit')
})

test('a trial-level cell on a subject row is a roll-up; its own and inherited cells are not', () => {
  const mean = column('Mean', ['subject'], { 'subject=1': 'present' })
  const filt = column('Filt', KEYS, { 'subject=1|trial=1': 'present' })
  assert.equal(isRollUp(filt, [['subject', '1']]), true, 'above where Filt is saved')
  assert.equal(isRollUp(filt, [['subject', '1'], ['trial', '1']]), false, 'its own row')
  assert.equal(isRollUp(mean, [['subject', '1']]), false, 'its own row')
  assert.equal(isRollUp(mean, [['subject', '1'], ['trial', '7']]), false, 'inherited, not a roll-up')
  assert.equal(isRollUp(filt, [['subject', '2']]), false, 'no cell: nothing to dim')
})

test('deletePlanText names what goes, downstream, and removed rows', () => {
  const plan = { total_records: 2, by_variable: { Raw: 2 }, downstream_by_variable: {}, fingerprint: 'f' }
  assert.equal(deletePlanText('Raw V2', plan), 'Delete Raw V2: 2 record(s). Ctrl Z undoes it.')
  const wide = {
    total_records: 6, by_variable: { Raw: 2, Filt: 4 }, downstream_by_variable: { Filt: 4 },
    removed_location_count: 3, warnings: ['odd'], fingerprint: 'f',
  }
  assert.equal(
    deletePlanText('subject=01 everywhere', wide),
    'Delete subject=01 everywhere: 6 record(s) (2 Raw, 4 Filt), including downstream 4 Filt, '
    + '3 location row(s) leave the Data view. Ctrl Z undoes it.\n⚠ odd',
  )
})

// --- "Plot…" (.claude/plan-data-view-plot-at-level.md) -----------------------

test('Plot… on a trial cell opens one figure per trial, on that trial', () => {
  const c = column('Angles', KEYS, { 'subject=1|trial=1': 'present', 'subject=1|trial=2': 'present' })
  assert.deepEqual(plotAtCell(c, [['subject', '1'], ['trial', '2']]), {
    variable: 'Angles', figureAt: [['subject', '1'], ['trial', '2']],
  })
  assert.equal(plotAtLabel([['subject', '1'], ['trial', '2']]), 'Plot… (one figure per trial)')
})

test('Plot… on the subject row of a trial-level variable opens one figure per subject', () => {
  const c = column('Angles', KEYS, { 'subject=1|trial=1': 'present', 'subject=1|trial=2': 'present' })
  assert.deepEqual(plotAtCell(c, [['subject', '1']])?.figureAt, [['subject', '1']])
  assert.equal(plotAtLabel([['subject', '1']]), 'Plot… (one figure per subject)')
})

test('Plot… on an inherited cell plots at the variable’s own level', () => {
  const c = column('Mass', ['subject'], { 'subject=1': 'present' })
  const at = plotAtCell(c, [['subject', '1'], ['trial', '3']])
  assert.deepEqual(at?.figureAt, [['subject', '1']])
  assert.deepEqual(at?.figureAt, inheritedFrom(c, [['subject', '1'], ['trial', '3']]))
})

test('no Plot… where the row shows no cell for the column', () => {
  const c = column('Mass', ['subject'], {})
  assert.equal(plotAtCell(c, [['subject', '1']]), null)
  assert.equal(plotAtLabel([]), 'Plot… (one figure)')
})

function trow(key: string, state: string, values: Record<string, unknown>, detail = ''): TableRow {
  return { location_key: key, state: state as never, glyph: '', detail, values }
}

const TROWS = [
  trow('subject=10|trial=1', 'present', { knee: 2.5, side: 'L' }),
  trow('subject=9|trial=1', 'failed', {}, 'f failed here: Problem with your setup or data: no column'),
  trow('subject=9|trial=2', 'present', { knee: 10, side: 'R' }),
  trow('subject=2|trial=1', 'present', { knee: 'float[3] 1 NaN', side: null }),
]

test('the focused table reads keys from the location key and blanks as empty', () => {
  assert.equal(tableCellText(TROWS[0], 'subject', KEYS), '10')
  assert.equal(tableCellText(TROWS[3], 'side', KEYS), '')
  assert.equal(tableCellText(TROWS[1], 'knee', KEYS), '')
})

test('sorting a key or value is numeric-aware with blanks last both ways', () => {
  const bySubject = sortTableRows(TROWS, { column: 'subject', desc: false }, KEYS).map(r => r.location_key)
  assert.deepEqual(bySubject, ['subject=2|trial=1', 'subject=9|trial=1', 'subject=9|trial=2', 'subject=10|trial=1'])
  const kneeDesc = sortTableRows(TROWS, { column: 'knee', desc: true }, KEYS).map(r => tableCellText(r, 'knee', KEYS))
  assert.equal(kneeDesc[kneeDesc.length - 1], '', 'the failed row (no value) is last when descending too')
  assert.equal(sortTableRows(TROWS, null, KEYS), TROWS, 'no sort keeps the reply order')
})

test('sorting by status puts the worst last ascending', () => {
  const states = sortTableRows(TROWS, { column: 'status', desc: false }, KEYS).map(r => r.state)
  assert.deepEqual(states, ['present', 'present', 'present', 'failed'])
})

test('search matches keys, values and status text, case-insensitive', () => {
  assert.deepEqual(searchTableRows(TROWS, 'nan', KEYS, ['knee', 'side']).map(r => r.location_key), ['subject=2|trial=1'])
  assert.deepEqual(searchTableRows(TROWS, 'SETUP', KEYS, ['knee', 'side']).map(r => r.state), ['failed'])
  assert.equal(searchTableRows(TROWS, '  ', KEYS, ['knee']).length, 4)
})

test('the state chips filter the table rows', () => {
  assert.deepEqual(filterTableRows(TROWS, ['failed']).map(r => r.location_key), ['subject=9|trial=1'])
})
