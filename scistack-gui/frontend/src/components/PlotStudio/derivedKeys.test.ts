// Derived keys (`derivedKeys.ts`): the edits behind the project's dialog
// and a plot's own overrides. What a definition means is Python's
// (`scistackplot.reduce.derived_keys`).
import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  addKey,
  effectiveKeys,
  freshKeyName,
  keyMatchOf,
  keysFrom,
  layersFollowingKey,
  matchChoices,
  originOf,
  ownAfter,
  removeKey,
  renameKey,
  setKeyMatch,
  setLevel,
  sourcesOf,
  specFollowingKey,
  switchedOff,
  withOwnKeys,
  type DerivedKeys,
  type KeyedSpec,
} from './derivedKeys.js'

const COLUMNS = ['LHAM', 'RHAM', 'LRF', 'RRF']
const KEYS: DerivedKeys = {
  Muscle: { source: null, levels: { LHAM: 'HAM', RHAM: 'HAM', LRF: 'RF', RRF: 'RF' } },
  MuscleSide: { source: null, levels: { LHAM: 'L', RHAM: 'R', LRF: 'L', RRF: 'R' } },
  Cohort: { source: 'subject', levels: { s01: 'young', s02: 'old' } },
}

test('keys are listed by the source they are read from', () => {
  assert.deepEqual(keysFrom(KEYS, null), ['Muscle', 'MuscleSide'])
  assert.deepEqual(keysFrom(KEYS, 'subject'), ['Cohort'])
  assert.deepEqual(keysFrom(KEYS, 'session'), [])
  assert.deepEqual(keysFrom(undefined, null), [])
  // A definition written without a source is one from column names.
  assert.deepEqual(keysFrom({ A: { levels: {} } }, null), ['A'])
  assert.deepEqual(sourcesOf(KEYS), [null, 'subject'])
})

test('a new key starts with every level as its own derived level', () => {
  const next = addKey({}, 'Joint', null, ['HIP', 'KNEE'])
  assert.deepEqual(next, { Joint: { source: null, levels: { HIP: 'HIP', KNEE: 'KNEE' } } })
  const cohort = addKey(next, 'Cohort', 'subject', ['s01'])
  assert.deepEqual(cohort.Cohort, { source: 'subject', levels: { s01: 's01' } })
  // A taken or empty name changes nothing.
  assert.equal(addKey(next, 'Joint', null, []), next)
  assert.equal(addKey(next, '  ', null, []), next)
  assert.equal(freshKeyName(KEYS), 'Key')
  assert.equal(freshKeyName({ Key: {} }, ['Key 2']), 'Key 3')
})

test('a level is typed, changed and left out', () => {
  const typed = setLevel(KEYS, 'Muscle', 'LHAM', ' HAMS ')
  assert.equal(typed.Muscle.levels?.LHAM, 'HAMS')
  assert.equal(typed.MuscleSide, KEYS.MuscleSide, 'the other keys are untouched')
  const out = setLevel(KEYS, 'Muscle', 'LHAM', '  ')
  assert.equal('LHAM' in (out.Muscle.levels ?? {}), false, 'an empty level leaves the column out')
  assert.equal(setLevel(KEYS, 'Nope', 'LHAM', 'x'), KEYS)
})

test('a key is renamed in place and removed', () => {
  const renamed = renameKey(KEYS, 'Muscle', ' Muscle group ')
  assert.deepEqual(Object.keys(renamed), ['Muscle group', 'MuscleSide', 'Cohort'], 'it keeps its place')
  assert.equal(renamed['Muscle group'], KEYS.Muscle)
  assert.equal(renameKey(KEYS, 'Muscle', 'Cohort'), KEYS, 'a name another key has is refused')
  assert.equal(renameKey(KEYS, 'Muscle', ''), KEYS)
  assert.equal(renameKey(KEYS, 'Nope', 'x'), KEYS)
  assert.deepEqual(Object.keys(removeKey(KEYS, 'MuscleSide')), ['Muscle', 'Cohort'])
  assert.equal(removeKey(KEYS, 'Nope'), KEYS)
})

const SPEC: KeyedSpec = {
  figure_level: 'Muscle',
  key_order: ['Muscle', 'side', 'subject'],
  layers: [{ group_by: ['Muscle', 'side'], colour_by: 'side' }, { group_by: ['subject'], colour_by: 'Muscle' }],
  key_matches: [['MuscleSide', 'side']],
}

test('a plot follows a key that is renamed', () => {
  const next = specFollowingKey(SPEC, 'Muscle', 'Group')
  assert.equal(next.figure_level, 'Group')
  assert.deepEqual(next.key_order, ['Group', 'side', 'subject'])
  assert.deepEqual(next.layers, [{ group_by: ['Group', 'side'], colour_by: 'side' }, { group_by: ['subject'], colour_by: 'Group' }])
  assert.deepEqual(specFollowingKey(SPEC, 'MuscleSide', 'Leg').key_matches, [['Leg', 'side']])
})

test('a plot stops naming a key that is removed', () => {
  const next = specFollowingKey(SPEC, 'Muscle', null)
  assert.equal(next.figure_level, '*', 'one figure per it becomes one figure of everything')
  assert.deepEqual(next.key_order, ['side', 'subject'])
  assert.deepEqual(next.layers, [{ group_by: ['side'], colour_by: 'side' }, { group_by: ['subject'] }])
  assert.deepEqual(specFollowingKey(SPEC, 'MuscleSide', null).key_matches, [], 'a pair that lost a key says nothing')
  // Layers that never named it are the same array.
  assert.equal(layersFollowingKey(SPEC.layers ?? [], 'Nope', null), SPEC.layers)
})

test('a plot\'s own keys are written, dropped when empty, and followed', () => {
  const own = withOwnKeys(SPEC, { Muscle: KEYS.Muscle })
  assert.deepEqual(own.derived_keys, { Muscle: KEYS.Muscle })
  assert.equal(own.figure_level, 'Muscle', 'nothing else moves without a rename')
  assert.equal('derived_keys' in withOwnKeys(own, {}), false)
  const renamed = withOwnKeys(own, { Group: KEYS.Muscle }, 'Muscle', 'Group')
  assert.deepEqual([renamed.derived_keys, renamed.figure_level], [{ Group: KEYS.Muscle }, 'Group'])
  const removed = withOwnKeys(own, {}, 'Muscle', null)
  assert.deepEqual(['derived_keys' in removed, removed.figure_level], [false, '*'])
})

test('a plot\'s own definition wins over the project\'s by name', () => {
  const project: DerivedKeys = { Muscle: KEYS.Muscle, Cohort: KEYS.Cohort }
  const own: DerivedKeys = { Cohort: { source: 'subject', levels: { s01: 'A' } }, Phase: { source: 'session', levels: { pre: 'before' } } }
  const effective = effectiveKeys(project, own)
  assert.deepEqual(Object.keys(effective), ['Muscle', 'Cohort', 'Phase'])
  assert.deepEqual(effective.Cohort.levels, { s01: 'A' })
  assert.deepEqual(
    ['Muscle', 'Cohort', 'Phase'].map(name => originOf(project, own, name)),
    ['project', 'override', 'plot'],
  )
  assert.deepEqual(effectiveKeys(null, undefined), {})
  // An empty own definition switches the project's key off for this plot.
  assert.equal(switchedOff(effectiveKeys(project, { Muscle: { source: null, levels: {} } }).Muscle), true)
  assert.equal(switchedOff(project.Muscle), false)
  assert.equal(switchedOff(undefined), true)
})

test('a key must agree with one other key, and never with a key of its own source', () => {
  assert.equal(keyMatchOf(SPEC, 'MuscleSide'), 'side')
  assert.equal(keyMatchOf(SPEC, 'Muscle'), null)
  const set = setKeyMatch({} as KeyedSpec, 'MuscleSide', 'side')
  assert.deepEqual(set.key_matches, [['MuscleSide', 'side']])
  assert.deepEqual(setKeyMatch(set, 'MuscleSide', 'leg').key_matches, [['MuscleSide', 'leg']], 'one pair per key')
  assert.deepEqual(setKeyMatch(set, 'MuscleSide', null).key_matches, [])
  assert.deepEqual(setKeyMatch(set, 'MuscleSide', 'MuscleSide').key_matches, [], 'a key always agrees with itself')
  // Muscle and MuscleSide are read from the same names: not offered to each other.
  assert.deepEqual(matchChoices(KEYS, 'MuscleSide', ['subject', 'side', 'Muscle', 'MuscleSide', 'Cohort']), ['subject', 'side', 'Cohort'])
  assert.deepEqual(matchChoices(KEYS, 'Cohort', ['subject', 'Muscle', 'Cohort']), ['subject', 'Muscle'])
})

// --- what a plot stores after editing the keys in effect (`ownAfter`) --------

test('a plot stores only what differs from its project', () => {
  assert.deepEqual(ownAfter(KEYS, KEYS), {}, 'nothing changed: nothing stored')
  const edited = setLevel(KEYS, 'Cohort', 's02', 'young')
  assert.deepEqual(ownAfter(KEYS, edited), { Cohort: { source: 'subject', levels: { s01: 'young', s02: 'young' } } })
  // Typing the project's level back: the plot follows its project again.
  assert.deepEqual(ownAfter(KEYS, setLevel(edited, 'Cohort', 's02', 'old')), {})
})

test('a key the project lacks is the plot\'s own', () => {
  const next = addKey(KEYS, 'Phase', 'session', ['pre', 'post'])
  assert.deepEqual(Object.keys(ownAfter(KEYS, next)), ['Phase'])
  assert.deepEqual(ownAfter(null, next), next, 'no project: every key is its own')
})

test('removing a project key in a plot switches it off there', () => {
  const own = ownAfter(KEYS, removeKey(KEYS, 'Muscle'))
  assert.deepEqual(own, { Muscle: { source: null, levels: {} } })
  assert.equal(switchedOff(effectiveKeys(KEYS, own).Muscle), true)
  assert.equal(originOf(KEYS, own, 'Muscle'), 'override')
})

test('renaming a project key in a plot is a new key, the project\'s switched off', () => {
  const own = ownAfter(KEYS, renameKey(KEYS, 'Cohort', 'Age'))
  assert.deepEqual(own, {
    Age: { source: 'subject', levels: { s01: 'young', s02: 'old' } },
    Cohort: { source: 'subject', levels: {} },
  })
})

test('reset hands a key back to the project', () => {
  const edited = setLevel(KEYS, 'Cohort', 's02', 'young')
  assert.deepEqual(ownAfter(KEYS, edited, 'Cohort'), {})
  const off = effectiveKeys(KEYS, ownAfter(KEYS, removeKey(KEYS, 'Muscle')))
  assert.deepEqual(ownAfter(KEYS, off, 'Muscle'), {}, 'a switched-off key comes back')
  // A key only the plot has is not the project's to give back: reset removes nothing.
  const plotOnly = addKey(KEYS, 'Phase', 'session', ['pre'])
  assert.deepEqual(Object.keys(ownAfter(KEYS, plotOnly, 'Phase')), ['Phase'])
})

test('the order levels were typed in is not a difference', () => {
  const reordered = { ...KEYS, Cohort: { source: 'subject', levels: { s02: 'old', s01: 'young' } } }
  assert.deepEqual(ownAfter(KEYS, reordered), {})
})
