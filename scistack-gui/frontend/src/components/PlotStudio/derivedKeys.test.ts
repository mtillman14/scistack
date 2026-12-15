// Derived keys (`derivedKeys.ts`): the edits behind the project's dialog
// and a plot's own overrides. What a definition means is Python's
// (`scistackplot.reduce.derived_keys`).
import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  DEFAULT_OUTCOME_LABELS,
  DIFFER,
  EQUAL,
  addComparisonKey,
  addKey,
  comparisonKeyNames,
  comparisonKeyProblem,
  comparisonKeyText,
  isComparison,
  setComparisonSides,
  setOutcomeLabel,
  withComparisonKey,
  withComparisonKeyRenamed,
  withComparisonNamed,
  withKeptOutcome,
  withLayerKeptOutcome,
  layerKeptOutcome,
  comparisonsToUse,
  comparisonKeyOf,
  sameComparison,
  keptOutcome,
  withoutComparisonKey,
  effectiveKeys,
  freshKeyName,
  keysFrom,
  layersFollowingKey,
  originOf,
  ownAfter,
  removeKey,
  renameKey,
  setLevel,
  sourcesOf,
  figuresFollowingKey,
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

test('a differ comparison follows a rename by its keys, not its third element', () => {
  const spec = { ...SPEC, key_matches: [['MuscleSide', 'ne', 'ne']] }
  assert.deepEqual(specFollowingKey(spec, 'ne', 'Leg').key_matches, [['MuscleSide', 'Leg', 'ne']])
  assert.deepEqual(specFollowingKey({ ...SPEC, key_matches: [['MuscleSide', 'side', 'ne']] }, 'ne', null).key_matches, [['MuscleSide', 'side', 'ne']])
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

// --- comparison keys -----------------------------------------------------------
// A key with two levels, read off whether two keys agree (the user's
// Ipsi / Contra, 2026-12-13). What it does to a table is Python's
// (`scistackplot/tests/test_comparison_keys.py`); these pin the edits.

const IPSI = { source: 'MuscleSide', compare_with: 'side', levels: { equal: 'Ipsi', differ: 'Contra' } }
const WITH_IPSI: DerivedKeys = { ...KEYS, IpsiContra: IPSI }
const SIDE = { variable: 'SegmentedEMG', column: 'side', variant: {} }

test('a comparison key is told from a mapping key', () => {
  assert.equal(isComparison(IPSI), true)
  assert.equal(isComparison(KEYS.Muscle), false)
  assert.equal(isComparison(KEYS.Cohort), false)
  assert.equal(isComparison(undefined), false)
  assert.equal(isComparison({ source: 'a', compare_with: null, levels: {} }), false)
  assert.equal(isComparison({ source: 'a', compare_with: '', levels: {} }), false)
  assert.deepEqual(comparisonKeyNames(WITH_IPSI), ['IpsiContra'])
  assert.deepEqual(comparisonKeyNames(KEYS), [])
  assert.deepEqual(comparisonKeyNames(undefined), [])
  assert.equal(EQUAL, 'equal')
  assert.equal(DIFFER, 'differ')
})

test('a comparison key is not listed among the keys read from its first side', () => {
  // It maps no level of MuscleSide: the grid "From MuscleSide" must not show it.
  assert.deepEqual(keysFrom(WITH_IPSI, 'MuscleSide'), [])
  assert.deepEqual(keysFrom(WITH_IPSI, null), ['Muscle', 'MuscleSide'])
  assert.deepEqual(sourcesOf(WITH_IPSI), [null, 'subject'], 'MuscleSide is no source of a mapping')
})

test('a comparison key reads as the two keys it compares', () => {
  assert.equal(comparisonKeyText(IPSI), 'MuscleSide = side')
  const label = (name: string) => (name === 'side' ? 'SegmentedEMG.side' : name)
  assert.equal(comparisonKeyText(IPSI, label), 'MuscleSide = SegmentedEMG.side')
})

test('adding a comparison key names its outcomes True and False to start from', () => {
  // Whether the condition holds on the row (user, 2026-12-13).
  const next = addComparisonKey(KEYS, ' Key ', 'MuscleSide', 'side')
  assert.deepEqual(next.Key, { source: 'MuscleSide', compare_with: 'side', levels: { equal: 'True', differ: 'False' } })
  assert.deepEqual(Object.keys(next), [...Object.keys(KEYS), 'Key'], 'after the keys that were there')
  assert.deepEqual(DEFAULT_OUTCOME_LABELS, { equal: 'True', differ: 'False' })
  assert.equal(KEYS.Key, undefined, 'the map given is not changed')
})

test('a comparison that says nothing is not added, and says why', () => {
  assert.equal(comparisonKeyProblem(KEYS, 'K', 'MuscleSide', 'side'), null)
  assert.match(comparisonKeyProblem(KEYS, '  ', 'MuscleSide', 'side')!, /Give the key a name/)
  assert.match(comparisonKeyProblem(KEYS, 'K', 'MuscleSide', '')!, /Choose the two keys/)
  assert.match(comparisonKeyProblem(KEYS, 'K', '', 'side')!, /Choose the two keys/)
  assert.match(comparisonKeyProblem(KEYS, 'K', 'side', 'side')!, /compared with itself is the same on every row/)
  assert.match(comparisonKeyProblem(KEYS, 'side', 'MuscleSide', 'side')!, /side cannot be compared with itself/)
  assert.match(comparisonKeyProblem(KEYS, 'trial', 'MuscleSide', 'side', ['trial'])!, /trial is already a key of this plot/)
  assert.match(comparisonKeyProblem(KEYS, 'Muscle', 'MuscleSide', 'side')!, /Muscle is already a derived key/)
  // Editing a comparison key that exists is not "taken by itself".
  assert.equal(comparisonKeyProblem(WITH_IPSI, 'IpsiContra', 'MuscleSide', 'side'), null)
  for (const [name, left, right] of [['', 'a', 'b'], ['K', 'a', 'a'], ['a', 'a', 'b'], ['Muscle', 'a', 'b'], ['K', 'a', '']]) {
    assert.equal(addComparisonKey(KEYS, name, left, right), KEYS, `${name}: ${left} = ${right}`)
  }
  assert.equal(addComparisonKey(KEYS, 'trial', 'a', 'b', ['trial']), KEYS)
  assert.equal(addComparisonKey(WITH_IPSI, 'IpsiContra', 'Muscle', 'side'), WITH_IPSI, 'a name that is taken')
})

test('the two keys compared can be changed, keeping the outcome names', () => {
  const next = setComparisonSides(WITH_IPSI, 'IpsiContra', 'Muscle', 'side')
  assert.deepEqual(next.IpsiContra, { source: 'Muscle', compare_with: 'side', levels: { equal: 'Ipsi', differ: 'Contra' } })
  assert.equal(setComparisonSides(WITH_IPSI, 'IpsiContra', 'MuscleSide', 'side'), WITH_IPSI, 'no change')
  assert.equal(setComparisonSides(WITH_IPSI, 'IpsiContra', 'side', 'side'), WITH_IPSI, 'a key with itself')
  assert.equal(setComparisonSides(WITH_IPSI, 'IpsiContra', 'IpsiContra', 'side'), WITH_IPSI, 'itself')
  assert.equal(setComparisonSides(WITH_IPSI, 'Muscle', 'MuscleSide', 'side'), WITH_IPSI, 'a mapping key has no sides')
  assert.equal(setComparisonSides(WITH_IPSI, 'Nope', 'MuscleSide', 'side'), WITH_IPSI)
})

test('an outcome is named, and an empty name leaves its rows out', () => {
  const renamed = setOutcomeLabel(WITH_IPSI, 'IpsiContra', 'equal', ' Same leg ')
  assert.deepEqual(renamed.IpsiContra.levels, { equal: 'Same leg', differ: 'Contra' })
  const one = setOutcomeLabel(WITH_IPSI, 'IpsiContra', 'differ', '')
  assert.deepEqual(one.IpsiContra.levels, { equal: 'Ipsi' }, 'only the rows where they agree are named')
  assert.deepEqual(setOutcomeLabel(one, 'IpsiContra', 'differ', 'Contra').IpsiContra.levels, { equal: 'Ipsi', differ: 'Contra' })
})

test('an outcome name that would say nothing is refused', () => {
  assert.equal(setOutcomeLabel(WITH_IPSI, 'IpsiContra', 'equal', 'Contra'), WITH_IPSI, 'both outcomes the same name')
  assert.equal(setOutcomeLabel(WITH_IPSI, 'IpsiContra', 'equal', 'Ipsi'), WITH_IPSI, 'no change')
  const one = setOutcomeLabel(WITH_IPSI, 'IpsiContra', 'differ', '')
  assert.equal(setOutcomeLabel(one, 'IpsiContra', 'equal', ''), one, 'the last name: that would switch the key off')
  assert.equal(setOutcomeLabel(WITH_IPSI, 'Muscle', 'equal', 'x'), WITH_IPSI, 'a mapping key has no outcomes')
  assert.equal(setOutcomeLabel(WITH_IPSI, 'Nope', 'equal', 'x'), WITH_IPSI)
})

test('renaming a key a comparison compares is followed by the comparison', () => {
  const next = renameKey(WITH_IPSI, 'MuscleSide', 'Leg')
  assert.deepEqual(next.IpsiContra, { source: 'Leg', compare_with: 'side', levels: { equal: 'Ipsi', differ: 'Contra' } })
  assert.deepEqual(Object.keys(next), ['Muscle', 'Leg', 'Cohort', 'IpsiContra'])
  // Renaming the comparison key itself leaves its sides alone.
  assert.deepEqual(renameKey(WITH_IPSI, 'IpsiContra', 'Leg match')['Leg match'], IPSI)
  // A mapping key whose SOURCE has the old name is not a comparison: untouched.
  assert.deepEqual(renameKey(WITH_IPSI, 'Muscle', 'M').Cohort, KEYS.Cohort)
})

test('a plot stores a comparison key that differs only in what it is compared with', () => {
  // `ownAfter` compares definitions: the second key is part of one.
  const project: DerivedKeys = { K: { source: 'a', levels: { equal: 'x' } } }
  assert.deepEqual(ownAfter(project, { K: { source: 'a', levels: { equal: 'x' } } }), {})
  assert.deepEqual(
    ownAfter(project, { K: { source: 'a', compare_with: 'b', levels: { equal: 'x' } } }),
    { K: { source: 'a', compare_with: 'b', levels: { equal: 'x' } } },
  )
  // A plot-only comparison key beside the project's mapping keys.
  assert.deepEqual(ownAfter(KEYS, WITH_IPSI), { IpsiContra: IPSI })
  assert.equal(originOf(KEYS, { IpsiContra: IPSI }, 'IpsiContra'), 'plot')
  assert.equal(switchedOff(IPSI), false)
})

test('setting a comparison key joins the column of another variable it reads', () => {
  const spec: KeyedSpec = { layers: [{ group_by: ['trial'] }], derived_keys: { MuscleSide: KEYS.MuscleSide } }
  const next = withComparisonKey(spec, 'IpsiContra', IPSI, SIDE)
  assert.deepEqual(next.derived_keys, { MuscleSide: KEYS.MuscleSide, IpsiContra: IPSI })
  assert.deepEqual(next.factor_variables, [SIDE], 'joined in the same edit')
  assert.equal('factor_variables' in spec, false, 'the spec given is not changed')
  // Already joined (a where= reads it too): not joined twice.
  assert.deepEqual(withComparisonKey(next, 'IpsiContra', { ...IPSI, levels: { equal: 'Same' } }, SIDE).factor_variables, [SIDE])
  // A side that is a key of the plot: nothing to join.
  const plain = withComparisonKey(spec, 'K', { source: 'trial', compare_with: 'cycle', levels: { equal: 'a', differ: 'b' } })
  assert.equal('factor_variables' in plain, false)
})

test('changing the side un-joins a column nothing reads any more', () => {
  const spec = withComparisonKey({ layers: [{}] } as KeyedSpec, 'IpsiContra', IPSI, SIDE)
  const moved = withComparisonKey(spec, 'IpsiContra', { ...IPSI, compare_with: 'cycle' })
  assert.deepEqual(moved.factor_variables, [], 'side was joined only for the comparison')
  assert.equal(moved.derived_keys!.IpsiContra.compare_with, 'cycle')
  // Renaming an outcome keeps the join: the key still reads the column.
  const relabelled = withComparisonKey(spec, 'IpsiContra', { ...IPSI, levels: { equal: 'Same', differ: 'Other' } })
  assert.deepEqual(relabelled.factor_variables, [SIDE])
})

test('a column something else reads stays joined', () => {
  const base = withComparisonKey({ layers: [{}] } as KeyedSpec, 'IpsiContra', IPSI, SIDE)
  const uses: [string, KeyedSpec][] = [
    ['a where= condition', { ...base, key_matches: [['MuscleSide', 'side']] }],
    ['a layer grouped by it', { ...base, layers: [{ group_by: ['side'] }] }],
    ['a layer coloured by it', { ...base, layers: [{ colour_by: 'side' }] }],
    ['a layer coloured by the grouping itself', { ...base, layers: [{ colour_by: SIDE }] }],
    ['the figure level', { ...base, figure_level: 'side' }],
    ['a panel placement', { ...base, roles: { side: 'facet' } }],
    ['another comparison key', { ...base, derived_keys: { ...base.derived_keys, Other: { source: 'Muscle', compare_with: 'side', levels: { equal: 'a' } } } }],
  ]
  for (const [what, spec] of uses) {
    assert.deepEqual(withoutComparisonKey(spec, 'IpsiContra').factor_variables, [SIDE], what)
  }
  assert.deepEqual(withoutComparisonKey(base, 'IpsiContra').factor_variables, [], 'nothing else: un-joined')
})

test('removing a comparison key is followed by everything that named it', () => {
  const spec: KeyedSpec = {
    ...withComparisonKey({} as KeyedSpec, 'IpsiContra', IPSI, SIDE),
    figure_level: 'cycle',
    key_order: ['IpsiContra', 'subject', 'cycle'],
    layers: [{ group_by: ['ColName', 'IpsiContra'], colour_by: 'IpsiContra' }, { group_by: ['trial'] }],
  }
  const next = withoutComparisonKey(spec, 'IpsiContra')
  assert.equal('derived_keys' in next, false, 'it was the only one the plot stored')
  assert.deepEqual(next.key_order, ['subject', 'cycle'])
  assert.deepEqual(next.layers, [{ group_by: ['ColName'] }, { group_by: ['trial'] }])
  assert.deepEqual(next.factor_variables, [])
  // As the figure level: back to the whole dataset.
  assert.equal(withoutComparisonKey({ ...spec, figure_level: 'IpsiContra' }, 'IpsiContra').figure_level, '*')
  // No such key, or a mapping key: left alone (its own editor removes it).
  assert.equal(withoutComparisonKey(spec, 'Nope'), spec)
  const mapped: KeyedSpec = { derived_keys: KEYS }
  assert.equal(withoutComparisonKey(mapped, 'Muscle'), mapped)
})

test('renaming a comparison key is followed by everything that named it', () => {
  const spec: KeyedSpec = {
    ...withComparisonKey({} as KeyedSpec, 'Key', IPSI, SIDE),
    figure_level: 'Key',
    key_order: ['Key', 'subject'],
    layers: [{ group_by: ['ColName', 'Key'], colour_by: 'Key' }],
    key_matches: [['Key', 'trial']],
  }
  const next = withComparisonKeyRenamed(spec, 'Key', ' IpsiContra ')
  assert.deepEqual(next.derived_keys, { IpsiContra: IPSI })
  assert.equal(next.figure_level, 'IpsiContra')
  assert.deepEqual(next.key_order, ['IpsiContra', 'subject'])
  assert.deepEqual(next.layers, [{ group_by: ['ColName', 'IpsiContra'], colour_by: 'IpsiContra' }])
  assert.deepEqual(next.key_matches, [['IpsiContra', 'trial']])
  assert.deepEqual(next.factor_variables, [SIDE], 'the column it reads stays joined')
})

test('a comparison key is not renamed to a name that is taken or says nothing', () => {
  const spec = withComparisonKey({ derived_keys: { Muscle: KEYS.Muscle } } as KeyedSpec, 'Key', IPSI, SIDE)
  assert.equal(withComparisonKeyRenamed(spec, 'Key', 'trial', ['trial', 'cycle']), spec, 'a key of the plot')
  assert.equal(withComparisonKeyRenamed(spec, 'Key', 'Muscle'), spec, 'another derived key')
  assert.equal(withComparisonKeyRenamed(spec, 'Key', 'side'), spec, 'one of its own sides')
  assert.equal(withComparisonKeyRenamed(spec, 'Key', 'MuscleSide'), spec, 'one of its own sides')
  assert.equal(withComparisonKeyRenamed(spec, 'Key', '   '), spec)
  assert.equal(withComparisonKeyRenamed(spec, 'Key', 'Key'), spec)
  assert.equal(withComparisonKeyRenamed(spec, 'Muscle', 'M'), spec, 'a mapping key: its own editor renames it')
})

// ---- a named where= ------------------------------------------------------------

test('naming a where= makes it a comparison key and a filter on its level, stored once', () => {
  const spec: KeyedSpec = {
    layers: [{ group_by: ['trial'] }], derived_keys: { MuscleSide: KEYS.MuscleSide },
    key_matches: [['MuscleSide', 'side']], factor_variables: [SIDE],
  }
  const named = withComparisonNamed(spec, 0, ' IpsiContra ', ['trial', 'MuscleSide'])
  assert.deepEqual(named.derived_keys!.IpsiContra, { source: 'MuscleSide', compare_with: 'side', levels: { equal: 'True', differ: 'False' } })
  assert.deepEqual(named.key_matches, [], 'the pair has one owner now')
  assert.deepEqual(named.filters, [{ column: 'IpsiContra', include: ['True'] }], '= kept the rows where it holds')
  assert.deepEqual(named.factor_variables, [SIDE], 'the key reads the joined column now')
  assert.equal(keptOutcome(named, 'IpsiContra'), 'equal')
  assert.deepEqual(named.layers, spec.layers, 'naming it splits and colours nothing')

  // ≠ kept the rows where the two differ.
  const differ = withComparisonNamed({ ...spec, key_matches: [['MuscleSide', 'side', 'ne']] }, 0, 'Other')
  assert.deepEqual(differ.filters, [{ column: 'Other', include: ['False'] }])
  assert.equal(keptOutcome(differ, 'Other'), 'differ')

  // Refused: no such row, a name that is taken, one of its own sides, no name.
  assert.equal(withComparisonNamed(spec, 3, 'K'), spec)
  assert.equal(withComparisonNamed(spec, 0, 'trial', ['trial']), spec)
  assert.equal(withComparisonNamed(spec, 0, 'MuscleSide'), spec)
  assert.equal(withComparisonNamed(spec, 0, '  '), spec)
  // Another where= and another filter are left as they are.
  const two = withComparisonNamed({ ...spec, key_matches: [['a', 'b'], ['MuscleSide', 'side']], filters: [{ column: 'trial', include: ['1'] }] }, 1, 'K')
  assert.deepEqual(two.key_matches, [['a', 'b']])
  assert.deepEqual(two.filters, [{ column: 'trial', include: ['1'] }, { column: 'K', include: ['True'] }])
})

test('which outcome is plotted is an ordinary filter on the key', () => {
  const spec: KeyedSpec = { derived_keys: WITH_IPSI, filters: [{ column: 'trial', include: ['1'] }] }
  assert.equal(keptOutcome(spec, 'IpsiContra'), null, 'every row')
  const ipsi = withKeptOutcome(spec, 'IpsiContra', 'equal')
  assert.deepEqual(ipsi.filters, [{ column: 'trial', include: ['1'] }, { column: 'IpsiContra', include: ['Ipsi'] }])
  const contra = withKeptOutcome(ipsi, 'IpsiContra', 'differ')
  assert.deepEqual(contra.filters, [{ column: 'trial', include: ['1'] }, { column: 'IpsiContra', include: ['Contra'] }])
  assert.equal(keptOutcome(contra, 'IpsiContra'), 'differ')
  assert.deepEqual(withKeptOutcome(contra, 'IpsiContra', null).filters, [{ column: 'trial', include: ['1'] }])
  // Both levels picked by hand in the level picker: not one outcome.
  assert.equal(keptOutcome({ ...spec, filters: [{ column: 'IpsiContra', include: ['Ipsi', 'Contra'] }] }, 'IpsiContra'), null)
  // Not a comparison key; an outcome with no name (its rows are left out anyway).
  assert.equal(withKeptOutcome(spec, 'MuscleSide', 'equal'), spec)
  const oneName: KeyedSpec = { derived_keys: { K: { ...IPSI, levels: { equal: 'Ipsi' } } } }
  assert.equal(withKeptOutcome(oneName, 'K', 'differ'), oneName)
})

test('the filter follows the key: renamed, an outcome renamed, removed', () => {
  const spec = withKeptOutcome({ layers: [{}], derived_keys: WITH_IPSI } as KeyedSpec, 'IpsiContra', 'equal')
  // Left behind, the filter named a column that no longer existed and
  // filtered nothing, in silence.
  const renamed = withComparisonKeyRenamed(spec, 'IpsiContra', 'Laterality')
  assert.deepEqual(renamed.filters, [{ column: 'Laterality', include: ['Ipsi'] }])
  const relabelled = withComparisonKey(spec, 'IpsiContra', { ...IPSI, levels: { equal: 'Own leg', differ: 'Contra' } })
  assert.deepEqual(relabelled.filters, [{ column: 'IpsiContra', include: ['Own leg'] }])
  assert.equal(keptOutcome(relabelled, 'IpsiContra'), 'equal')
  // The kept outcome loses its name (its rows are left out): no filter is
  // left keeping nothing.
  const unnamed = withComparisonKey(spec, 'IpsiContra', { ...IPSI, levels: { differ: 'Contra' } })
  assert.deepEqual(unnamed.filters, [])
  assert.deepEqual(withoutComparisonKey(spec, 'IpsiContra').filters, [])
})

// ---- a layer's own rows (stage 2) ----------------------------------------------

test('a layer draws only one outcome with a filter of its own, the others untouched', () => {
  const spec: KeyedSpec = {
    derived_keys: WITH_IPSI, filters: [{ column: 'trial', include: ['1'] }],
    layers: [{ name: 'All', group_by: ['trial'] }, { name: 'Own leg', group_by: ['trial'] }],
  }
  assert.equal(layerKeptOutcome(spec, 'Own leg', 'IpsiContra'), null)
  const ipsi = withLayerKeptOutcome(spec, 'Own leg', 'IpsiContra', 'equal')
  assert.deepEqual(ipsi.layers, [
    { name: 'All', group_by: ['trial'] },
    { name: 'Own leg', group_by: ['trial'], where: [{ column: 'IpsiContra', include: ['Ipsi'] }] },
  ])
  assert.deepEqual(ipsi.filters, spec.filters, "the figure's filters are not the layer's")
  assert.equal(layerKeptOutcome(ipsi, 'Own leg', 'IpsiContra'), 'equal')
  assert.equal(layerKeptOutcome(ipsi, 'All', 'IpsiContra'), null)
  assert.equal(keptOutcome(ipsi, 'IpsiContra'), null)
  // The other outcome replaces it; "all" leaves no field behind.
  const contra = withLayerKeptOutcome(ipsi, 'Own leg', 'IpsiContra', 'differ')
  assert.deepEqual(contra.layers![1].where, [{ column: 'IpsiContra', include: ['Contra'] }])
  assert.equal('where' in withLayerKeptOutcome(contra, 'Own leg', 'IpsiContra', null).layers![1], false)
  // No such layer, not a comparison key: nothing changes.
  assert.equal(withLayerKeptOutcome(spec, 'Nope', 'IpsiContra', 'equal'), spec)
  assert.equal(withLayerKeptOutcome(spec, 'All', 'Muscle', 'equal'), spec)
})

test('a layer\'s own filter follows the key too', () => {
  const spec = withLayerKeptOutcome(
    { derived_keys: WITH_IPSI, layers: [{ name: 'A' }, { name: 'B' }] } as KeyedSpec, 'B', 'IpsiContra', 'equal',
  )
  assert.deepEqual(withComparisonKeyRenamed(spec, 'IpsiContra', 'Side').layers![1].where, [{ column: 'Side', include: ['Ipsi'] }])
  const relabelled = withComparisonKey(spec, 'IpsiContra', { ...IPSI, levels: { equal: 'Own', differ: 'Contra' } })
  assert.deepEqual(relabelled.layers![1].where, [{ column: 'IpsiContra', include: ['Own'] }])
  assert.equal('where' in withoutComparisonKey(spec, 'IpsiContra').layers![1], false)
  assert.equal('where' in withComparisonKey(spec, 'IpsiContra', { ...IPSI, levels: { differ: 'Contra' } }).layers![1], false)
})

// ---- the project's library (stage 3) --------------------------------------------

test('the project\'s comparisons a plot does not hold are the ones it may use', () => {
  const stored = { name: 'IpsiContra', source: 'MuscleSide', compare_with: 'side', levels: { equal: 'Ipsi', differ: 'Contra' }, join: { variable: 'SegmentedEMG', column: 'side' } }
  const other = { name: 'Fav', source: 'a', compare_with: 'b', levels: { equal: 'yes' } }
  assert.deepEqual(comparisonsToUse([stored, other], KEYS).map(c => c.name), ['IpsiContra', 'Fav'])
  assert.deepEqual(comparisonsToUse([stored, other], WITH_IPSI).map(c => c.name), ['Fav'], 'held already')
  assert.deepEqual(comparisonsToUse([stored, other], KEYS, ['Fav']).map(c => c.name), ['IpsiContra'], 'the name is a key of this plot')
  assert.deepEqual(comparisonKeyOf(stored), IPSI, 'the copy a plot holds has no join: the plot joins the column')
  assert.equal(sameComparison(IPSI, stored), true)
  assert.equal(sameComparison({ ...IPSI, levels: { equal: 'Own', differ: 'Contra' } }, stored), false)
  assert.equal(sameComparison({ ...IPSI, compare_with: 'cycle' }, stored), false)
  assert.equal(sameComparison(IPSI, undefined), false)
  assert.equal(sameComparison(KEYS.Muscle, stored), false)
})

test('the keys that are a figure each follow a rename and a removal', () => {
  const spec = { ...SPEC, figure_by: ['subject', 'Muscle'], figure_level: 'Muscle' }
  const renamed = specFollowingKey(spec, 'Muscle', 'Group')
  assert.deepEqual([renamed.figure_by, renamed.figure_level], [['subject', 'Group'], 'Group'])
  const removed = specFollowingKey(spec, 'Muscle', null)
  assert.deepEqual([removed.figure_by, removed.figure_level], [['subject'], 'subject'])
  assert.deepEqual(figuresFollowingKey({ figure_by: ['Muscle'] }, 'Muscle', null), { figure_by: [], figure_level: '*' })
  // A plot that stores no set, or whose set does not name the key: nothing.
  assert.deepEqual(figuresFollowingKey({}, 'Muscle', null), {})
  assert.deepEqual(figuresFollowingKey({ figure_by: ['subject'] }, 'Muscle', 'Group'), {})
})
