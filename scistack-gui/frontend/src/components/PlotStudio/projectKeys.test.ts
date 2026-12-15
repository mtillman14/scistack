// The project's derived keys as a plot reads them (`projectKeys.ts`): a
// plot names the keys it uses and, for a where key, which outcome it keeps.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  followingProjectKeys, freshKeyName, keptOutcome, keyText, layerKeptOutcome, namedOutcomes, notUsed, usedButAbsent,
  whereKeysInUse, withKeptOutcome, withKeyUsed, withLayerKeptOutcome, withoutKeyUsed, type ProjectKey,
} from './projectKeys.js'

const MUSCLE: ProjectKey = { name: 'Muscle', kind: 'columns', source: null, levels: { LHAM: 'HAM', RHAM: 'HAM', LQUAD: 'QUAD' } }
const COHORT: ProjectKey = { name: 'Cohort', kind: 'typed', source: 'subject', levels: { s01: 'young' } }
const GENDER: ProjectKey = { name: 'Gender', kind: 'variable', variable: { variable: 'Demographics', column: 'Gender', variant: {} } }
const IPSI: ProjectKey = {
  name: 'Limb', kind: 'where', formula: 'MuscleSide == side',
  where: { left: 'MuscleSide', op: '==', right: 'side', literal: false }, levels: { true: 'Ipsi', false: 'Contra' },
}
const PROJECT = [MUSCLE, COHORT, GENDER, IPSI]
const SPEC = { uses: ['Limb'], filters: [{ column: 'subject', include: ['s01'] }], layers: [{ name: 'EMG' }, { name: 'Events' }] }

test('a key reads as one line', () => {
  assert.equal(keyText(IPSI), 'MuscleSide == side')
  assert.equal(keyText(GENDER), 'Demographics.Gender')
  assert.equal(keyText(MUSCLE), 'LHAM→HAM, RHAM→HAM, …')
  assert.equal(keyText(COHORT), 'subject: s01→young')
  assert.equal(freshKeyName(['Key', 'Key 2']), 'Key 3')
})

test('a key is not used until the plot names it or the board shows it', () => {
  assert.deepEqual(notUsed(PROJECT, [], ['subject']).map(k => k.name), ['Muscle', 'Cohort', 'Gender', 'Limb'])
  assert.deepEqual(notUsed(PROJECT, ['Limb'], ['subject', 'Limb']).map(k => k.name), ['Muscle', 'Cohort', 'Gender'])
  // A key a where key brought onto the board is used, though `uses` does not name it.
  assert.deepEqual(notUsed(PROJECT, ['Limb'], ['Limb', 'Muscle']).map(k => k.name), ['Cohort', 'Gender'])
  assert.deepEqual(notUsed(PROJECT, undefined, []).length, 4)
})

test('a used key the board does not show is told apart', () => {
  assert.deepEqual(usedButAbsent(['Limb', 'Gone'], ['subject', 'Limb']), ['Gone'])
  assert.deepEqual(usedButAbsent(undefined, []), [])
})

test('using a key names it once; letting it go drops its filters too', () => {
  const used = withKeyUsed({ ...SPEC }, 'Gender')
  assert.deepEqual(used.uses, ['Limb', 'Gender'])
  assert.equal(withKeyUsed(used, 'Gender'), used)
  const kept = withLayerKeptOutcome(withKeptOutcome(used, IPSI, 'true'), 'EMG', IPSI, 'false')
  const gone = withoutKeyUsed(kept, 'Limb')
  assert.deepEqual(gone.uses, ['Gender'])
  assert.deepEqual(gone.filters, [{ column: 'subject', include: ['s01'] }])
  assert.equal('where' in gone.layers[0], false)
})

test('which outcome a figure keeps is an ordinary filter on the where key', () => {
  assert.equal(keptOutcome(SPEC, IPSI), null)
  const only = withKeptOutcome(SPEC, IPSI, 'true')
  assert.deepEqual(only.filters, [{ column: 'subject', include: ['s01'] }, { column: 'Limb', include: ['Ipsi'] }])
  assert.equal(keptOutcome(only, IPSI), 'true')
  assert.equal(keptOutcome(withKeptOutcome(only, IPSI, 'false'), IPSI), 'false')
  assert.deepEqual(withKeptOutcome(only, IPSI, null).filters, SPEC.filters)
})

test('an outcome with no name cannot be kept', () => {
  const unnamed: ProjectKey = { ...IPSI, levels: { true: 'Ipsi', false: null } }
  assert.deepEqual(namedOutcomes(unnamed), ['true'])
  assert.equal(withKeptOutcome(SPEC, unnamed, 'false'), SPEC)
})

test('a layer keeps an outcome with a filter of its own, the others untouched', () => {
  const next = withLayerKeptOutcome(SPEC, 'EMG', IPSI, 'true')
  assert.deepEqual(next.layers, [{ name: 'EMG', where: [{ column: 'Limb', include: ['Ipsi'] }] }, { name: 'Events' }])
  assert.equal(layerKeptOutcome(next, 'EMG', IPSI), 'true')
  assert.equal(layerKeptOutcome(next, 'Events', IPSI), null)
  assert.deepEqual(withLayerKeptOutcome(next, 'EMG', IPSI, null).layers, SPEC.layers)
  assert.equal(withLayerKeptOutcome(SPEC, 'Nope', IPSI, 'true'), SPEC)
})

test('only the where keys in use are offered', () => {
  assert.deepEqual(whereKeysInUse(PROJECT, ['Gender', 'Limb', 'Gone']).map(k => k.name), ['Limb'])
  assert.deepEqual(whereKeysInUse(PROJECT, []), [])
})

test('an outcome renamed in the window drops the filter that named the old one', () => {
  const kept = withLayerKeptOutcome(withKeptOutcome(SPEC, IPSI, 'true'), 'EMG', IPSI, 'false')
  // Nothing renamed: the same object, so nothing is resolved again for it.
  assert.equal(followingProjectKeys(kept, PROJECT), kept)
  const renamed = PROJECT.map(k => (k.name === 'Limb' ? { ...k, levels: { true: 'Same side', false: 'Contra' } } : k))
  const next = followingProjectKeys(kept, renamed)
  assert.deepEqual(next.filters, [{ column: 'subject', include: ['s01'] }])
  assert.deepEqual(next.layers[0], { name: 'EMG', where: [{ column: 'Limb', include: ['Contra'] }] })
  // A filter on a key that is not a where key in use is never touched.
  assert.equal(followingProjectKeys({ ...kept, uses: [] }, renamed).filters, kept.filters)
})

test('using a where key also names the project keys its formula reads', () => {
  const project: ProjectKey[] = [...PROJECT, { name: 'MuscleSide', kind: 'columns', levels: { LHAM: 'L' } }, { name: 'side', kind: 'variable' }]
  // Limb is MuscleSide == side: both are named first, then the key.
  assert.deepEqual(withKeyUsed({ uses: ['Muscle'] }, 'Limb', project).uses, ['Muscle', 'MuscleSide', 'side', 'Limb'])
  // One already used is not named twice; a schema key (not a project key) is not named.
  assert.deepEqual(withKeyUsed({ uses: ['side'] }, 'Limb', project).uses, ['side', 'MuscleSide', 'Limb'])
  const literal: ProjectKey = { name: 'Left', kind: 'where', where: { left: 'subject', op: '==', right: 'side', literal: true }, levels: { true: 'T', false: 'F' } }
  assert.deepEqual(withKeyUsed({ uses: [] }, 'Left', [...project, literal]).uses, ['Left'])
})
