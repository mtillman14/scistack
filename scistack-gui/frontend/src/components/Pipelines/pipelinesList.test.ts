/**
 * The Pipelines list and the tab strip — run with `npm test` in frontend/.
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  importNotes, listGroups, newPipelineStep, renamed, tabAfter, type PipelineListReply, type PipelineRow,
} from './pipelinesCore.js'

const row = (pipeline_id: string, open = true, more: Partial<PipelineRow> = {}): PipelineRow =>
  ({ pipeline_id, name: pipeline_id, open, research_question: '', ...more })
const reply = (hypotheses: PipelineRow[], new_project = false): PipelineListReply => ({ hypotheses, new_project })
const ids = (rows: PipelineRow[]) => rows.map(r => r.pipeline_id)

const ROM = row('ROM', true, { research_question: 'Does symmetry change?' })
const WALK = row('6MWT')
const GAIT = row('gait', false, { research_question: 'public SYMMETRY example' })

test('open and closed are listed apart, in the order given', () => {
  const g = listGroups([ROM, GAIT, WALK], '')
  assert.deepEqual([ids(g.open), ids(g.closed)], [['ROM', '6MWT'], ['gait']])
})

test('search reads names and descriptions, whatever the case, and looks in Closed', () => {
  const g = listGroups([ROM, GAIT, WALK], ' symmetry ')
  assert.deepEqual([ids(g.open), ids(g.closed)], [['ROM'], ['gait']])
  assert.deepEqual(ids(listGroups([ROM, GAIT, WALK], '6mw').open), ['6MWT'])
  assert.deepEqual(listGroups([ROM], 'nothing'), { open: [], closed: [] })
})

test('first load: the first open pipeline, whether or not that is main', () => {
  assert.equal(tabAfter(null, reply([row('main', false), row('b')]), null), 'b')
  assert.equal(tabAfter(null, reply([row('main'), row('b')]), null), 'main')
})

test('first load: the start screen when all are closed, or the project is new', () => {
  assert.equal(tabAfter(null, reply([row('main', false)]), null), null)
  assert.equal(tabAfter(null, reply([row('main')], true), null), null)
})

test('closing the tab you are on goes to the next one, else the one before', () => {
  const before = [row('a'), row('b'), row('c')]
  const close = (id: string) => reply(before.map(r => (r.pipeline_id === id ? { ...r, open: false } : r)))
  assert.equal(tabAfter(before, close('b'), 'b'), 'c')
  assert.equal(tabAfter(before, close('c'), 'c'), 'b')
  assert.equal(tabAfter(before, close('a'), 'c'), 'c', 'another tab closing moves nobody')
})

test('a neighbour that is closed itself is passed over', () => {
  const before = [row('a'), row('b', false), row('c')]
  assert.equal(tabAfter(before, reply([row('a'), row('b', false), row('c', false)]), 'c'), 'a')
})

test('closing the only open one, or losing the last to undo, is the start screen', () => {
  assert.equal(tabAfter([row('a')], reply([row('a', false)]), 'a'), null)
  assert.equal(tabAfter([row('a', false), row('b')], reply([row('a', false)]), 'b'), null)
})

test('on the start screen only a pipeline that has just been opened takes over', () => {
  const closed = [row('a', false), row('b', false)]
  assert.equal(tabAfter(closed, reply([row('a', false), row('b')]), null), 'b')
  assert.equal(tabAfter(closed, reply(closed), null), null)
  assert.equal(tabAfter([row('main')], reply([row('main')], true), null), null, 'a new project read again')
  // An import that arrives closed ends "new project" but opens nothing.
  assert.equal(tabAfter([row('main')], reply([row('main'), row('x', false)]), null), null)
})

test('a new name is noticed; a new pipeline or a description is not a rename', () => {
  assert.equal(renamed([ROM], [{ ...ROM, name: 'ROM 2' }]), true)
  assert.equal(renamed([ROM], [{ ...ROM, research_question: 'other' }, WALK]), false)
  assert.equal(renamed(null, [ROM]), false)
})

test('"+ New" names the empty pipeline of a new project; otherwise it makes one', () => {
  assert.deepEqual(newPipelineStep(reply([row('main')], true)), { rename: 'main' })
  assert.equal(newPipelineStep(reply([row('main')])), 'create')
})

test('an import says what it reused and what is missing, or nothing', () => {
  const none = { pipelines: [], constants: [], path_inputs: [], sweeps: [] }
  assert.equal(importNotes({ pipeline_id: 'x', reused: none, unresolved_labels: [] }), '')
  const text = importNotes({ pipeline_id: 'x', reused: { ...none, constants: ['fs'] }, unresolved_labels: ['fn_a', 'B'] })
  assert.match(text, /1 existing local definition\(s\) by name \(kept as-is\): fs/)
  assert.match(text, /2 function\/variable name\(s\) not found locally yet: fn_a, B/)
})
