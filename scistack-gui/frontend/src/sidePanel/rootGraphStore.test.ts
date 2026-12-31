/**
 * The browser left panel reads the open hypothesis's graph from this store.
 */

import assert from 'node:assert/strict'
import { beforeEach, test } from 'node:test'

import {
  forgetRootGraph,
  isWholePipelineGraph,
  latestRootGraph,
  publishRootGraph,
  resetRootGraphStore,
  subscribeRootGraph,
} from './rootGraphStore.js'

beforeEach(() => resetRootGraphStore())

const whole = (pipeline_id: string, nodes: unknown[] = []) => ({ pipeline_id, nodes, whole_pipeline: true })

test('the backend says which graph is a whole pipeline; the scope id does not', () => {
  assert.equal(isWholePipelineGraph(whole('main')), true)
  assert.equal(isWholePipelineGraph(whole('pipe:second_hypothesis')), true)
  assert.equal(isWholePipelineGraph({ pipeline_id: 'main', whole_pipeline: false }), false)
  assert.equal(isWholePipelineGraph({ pipeline_id: 'main' }), false)
  assert.equal(isWholePipelineGraph(null), false)
})

test('a whole-pipeline graph is stored and sent to subscribers', () => {
  const seen: unknown[] = []
  subscribeRootGraph(g => seen.push(g))
  assert.equal(publishRootGraph(whole('main', [1])), true)
  assert.deepEqual(latestRootGraph(), whole('main', [1]))
  assert.deepEqual(seen, [whole('main', [1])])
})

test('a second hypothesis tab replaces the first: every tab is top-level', () => {
  publishRootGraph(whole('main', ['a']))
  assert.equal(publishRootGraph(whole('pipe:second', ['b'])), true)
  assert.deepEqual(latestRootGraph(), whole('pipe:second', ['b']))
})

test("a submodule's graph never replaces the hypothesis's", () => {
  publishRootGraph(whole('main', ['root']))
  const seen: unknown[] = []
  subscribeRootGraph(g => seen.push(g))
  const inner = { pipeline_id: 'pipe:inner', nodes: ['inner'], whole_pipeline: false }
  assert.equal(publishRootGraph(inner), false)
  assert.deepEqual(latestRootGraph(), whole('main', ['root']))
  assert.deepEqual(seen, [])
})

test('unsubscribing stops updates', () => {
  const seen: unknown[] = []
  const off = subscribeRootGraph(g => seen.push(g))
  off()
  publishRootGraph(whole('main'))
  assert.deepEqual(seen, [])
})

test('with nothing on screen the last canvas is forgotten, once', () => {
  publishRootGraph(whole('main'))
  const seen: unknown[] = []
  subscribeRootGraph(g => seen.push(g))
  forgetRootGraph()
  forgetRootGraph()
  assert.equal(latestRootGraph(), null)
  assert.deepEqual(seen, [null])
})
