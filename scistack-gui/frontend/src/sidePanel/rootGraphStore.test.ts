/**
 * The browser left panel reads the canvas's ROOT graph from this store.
 */

import assert from 'node:assert/strict'
import { beforeEach, test } from 'node:test'

import {
  isRootScope,
  latestRootGraph,
  publishRootGraph,
  resetRootGraphStore,
  subscribeRootGraph,
} from './rootGraphStore.js'

beforeEach(() => resetRootGraphStore())

test('root scope: main, empty or missing', () => {
  assert.equal(isRootScope('main'), true)
  assert.equal(isRootScope(''), true)
  assert.equal(isRootScope(undefined), true)
  assert.equal(isRootScope('pipe:filtering'), false)
})

test('a root graph is stored and sent to subscribers', () => {
  const seen: unknown[] = []
  subscribeRootGraph(g => seen.push(g))
  assert.equal(publishRootGraph('main', { nodes: [1] }), true)
  assert.deepEqual(latestRootGraph(), { nodes: [1] })
  assert.deepEqual(seen, [{ nodes: [1] }])
})

test('a nested scope never replaces the root graph', () => {
  publishRootGraph('main', { nodes: ['root'] })
  const seen: unknown[] = []
  subscribeRootGraph(g => seen.push(g))
  assert.equal(publishRootGraph('pipe:inner', { nodes: ['inner'] }), false)
  assert.deepEqual(latestRootGraph(), { nodes: ['root'] })
  assert.deepEqual(seen, [])
})

test('unsubscribing stops updates', () => {
  const seen: unknown[] = []
  const off = subscribeRootGraph(g => seen.push(g))
  off()
  publishRootGraph(undefined, { nodes: [] })
  assert.deepEqual(seen, [])
})
