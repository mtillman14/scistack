import test from 'node:test'
import assert from 'node:assert/strict'
import { glueConsumers } from './glueConsumers.js'

const fn = (id: string, label: string, extra: Record<string, unknown> = {}) =>
  ({ id, type: 'functionNode', data: { label, output_types: ['Out'], ...extra } })
const glue = (id: string) => ({ id, type: 'glueNode', data: { label: id } })
const variable = (id: string) => ({ id, type: 'variableNode', data: { label: id } })

test('a glue feeding one function names it, with its language', () => {
  const nodes = [variable('v'), glue('g'), fn('f', 'filterEMG', { language: 'matlab' })]
  const edges = [{ source: 'v', target: 'g' }, { source: 'g', target: 'f' }]
  const [c] = glueConsumers('g', nodes, edges)
  assert.equal(c.nodeId, 'f')
  assert.equal(c.functionName, 'filterEMG')
  assert.equal(c.language, 'matlab')
  assert.deepEqual(c.outputs, ['Out'])
})

test('a chain of glue is followed to the function at its end', () => {
  const nodes = [glue('g1'), glue('g2'), fn('f', 'analyze')]
  const edges = [{ source: 'g1', target: 'g2' }, { source: 'g2', target: 'f' }]
  assert.deepEqual(glueConsumers('g1', nodes, edges).map(c => c.nodeId), ['f'])
})

test('every consumer is listed, and upstream nodes are not', () => {
  const nodes = [fn('up', 'load'), glue('g'), fn('a', 'A'), fn('b', 'B')]
  const edges = [{ source: 'up', target: 'g' }, { source: 'g', target: 'a' }, { source: 'g', target: 'b' }]
  assert.deepEqual(glueConsumers('g', nodes, edges).map(c => c.nodeId), ['a', 'b'])
})

test('a glue feeding nothing has no consumer, and a cycle ends', () => {
  assert.deepEqual(glueConsumers('g', [glue('g')], []), [])
  const nodes = [glue('g1'), glue('g2')]
  const edges = [{ source: 'g1', target: 'g2' }, { source: 'g2', target: 'g1' }]
  assert.deepEqual(glueConsumers('g1', nodes, edges), [])
})
