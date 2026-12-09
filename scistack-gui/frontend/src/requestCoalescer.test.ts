/**
 * Tests for requestCoalescer — run with `npm test` in frontend/.
 *
 * 2026-12-08 (xsens e2e journey): a canvas refresh started by a run's
 * dag_updated joined a get_pipeline sent BEFORE the run saved, so the node
 * stayed red. A change notice ends sharing.
 */

import { test } from 'node:test'
import * as assert from 'node:assert'
import { RequestCoalescer } from './requestCoalescer.js'

function deferred<T>() {
  let resolve!: (v: T) => void
  const promise = new Promise<T>(r => { resolve = r })
  return { promise, resolve }
}

test('concurrent identical reads share one request', async () => {
  const c = new RequestCoalescer()
  let sends = 0
  const d = deferred<string>()
  const send = () => { sends++; return d.promise }
  const a = c.run('get_pipeline:{}', send)
  const b = c.run('get_pipeline:{}', send)
  d.resolve('graph')
  assert.deepStrictEqual(await Promise.all([a, b]), ['graph', 'graph'])
  assert.strictEqual(sends, 1)
})

test('a read after a change notice is not served the read sent before it', async () => {
  const c = new RequestCoalescer()
  const before = deferred<string>()
  const after = deferred<string>()
  const old = c.run('get_pipeline:{}', () => before.promise)
  assert.deepStrictEqual(c.noteServerMessage('dag_updated'), ['get_pipeline:{}'])
  const fresh = c.run('get_pipeline:{}', () => after.promise)
  before.resolve('pre-run graph')
  after.resolve('post-run graph')
  assert.strictEqual(await old, 'pre-run graph')
  assert.strictEqual(await fresh, 'post-run graph')
})

test('a detached request settling late does not drop the fresh one', async () => {
  const c = new RequestCoalescer()
  const before = deferred<string>()
  const after = deferred<string>()
  void c.run('k', () => before.promise)
  c.noteServerMessage('run_done')
  const fresh = c.run('k', () => after.promise)
  before.resolve('old')
  await before.promise
  await Promise.resolve()
  // A third caller still joins the fresh request, not a new one.
  let third = 0
  const joined = c.run('k', () => { third++; return Promise.resolve('third') })
  after.resolve('new')
  assert.strictEqual(await joined, 'new')
  assert.strictEqual(await fresh, 'new')
  assert.strictEqual(third, 0)
})

test('other messages leave sharing alone', () => {
  const c = new RequestCoalescer()
  void c.run('k', () => new Promise(() => {}))
  assert.deepStrictEqual(c.noteServerMessage('run_output'), [])
  assert.deepStrictEqual(c.noteServerMessage(undefined), [])
})
