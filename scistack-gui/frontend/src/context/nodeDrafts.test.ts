/**
 * Tests for nodeDrafts — run with `npm test` in frontend/.
 *
 * 2026-12-08 (Best Player J1, CI): a refresh started before a schema-level
 * save landed overwrote the tick, and ▶ Run sent the stale null level.
 */

import { test } from 'node:test'
import * as assert from 'node:assert'
import { NodeDrafts } from './nodeDrafts.js'

test('a snapshot started before the save landed keeps the edit', () => {
  const d = new NodeDrafts()
  const v = d.mark('fn', { schemaLevel: ['player'] })
  // Refresh started at t=10, save lands at t=20, refresh applies after.
  d.saved('fn', v, 20)
  assert.deepStrictEqual(d.patchFor('fn', 10), { schemaLevel: ['player'] })
})

test('an unsaved edit survives any snapshot', () => {
  const d = new NodeDrafts()
  d.mark('fn', { schemaLevel: ['player'] })
  assert.deepStrictEqual(d.patchFor('fn', 1e9), { schemaLevel: ['player'] })
})

test('a snapshot started after the save reads the server and ends the draft', () => {
  const d = new NodeDrafts()
  const v = d.mark('fn', { schemaLevel: ['player'] })
  d.saved('fn', v, 20)
  assert.strictEqual(d.patchFor('fn', 30), undefined)
  // Gone for good: an even older snapshot now shows what it fetched.
  assert.strictEqual(d.patchFor('fn', 10), undefined)
})

test('an older save landing does not settle a newer unsaved edit', () => {
  const d = new NodeDrafts()
  const v1 = d.mark('fn', { schemaLevel: ['player'] })
  d.mark('fn', { whereFilters: [] })
  d.saved('fn', v1, 20)
  assert.deepStrictEqual(d.patchFor('fn', 30), { schemaLevel: ['player'], whereFilters: [] })
})

test('other nodes are untouched', () => {
  const d = new NodeDrafts()
  d.mark('fn', { schemaLevel: ['player'] })
  assert.strictEqual(d.patchFor('other', 0), undefined)
})
