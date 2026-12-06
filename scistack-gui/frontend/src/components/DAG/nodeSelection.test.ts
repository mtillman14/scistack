/**
 * Tests for nodeSelection — run with `npm test` in frontend/.
 */

import { test } from 'node:test'
import * as assert from 'node:assert'
import { SELECTION_COLOR, SELECTION_CSS, carrySelection } from './nodeSelection.js'

function luminance(hex: string): number {
  const n = parseInt(hex.slice(1), 16)
  const [r, g, b] = [(n >> 16) & 255, (n >> 8) & 255, n & 255].map(v => {
    const c = v / 255
    return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4
  })
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}

function contrast(a: string, b: string): number {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x)
  return (hi + 0.05) / (lo + 0.05)
}

test('selection colour clears 3:1 on both dark and light backgrounds', () => {
  for (const background of ['#12122a', '#1a1a2e', '#ffffff']) {
    assert.ok(
      contrast(SELECTION_COLOR, background) >= 3,
      `${SELECTION_COLOR} on ${background}: ${contrast(SELECTION_COLOR, background).toFixed(2)}`,
    )
  }
})

test('the selected rule beats the inline box-shadow on node roots', () => {
  const rule = SELECTION_CSS.split('.react-flow__node.selected > div')[1].split('}')[0]
  assert.match(rule, /box-shadow:[^;]*!important/)
  assert.ok(rule.includes(SELECTION_COLOR))
})

test('a refresh keeps the selected nodes selected', () => {
  const prev = [{ id: 'a', selected: true }, { id: 'b', selected: false }, { id: 'c' }]
  const next = [{ id: 'a' }, { id: 'b' }, { id: 'c' }]
  assert.deepStrictEqual(carrySelection(prev, next), [
    { id: 'a', selected: true }, { id: 'b' }, { id: 'c' },
  ])
})

test('a selected node the refresh removed does not come back', () => {
  assert.deepStrictEqual(carrySelection([{ id: 'gone', selected: true }], [{ id: 'a' }]), [{ id: 'a' }])
})

test('with nothing selected the snapshot passes through untouched', () => {
  const next = [{ id: 'a' }]
  assert.strictEqual(carrySelection([{ id: 'a' }], next), next)
})

// ── Which node kinds open a sidebar panel ───────────────────────────────────

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { SIDEBAR_NODE_TYPES, opensSidebarPanel } from './nodeSelection.js'

/** Kinds Sidebar.tsx has a type guard for (`node?.type === '...'`). */
function sidebarGuardKinds(): Set<string> {
  const text = readFileSync(join(process.cwd(), 'src', 'components', 'Sidebar', 'Sidebar.tsx'), 'utf8')
  return new Set([...text.matchAll(/node\?\.type === '(\w+)'/g)].map(m => m[1]))
}

test('every node kind with a Sidebar panel opens it on click, and no other', () => {
  const guards = sidebarGuardKinds()
  assert.ok(guards.size > 0, 'found no type guards in Sidebar.tsx; did the pattern change?')
  assert.deepStrictEqual([...SIDEBAR_NODE_TYPES].sort(), [...guards].sort())
})

test('a Merge node opens its panel (regression: it was missing from both lists)', () => {
  assert.strictEqual(opensSidebarPanel('mergeNode'), true)
})

test('an input node opens its default panel; output nodes and missing types open none', () => {
  assert.strictEqual(opensSidebarPanel('inputPortNode'), true)
  assert.strictEqual(opensSidebarPanel('outputPortNode'), false)
  assert.strictEqual(opensSidebarPanel(undefined), false)
  assert.strictEqual(opensSidebarPanel(null), false)
})
