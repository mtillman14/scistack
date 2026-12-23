import test from 'node:test'
import assert from 'node:assert/strict'
import { columnChipTitle, filterGone } from './columnChipTitle.js'

test('a chip the last run used names the argument and its columns', () => {
  assert.equal(
    columnChipTitle('data', 'Age, Sex', undefined),
    "'data' is restricted to Age, Sex. Change it in the function node’s Inputs section in the sidebar.",
  )
})

test('a chip the last run ignored says why, with the argument and columns', () => {
  assert.equal(
    columnChipTitle('data', 'Age', { reason: 'never_run' }),
    "'data' is set to Age here, but the last run has not happened yet. See the Inputs section.",
  )
  assert.match(columnChipTitle('data', 'Age', { reason: 'script_run' }), /came from a script/)
  assert.match(columnChipTitle('data', 'Age', { reason: 'older_run' }), /ran before this selection/)
})

test('no tooltip ever has an empty name or column list (the 2026-09-19 regression)', () => {
  for (const unused of [undefined, { reason: 'never_run' }]) {
    const title = columnChipTitle('data', 'Age', unused)
    assert.ok(!title.includes("''"), title)
    assert.ok(!title.includes('  '), title)
  }
})

test('an input whose filter was removed says what its results still are', () => {
  const unused = { reason: 'changed_since', stated: null, recorded: { columns: [], iterate: false, keep: { side: 'L' } } }
  assert.equal(filterGone(unused), true)
  assert.equal(
    columnChipTitle('data', 'filter removed', unused),
    "'data' has no filter now, but the last run kept only side = L. Run again to use all of it.",
  )
  assert.equal(filterGone({ ...unused, stated: { columns: ['a'], iterate: false } }), false)
  assert.equal(filterGone(undefined), false)
})
