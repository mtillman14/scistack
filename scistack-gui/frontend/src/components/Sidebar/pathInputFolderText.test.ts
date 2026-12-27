import { test } from 'node:test'
import assert from 'node:assert/strict'
import { boxText, lockedLine, rootLine, type DataFolder } from './pathInputFolderText.js'

const base: DataFolder = {
  written: null, root: null, folder: null, missing: null, shared_with: [], editable: true,
}

test('data in the project folder is an empty box and names no root', () => {
  assert.equal(boxText(base), '')
  assert.equal(rootLine(base), null)
})

test('a folder in the project stays in the box as it is saved', () => {
  const f = { ...base, written: 'data' }
  assert.equal(boxText(f), 'data')
  assert.equal(rootLine(f), null)
})

test('a root shows its real folder, with the name underneath', () => {
  const f = { ...base, written: '{lab}', root: 'lab', folder: '/Volumes/lab' }
  assert.equal(boxText(f), '/Volumes/lab')
  assert.match(rootLine(f) ?? '', /^\{lab\}/)
})

test('a root without a folder here shows its name, so clearing the box is a change', () => {
  assert.equal(boxText({ ...base, written: '{lab}', root: 'lab', missing: 'x' }), '{lab}')
})

test('PathInputs declared in code are named when they stay behind', () => {
  assert.equal(lockedLine({ ok: true, moved: ['A'], locked: [] }), null)
  assert.match(lockedLine({ ok: true, moved: ['A'], locked: ['B'] }) ?? '', /B$/)
})
