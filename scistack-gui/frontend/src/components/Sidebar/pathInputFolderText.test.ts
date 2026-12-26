import { test } from 'node:test'
import assert from 'node:assert/strict'
import { folderLine, lockedLine, rootLine, type DataFolder } from './pathInputFolderText.js'

const base: DataFolder = {
  written: null, root: null, folder: null, missing: null, shared_with: [], editable: true,
}

test('data in the project folder says so and names no root', () => {
  assert.equal(folderLine(base), 'In the project folder')
  assert.equal(rootLine(base), null)
})

test('a root shows its real folder, with the name underneath', () => {
  const f = { ...base, written: '{lab}', root: 'lab', folder: '/Volumes/lab' }
  assert.equal(folderLine(f), '/Volumes/lab')
  assert.match(rootLine(f) ?? '', /^\{lab\}/)
})

test('a root without a folder here is not shown as a path', () => {
  assert.equal(folderLine({ ...base, written: '{lab}', root: 'lab', missing: 'x' }), 'Not set on this computer')
})

test('PathInputs declared in code are named when they stay behind', () => {
  assert.equal(lockedLine({ ok: true, moved: ['A'], locked: [] }), null)
  assert.match(lockedLine({ ok: true, moved: ['A'], locked: ['B'] }) ?? '', /B$/)
})
