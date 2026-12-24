import { test } from 'node:test'
import assert from 'node:assert/strict'
import { pasteNote } from './pasteNote.js'

test('a paste with every input connected says nothing', () => {
  assert.equal(pasteNote(27, []), null)
})

test('inputs left for the user are counted and named once', () => {
  assert.equal(
    pasteNote(3, [{ source: 'runConfig' }, { source: 'runConfig' }]),
    'Pasted 3 nodes. 2 inputs still need a connection; they came from: runConfig.',
  )
})
