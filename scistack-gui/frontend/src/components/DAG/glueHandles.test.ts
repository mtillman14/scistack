import test from 'node:test'
import assert from 'node:assert/strict'
import { extraInputsNote, glueHandles } from './glueHandles.js'

test('the first parameter is piped, the rest are extra inputs', () => {
  const handles = glueHandles({ emg: 'RawEMG', offset: '' })
  assert.deepEqual(handles.map(h => [h.id, h.piped]), [['in__emg', true], ['in__offset', false]])
  assert.match(handles[0].title, /piped input/)
  assert.match(handles[1].title, /extra input/)
})

test('a one-parameter glue keeps its plain title', () => {
  const [h] = glueHandles({ emg: 'RawEMG' })
  assert.equal(h.title, 'emg: RawEMG')
  assert.equal(h.piped, true)
})

test('handle ids keep the function-node prefix the resolver parses', () => {
  assert.deepEqual(glueHandles({ a: '', b: '' }).map(h => h.id), ['in__a', 'in__b'])
})

test('the extra-inputs note counts every parameter after the first', () => {
  assert.equal(extraInputsNote({ a: '' }), '')
  assert.equal(extraInputsNote({ a: '', b: '' }), '+1 extra input')
  assert.equal(extraInputsNote({ a: '', b: '', c: '' }), '+2 extra inputs')
  assert.equal(extraInputsNote({}), '')
})
