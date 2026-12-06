/**
 * Tests for portDefaults — run with `npm test` in frontend/.
 */

import { test } from 'node:test'
import * as assert from 'node:assert'
import {
  defaultEditText,
  defaultsInUseLines,
  feedingText,
  formatDefault,
  inputHandleTitle,
  parseDefaultText,
} from './portDefaults.js'

test('typed text parses as JSON, Python constants, else text', () => {
  assert.deepStrictEqual(parseDefaultText('2000'), { value: 2000 })
  assert.deepStrictEqual(parseDefaultText(' [1, 2] '), { value: [1, 2] })
  assert.deepStrictEqual(parseDefaultText('{"fs": 2000}'), { value: { fs: 2000 } })
  assert.deepStrictEqual(parseDefaultText('True'), { value: true })
  assert.deepStrictEqual(parseDefaultText('None'), { value: null })
  assert.deepStrictEqual(parseDefaultText('hello'), { value: 'hello' })
  assert.deepStrictEqual(parseDefaultText('"42"'), { value: '42' })
  assert.strictEqual(parseDefaultText('   '), undefined)
})

test('the edit text round-trips through the parser', () => {
  for (const value of [2000, 1.5, 'hello', '42', 'True', true, null, [1, 'a'], { fs: 2000 }]) {
    assert.deepStrictEqual(parseDefaultText(defaultEditText(value)), { value }, String(value))
  }
})

test('formatting is short and Python-spelled for constants', () => {
  assert.strictEqual(formatDefault(null), 'None')
  assert.strictEqual(formatDefault(false), 'False')
  assert.strictEqual(formatDefault('x'), '"x"')
  assert.strictEqual(formatDefault('a'.repeat(100), 10).length, 10)
})

test('a handle says whether its default is used', () => {
  const data = { port_defaults: { fs: 2000, gain: 2 }, defaults_in_use: ['fs'] }
  assert.match(inputHandleTitle('fs', data), /fs = 2000.*nothing is connected/)
  assert.match(inputHandleTitle('gain', data), /connected, so its default 2 is not used/)
  assert.strictEqual(inputHandleTitle('signal', data), 'signal')
  assert.strictEqual(inputHandleTitle('fs', {}), 'fs')
})

test('only defaults in use get a line', () => {
  assert.deepStrictEqual(
    defaultsInUseLines({ port_defaults: { fs: 2000, gain: 2 }, defaults_in_use: ['fs'] }),
    ['fs = 2000'],
  )
  assert.deepStrictEqual(defaultsInUseLines({}), [])
})

test('feeding sentences', () => {
  assert.match(feedingText({ source: 'connected', from: ['low_hz'] }), /Connected: low_hz/)
  assert.match(feedingText({ source: 'default', port: 'x', own: true }), /this default is used/)
  assert.match(feedingText({ source: 'default', port: 'p', own: false }), /outer submodule's default \(p\)/)
  assert.match(feedingText({ source: 'open' }), /cannot run/)
})
