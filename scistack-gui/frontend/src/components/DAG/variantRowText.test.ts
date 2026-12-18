/**
 * Tests for variantRowText — run with `npm test` in frontend/.
 *
 * Before 2026-12-16 a chip printed constants only, so two variants differing
 * in `distribute` both read "sheet_name=ROM".
 */

import { test } from 'node:test'
import * as assert from 'node:assert'
import { historyRowText, variantRowText } from './variantRowText.js'

test('a distinguishing run option follows the constants', () => {
  assert.strictEqual(
    variantRowText({ constants: { sheet_name: 'ROM' }, distinguishing_options: 'distribute=group' }),
    'sheet_name=ROM, distribute=group',
  )
})

test('nothing to add: constants only', () => {
  assert.strictEqual(
    variantRowText({ constants: { sheet_name: 'ROM' }, distinguishing_options: '' }),
    'sheet_name=ROM',
  )
  // A synthesized "not run" row carries no options at all.
  assert.strictEqual(variantRowText({ constants: { a: 1, b: 2 } }), 'a=1, b=2')
})

// 2026-12-17: "Show history" lists the runs whose data is gone. They read as
// the chip they used to be, with the run's options in full, marked history.
test('a history row is the old chip, marked history', () => {
  assert.strictEqual(
    historyRowText({ constants: { sheet_name: 'ROM' }, run_options: 'distribute=group' }),
    'sheet_name=ROM, distribute=group (history)',
  )
  assert.strictEqual(historyRowText({ constants: { sheet_name: 'ROM' } }), 'sheet_name=ROM (history)')
})

test('a history row with nothing to name still says history', () => {
  assert.strictEqual(historyRowText({ constants: {}, run_options: null }), 'history')
  assert.strictEqual(historyRowText({}), 'history')
})
