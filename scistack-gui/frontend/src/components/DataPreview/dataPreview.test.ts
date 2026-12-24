import test from 'node:test'
import assert from 'node:assert/strict'
import { cellText, columnSummary, columnTitle, needsLook, describeLoadedTypes, hasMixedTypes, type ColumnPreview } from './previewCells.js'

const column = (loaded_types: Record<string, number>): ColumnPreview => ({
  name: 'tone', stored_type: 'VARCHAR', loaded_types, non_null: 3, n_rows: 4, samples: [],
})

test('loaded types read as counts, and all-blank says so', () => {
  assert.equal(describeLoadedTypes({ str: 2, float: 1 }), 'str x2, float x1')
  assert.equal(describeLoadedTypes({}), 'none')
})

test('more than one loaded type is flagged', () => {
  assert.equal(hasMixedTypes(column({ str: 2, float: 1 })), true)
  assert.equal(hasMixedTypes(column({ str: 3 })), false)
})

test('a heading names its variable, and its column when there are several', () => {
  assert.equal(columnTitle('RawEMG', 'value'), 'RawEMG')
  assert.equal(columnTitle('RawEMG', 'RawEMG'), 'RawEMG', 'as the loader names a single value')
  assert.equal(columnTitle('GaitEvents', 'heel_strike'), 'GaitEvents.heel_strike')
})

test('what the removed summary table said is on the heading', () => {
  const c = { ...column({ str: 2, float: 1 }), cells: { nan_elements: 1, elements: 9, problems: 1, description: '1 NaN of 9' } }
  const text = columnSummary(c)
  for (const part of ['str x2, float x1', '3 of 4', '1 NaN of 9', 'not all one type', 'scidb nans']) {
    assert.ok(text.includes(part), part)
  }
  assert.equal(needsLook(c), true)
  assert.equal(needsLook(column({ str: 3 })), false)
})

test('a blank cell is empty, a zero is not', () => {
  assert.equal(cellText(null), '')
  assert.equal(cellText(0), '0')
})
