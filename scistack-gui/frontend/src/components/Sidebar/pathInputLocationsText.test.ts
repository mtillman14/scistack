import { test } from 'node:test'
import assert from 'node:assert/strict'
import { locationsSummary } from './pathInputLocationsText.js'

const sts = {
  keys: ['subject', 'session', 'task'], rows: [['PLT003', 'E01', 'STS']], total: 1, files: 1, files_inside: 1,
  from_tab: { task: ['STS'] }, not_in_path: ['trial'],
}

test('says what each key comes from', () => {
  assert.deepEqual(locationsSummary(sts), [
    '1 file → 1 location',
    'From this tab, not the path: task = STS',
    'Not in the path, so left blank: trial',
  ])
})

test('no file, and files outside the tab, are said', () => {
  assert.deepEqual(locationsSummary({ ...sts, files: 0, files_inside: 0, total: 0, rows: [] }), ['No file matches this path.'])
  const lines = locationsSummary({ ...sts, files: 15, files_inside: 1 })
  assert.deepEqual(lines.slice(0, 2), [
    '1 file → 1 location', "14 more files found, outside this tab's Within: not read here",
  ])
})
