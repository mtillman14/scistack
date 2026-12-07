/**
 * The authoring report as the Share / copy dialogs show it
 * (.claude/plan-library-fork-chain.md O24).
 */

import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  exportedLine,
  importLines,
  importQuestion,
  isLibraryName,
  reportLines,
  suggestCopyName,
  type AuthoringReport,
  type LibraryFileInfo,
} from './libraryReport.js'

const report: AuthoringReport = {
  action: 'copy',
  library: 'emg_bob',
  folder: '/p/libs/emg_bob',
  pipeline: null,
  source: 'emg_alice',
  files: ['pyproject.toml', 'src/emg_bob/steps.py'],
  functions: { 'emg_alice.filter_emg': 'emg_bob.filter_emg', 'emg_alice.envelope': 'emg_bob.envelope' },
  kept_labels: [],
  variables: [],
  parameters: [],
  path_inputs: [],
  dependencies: ['numpy'],
  derived_from: ['emg_alice'],
  step_values: [],
  carried: { 'emg_bob.filter_emg': 2 },
  not_carried: [{ function: 'emg_bob.envelope', reason: 'its code changed' }],
  warnings: [],
  install: 'pip install -e /p/libs/emg_bob',
}

test('every rename says whether its results carried or why not', () => {
  const lines = reportLines(report)
  assert.equal(lines[0], 'Copied as emg_bob (2 file(s) written) in /p/libs/emg_bob')
  assert.ok(lines.includes(
    'emg_alice.filter_emg → emg_bob.filter_emg — results carried (2 record(s), nothing re-run)'))
  assert.ok(lines.includes('emg_alice.envelope → emg_bob.envelope — needs a run: its code changed'))
  assert.ok(lines.includes('Depends on: numpy'))
})

test('an export says the project is unchanged and names functions as the library does', () => {
  const lines = reportLines({
    ...report, action: 'export', library: 'emg', folder: '/out/emg.scimodule', source: null,
    functions: { filter_emg: 'emg.filter_emg' }, carried: {}, not_carried: [], install: '',
  })
  assert.equal(lines[0], 'Packed as the library emg. This project is unchanged.')
  assert.ok(lines.includes('filter_emg → emg.filter_emg (its name in the library)'))
  assert.ok(!lines.some(l => l.includes('carried')))
})

test('copy names', () => {
  assert.equal(suggestCopyName('emg_alice'), 'emg_alice_mine')
  assert.equal(isLibraryName('emg_bob'), true)
  assert.equal(isLibraryName('emg-bob'), false)
  assert.equal(isLibraryName('1lib'), false)
})

test('export and import report lines', () => {
  assert.equal(
    exportedLine({ path: '/out/emg.scimodule', library: 'emg', version: '0.1.0', files: ['a', 'b'], bytes: 4096, sha256: 'x' }),
    'Saved emg 0.1.0 to /out/emg.scimodule (2 file(s), 4 KB)',
  )
  const info: LibraryFileInfo = {
    library: 'emg', version: '0.1.0', derived_from: ['lab_emg'], exported_at: '', files: 5,
    target: '/code/emg', exists: false, problem: null, in_scope: false,
  }
  const q = importQuestion(info, '/code')
  assert.match(q, /Import emg 0\.1\.0 \(copied from lab_emg\) into \/code\/emg\?/)
  assert.match(q, /\/code is not one of this project's code folders yet/)
  assert.match(q, /only import a library file you trust/)
  assert.doesNotMatch(importQuestion({ ...info, in_scope: true }, '/code'), /not one of/)
  assert.deepEqual(
    importLines({
      report: { folder: '/code/emg', library: 'emg', version: '0.1.0', files: ['a'] },
      used: true, added_to_modules: '/code', warnings: [],
    }),
    [
      'Imported emg into /code/emg (1 file(s))',
      "Added /code to the project's code folders",
      'The project uses it now: its pipelines are under Libraries, editable here.',
    ],
  )
})
