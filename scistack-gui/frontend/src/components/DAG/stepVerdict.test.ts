import test from 'node:test'
import assert from 'node:assert/strict'
import { coverageParts, chipKind, chipTone, statesForReason, verdictTitle, type StepVerdict } from './stepVerdict.js'

function verdict(over: Partial<StepVerdict> = {}): StepVerdict {
  return {
    function_name: 'f', word: 'succeeded', glyph: '✅', label: 'Succeeded',
    status_line: '✅ Succeeded · 4 of 4 up to date', chip: '', new_chip: '', mixed_chip: '', mixed_variables: [], reasons: [],
    new: 0, warnings: 0, excluded: 0, not_selected: 0, counted: 4, present: 4, needs_running: false, ...over,
  }
}

test('no chip for a step that succeeded with nothing to say', () => {
  assert.equal(chipTone(verdict()), 'none')
  assert.equal(chipTone(undefined), 'none')
})

test('a failure or a missing input is a problem; not run or outdated is a warning', () => {
  const failed = verdict({ word: 'not_complete', chip: '✕ 3 failed', reasons: [{ kind: 'failed', count: 3, glyph: '✕', text: '✕ 3 failed' }] })
  assert.equal(chipTone(failed), 'problem')
  const stale = verdict({ word: 'not_complete', chip: '↑ inputs changed', reasons: [{ kind: 'inputs_changed', count: 2, glyph: '↑', text: '↑ inputs changed' }] })
  assert.equal(chipTone(stale), 'warning')
  const unplugged = verdict({ chip: '✂ input not connected', reasons: [{ kind: 'disconnected', count: null, glyph: '✂', text: '✂ input not connected' }] })
  assert.equal(chipTone(unplugged), 'problem')
})

test('warnings are amber, exclusions alone are informational', () => {
  assert.equal(chipTone(verdict({ word: 'succeeded_with_warnings', chip: '⚠ 2 warnings', warnings: 2 })), 'warning')
  assert.equal(chipTone(verdict({ chip: '⊘ 4 excluded', excluded: 4 })), 'info')
})

test('locations the step is not set to run are informational, and a click shows if they have data', () => {
  const v = verdict({ chip: '◌ 3 not selected', not_selected: 3 })
  assert.equal(chipTone(v), 'info')
  assert.equal(chipKind(v), 'not_selected')
  assert.deepEqual(statesForReason(chipKind(v)), ['not_run', 'missing_input', 'new'])
  assert.equal(chipKind({ ...v, excluded: 1 }), 'excluded')
  assert.equal(chipKind({ ...v, excluded: 1, warnings: 1 }), 'warning')
  const red = verdict({ not_selected: 3, reasons: [{ kind: 'not_run', count: 1, glyph: '○', text: '○ 1 not run' }] })
  assert.equal(chipKind(red), 'not_run')
})

test('the tooltip lists the status line once, then the reasons', () => {
  const v = verdict({ status_line: 'X', reasons: [{ kind: 'failed', count: 1, glyph: '✕', text: '✕ 1 failed' }], notes: ['n'] })
  assert.equal(verdictTitle(v), 'X\n✕ 1 failed\nn')
})

test('a reason opens the data view on the states that explain it', () => {
  assert.deepEqual(statesForReason('code_changed'), ['outdated'])
  assert.deepEqual(statesForReason('not_run'), ['not_run', 'new'])
  assert.deepEqual(statesForReason(undefined), [])
})

test('the coverage bar groups every state, and leaves excluded out', () => {
  const at = (state_counts: Record<string, number>) => coverageParts({ state_counts } as unknown as StepVerdict)
  assert.deepEqual(
    at({ present: 3, warning: 1, outdated: 2, failed: 1, missing: 1, missing_input: 1, new: 1, not_run: 1, excluded: 9 }),
    [{ tone: 'ok', count: 4 }, { tone: 'outdated', count: 2 }, { tone: 'failed', count: 1 }, { tone: 'absent', count: 4 }],
  )
  assert.deepEqual(at({ excluded: 2 }), [], 'nothing to count, no bar')
  assert.deepEqual(coverageParts(undefined), [])
})
