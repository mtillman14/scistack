import assert from 'node:assert';
import { test } from 'node:test';

import { findInside, madeInside, standingText, stepsOf, submoduleOf, type InsideStep, type InsideSubmodule } from './submodule.js';

const step = (ref: string, outputs: string[], more: Partial<InsideStep> = {}): InsideStep => ({
  kind: 'step', ref, label: ref, title: ref, state: 'green', needs_running: false, glyph: '✓',
  standing: [{ state: 'present', text: '2 of 2 up to date' }], waits_on: [], judged_as: { function_name: ref, outputs }, ...more,
});
const inner: InsideSubmodule = {
  kind: 'submodule', ref: 'use_in', pipeline_id: 'p_in', label: 'inner', title: 'inner', state: 'red',
  inside: [step('filter', ['Filt']), step('rename', ['Named'])], output_variables: ['Named'], group: null,
  why: { text: 'filter: ✕ 2 failed', ref: 'filter', more: 1 },
};
const node = (id: string) => ({
  id, type: 'pipelineNode',
  data: { label: 'outer', child_pipeline_id: 'p_out', run_state: 'red', outputs: ['port'], output_variables: ['Seg'], inside: [inner, step('split', ['Seg'])], group: null, why: null },
});
const nodes = [{ id: 'fn', type: 'functionNode', data: { label: 'fn' } }, node('use_1'), node('use_2')];

test('a step two submodules down is found with the way back to it', () => {
  const found = findInside(nodes, 'filter')!;
  assert.deepStrictEqual([found.entry.ref, ...found.around.map(s => s.ref)], ['filter', 'use_1', 'use_in']);
  assert.strictEqual(findInside(nodes, 'fn'), null);
});

test('a submodule placed twice keeps the placement it was opened from', () => {
  assert.strictEqual(findInside(nodes, 'filter', 'use_2')!.around[0].ref, 'use_2');
  assert.strictEqual(findInside(nodes, 'filter', 'gone')!.around[0].ref, 'use_1');
});

test('the arrows walk every step, the nested ones where they lie', () => {
  assert.deepStrictEqual(stepsOf(submoduleOf(nodes[1])!).map(s => s.ref), ['filter', 'rename', 'split']);
});

test('an input leads to the step inside that writes it', () => {
  const outer = submoduleOf(nodes[1])!;
  const at = (v: string) => {
    const s = madeInside([outer, inner], v);
    return s?.kind === 'step' ? s.node.id : null;
  };
  assert.deepStrictEqual([at('Filt'), at('Seg'), at('Raw')], ['filter', 'split', null]);
});

test('a line says what a red step waits on, and how many more there are', () => {
  assert.strictEqual(standingText(step('a', [], { waits_on: ['Raw'] })), '2 of 2 up to date · waits on Raw');
  assert.strictEqual(standingText(inner), 'filter: ✕ 2 failed (+1 more)');
  assert.strictEqual(standingText({ ...inner, why: null }), 'nothing to run');
});
