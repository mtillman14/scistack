/**
 * Tests for pipelineTreeCore — run with `npm test` in frontend/.
 * Pins: steps come in pipeline order; a row says scidb's verdict words; the
 * outputs carry their outdated variants; exclusions read key=value (scope).
 */

import { test } from 'node:test';
import * as assert from 'node:assert';
import { exclusionRows, inputSource, pathThrough, stepRows, stepsInOrder, type GraphPayload } from './pipelineTreeCore.js';

const graph: GraphPayload = {
  nodes: [
    { id: 'fn__b', type: 'functionNode', data: { label: 'b_rms', output_types: ['RMS'] } },
    { id: 'fn__a', type: 'functionNode', data: {
      label: 'z_filter', output_types: ['Filt'],
      verdict: {
        word: 'not_complete', glyph: '✕', label: 'Not complete', status_line: '✕ Not complete · ✕ 3 failed',
        chip: '✕ 3 failed', new_chip: '＋2 new', reasons: [{ kind: 'failed', count: 3, text: '✕ 3 failed' }],
        needs_running: true,
      },
    } },
    { id: 'var__Raw', type: 'variableNode', data: { label: 'Raw' } },
    { id: 'var__Filt', type: 'variableNode', data: { label: 'Filt', total_records: 10, outdated_variants: 2 } },
    { id: 'var__RMS', type: 'variableNode', data: { label: 'RMS' } },
  ],
  edges: [
    { source: 'var__Raw', target: 'fn__a' },
    { source: 'fn__a', target: 'var__Filt' },
    { source: 'var__Filt', target: 'fn__b' },
    { source: 'fn__b', target: 'var__RMS' },
  ],
  exclusions: [{ keys: { subject: 'S01' }, reason: 'withdrew', changed_at: '2026-11-20T10:11:12', variable: 'Raw' }],
};

test('steps follow the pipeline, not the alphabet', () => {
  assert.deepStrictEqual(stepsInOrder(graph).map(n => n.data.label), ['z_filter', 'b_rms']);
});

const chain = (...middle: { id: string; type: string }[]): GraphPayload => {
  const ids = ['fn__z', ...middle.map(m => m.id), 'fn__a'];
  return {
    nodes: [
      { id: 'fn__a', type: 'functionNode', data: { label: 'a_last' } },
      { id: 'fn__z', type: 'functionNode', data: { label: 'z_first' } },
      ...middle.map(m => ({ ...m, data: { label: m.id } })),
    ],
    edges: ids.slice(1).map((target, i) => ({ source: ids[i], target })),
  };
};

test('order follows glue, merge and submodule nodes', () => {
  for (const type of ['glueNode', 'mergeNode', 'pipelineNode']) {
    const g = chain({ id: 'V', type: 'variableNode' }, { id: 'mid', type }, { id: 'W', type: 'variableNode' });
    assert.deepStrictEqual(stepsInOrder(g).map(n => n.data.label), ['z_first', 'a_last'], type);
  }
});

test('a loop still lists every step once', () => {
  const g = chain({ id: 'V', type: 'variableNode' });
  g.edges!.push({ source: 'fn__a', target: 'fn__z' });
  assert.strictEqual(stepsInOrder(g).length, 2);
});

/** Steps joined by a variable each: ['a>b', ...]. Rows are given by *y*. */
const wired = (links: string[], y: Record<string, number> = {}): GraphPayload => {
  const names = [...new Set(links.flatMap(l => l.split('>')))].sort();
  return {
    nodes: [
      ...names.map(n => ({ id: n, type: 'functionNode', position: { x: 0, y: y[n] ?? 0 }, data: { label: n } })),
      ...links.map(l => ({ id: l, type: 'variableNode', data: { label: l } })),
    ],
    edges: links.flatMap(l => {
      const [from, to] = l.split('>');
      return [{ source: from, target: l }, { source: l, target: to }];
    }),
  };
};
const names = (ns: { data: { label?: string } }[]) => ns.map(n => n.data.label).join(' ');

test('one branch is finished before the next one starts', () => {
  // Regression 2026-12-23: ready steps were taken by name, so the arrows
  // hopped between branches: a b c d, for a>d and b>c.
  assert.strictEqual(names(stepsInOrder(wired(['a>d', 'b>c'], { a: 0, d: 0, b: 1, c: 1 }))), 'a d b c');
});

test('what comes after a loop stays after it', () => {
  // Regression 2026-12-23: past a loop the order was by name.
  const g = wired(['x>y', 'y>x', 'y>b', 'b>a']);
  const order = names(stepsInOrder(g));
  assert.ok(order.endsWith('b a'), order);
});

test('the path through a step is what leads to it and what it leads to', () => {
  const g = wired(['A>B', 'A>C', 'B>D', 'C>D', 'E>F'], { B: 0, C: 1 });
  assert.strictEqual(names(pathThrough(g, 'B')), 'A B D');
  assert.strictEqual(names(pathThrough(g, 'D')), 'A B C D');
  assert.strictEqual(names(pathThrough(g, 'A')), 'A B C D');
  assert.strictEqual(names(pathThrough(g, 'E')), 'E F');
});

test('an input leads to the step that made it, through glue and merge', () => {
  const g = chain({ id: 'V', type: 'variableNode' }, { id: 'g', type: 'glueNode' }, { id: 'm', type: 'mergeNode' });
  const from = inputSource(g, 'fn__a', 'V');
  assert.strictEqual(from.kind === 'step' && from.node.id, 'fn__z');
});

test('an input no step here made says where it comes from', () => {
  const text = (g: GraphPayload, v: string) => {
    const s = inputSource(g, 'fn__a', v);
    return s.kind === 'elsewhere' ? s.text : 'a step';
  };
  const inside = chain({ id: 'sub', type: 'pipelineNode' }, { id: 'W', type: 'variableNode' });
  const sub = inputSource(inside, 'fn__a', 'W');
  assert.strictEqual(sub.kind === 'submodule' && sub.node.id, 'sub');
  // Fed by the submodule's port, with no variable drawn between.
  const direct = inputSource({
    nodes: [
      { id: 'fn__a', type: 'functionNode', data: { label: 'a' } },
      { id: 'sub', type: 'pipelineNode', data: { label: 'sub', output_variables: ['W'] } },
    ],
    edges: [{ source: 'sub', target: 'fn__a' }],
  }, 'fn__a', 'W');
  assert.strictEqual(direct.kind === 'submodule' && direct.node.id, 'sub');
  const port: GraphPayload = {
    nodes: [
      { id: 'fn__a', type: 'functionNode', data: { label: 'a' } },
      { id: 'V', type: 'variableNode', data: { label: 'V' } },
      { id: 'p', type: 'inputPortNode', data: { label: 'emg' } },
    ],
    edges: [{ source: 'p', target: 'V' }, { source: 'V', target: 'fn__a' }],
  };
  assert.match(text(port, 'V'), /input port emg/);
  assert.match(text({ ...port, edges: [port.edges![1]] }, 'V'), /saved by hand/);
});

test('a row carries the verdict words and the new chip', () => {
  const [first, second] = stepRows(graph);
  assert.strictEqual(first.description, '✕ Not complete — ✕ 3 failed · ＋2 new');
  assert.deepStrictEqual(first.reasons, [{ kind: 'failed', text: '✕ 3 failed' }]);
  assert.deepStrictEqual(first.outputs, [{ variable: 'Filt', description: '10 record(s) · 2 outdated variant(s)' }]);
  assert.strictEqual(second.description, 'no verdict yet');
});

test('exclusions read key=value with their scope and time', () => {
  assert.deepStrictEqual(exclusionRows(graph), [
    { label: 'subject=S01 (Raw)', description: 'withdrew · 2026-11-20 10:11' },
  ]);
});
