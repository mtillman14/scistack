import test from 'node:test'
import assert from 'node:assert/strict'
import {
  chainLine, chainsOfGraph, chainsOfOrders, connectRefusal, declarationOfGraph, drawsExactly, graphOfOrders,
  graphOfSchema, orderOfGraph, pathLine, pathsTo, savePlan,
  type KeyGraph, type StoredOrder,
} from './keyChainGraph.js'

const KEYS = ['subject', 'session', 'task', 'trial', 'cycle', 'group', 'joint', 'movement']
const WALK = ['subject', 'session', 'task', 'trial', 'cycle']
const ROM = ['subject', 'session', 'task', 'group', 'joint', 'movement']

const DEFAULT: StoredOrder = { name: 'default', scope: null, keys: KEYS }
const ORDERS: StoredOrder[] = [
  DEFAULT,
  { name: 'walking', scope: { task: ['6MWT', '10MWT'] }, keys: WALK },
  { name: 'rom', scope: { task: 'ROM' }, keys: ROM },
  { name: 'my preset', scope: null, keys: ['task', 'subject'] },
]

const edge = (g: KeyGraph, s: string, t: string) => g.edges.find(e => e.source === s && e.target === t)

test('two chains draw as one trunk that branches at task, one node per key', () => {
  const g = graphOfOrders(ORDERS)
  assert.deepEqual([...g.nodes].sort(), [...KEYS].sort())
  assert.equal(new Set(g.nodes).size, g.nodes.length, 'subject, session and task appear once')
  assert.deepEqual(edge(g, 'subject', 'session')?.when, {})
  assert.deepEqual(edge(g, 'session', 'task')?.when, {})
  assert.deepEqual(edge(g, 'task', 'trial')?.when, { task: ['6MWT', '10MWT'] })
  assert.deepEqual(edge(g, 'task', 'group')?.when, { task: ['ROM'] })
  assert.deepEqual(edge(g, 'group', 'joint')?.when, {})
  assert.equal(g.edges.length, 7)
})

test('the drawing reads back as the same chains', () => {
  const { chains, problems } = chainsOfGraph(graphOfOrders(ORDERS))
  assert.deepEqual(problems, [])
  assert.deepEqual(chains.map(chainLine).sort(), [
    'task = 6MWT, 10MWT: subject / session / task / trial / cycle',
    'task = ROM: subject / session / task / group / joint / movement',
  ])
  assert.ok(drawsExactly(ORDERS))
  assert.deepEqual(savePlan(ORDERS, chains), { set: [], remove: [] }, 'nothing changed, nothing written')
})

test('presets and the default are not chains', () => {
  assert.deepEqual(chainsOfOrders(ORDERS).map(c => c.name), ['walking', 'rom'])
})

test('with no scoped order the key list is drawn as one chain, and saving stores nothing', () => {
  const g = graphOfOrders([DEFAULT])
  assert.equal(g.edges.length, KEYS.length - 1)
  const { chains, problems } = chainsOfGraph(g)
  assert.deepEqual(chains, [])
  assert.deepEqual(problems, [])
})

// --- The whole schema on the canvas (plan-schema-canvas-first.md) ---------

const BRANCHES = [['brand', 'category', 'item'], ['brand', 'location', 'person']]
const BRANCHED: StoredOrder = { name: 'default', scope: null, keys: ['brand', 'category', 'item', 'location', 'person'] }

test('with no chain the declared branches are drawn, and read back as declared', () => {
  const g = graphOfSchema([BRANCHED], BRANCHES)
  assert.deepEqual(g.nodes, BRANCHED.keys)
  assert.equal(g.edges.length, 4, 'brand is one node with two ways out')
  assert.deepEqual(chainsOfGraph(g), { chains: [], problems: [], notes: [] }, 'a fork with no condition is the tree, not a problem')
  assert.deepEqual(declarationOfGraph(g), BRANCHES)
})

test('one branch is declared as a plain list', () => {
  assert.deepEqual(declarationOfGraph(graphOfSchema([DEFAULT], [KEYS])), KEYS)
})

test('with chains every key is still a node, and the declaration is the key list', () => {
  const extra: StoredOrder = { ...DEFAULT, keys: [...KEYS, 'unused'] }
  const g = graphOfSchema([extra, ...ORDERS.slice(1)], [extra.keys])
  assert.ok(g.nodes.includes('unused'))
  assert.equal(g.edges.some(e => e.source === 'unused' || e.target === 'unused'), false)
  const declared = declarationOfGraph(g) as string[]
  assert.deepEqual([...declared].sort(), [...extra.keys].sort())
  assert.ok(declared.indexOf('task') < declared.indexOf('trial') && declared.indexOf('task') < declared.indexOf('group'))
})

test('the order follows the drawing; where it says nothing, the listed order stays', () => {
  const g: KeyGraph = {
    nodes: ['subject', 'session', 'trial', 'visit'],
    edges: [
      { source: 'subject', target: 'visit', when: {} },
      { source: 'visit', target: 'session', when: {} },
      { source: 'session', target: 'trial', when: {} },
    ],
  }
  assert.deepEqual(orderOfGraph(g), ['subject', 'visit', 'session', 'trial'], 'a new key drawn between two used ones')
  assert.deepEqual(orderOfGraph({ nodes: ['b', 'a'], edges: [] }), ['b', 'a'])
})

test('a key with no connection is declared as its own branch', () => {
  const g: KeyGraph = { nodes: ['a', 'b', 'c'], edges: [{ source: 'a', target: 'b', when: {} }] }
  assert.deepEqual(declarationOfGraph(g), [['a', 'b'], ['c']])
})

test('the path to a selected key runs from the origin, with the conditions met', () => {
  const g = graphOfOrders(ORDERS)
  assert.deepEqual(pathsTo(g, 'joint').map(pathLine), ['subject → session → task → group → joint   (task = ROM)'])
  assert.deepEqual(pathsTo(g, 'task').map(pathLine), ['subject → session → task'])
  assert.deepEqual(pathsTo(g, 'subject').map(pathLine), ['subject'])
  assert.deepEqual(pathsTo(g, 'nothing'), [])
})

test('a key two branches reach has one path per branch', () => {
  const g: KeyGraph = {
    nodes: ['task', 'speed', 'trial'],
    edges: [
      { source: 'task', target: 'speed', when: { task: ['10MWT'] } },
      { source: 'task', target: 'trial', when: { task: ['6MWT'] } },
      { source: 'speed', target: 'trial', when: {} },
    ],
  }
  assert.deepEqual(pathsTo(g, 'trial').map(pathLine).sort(), [
    'task → speed → trial   (task = 10MWT)',
    'task → trial   (task = 6MWT)',
  ])
})

test('a branch with no condition is a problem that names the edge', () => {
  const g = graphOfOrders(ORDERS)
  const cut = { ...g, edges: g.edges.map(e => (e.target === 'group' ? { ...e, when: {} } : e)) }
  const { problems } = chainsOfGraph(cut)
  assert.ok(problems.some(p => p.startsWith('task → group: task branches here')), problems.join('\n'))
})

test('two chains for the same values are refused', () => {
  const g = graphOfOrders(ORDERS)
  const same = { ...g, edges: g.edges.map(e => (e.target === 'trial' ? { ...e, when: { task: ['ROM'] } } : e)) }
  assert.ok(chainsOfGraph(same).problems.some(p => p.startsWith('Two chains are for task = ROM')))
})

test('a key not connected is in no chain, and that is said', () => {
  const g = graphOfOrders(ORDERS)
  const { notes, problems } = chainsOfGraph({ ...g, nodes: [...g.nodes, 'side'] })
  assert.deepEqual(problems, [])
  assert.ok(notes.some(n => n.includes('side')))
})

test('a connection that loops, repeats or joins a key to itself is refused', () => {
  const g = graphOfOrders(ORDERS)
  assert.match(connectRefusal(g, 'cycle', 'subject') ?? '', /cannot loop/)
  assert.match(connectRefusal(g, 'task', 'trial') ?? '', /already drawn/)
  assert.match(connectRefusal(g, 'task', 'task') ?? '', /cannot follow itself/)
  assert.equal(connectRefusal(g, 'cycle', 'movement'), null, 'two chains may end in one key')
})

test('saving writes a new chain, rewrites a changed one and deletes one no longer drawn', () => {
  const drawn = [
    { name: '', scope: { task: ['ROM'] }, keys: ['subject', 'session', 'task', 'joint'] },
    { name: '', scope: { task: ['Balance'] }, keys: ['subject', 'task', 'trial'] },
  ]
  assert.deepEqual(savePlan(ORDERS, drawn), {
    remove: ['walking'],
    set: [
      { name: 'rom', keys: ['subject', 'session', 'task', 'joint'], scope: { task: 'ROM' } },
      { name: 'task=Balance', keys: ['subject', 'task', 'trial'], scope: { task: 'Balance' } },
    ],
  })
})

test('a new chain whose name is taken gets a numbered one', () => {
  const orders: StoredOrder[] = [DEFAULT, { name: 'task=ROM', scope: null, keys: ['task'] }]
  const plan = savePlan(orders, [{ name: '', scope: { task: ['ROM'] }, keys: ROM }])
  assert.equal(plan.set[0].name, 'task=ROM (2)')
})

test('orders the canvas cannot draw exactly are reported', () => {
  // Both chains pass task -> trial; only one conditions it.
  const orders: StoredOrder[] = [
    DEFAULT,
    { name: 'a', scope: { task: '6MWT' }, keys: ['task', 'trial', 'cycle'] },
    { name: 'b', scope: { session: 'E01' }, keys: ['session', 'task', 'trial', 'group'] },
  ]
  assert.equal(drawsExactly(orders), false)
})
