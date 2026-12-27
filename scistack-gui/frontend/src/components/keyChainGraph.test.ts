import test from 'node:test'
import assert from 'node:assert/strict'
import {
  connect, declarationOfGraph, drawsLanes, graphOfSchema, laneLabel, laneLabels, lanesOfGraph, lanesOfOrders,
  lanesThrough, orderOfGraph, pathTo, removeNode, savePlan, valuesFor, valuesOf,
  type KeyGraph, type Lane, type StoredOrder,
} from './keyChainGraph.js'

const TOP = ['subject', 'session', 'task']
const KEYS = [...TOP, 'trial', 'cycle', 'group', 'joint', 'movement', 'grip_pinch_side', 'minute', 'func_movement', 'repetition']
const DEFAULT: StoredOrder = { name: 'default', scope: null, keys: KEYS }
/** The user's stored lanes of 2026-12-27, which the old canvas refused. */
const REAL: StoredOrder[] = [
  DEFAULT,
  { name: 'task=6MWT, 10MWT', scope: { task: ['6MWT', '10MWT'] }, keys: [...TOP, 'trial', 'cycle'] },
  { name: 'task=Grip, Pinch', scope: { task: ['Grip', 'Pinch'] }, keys: [...TOP, 'grip_pinch_side'] },
  { name: 'task=6MWT', scope: { task: '6MWT' }, keys: [...TOP, 'minute'] },
  { name: 'task=ROM, MMT', scope: { task: ['ROM', 'MMT'] }, keys: [...TOP, 'group', 'joint', 'movement'] },
  { name: 'task=functional_bilateral', scope: { task: 'functional_bilateral' }, keys: [...TOP, 'group', 'func_movement', 'repetition'] },
  { name: 'my preset', scope: null, keys: ['task', 'subject'] },
]
const A = [...TOP, 'group', 'joint', 'movement']
const B = [...TOP, 'group', 'movement']
const WAITING: StoredOrder[] = [
  { ...DEFAULT, keys: A },
  { name: 'a', scope: { task: [] }, keys: A },
  { name: 'b', scope: { task: [] }, keys: B },
]
const nothing = { set: [], remove: [] }
const bare = (lanes: Lane[]) => lanes.map(l => ({ keys: l.keys, scope: l.scope }))
const at = (g: KeyGraph, ...keys: string[]) => keys.join(' / ')
const ok = (e: ReturnType<typeof connect>) => { assert.ok('graph' in e, 'refusal' in e ? e.refusal : ''); return e }

/** Stored → drawn → read back → what a save would write. */
function roundTrip(orders: StoredOrder[]) {
  const g = graphOfSchema(orders, [])
  const read = lanesOfGraph(g, 'task')
  return { g, ...read, plan: savePlan(orders, read.lanes) }
}

test("the user's stored lanes draw with no problem and a save writes nothing", () => {
  const { g, lanes, problems, plan } = roundTrip(REAL)
  assert.deepEqual(problems, [])
  assert.deepEqual(bare(lanes), bare(lanesOfOrders(REAL)))
  assert.deepEqual(plan, nothing)
  assert.equal(g.nodes.filter(n => n.key === 'group').length, 1, 'shared until the lanes split')
})

test('two lanes with no task: the shared key is drawn twice, and nothing is asked', () => {
  const { g, lanes, problems, plan } = roundTrip(WAITING)
  assert.deepEqual(problems, [])
  assert.equal(g.nodes.filter(n => n.key === 'movement').length, 2)
  assert.equal(g.nodes.filter(n => n.key === 'group').length, 1)
  assert.deepEqual(lanes.map(l => l.scope), [{ task: [] }, { task: [] }])
  assert.deepEqual(plan, nothing)
  assert.equal(laneLabel(lanes[0].scope, 'task'), 'no task yet')
})

test("a lane's label is on the way into the first key only it uses", () => {
  const g = graphOfSchema(REAL, [])
  const labels = laneLabels(g)
  assert.equal(labels[at(g, ...TOP, 'group', 'joint')], at(g, ...A))
  assert.equal(labels[at(g, ...TOP, 'trial')], at(g, ...TOP, 'trial', 'cycle'))
  assert.equal(labels[at(g, ...TOP, 'group')], undefined, 'shared')
  assert.equal(Object.keys(labels).length, 5)
})

test('a lane that is the start of another has an end of its own', () => {
  const orders: StoredOrder[] = [
    DEFAULT,
    { name: 'short', scope: { task: 'STS' }, keys: [...TOP, 'trial'] },
    { name: 'long', scope: { task: '6MWT' }, keys: [...TOP, 'trial', 'cycle'] },
  ]
  const { lanes, problems, plan } = roundTrip(orders)
  assert.deepEqual(problems, [])
  assert.deepEqual(bare(lanes), bare(lanesOfOrders(orders)))
  assert.deepEqual(plan, nothing)
})

test('two stored lanes with the same keys are one drawn lane, and opening changes nothing', () => {
  const orders: StoredOrder[] = [DEFAULT, { name: 'r', scope: { task: 'ROM' }, keys: A }, { name: 'm', scope: { task: 'MMT' }, keys: A }]
  const { lanes, problems, plan } = roundTrip(orders)
  assert.deepEqual(problems, [])
  assert.deepEqual(lanes.map(l => l.scope), [{ task: ['ROM', 'MMT'] }])
  assert.deepEqual(plan, nothing)
})

test('connecting to a key that already follows another draws a copy of it', () => {
  const g = graphOfSchema([{ ...DEFAULT, keys: A }], [])
  const e = ok(connect(g, at(g, ...TOP, 'group'), at(g, ...A), 'copy1'))
  assert.equal(e.copied, true)
  assert.deepEqual(pathTo(e.graph, 'copy1'), B)
  assert.deepEqual(lanesOfGraph(e.graph, 'task').lanes.map(l => l.keys), [A, B])
  const plan = savePlan([{ ...DEFAULT, keys: A }], lanesOfGraph(e.graph, 'task').lanes)
  assert.deepEqual(plan.set.map(s => s.scope), [{ task: [] }, { task: [] }], 'saved with no task')
})

test('a connection that repeats, loops or names a key twice in a lane is refused', () => {
  const g = graphOfSchema(WAITING, [])
  const no = (s: string, t: string) => { const e = connect(g, s, t, 'x'); return 'refusal' in e ? e.refusal : '' }
  assert.match(no(at(g, ...TOP), at(g, ...TOP, 'group')), /already drawn/)
  assert.match(no(at(g, ...A), 'subject'), /already in this lane/)
  assert.match(no('subject', 'subject'), /cannot follow itself/)
  assert.match(no(at(g, ...B), at(g, ...TOP, 'group')), /already in this lane/)
})

test('a lane can end where another goes on: add the key again and connect it', () => {
  const g = graphOfSchema([DEFAULT, { name: 'w', scope: { task: ['6MWT'] }, keys: [...TOP, 'trial', 'cycle'] }], [])
  const more: KeyGraph = { nodes: [...g.nodes, { id: 'copy', key: 'trial' }], edges: g.edges }
  const { lanes, problems } = lanesOfGraph(ok(connect(more, at(g, ...TOP), 'copy', 'x')).graph, 'task')
  assert.deepEqual(problems, [])
  assert.deepEqual(bare(lanes), [
    { keys: [...TOP, 'trial', 'cycle'], scope: { task: ['6MWT'] } },
    { keys: [...TOP, 'trial'], scope: { task: [] } },
  ])
})

test('another label key shows only its own values', () => {
  assert.deepEqual(valuesFor({ task: ['ROM'], session: ['E01'] }, 'session'), { session: ['E01'] })
  assert.equal(valuesFor({ task: ['ROM'] }, 'session'), undefined)
})

test('a loose key is connected, not copied', () => {
  const g: KeyGraph = { nodes: [{ id: 'a', key: 'a' }, { id: 'b', key: 'b' }], edges: [] }
  const e = ok(connect(g, 'a', 'b', 'x'))
  assert.equal(e.copied, false)
  assert.deepEqual(e.graph.edges, [{ source: 'a', target: 'b' }])
})

test('taking a key out of a lane joins what was around it and keeps the values', () => {
  const g = graphOfSchema(REAL, [])
  const mid = removeNode(g, at(g, ...TOP, 'group', 'joint'))
  assert.deepEqual(pathTo(mid, at(g, ...A)), B)
  const end = removeNode(g, at(g, ...A))
  assert.deepEqual(valuesOf(end, at(g, ...TOP, 'group', 'joint')), { task: ['ROM', 'MMT'] })
})

test('a lane keeps its values when a key is added at its end', () => {
  const g = graphOfSchema(REAL, [])
  const more: KeyGraph = { nodes: [...g.nodes, { id: 'new', key: 'attempt' }], edges: g.edges }
  const longer = ok(connect(more, at(g, ...A), 'new', 'x')).graph
  assert.deepEqual(valuesOf(longer, 'new'), { task: ['ROM', 'MMT'] })
  assert.deepEqual(lanesThrough(longer, at(g, ...TOP, 'group', 'joint')), ['new'])
})

test('two lanes with the same keys are refused', () => {
  const g = graphOfSchema(WAITING, [])
  const same = removeNode(g, at(g, ...TOP, 'group', 'joint'))
  assert.deepEqual(lanesOfGraph(same, 'task').problems, [`Two lanes are the same: ${B.join(' / ')}.`])
})

test('a save pairs lanes by their keys', () => {
  const drawn: Lane[] = [
    { name: '', keys: A, scope: { task: ['ROM'] } },
    { name: '', keys: [...TOP, 'trial'], scope: { task: [] } },
  ]
  assert.deepEqual(savePlan(WAITING, drawn), {
    remove: ['b'],
    set: [
      { name: 'a', keys: A, scope: { task: 'ROM' } },
      { name: 'subject / session / task / trial', keys: [...TOP, 'trial'], scope: { task: [] } },
    ],
  })
})

// --- No label key: the key list and its branches ---------------------------

const BRANCHES = [['brand', 'category', 'item'], ['brand', 'location', 'person']]
const BRANCHED: StoredOrder = { name: 'default', scope: null, keys: ['brand', 'category', 'item', 'location', 'person'] }

test('unlabelled lanes are the declared branches, and read back as declared', () => {
  const g = graphOfSchema([BRANCHED], BRANCHES)
  assert.deepEqual(g.nodes.map(n => n.key), BRANCHED.keys)
  assert.deepEqual(lanesOfGraph(g, ''), { lanes: [], problems: [], notes: [] })
  assert.deepEqual(declarationOfGraph(g, ''), BRANCHES)
  assert.equal(drawsLanes(g, 'brand'), true, 'the same drawing, labelled, is two waiting lanes')
})

test('the key list alone is no lane, whatever the label', () => {
  const g = graphOfSchema([DEFAULT], [KEYS])
  assert.deepEqual(lanesOfGraph(g, 'task'), { lanes: [], problems: [], notes: [] })
  assert.deepEqual(declarationOfGraph(g, 'task'), KEYS)
})

test('a key twice without a label says to choose one', () => {
  const { problems } = lanesOfGraph(graphOfSchema(WAITING, []), '')
  assert.equal(problems.length, 1)
  assert.match(problems[0], /^movement is drawn more than once.*choose above/)
})

test('a key with no connection is declared as its own branch, and is in no lane', () => {
  const g: KeyGraph = { nodes: ['a', 'b', 'c'].map(k => ({ id: k, key: k })), edges: [{ source: 'a', target: 'b' }] }
  assert.deepEqual(declarationOfGraph(g, ''), [['a', 'b'], ['c']])
  const extra = graphOfSchema([{ ...REAL[0], keys: [...KEYS, 'side'] }, ...REAL.slice(1)], [])
  assert.deepEqual(lanesOfGraph(extra, 'task').notes, ['Not connected, so in no lane: side.'])
})

test('the declared order names each key once and follows the lanes', () => {
  assert.deepEqual(declarationOfGraph(graphOfSchema(WAITING, []), 'task'), A)
  const nodes = ['subject', 'session', 'trial', 'visit'].map(k => ({ id: k, key: k }))
  const g: KeyGraph = { nodes, edges: [
    { source: 'subject', target: 'visit' }, { source: 'visit', target: 'session' }, { source: 'session', target: 'trial' },
  ] }
  assert.deepEqual(orderOfGraph(g), ['subject', 'visit', 'session', 'trial'], 'a new key drawn between two used ones')
  // Lanes that disagree about an order still name every key once.
  const other: StoredOrder[] = [DEFAULT, { name: 'x', scope: { task: [] }, keys: ['task', 'joint', 'movement'] }, { name: 'y', scope: { task: [] }, keys: ['task', 'movement', 'joint'] }]
  assert.deepEqual(orderOfGraph(graphOfSchema(other, [])).slice().sort(), KEYS.slice().sort())
})
