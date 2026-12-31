/**
 * The schema canvas: the schema keys, drawn. It is the Schema Keys dialog.
 *
 * It draws LANES: each is one path of keys from first to last. Lanes share
 * nodes until they split and stay separate after, so a key is drawn once per
 * lane that uses it; every copy is the same key (one name, one role, one
 * column). "Lanes are labelled by: task" says which key's values use which
 * lane; a lane with no value yet gets one when saved data fits it (scidb's
 * rule). With "nothing (unlabelled lanes)" the drawing is the key list or its
 * declared branches: every path applies to all data.
 *
 * A key that records name keeps its name and stays (scidb's rule: it shows a
 * lock, and scidb's refusal is shown as sent).
 *
 * It is an editor and stores nothing of its own: what the drawing means is
 * `keyChainGraph.ts`; one save (`save_schema_drawing`) writes the keys, then
 * the lanes, then the roles, each through its owner in scidb. Node
 * positions are laid out on open and not kept.
 * .claude/plan-schema-lanes.md
 */
import { useCallback, useEffect, useMemo, useState } from 'react'
import dagre from '@dagrejs/dagre'
import {
  Background, Controls, MarkerType, Position, ReactFlow, ReactFlowProvider,
  useEdgesState, useNodesState, useReactFlow,
  type Connection, type Edge, type Node,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { callBackend } from '../api'
import { parseValues, scopeText, type KeyScope } from './keyScope'
import {
  connect, declarationOfGraph, drawsLanes, graphOfSchema, laneLabel, laneLabels, lanesOfGraph, lanesOfOrders,
  lanesThrough, pathTo, removeNode, savePlan, valuesFor, valuesOf,
  type KeyGraph, type StoredOrder,
} from './keyChainGraph'
import RoleExample, { RoleExampleLegend, type RoleExampleData } from './RoleExample'
import type { ChangeResult } from './schemaKeysResult'

const NODE_W = 120
const NODE_H = 38

export type KeyRole = 'crossed' | 'planning' | 'ragged'
/** One of the two project-wide readings of ragged keys, in scidb's words. */
export interface RaggedChoice { shared: boolean; label: string; text: string }
const ROLE_ORDER: KeyRole[] = ['crossed', 'planning', 'ragged']
const ROLE_LABEL: Record<KeyRole, string> = { crossed: 'Crossed', planning: 'Planning', ragged: 'Ragged' }

/** `keyId` is the key a node draws: the stored key's name, or `new:<n>` for
 * one added here. It never changes; `names` holds what a rename edits.
 * `values` are the lane's, keyed by key id, so they follow a rename. */
type KeyNodeData = { keyId: string; values?: KeyScope }
type CanvasNode = Node<KeyNodeData>

const nodeOf = (id: string, keyId: string, x: number, y: number, values?: KeyScope): CanvasNode => ({
  id,
  position: { x, y },
  data: { keyId, values },
  sourcePosition: Position.Right,
  targetPosition: Position.Left,
  style: nodeStyle,
})

const edgeOf = (source: string, target: string, label = '', waiting = false): Edge => ({
  id: `${source}->${target}`,
  source,
  target,
  label: label || undefined,
  markerEnd: { type: MarkerType.ArrowClosed, color: '#7a8fd0' },
  style: { stroke: '#7a8fd0' },
  labelStyle: { fill: waiting ? '#8a8aa8' : '#e0b050', fontSize: 11 },
  labelBgStyle: { fill: '#16162e' },
})

/** Left-to-right layout of the stored lanes. */
function laidOut(graph: KeyGraph): { nodes: CanvasNode[]; edges: Edge[] } {
  const g = new dagre.graphlib.Graph()
  g.setGraph({ rankdir: 'LR', nodesep: 24, ranksep: 90 })
  g.setDefaultEdgeLabel(() => ({}))
  for (const n of graph.nodes) g.setNode(n.id, { width: NODE_W, height: NODE_H })
  const labels = laneLabels(graph)
  for (const e of graph.edges) {
    // Room for the lane's label, at about 6.5 px a letter.
    const text = labels[e.target] ? scopeText(valuesOf(graph, labels[e.target])) : ''
    g.setEdge(e.source, e.target, text ? { width: text.length * 6.5, height: 16, labelpos: 'c' } : {})
  }
  dagre.layout(g)
  return {
    nodes: graph.nodes.map(n => {
      const at = g.node(n.id)
      return nodeOf(n.id, n.key, (at?.x ?? 0) - NODE_W / 2, (at?.y ?? 0) - NODE_H / 2, n.values)
    }),
    edges: graph.edges.map(e => edgeOf(e.source, e.target)),
  }
}

/** The nodes by their key's place in the stored order, new keys last. */
function inStoredOrder(g: KeyGraph, stored: string[]): KeyGraph {
  const at = (key: string) => (stored.includes(key) ? stored.indexOf(key) : Infinity)
  return { nodes: [...g.nodes].sort((a, b) => (at(a.key) === at(b.key) ? 0 : at(a.key) - at(b.key))), edges: g.edges }
}

/** What a save did, for the dialog: the key change (null when the keys
 * stayed) and a refusal that came after something was written. */
export interface DrawingSaved {
  change: ChangeResult | null
  error: string | null
}

interface Props {
  orders: StoredOrder[]
  /** The declared tree, one list per branch. */
  branches: string[][]
  /** The key the lanes are labelled by (scidb.lane_key), or null. */
  laneKey: string | null
  /** Keys a record or run names: they keep their name and cannot be removed. */
  usedKeys: string[]
  roles: Record<string, KeyRole>
  /** scidb's sentence per role. */
  meanings: Record<string, string>
  /** Project-wide: a ragged value found in any variable is expected in all. */
  raggedShared: boolean
  raggedChoices: RaggedChoice[]
  example: RoleExampleData
  /** Something was written: the owner reads the schema again. */
  onSaved: (saved: DrawingSaved) => void
}

function Canvas({ orders, branches, laneKey, usedKeys, roles: storedRoles, meanings, raggedShared: storedShared, raggedChoices, example, onSaved }: Props) {
  const defaultKeys = useMemo(() => orders.find(o => o.name === 'default')?.keys ?? [], [orders])
  const [nodes, setNodes, onNodesChange] = useNodesState<CanvasNode>([])
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([])
  /** What each key is called: `{key id: name}`. */
  const [names, setNames] = useState<Record<string, string>>({})
  /** The key id the lanes are labelled by; '' for unlabelled lanes. */
  const [label, setLabel] = useState('')
  const [roles, setRoles] = useState<Record<string, KeyRole>>({})
  const [raggedShared, setRaggedShared] = useState(storedShared)
  const [selected, setSelected] = useState<string | null>(null)
  const [message, setMessage] = useState('')
  const [saving, setSaving] = useState(false)
  const [newName, setNewName] = useState('')
  const [added, setAdded] = useState(0)
  /** What the stored schema declares, as this canvas reads it back. */
  const [baseline, setBaseline] = useState('')
  const { fitView } = useReactFlow()
  const used = useMemo(() => new Set(usedKeys), [usedKeys])

  // (Re)draw from what is stored: on open and after every save.
  const storedText = JSON.stringify([orders, branches, laneKey, storedRoles, storedShared, usedKeys])
  useEffect(() => {
    const stored = graphOfSchema(orders, branches)
    const drawn = laidOut(stored)
    // Declared branches are unlabelled lanes; else the key scidb names.
    const by = lanesOfOrders(orders).length === 0 && branches.length > 1 ? '' : laneKey ?? ''
    setLabel(by)
    setNames(Object.fromEntries(defaultKeys.map(k => [k, k])))
    setNodes(drawn.nodes)
    setEdges(drawn.edges)
    setRoles({ ...storedRoles })
    setRaggedShared(storedShared)
    setSelected(null)
    setMessage('')
    setBaseline(JSON.stringify(declarationOfGraph(inStoredOrder(stored, defaultKeys), by)))
    console.info('[SchemaCanvas] drawn:', drawn.nodes.length, 'nodes for', defaultKeys.length, 'keys,', lanesOfOrders(orders).length, 'stored lane(s),', branches.length, 'branch(es), labelled by', by || 'nothing')
    window.setTimeout(() => fitView({ padding: 0.15 }), 0)
  }, [storedText]) // eslint-disable-line react-hooks/exhaustive-deps

  const nameOf = useMemo(() => Object.fromEntries(Object.entries(names).map(([id, n]) => [id, n.trim()])), [names])
  const named = useCallback((values: KeyScope): KeyScope =>
    Object.fromEntries(Object.entries(values).map(([id, v]) => [nameOf[id] ?? id, v])), [nameOf])

  /** The drawing by key id: what every edit works on. */
  const idGraph: KeyGraph = useMemo(() => ({
    nodes: nodes.map(n => ({ id: n.id, key: n.data.keyId, values: n.data.values })),
    edges: edges.map(e => ({ source: e.source, target: e.target })),
  }), [nodes, edges])
  /** The same by key NAME, stored keys first in their stored order: what is saved. */
  const graph: KeyGraph = useMemo(() => {
    const ordered = inStoredOrder(idGraph, defaultKeys)
    return {
      nodes: ordered.nodes.map(n => {
        const values = label === laneKey ? n.values : valuesFor(n.values, label)
        return { id: n.id, key: nameOf[n.key] ?? n.key, values: values && named(values) }
      }),
      edges: ordered.edges,
    }
  }, [idGraph, nameOf, named, defaultKeys, label, laneKey])
  const labelName = label ? nameOf[label] ?? '' : ''
  const drawnKeys = useMemo(() => [...new Set(idGraph.nodes.map(n => n.key))], [idGraph])
  const isStored = (keyId: string) => !keyId.startsWith('new:')
  const isUsed = (keyId: string) => isStored(keyId) && used.has(keyId)
  const copies = (keyId: string) => nodes.filter(n => n.data.keyId === keyId).length

  /** Show an edited drawing: nodes it keeps stay where they are. */
  const apply = (next: KeyGraph) => {
    const said = new Map(next.nodes.map(n => [n.id, n.values]))
    setNodes(nodes.filter(n => said.has(n.id)).map(n => ({ ...n, data: { ...n.data, values: said.get(n.id) } })))
    setEdges(next.edges.map(e => edgeOf(e.source, e.target)))
  }

  const nameProblems = useMemo(() => {
    const all = drawnKeys.map(k => nameOf[k] ?? '')
    const out: string[] = []
    if (all.some(n => !n)) out.push('A key has no name.')
    const twice = [...new Set(all.filter((n, i) => n && all.indexOf(n) !== i))]
    if (twice.length > 0) out.push(`Two keys are named ${twice.join(', ')}.`)
    return out
  }, [nameOf, drawnKeys])
  const result = useMemo(() => lanesOfGraph(graph, labelName), [graph, labelName])
  const problems = [...nameProblems, ...result.problems]
  const plan = useMemo(() => savePlan(orders, result.lanes), [orders, result])
  const declaration = useMemo(() => declarationOfGraph(graph, labelName), [graph, labelName])
  const renames = useMemo(() => Object.fromEntries(
    drawnKeys.filter(k => !k.startsWith('new:') && nameOf[k] !== k).map(k => [k, nameOf[k]]),
  ), [drawnKeys, nameOf])
  const keysChanged = JSON.stringify(declaration) !== baseline || Object.keys(renames).length > 0
  const roleOf = (keyId: string): KeyRole => roles[keyId] ?? 'crossed'
  const rolesChanged = drawnKeys.some(k => roleOf(k) !== (isStored(k) ? storedRoles[k] ?? 'crossed' : 'crossed'))
  const changed = keysChanged || rolesChanged || raggedShared !== storedShared || plan.set.length > 0 || plan.remove.length > 0

  /** Values of the label key use different lanes, so each has its own expected
   * values: planning. Set when lanes come to be; the user may change it. */
  const planBy = useCallback((keyId: string) => {
    if (!keyId) return
    setRoles(r => (r[keyId] === 'planning' ? r : { ...r, [keyId]: 'planning' }))
  }, [])

  const onConnect = useCallback((c: Connection) => {
    if (!c.source || !c.target) return
    const done = connect(graph, c.source, c.target, `copy:${added}`)
    if ('refusal' in done) { setMessage(done.refusal); return }
    setMessage('')
    if (!done.copied) { setEdges(es => [...es, edgeOf(c.source as string, c.target as string)]); return }
    // Lanes never rejoin: the key is drawn again, right after the one it follows.
    const from = nodes.find(n => n.id === c.source)
    const to = nodes.find(n => n.id === c.target)
    if (!from || !to) return
    const id = `copy:${added}`
    setAdded(n => n + 1)
    const below = Math.max(...nodes.map(n => n.position.y)) + NODE_H + 24
    setNodes(ns => [...ns, nodeOf(id, to.data.keyId, from.position.x + NODE_W + 90, below)])
    setEdges(es => [...es, edgeOf(from.id, id)])
    setSelected(id)
    if (!drawsLanes(graph, labelName)) planBy(label)
    console.info('[SchemaCanvas]', nameOf[to.data.keyId], 'drawn again after', nameOf[from.data.keyId])
  }, [graph, nodes, nameOf, label, labelName, planBy, added, setEdges, setNodes])

  /** A new key, or one more copy of a key that is already drawn. */
  const addKey = () => {
    const name = newName.trim()
    if (!name) return
    const known = drawnKeys.find(k => nameOf[k] === name)
    const keyId = known ?? `new:${added}`
    const id = known ? `copy:${added}` : keyId
    setAdded(n => n + 1)
    const lowest = Math.max(0, ...nodes.map(n => n.position.y))
    setNodes(ns => [...ns, nodeOf(id, keyId, 0, lowest + NODE_H + 24)])
    if (!known) setNames(ns => ({ ...ns, [keyId]: name }))
    setNewName('')
    setMessage('')
    setSelected(id)
    console.info('[SchemaCanvas]', known ? 'key drawn once more:' : 'key added to the drawing:', name)
  }

  /** Take these nodes out. The last copy of a key that records name stays. */
  const removeNodes = (ids: string[]) => {
    let next = idGraph
    for (const id of ids) {
      const keyId = next.nodes.find(n => n.id === id)?.key
      if (keyId === undefined) continue
      if (isUsed(keyId) && next.nodes.filter(n => n.key === keyId).length === 1) {
        setMessage(`Records name ${nameOf[keyId]}, so it cannot be removed.`)
        continue
      }
      next = removeNode(next, id)
      if (label === keyId && !next.nodes.some(n => n.key === keyId)) setLabel('')
    }
    apply(next)
    setSelected(null)
  }

  const selectedNode = nodes.find(n => n.id === selected) ?? null
  const selectedEdge = edges.find(e => e.id === selected) ?? null
  const selectedKey = selectedNode?.data.keyId ?? ''
  /** The lanes the selection is part of, by their last node. */
  const selectedLanes = selectedNode || selectedEdge
    ? lanesThrough(idGraph, selectedNode ? selectedNode.id : (selectedEdge as Edge).target)
    : []
  const lane = labelName && drawsLanes(graph, labelName) && selectedLanes.length === 1 ? selectedLanes[0] : null

  // Typed text is kept apart from the parsed values so a trailing comma survives.
  const [laneText, setLaneText] = useState('')
  useEffect(() => {
    setLaneText(lane ? (valuesOf(idGraph, lane)[label] ?? []).join(', ') : '')
  }, [selected, lane, label]) // eslint-disable-line react-hooks/exhaustive-deps
  const typeLane = (text: string) => {
    if (!lane) return
    setLaneText(text)
    const values = parseValues(text)
    if (values.length > 0 && !result.lanes.some(l => (l.scope[labelName] ?? []).length > 0)) planBy(label)
    const next = { ...valuesOf(idGraph, lane), [label]: values }
    setNodes(ns => ns.map(n => (n.id === lane ? { ...n, data: { ...n.data, values: next } } : n)))
  }
  const labelBy = (keyId: string) => {
    // The key chosen before goes back to its stored role.
    if (label && label !== keyId) setRoles(r => ({ ...r, [label]: storedRoles[label] ?? 'crossed' }))
    if (keyId && keyId !== laneKey && drawsLanes(graph, nameOf[keyId])) planBy(keyId)
    setLabel(keyId)
    console.info('[SchemaCanvas] lanes labelled by', keyId ? nameOf[keyId] : 'nothing')
  }

  const save = async () => {
    setSaving(true)
    const body = {
      keys: keysChanged ? declaration : null,
      renames,
      remove: plan.remove,
      chains: plan.set,
      planning: drawnKeys.filter(k => roleOf(k) === 'planning').map(k => nameOf[k]),
      ragged: drawnKeys.filter(k => roleOf(k) === 'ragged').map(k => nameOf[k]),
      ragged_shared: raggedShared,
    }
    console.info('[SchemaCanvas] saving', body)
    try {
      const r = await callBackend('save_schema_drawing', body) as
        { ok: boolean; error?: string; change: ChangeResult | null }
      console.info('[SchemaCanvas] save result', r)
      if (!r.ok && !r.change) { setMessage(r.error ?? 'The schema could not be saved.'); return }
      onSaved({ change: r.change, error: r.ok ? null : (r.error ?? 'Part of the schema could not be saved.') })
    } catch (err) {
      setMessage((err as Error).message)
    } finally {
      setSaving(false)
    }
  }

  const shownNodes = nodes.map(n => {
    const role = roleOf(n.data.keyId)
    const locked = isUsed(n.data.keyId)
    return {
      ...n,
      style: n.id === selected ? { ...nodeStyle, borderColor: '#e0b050', boxShadow: '0 0 0 1px #e0b050' } : nodeStyle,
      data: {
        ...n.data,
        label: (
          <div title={locked ? 'Records name this key: it keeps its name and cannot be removed' : undefined}>
            <div>{names[n.data.keyId] || '(no name)'}{locked ? ' 🔒' : ''}</div>
            {role !== 'crossed' && <div style={styles.tagNote}>{role}</div>}
          </div>
        ),
      },
    }
  })
  const labels = labelName && drawsLanes(graph, labelName) ? laneLabels(graph) : {}
  const shownEdges = edges.map(e => {
    const values = labels[e.target] ? valuesOf(graph, labels[e.target]) : null
    const drawn = edgeOf(e.source, e.target, values ? laneLabel(values, labelName) : '', !!values && !scopeText(values))
    return e.id === selected ? { ...drawn, style: { stroke: '#e0b050', strokeWidth: 2 } } : drawn
  })
  const flattens = keysChanged && branches.length > 1 && drawsLanes(graph, labelName)

  const raggedNames = drawnKeys.filter(k => roleOf(k) === 'ragged').map(k => nameOf[k])
  const laneRow = lane ? (
    <label style={{ ...styles.row, marginTop: 0 }}>
      <span>This lane is for {labelName} =</span>
      <input
        style={{ ...styles.input, flex: '0 1 320px' }}
        value={laneText}
        placeholder={`no ${labelName} yet: filled in from saved data`}
        data-testid="schema-canvas-lane-values"
        onChange={e => typeLane(e.target.value)}
      />
    </label>
  ) : labelName && selectedLanes.length > 1 ? (
    <div style={styles.note}>Shared by {selectedLanes.length} lanes.</div>
  ) : null

  return (
    <div data-testid="schema-canvas">
      <div style={{ ...styles.row, marginTop: 0, marginBottom: 6 }}>
        <input
          style={{ ...styles.input, flex: '0 0 180px' }}
          value={newName}
          placeholder="new key name"
          data-testid="schema-canvas-new-key"
          onChange={e => setNewName(e.target.value)}
          onKeyDown={e => { if (e.key === 'Enter') addKey() }}
        />
        <button type="button" style={styles.small} disabled={!newName.trim()} onClick={addKey}>Add key</button>
        <span style={{ ...styles.hint, marginTop: 0 }}>
          Drag from a key&apos;s right side to another key&apos;s left side: the second follows the first.
        </span>
      </div>
      <label style={{ ...styles.row, marginTop: 0, marginBottom: 6 }}>
        <span>Lanes are labelled by:</span>
        <select value={label} onChange={e => labelBy(e.target.value)} style={styles.select} data-testid="schema-canvas-label-key">
          {drawnKeys.map(k => <option key={k} value={k}>{nameOf[k]}</option>)}
          <option value="">nothing (unlabelled lanes)</option>
        </select>
        <span style={{ ...styles.hint, marginTop: 0 }}>
          {labelName
            ? `Each lane is for some values of ${labelName}. A lane with none gets them when saved data fits it.`
            : 'Every lane applies to all data.'}
        </span>
      </label>
      <div style={styles.body}>
        <div style={styles.canvas}>
          <ReactFlow
            nodes={shownNodes}
            edges={shownEdges}
            onNodesChange={onNodesChange}
            onEdgesChange={onEdgesChange}
            onConnect={onConnect}
            onNodeClick={(_, n) => setSelected(n.id)}
            onEdgeClick={(_, e) => setSelected(e.id)}
            onPaneClick={() => setSelected(null)}
            onBeforeDelete={async ({ nodes: gone, edges: cut }) => {
              if (gone.length > 0) removeNodes(gone.map(n => n.id))
              else { setEdges(es => es.filter(e => !cut.some(c => c.id === e.id))); setSelected(null) }
              return false // done above: the lane closes around a removed key
            }}
            colorMode="dark"
            fitView
            proOptions={{ hideAttribution: true }}
          >
            <Background />
            <Controls showInteractive={false} />
          </ReactFlow>
        </div>
      </div>

      {selectedNode && (
        <div style={styles.strip} data-testid="schema-canvas-selected-key">
          <div data-testid="schema-canvas-path">
            <div style={styles.path}>{pathTo(graph, selectedNode.id).join(' → ')}</div>
          </div>
          {laneRow}
          <div style={{ ...styles.row, marginTop: 0 }}>
            <span>Name</span>
            <input
              style={{ ...styles.input, flex: '0 0 180px' }}
              value={names[selectedKey] ?? ''}
              disabled={isUsed(selectedKey)}
              title={isUsed(selectedKey) ? 'Records name this key, so it keeps its name' : 'Renamed everywhere the project names it'}
              onChange={e => { const name = e.target.value; setNames(ns => ({ ...ns, [selectedKey]: name })) }}
            />
            {copies(selectedKey) > 1 && (
              <button type="button" style={styles.small} onClick={() => removeNodes([selectedNode.id])}
                title="Take this copy out; the key stays in its other lanes">
                Remove from this lane
              </button>
            )}
            <button
              type="button"
              style={styles.small}
              disabled={isUsed(selectedKey)}
              title={isUsed(selectedKey) ? 'Records name this key, so it cannot be removed' : 'Remove this key from the schema'}
              onClick={() => removeNodes(nodes.filter(n => n.data.keyId === selectedKey).map(n => n.id))}
            >
              Remove key
            </button>
            {isUsed(selectedKey) && <span style={styles.note}>🔒 Records name this key: it can be moved, not renamed or removed.</span>}
          </div>
          <div style={styles.note}>Which values of {nameOf[selectedKey] || 'this key'} are expected. Only the missing-data counts read this: runs, plots and statistics never do.</div>
          <div style={styles.roles}>
            {ROLE_ORDER.map(role => (
              <label key={role} style={{ ...styles.role, ...(roleOf(selectedKey) === role ? styles.roleOn : {}) }}>
                <span>
                  <input
                    type="radio"
                    name="schema-canvas-role"
                    checked={roleOf(selectedKey) === role}
                    onChange={() => setRoles(r => ({ ...r, [selectedKey]: role }))}
                  />
                  {' '}<b>{ROLE_LABEL[role]}</b>: {meanings[role] ?? ''}
                </span>
                <RoleExample example={example} role={role} />
              </label>
            ))}
          </div>
          <div style={styles.note}>The same example data under each role (columns: trials). <RoleExampleLegend /></div>
        </div>
      )}
      {selectedEdge && (
        <div style={styles.strip}>
          <div style={{ ...styles.row, marginTop: 0 }}>
            <span style={styles.mono}>{pathTo(graph, selectedEdge.target).slice(-2).join(' → ')}</span>
            <button
              type="button"
              style={styles.small}
              onClick={() => { setEdges(es => es.filter(e => e.id !== selectedEdge.id)); setSelected(null) }}
            >
              Remove connection
            </button>
          </div>
          {laneRow}
        </div>
      )}
      {!selectedNode && !selectedEdge && (
        <div style={styles.hint}>
          Click a key to see its path from the first key, rename it or say which of its values are expected.
          Drag to a key that is already in another lane to use it again here. Backspace removes what is selected.
        </div>
      )}

      {raggedNames.length > 0 && (
        <div style={styles.strip} data-testid="ragged-choices">
          <div style={styles.note}>For the whole project, the ragged keys ({raggedNames.join(', ')}):</div>
          {raggedChoices.map(c => (
            <label key={String(c.shared)} style={{ ...styles.row, marginTop: 0, cursor: 'pointer', alignItems: 'baseline' }}>
              <input
                type="radio"
                name="schema-canvas-ragged"
                data-testid={c.shared ? 'ragged-shared' : 'ragged-own'}
                checked={raggedShared === c.shared}
                onChange={() => setRaggedShared(c.shared)}
              />
              <span><b>{c.label}</b>: {c.text}</span>
            </label>
          ))}
        </div>
      )}

      <div style={styles.chains} data-testid="schema-canvas-notes">
        {result.notes.map(n => <div key={n} style={styles.note}>{n}</div>)}
        {problems.map(p => <div key={p} style={styles.problem}>{p}</div>)}
        {flattens && (
          <div style={styles.warn}>
            This drawing has labelled lanes, so saving declares the keys as one list: the stored branches are replaced.
          </div>
        )}
        {plan.remove.length > 0 && problems.length === 0 && (
          <div style={styles.note}>Saving deletes the lane{plan.remove.length > 1 ? 's' : ''}: {orders.filter(o => plan.remove.includes(o.name)).map(o => o.keys.join(' / ')).join('; ')}.</div>
        )}
      </div>
      {message && <div style={{ ...styles.problem, userSelect: 'text' }} data-testid="schema-canvas-message">{message}</div>}
      <div style={styles.row}>
        <span style={{ flex: 1 }} />
        <button
          type="button"
          style={styles.small}
          disabled={saving || !changed || problems.length > 0}
          onClick={() => void save()}
          title={problems.length > 0 ? 'Fix the problems listed above first' : changed ? 'Save the keys, their lanes and their roles' : 'Nothing has changed'}
        >
          {saving ? 'Saving…' : 'Save'}
        </button>
      </div>
    </div>
  )
}

export default function SchemaCanvas(props: Props) {
  return (
    <ReactFlowProvider>
      <Canvas {...props} />
    </ReactFlowProvider>
  )
}

const nodeStyle: React.CSSProperties = {
  width: NODE_W,
  background: '#22264a',
  color: '#e6e9ff',
  border: '1px solid #5b7fd6',
  borderRadius: 4,
  fontSize: 12,
  fontFamily: 'monospace',
  padding: '7px 4px',
  textAlign: 'center',
}

const styles: Record<string, React.CSSProperties> = {
  body: { display: 'flex', gap: 8, height: 'min(36vh, 420px)' },
  canvas: { flex: 1, minWidth: 0, border: '1px solid #2a2a4a', borderRadius: 4, background: '#101024' },
  row: { display: 'flex', alignItems: 'center', gap: 6, marginTop: 6, fontSize: 12, color: '#bbb' },
  hint: { marginTop: 6, fontSize: 11, color: '#888', lineHeight: 1.4 },
  mono: { fontFamily: 'monospace', fontSize: 12, color: '#ddd' },
  select: { background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '2px 4px' },
  input: { flex: 1, minWidth: 0, background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '3px 6px' },
  small: { background: '#22223f', border: '1px solid #3a3a5a', borderRadius: 3, color: '#ccc', fontSize: 11, padding: '3px 9px', cursor: 'pointer' },
  strip: { marginTop: 8, padding: '6px 8px', border: '1px solid #2a2a4a', borderRadius: 4, display: 'flex', flexDirection: 'column', gap: 5 },
  roles: { display: 'flex', flexWrap: 'wrap', gap: 8 },
  role: { flex: '1 1 200px', display: 'flex', flexDirection: 'column', justifyContent: 'space-between', gap: 6, padding: '5px 8px', border: '1px solid #2a2a4a', borderRadius: 4, fontSize: 12, color: '#bbb', cursor: 'pointer' },
  roleOn: { borderColor: '#5b7fd6', background: '#1c2140' },
  path: { fontFamily: 'monospace', fontSize: 13, color: '#e6e9ff' },
  tagNote: { fontSize: 9, color: '#e0b050', marginTop: 1 },
  chains: { marginTop: 8, display: 'flex', flexDirection: 'column', gap: 3 },
  note: { fontSize: 11, color: '#999' },
  warn: { marginTop: 6, fontSize: 11, color: '#e0b050' },
  problem: { fontSize: 11, color: '#e07070' },
}
