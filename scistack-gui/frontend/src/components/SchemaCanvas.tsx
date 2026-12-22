/**
 * The schema canvas: the schema keys, drawn. It is the Schema Keys dialog.
 *
 * Every key is one node. A connection `session → task` says "task follows
 * session". A fork with no condition is two declared branches (`brand →
 * category`, `brand → location`); a fork whose edges say which values they
 * are for (`task = ROM`) is a set of key chains. Keys are added, renamed and
 * removed here; a key that records name keeps its name and stays (scidb's
 * rule: it shows a lock, and scidb's refusal is shown as sent).
 *
 * Below the canvas: the selected key's path from its origin key, its name
 * and its role (what is expected: scidb.store.key_roles owns the roles and
 * every word of their meanings).
 *
 * It is an editor and stores nothing of its own: what the drawing means is
 * `keyChainGraph.ts`; one save (`save_schema_drawing`) writes the keys, then
 * the chains, then the roles, each through its owner in scidb. Node
 * positions are laid out on open and not kept.
 * .claude/plan-schema-canvas-first.md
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
  chainsOfGraph, connectRefusal, declarationOfGraph, drawsChains, drawsExactly, graphOfSchema,
  pathLine, pathsTo, savePlan,
  type KeyGraph, type StoredOrder,
} from './keyChainGraph'
import type { ChangeResult } from './schemaKeysResult'

const NODE_W = 120
const NODE_H = 38

export type KeyRole = 'crossed' | 'planning' | 'ragged'
/** scidb's words for the shared-values checkbox, and for leaving it unticked. */
export interface RaggedWords { shared: string; own: string }
const ROLE_ORDER: KeyRole[] = ['crossed', 'planning', 'ragged']
const ROLE_LABEL: Record<KeyRole, string> = { crossed: 'Crossed', planning: 'Planning', ragged: 'Ragged' }

/** A node's id never changes; `name` is what a rename edits. `origin` is
 * the stored key it draws (null for a key added here). */
type KeyNodeData = { name: string; origin: string | null }
type KeyNode = Node<KeyNodeData>
/** `when` names keys by NODE ID, so a condition follows a rename. */
type KeyEdgeData = { when: KeyScope }
type CanvasEdge = Edge<KeyEdgeData>

const nodeOf = (id: string, origin: string | null, x: number, y: number, name = id): KeyNode => ({
  id,
  position: { x, y },
  data: { name, origin },
  sourcePosition: Position.Right,
  targetPosition: Position.Left,
  style: nodeStyle,
})

const edgeOf = (source: string, target: string, when: KeyScope, label = scopeText(when)): CanvasEdge => ({
  id: `${source}->${target}`,
  source,
  target,
  data: { when },
  label: label || undefined,
  markerEnd: { type: MarkerType.ArrowClosed, color: '#7a8fd0' },
  style: { stroke: '#7a8fd0' },
  labelStyle: { fill: '#e0b050', fontSize: 11 },
  labelBgStyle: { fill: '#16162e' },
})

/** Left-to-right layout of the stored chains. */
function laidOut(graph: KeyGraph): { nodes: KeyNode[]; edges: CanvasEdge[] } {
  const g = new dagre.graphlib.Graph()
  g.setGraph({ rankdir: 'LR', nodesep: 24, ranksep: 70 })
  g.setDefaultEdgeLabel(() => ({}))
  for (const key of graph.nodes) g.setNode(key, { width: NODE_W, height: NODE_H })
  for (const e of graph.edges) g.setEdge(e.source, e.target)
  dagre.layout(g)
  return {
    nodes: graph.nodes.map(key => {
      const at = g.node(key)
      return nodeOf(key, key, (at?.x ?? 0) - NODE_W / 2, (at?.y ?? 0) - NODE_H / 2)
    }),
    edges: graph.edges.map(e => edgeOf(e.source, e.target, e.when)),
  }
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
  /** Keys a record or run names: they keep their name and cannot be removed. */
  usedKeys: string[]
  roles: Record<string, KeyRole>
  /** scidb's sentence per role. */
  meanings: Record<string, string>
  /** Project-wide: a ragged value found in any variable is expected in all. */
  raggedShared: boolean
  raggedWords: RaggedWords
  /** Something was written: the owner reads the schema again. */
  onSaved: (saved: DrawingSaved) => void
}

function Canvas({ orders, branches, usedKeys, roles: storedRoles, meanings, raggedShared: storedShared, raggedWords, onSaved }: Props) {
  const defaultKeys = useMemo(() => orders.find(o => o.name === 'default')?.keys ?? [], [orders])
  const [nodes, setNodes, onNodesChange] = useNodesState<KeyNode>([])
  const [edges, setEdges, onEdgesChange] = useEdgesState<CanvasEdge>([])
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
  const storedText = JSON.stringify([orders, branches, storedRoles, storedShared, usedKeys])
  useEffect(() => {
    const stored = graphOfSchema(orders, branches)
    const drawn = laidOut(stored)
    setNodes(drawn.nodes)
    setEdges(drawn.edges)
    setRoles({ ...storedRoles })
    setRaggedShared(storedShared)
    setSelected(null)
    setMessage('')
    setBaseline(JSON.stringify(declarationOfGraph({ ...stored, nodes: defaultKeys })))
    console.info('[SchemaCanvas] drawn:', drawn.nodes.length, 'keys,', drawn.edges.length, 'edges, from', orders.length, 'orders and', branches.length, 'branch(es)')
    window.setTimeout(() => fitView({ padding: 0.15 }), 0)
  }, [storedText]) // eslint-disable-line react-hooks/exhaustive-deps

  const nameOf = useMemo(() => Object.fromEntries(nodes.map(n => [n.id, n.data.name.trim()])), [nodes])
  const named = useCallback((when: KeyScope): KeyScope =>
    Object.fromEntries(Object.entries(when).map(([id, v]) => [nameOf[id] ?? id, v])), [nameOf])

  /** The drawing by key NAME: stored keys in their stored order, then new ones. */
  const graph: KeyGraph = useMemo(() => {
    const at = (n: KeyNode) => (n.data.origin ? defaultKeys.indexOf(n.data.origin) : Infinity)
    const ordered = [...nodes].sort((a, b) => at(a) - at(b))
    return {
      nodes: ordered.map(n => nameOf[n.id]),
      edges: edges.map(e => ({ source: nameOf[e.source], target: nameOf[e.target], when: named(e.data?.when ?? {}) })),
    }
  }, [nodes, edges, nameOf, named, defaultKeys])
  /** The same by node id, for what may be connected. */
  const idGraph: KeyGraph = useMemo(() => ({
    nodes: nodes.map(n => n.id),
    edges: edges.map(e => ({ source: e.source, target: e.target, when: e.data?.when ?? {} })),
  }), [nodes, edges])

  const nameProblems = useMemo(() => {
    const names = Object.values(nameOf)
    const out: string[] = []
    if (names.some(n => !n)) out.push('A key has no name.')
    const twice = [...new Set(names.filter((n, i) => n && names.indexOf(n) !== i))]
    if (twice.length > 0) out.push(`Two keys are named ${twice.join(', ')}.`)
    return out
  }, [nameOf])
  const result = useMemo(() => chainsOfGraph(graph), [graph])
  const problems = [...nameProblems, ...result.problems]
  const plan = useMemo(() => savePlan(orders, result.chains), [orders, result])
  const declaration = useMemo(() => declarationOfGraph(graph), [graph])
  const renames = useMemo(() => Object.fromEntries(
    nodes.filter(n => n.data.origin && nameOf[n.id] !== n.data.origin).map(n => [n.data.origin as string, nameOf[n.id]]),
  ), [nodes, nameOf])
  const keysChanged = JSON.stringify(declaration) !== baseline || Object.keys(renames).length > 0
  const roleOf = (id: string): KeyRole => roles[id] ?? 'crossed'
  const rolesChanged = nodes.some(n => roleOf(n.id) !== (n.data.origin ? storedRoles[n.data.origin] ?? 'crossed' : 'crossed'))
  const changed = keysChanged || rolesChanged || raggedShared !== storedShared || plan.set.length > 0 || plan.remove.length > 0
  const exact = useMemo(() => drawsExactly(orders), [orders])
  const isUsed = (n: KeyNode) => !!n.data.origin && used.has(n.data.origin)

  const onConnect = useCallback((c: Connection) => {
    if (!c.source || !c.target) return
    const refusal = connectRefusal(idGraph, c.source, c.target)
    if (refusal) { setMessage(refusal.split(c.source).join(nameOf[c.source]).split(c.target).join(nameOf[c.target])); return }
    setMessage('')
    setEdges(es => [...es, edgeOf(c.source, c.target, {})])
  }, [idGraph, nameOf, setEdges])

  const addKey = () => {
    const name = newName.trim()
    if (!name) return
    if (Object.values(nameOf).includes(name)) { setMessage(`${name} is already a key.`); return }
    const id = `new:${added}`
    setAdded(n => n + 1)
    const lowest = Math.max(0, ...nodes.map(n => n.position.y))
    setNodes(ns => [...ns, nodeOf(id, null, 0, lowest + NODE_H + 24, name)])
    setNewName('')
    setMessage('')
    setSelected(id)
    console.info('[SchemaCanvas] key added to the drawing:', name)
  }

  const removeKey = (id: string) => {
    setNodes(ns => ns.filter(n => n.id !== id))
    setEdges(es => es.filter(e => e.source !== id && e.target !== id))
    setSelected(null)
  }

  const selectedNode = nodes.find(n => n.id === selected) ?? null
  const selectedEdge = edges.find(e => e.id === selected) ?? null
  const setWhen = (key: string, text: string) => {
    if (!selectedEdge) return
    const values = parseValues(text)
    const when: KeyScope = key && values.length > 0 ? { [key]: values } : {}
    // A key that starts to fork by value has its own expected values per
    // value: planning. Set once, here; the user may change it afterwards.
    if (key && values.length > 0 && !(key in (selectedEdge.data?.when ?? {})) && roleOf(key) !== 'planning') {
      setRoles(r => ({ ...r, [key]: 'planning' }))
      console.info('[SchemaCanvas]', nameOf[key], 'forks by value: role set to planning')
    }
    setEdges(es => es.map(e => (e.id === selectedEdge.id ? edgeOf(e.source, e.target, when) : e)))
  }
  // Typed text is kept apart from the parsed condition so a trailing comma survives.
  const [whenKey, setWhenKey] = useState('')
  const [whenText, setWhenText] = useState('')
  useEffect(() => {
    const [k, v] = Object.entries(selectedEdge?.data?.when ?? {})[0] ?? [selectedEdge?.source ?? '', []]
    setWhenKey(k)
    setWhenText((v as string[]).join(', '))
  }, [selected]) // eslint-disable-line react-hooks/exhaustive-deps

  const save = async () => {
    setSaving(true)
    const body = {
      keys: keysChanged ? declaration : null,
      renames,
      remove: plan.remove,
      chains: plan.set,
      planning: nodes.filter(n => roleOf(n.id) === 'planning').map(n => nameOf[n.id]),
      ragged: nodes.filter(n => roleOf(n.id) === 'ragged').map(n => nameOf[n.id]),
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
    const role = roleOf(n.id)
    return {
      ...n,
      deletable: !isUsed(n),
      style: n.id === selected ? { ...nodeStyle, borderColor: '#e0b050', boxShadow: '0 0 0 1px #e0b050' } : nodeStyle,
      data: {
        ...n.data,
        label: (
          <div title={isUsed(n) ? 'Records name this key: it keeps its name and cannot be removed' : undefined}>
            <div>{n.data.name || '(no name)'}{isUsed(n) ? ' 🔒' : ''}</div>
            {role !== 'crossed' && <div style={styles.tagNote}>{role}</div>}
          </div>
        ),
      },
    }
  })
  const shownEdges = edges.map(e => {
    const drawn = edgeOf(e.source, e.target, e.data?.when ?? {}, scopeText(named(e.data?.when ?? {})))
    return e.id === selected ? { ...drawn, style: { stroke: '#e0b050', strokeWidth: 2 } } : drawn
  })
  const paths = selectedNode ? pathsTo(graph, nameOf[selectedNode.id]) : []
  const flattens = keysChanged && branches.length > 1 && drawsChains(graph)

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
            onEdgesDelete={() => setSelected(null)}
            onNodesDelete={() => setSelected(null)}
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
            {paths.map(p => <div key={pathLine(p)} style={styles.path}>{pathLine(p)}</div>)}
          </div>
          <div style={{ ...styles.row, marginTop: 0 }}>
            <span>Name</span>
            <input
              style={{ ...styles.input, flex: '0 0 180px' }}
              value={selectedNode.data.name}
              disabled={isUsed(selectedNode)}
              title={isUsed(selectedNode) ? 'Records name this key, so it keeps its name' : 'Renamed everywhere the project names it'}
              onChange={e => setNodes(ns => ns.map(n => (n.id === selectedNode.id ? { ...n, data: { ...n.data, name: e.target.value } } : n)))}
            />
            <button
              type="button"
              style={styles.small}
              disabled={isUsed(selectedNode)}
              title={isUsed(selectedNode) ? 'Records name this key, so it cannot be removed' : 'Remove this key from the schema'}
              onClick={() => removeKey(selectedNode.id)}
            >
              Remove key
            </button>
            {isUsed(selectedNode) && <span style={styles.note}>🔒 Records name this key: it can be moved, not renamed or removed.</span>}
          </div>
          <div style={styles.note}>Which values of {nameOf[selectedNode.id] || 'this key'} are expected (only the missing-data counts read this):</div>
          {ROLE_ORDER.map(role => (
            <label key={role} style={{ ...styles.row, marginTop: 0, cursor: 'pointer' }}>
              <input
                type="radio"
                name="schema-canvas-role"
                checked={roleOf(selectedNode.id) === role}
                onChange={() => setRoles(r => ({ ...r, [selectedNode.id]: role }))}
              />
              <span><b>{ROLE_LABEL[role]}</b>: {meanings[role] ?? ''}</span>
            </label>
          ))}
          {roleOf(selectedNode.id) === 'ragged' && (
            <div style={{ marginLeft: 22 }}>
              <label style={{ ...styles.row, marginTop: 0, cursor: 'pointer' }}>
                <input
                  type="checkbox"
                  data-testid="ragged-shared"
                  checked={raggedShared}
                  onChange={e => setRaggedShared(e.target.checked)}
                />
                <span>{raggedWords.shared} (all ragged keys)</span>
              </label>
              {!raggedShared && <div style={styles.note}>{raggedWords.own}</div>}
            </div>
          )}
        </div>
      )}
      {selectedEdge && (
        <div style={styles.strip}>
          <div style={{ ...styles.row, marginTop: 0 }}>
            <span style={styles.mono}>{nameOf[selectedEdge.source]} → {nameOf[selectedEdge.target]}</span>
            <span>applies</span>
            <select value={whenKey} onChange={e => { setWhenKey(e.target.value); setWhen(e.target.value, whenText) }} style={styles.select}>
              <option value="">always</option>
              {nodes.map(n => <option key={n.id} value={n.id}>when {nameOf[n.id]}</option>)}
            </select>
            {whenKey && (
              <>
                <span>=</span>
                <input
                  style={styles.input}
                  value={whenText}
                  placeholder="ROM (or several: 6MWT, 10MWT)"
                  onChange={e => { setWhenText(e.target.value); setWhen(whenKey, e.target.value) }}
                  autoFocus
                />
              </>
            )}
            <button
              type="button"
              style={styles.small}
              onClick={() => { setEdges(es => es.filter(e => e.id !== selectedEdge.id)); setSelected(null) }}
            >
              Remove connection
            </button>
          </div>
        </div>
      )}
      {!selectedNode && !selectedEdge && (
        <div style={styles.hint}>
          Click a key to see its path from the first key, rename it or say which of its values are expected.
          Click a connection to say which values it is for (task = ROM). Backspace removes what is selected.
        </div>
      )}

      {!exact && (
        <div style={styles.warn}>
          The stored key chains cannot be drawn exactly (two chains share a conditional step). Saving replaces
          them with what is drawn.
        </div>
      )}
      <div style={styles.chains} data-testid="schema-canvas-notes">
        {result.notes.map(n => <div key={n} style={styles.note}>{n}</div>)}
        {problems.map(p => <div key={p} style={styles.problem}>{p}</div>)}
        {flattens && (
          <div style={styles.warn}>
            This drawing has key chains, so saving declares the keys as one list: the stored branches are replaced.
          </div>
        )}
        {plan.remove.length > 0 && problems.length === 0 && (
          <div style={styles.note}>Saving deletes the key chain{plan.remove.length > 1 ? 's' : ''}: {plan.remove.join(', ')}.</div>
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
          title={problems.length > 0 ? 'Fix the problems listed above first' : changed ? 'Save the keys, their chains and their roles' : 'Nothing has changed'}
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
  body: { display: 'flex', gap: 8, height: 'min(56vh, 520px)' },
  canvas: { flex: 1, minWidth: 0, border: '1px solid #2a2a4a', borderRadius: 4, background: '#101024' },
  row: { display: 'flex', alignItems: 'center', gap: 6, marginTop: 6, fontSize: 12, color: '#bbb' },
  hint: { marginTop: 6, fontSize: 11, color: '#888', lineHeight: 1.4 },
  mono: { fontFamily: 'monospace', fontSize: 12, color: '#ddd' },
  select: { background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '2px 4px' },
  input: { flex: 1, minWidth: 0, background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '3px 6px' },
  small: { background: '#22223f', border: '1px solid #3a3a5a', borderRadius: 3, color: '#ccc', fontSize: 11, padding: '3px 9px', cursor: 'pointer' },
  strip: { marginTop: 8, padding: '6px 8px', border: '1px solid #2a2a4a', borderRadius: 4, display: 'flex', flexDirection: 'column', gap: 5 },
  path: { fontFamily: 'monospace', fontSize: 13, color: '#e6e9ff' },
  tagNote: { fontSize: 9, color: '#e0b050', marginTop: 1 },
  chains: { marginTop: 8, display: 'flex', flexDirection: 'column', gap: 3 },
  note: { fontSize: 11, color: '#999' },
  warn: { marginTop: 6, fontSize: 11, color: '#e0b050' },
  problem: { fontSize: 11, color: '#e07070' },
}
