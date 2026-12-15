/**
 * The schema canvas: the key chains, drawn.
 *
 * Keys are listed on the right and dragged onto the canvas; a connection
 * `task → group` says "group follows task". Where a key branches, each
 * branch says which values it is for (`task = ROM`). Each key is one node.
 *
 * It is an editor over the scoped key orders and stores nothing else: what
 * the drawing means, and the writes that save it, are `keyChainGraph.ts`;
 * what a chain does is scidb's (`scidb.store.key_orders.chain_for`). Node
 * positions are laid out on open and not kept.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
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
  chainLine, chainsOfGraph, connectRefusal, drawsExactly, graphOfOrders, savePlan,
  type KeyGraph, type StoredOrder,
} from './keyChainGraph'

const DRAG_TYPE = 'application/x-scistack-schema-key'
const NODE_W = 110
const NODE_H = 34

type KeyEdgeData = { when: KeyScope }
type CanvasEdge = Edge<KeyEdgeData>

const nodeOf = (key: string, x: number, y: number): Node => ({
  id: key,
  position: { x, y },
  data: { label: key },
  sourcePosition: Position.Right,
  targetPosition: Position.Left,
  style: nodeStyle,
})

const edgeOf = (source: string, target: string, when: KeyScope): CanvasEdge => ({
  id: `${source}->${target}`,
  source,
  target,
  data: { when },
  label: scopeText(when) || undefined,
  markerEnd: { type: MarkerType.ArrowClosed, color: '#7a8fd0' },
  style: { stroke: '#7a8fd0' },
  labelStyle: { fill: '#e0b050', fontSize: 11 },
  labelBgStyle: { fill: '#16162e' },
})

/** Left-to-right layout of the stored chains. */
function laidOut(graph: KeyGraph): { nodes: Node[]; edges: CanvasEdge[] } {
  const g = new dagre.graphlib.Graph()
  g.setGraph({ rankdir: 'LR', nodesep: 24, ranksep: 70 })
  g.setDefaultEdgeLabel(() => ({}))
  for (const key of graph.nodes) g.setNode(key, { width: NODE_W, height: NODE_H })
  for (const e of graph.edges) g.setEdge(e.source, e.target)
  dagre.layout(g)
  return {
    nodes: graph.nodes.map(key => {
      const at = g.node(key)
      return nodeOf(key, (at?.x ?? 0) - NODE_W / 2, (at?.y ?? 0) - NODE_H / 2)
    }),
    edges: graph.edges.map(e => edgeOf(e.source, e.target, e.when)),
  }
}

interface Props {
  orders: StoredOrder[]
  /** Called after a save, with nothing: the owner reads the orders again. */
  onSaved: () => void
}

function Canvas({ orders, onSaved }: Props) {
  const allKeys = useMemo(() => orders.find(o => o.name === 'default')?.keys ?? [], [orders])
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([])
  const [edges, setEdges, onEdgesChange] = useEdgesState<CanvasEdge>([])
  const [selected, setSelected] = useState<string | null>(null)
  const [message, setMessage] = useState('')
  const [saving, setSaving] = useState(false)
  const { screenToFlowPosition, fitView } = useReactFlow()
  const wrap = useRef<HTMLDivElement>(null)

  // (Re)draw from what is stored: on open and after every save.
  const storedText = JSON.stringify(orders)
  useEffect(() => {
    const drawn = laidOut(graphOfOrders(orders))
    setNodes(drawn.nodes)
    setEdges(drawn.edges)
    setSelected(null)
    setMessage('')
    console.info('[SchemaCanvas] drawn from', orders.length, 'orders:', drawn.nodes.length, 'keys,', drawn.edges.length, 'edges')
    window.setTimeout(() => fitView({ padding: 0.15 }), 0)
  }, [storedText]) // eslint-disable-line react-hooks/exhaustive-deps

  const graph: KeyGraph = useMemo(() => ({
    nodes: nodes.map(n => n.id),
    edges: edges.map(e => ({ source: e.source, target: e.target, when: e.data?.when ?? {} })),
  }), [nodes, edges])
  const result = useMemo(() => chainsOfGraph(graph), [graph])
  const plan = useMemo(() => savePlan(orders, result.chains), [orders, result])
  const changed = plan.set.length > 0 || plan.remove.length > 0
  const exact = useMemo(() => drawsExactly(orders), [orders])

  const onConnect = useCallback((c: Connection) => {
    if (!c.source || !c.target) return
    const refusal = connectRefusal(graph, c.source, c.target)
    if (refusal) { setMessage(refusal); return }
    setMessage('')
    const id = `${c.source}->${c.target}`
    setEdges(es => [...es, edgeOf(c.source, c.target, {})])
    // A second way out of a key is a branch: go straight to its condition.
    if (graph.edges.some(e => e.source === c.source)) setSelected(id)
  }, [graph, setEdges])

  const onDrop = useCallback((ev: React.DragEvent) => {
    ev.preventDefault()
    const key = ev.dataTransfer.getData(DRAG_TYPE)
    if (!key || nodes.some(n => n.id === key)) return
    const at = screenToFlowPosition({ x: ev.clientX, y: ev.clientY })
    setNodes(ns => [...ns, nodeOf(key, at.x - NODE_W / 2, at.y - NODE_H / 2)])
  }, [nodes, screenToFlowPosition, setNodes])

  const addKey = (key: string) => {
    if (nodes.some(n => n.id === key)) return
    const lowest = Math.max(0, ...nodes.map(n => n.position.y))
    setNodes(ns => [...ns, nodeOf(key, 0, lowest + NODE_H + 24)])
  }

  const selectedEdge = edges.find(e => e.id === selected) ?? null
  const setWhen = (key: string, text: string) => {
    if (!selectedEdge) return
    const values = parseValues(text)
    const when: KeyScope = key && values.length > 0 ? { [key]: values } : {}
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
    try {
      // Deletes first, so a chain renamed by its values frees its scope.
      for (const name of plan.remove) await callBackend('delete_key_order', { name })
      for (const order of plan.set) await callBackend('set_key_order', order)
      console.info('[SchemaCanvas] saved', plan)
      setMessage('')
      onSaved()
    } catch (err) {
      // Earlier writes of this save stay written: read again to show what is stored.
      setMessage((err as Error).message)
      onSaved()
    } finally {
      setSaving(false)
    }
  }

  const placed = new Set(nodes.map(n => n.id))
  return (
    <div data-testid="schema-canvas">
      <div style={styles.body}>
        <div
          ref={wrap}
          style={styles.canvas}
          onDragOver={ev => { ev.preventDefault(); ev.dataTransfer.dropEffect = 'move' }}
          onDrop={onDrop}
        >
          <ReactFlow
            nodes={nodes}
            edges={edges.map(e => (e.id === selected ? { ...e, style: { stroke: '#e0b050', strokeWidth: 2 } } : e))}
            onNodesChange={onNodesChange}
            onEdgesChange={onEdgesChange}
            onConnect={onConnect}
            onEdgeClick={(_, e) => setSelected(e.id)}
            onPaneClick={() => setSelected(null)}
            onEdgesDelete={() => setSelected(null)}
            colorMode="dark"
            fitView
            proOptions={{ hideAttribution: true }}
          >
            <Background />
            <Controls showInteractive={false} />
          </ReactFlow>
        </div>
        <div style={styles.keyList}>
          <div style={styles.listTitle}>Schema keys</div>
          {allKeys.map(key => (
            <div
              key={key}
              draggable={!placed.has(key)}
              onDragStart={ev => { ev.dataTransfer.setData(DRAG_TYPE, key); ev.dataTransfer.effectAllowed = 'move' }}
              onDoubleClick={() => addKey(key)}
              style={{ ...styles.keyItem, ...(placed.has(key) ? styles.keyPlaced : {}) }}
              title={placed.has(key) ? 'On the canvas' : 'Drag onto the canvas (or double-click)'}
            >
              {key}
            </div>
          ))}
        </div>
      </div>

      {selectedEdge ? (
        <div style={styles.row}>
          <span style={styles.mono}>{selectedEdge.source} → {selectedEdge.target}</span>
          <span>applies when</span>
          <select value={whenKey} onChange={e => { setWhenKey(e.target.value); setWhen(e.target.value, whenText) }} style={styles.select}>
            <option value="">always</option>
            {allKeys.map(k => <option key={k} value={k}>{k}</option>)}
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
      ) : (
        <div style={styles.hint}>
          Drag from a key&apos;s right port to another key&apos;s left port. Click a connection to say which
          values it is for. Select a key or connection and press Backspace to remove it.
        </div>
      )}

      {!exact && (
        <div style={styles.warn}>
          The stored orders cannot be drawn exactly (two chains share a conditional step). Saving replaces
          them with what is drawn below.
        </div>
      )}
      <div style={styles.chains} data-testid="schema-canvas-chains">
        {result.chains.map(c => <div key={chainLine(c)} style={styles.mono}>{chainLine(c)}</div>)}
        {result.notes.map(n => <div key={n} style={styles.note}>{n}</div>)}
        {result.problems.map(p => <div key={p} style={styles.problem}>{p}</div>)}
        {plan.remove.length > 0 && result.problems.length === 0 && (
          <div style={styles.note}>Saving deletes the order{plan.remove.length > 1 ? 's' : ''}: {plan.remove.join(', ')}.</div>
        )}
      </div>
      {message && <div style={styles.problem}>{message}</div>}
      <div style={styles.row}>
        <span style={{ flex: 1 }} />
        <button
          type="button"
          style={styles.small}
          disabled={saving || !changed || result.problems.length > 0}
          onClick={() => void save()}
          title={result.problems.length > 0 ? 'Fix the problems listed above first' : changed ? 'Store these chains as key orders' : 'Nothing has changed'}
        >
          Save chains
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
  body: { display: 'flex', gap: 8, height: 300 },
  canvas: { flex: 1, minWidth: 0, border: '1px solid #2a2a4a', borderRadius: 4, background: '#101024' },
  keyList: { flex: '0 0 120px', overflowY: 'auto', border: '1px solid #2a2a4a', borderRadius: 4, padding: 6 },
  listTitle: { fontSize: 10, fontWeight: 700, color: '#777', textTransform: 'uppercase', letterSpacing: 0.6, marginBottom: 6 },
  keyItem: {
    fontFamily: 'monospace', fontSize: 12, color: '#e6e9ff', background: '#22264a', border: '1px solid #5b7fd6',
    borderRadius: 4, padding: '4px 6px', marginBottom: 4, cursor: 'grab', userSelect: 'none',
  },
  keyPlaced: { opacity: 0.4, cursor: 'default', borderStyle: 'dashed' },
  row: { display: 'flex', alignItems: 'center', gap: 6, marginTop: 6, fontSize: 12, color: '#bbb' },
  hint: { marginTop: 6, fontSize: 11, color: '#888', lineHeight: 1.4 },
  mono: { fontFamily: 'monospace', fontSize: 12, color: '#ddd' },
  select: { background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '2px 4px' },
  input: { flex: 1, minWidth: 0, background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '3px 6px' },
  small: { background: '#22223f', border: '1px solid #3a3a5a', borderRadius: 3, color: '#ccc', fontSize: 11, padding: '3px 9px', cursor: 'pointer' },
  chains: { marginTop: 8, display: 'flex', flexDirection: 'column', gap: 3 },
  note: { fontSize: 11, color: '#999' },
  warn: { marginTop: 6, fontSize: 11, color: '#e0b050' },
  problem: { fontSize: 11, color: '#e07070' },
}
