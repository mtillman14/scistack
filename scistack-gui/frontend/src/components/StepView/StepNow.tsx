/**
 * NOW: how the step stands in the database at this moment: its inputs and
 * outputs side by side at every location the tab covers. One sentence sums it
 * up; each count in it keeps only those rows (user, 2026-12-26: no tiles, they
 * repeated The Diff's). It is right whichever run is shown above, or none.
 *
 * The table is the `step` part of `data_view`, asked with the
 * node's own question (`data.judged_as`), so the two cannot disagree. Every
 * state, count and sentence is scidb's (`scidb.provenance.data_view.step_view`).
 */

import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import type { Node } from '@xyflow/react'
import { callBackend, isVSCodeMode, revealInOs } from '../../api'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { inputSource, type GraphPayload } from '../../sidePanel/pipelineTreeCore'
import { LatestOnly } from '../DAG/latestOnly'
import type { StandingPart, StepVerdict } from '../DAG/stepVerdict'
import CellPane, { stepsText, type Selected } from '../DataView/CellPane'
import LocationTable, { useLocationRows, type LocationRows, type RunBeside } from '../DataView/LocationTable'
import { judgedColumns, type CellState, type Column, type DataViewReply, type OutcomeCell, type Row } from '../DataView/dataView'
import { styles } from '../DataView/dataViewStyles'
import { openDataView } from '../DataView/openDataView'

type StepReply = DataViewReply & {
  verdict: StepVerdict
  /** A plot step's own (scidb `data_view._figures`): the keys one figure is
   *  drawn per, and a warning when figures share a file. */
  figures?: { per: string[]; shared: string } | null
}

/** What the table needs of the run The Diff shows. */
export interface ShownRun extends RunBeside {
  runId: string
  feeds: Record<string, string[]>
}

interface Props {
  functionName: string
  /** The step's node on the open canvas; null when it is not on it. */
  node: Node | null
  graph: GraphPayload
  onGoTo: (nodeId: string) => void
  /** The run The Diff shows: a column here, whose outcomes filter the rows. */
  run: ShownRun | null
}

/** Mounted once per step (its parent keys it). */
export default function StepNow({ functionName, node, graph, onGoTo, run }: Props) {
  const data = node?.data as { judged_as?: Record<string, unknown> } | undefined
  const [reply, setReply] = useState<StepReply | null>(null)
  const [error, setError] = useState('')
  const [selected, setSelected] = useState<Selected | null>(null)
  const [source, setSource] = useState('')
  const [did, setDid] = useState<{ cell: OutcomeCell; row: Row } | null>(null)
  const columns = useMemo(() => reply?.columns ?? [], [reply])
  // The sentence is about the step: its counts filter by what it writes.
  const judged = useMemo(() => judgedColumns(columns), [columns])
  const table = useLocationRows('StepView', reply, judged, undefined, run)
  const runColumn = run?.column

  // A canvas refresh re-sends the node; only a changed question asks again.
  const question = JSON.stringify([functionName, node?.id ?? null, data?.judged_as ?? null])
  const current = useRef(question)
  current.current = question
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  const fetchStep = async (trigger: string, coalesced: number) => {
    if (!mounted.current) return
    const t0 = performance.now()
    const left = () => {
      if (mounted.current && current.current === question) return false
      console.info(`[StepView] reply for ${functionName} dropped after ${Math.round(performance.now() - t0)} ms: the view moved on`)
      return true
    }
    try {
      const r = await callBackend('data_view', {
        part: 'step', function_name: functionName, node_id: node?.id ?? null, judged_as: data?.judged_as ?? null,
      }) as StepReply
      if (left()) return
      setReply(r)
      setError('')
      console.info(`[StepView] ${functionName}: ${r.columns.length} column(s), ${r.locations.length} location(s) in ${Math.round(performance.now() - t0)} ms (${trigger}${coalesced ? `, stood in for ${coalesced} more` : ''})`)
    } catch (err) {
      if (!left()) setError((err as Error).message)
    }
  }
  const fetchRef = useRef(fetchStep)
  fetchRef.current = fetchStep
  const gate = useRef<LatestOnly | null>(null)
  if (gate.current === null) gate.current = new LatestOnly((t, n) => fetchRef.current(t, n))
  const load = useCallback((trigger = 'change here') => gate.current!.request(trigger), [])
  useEffect(() => { load('step') }, [load, question])
  useBackendMessage(useCallback((msg) => {
    const kind = (msg.type ?? msg.method) as string | undefined
    if (kind === 'dag_updated' || kind === 'run_done') load(kind)
  }, [load]))

  const openHeader = (col: Column) => {
    if (!node) return
    const from = inputSource(graph, node.id, col.variable)
    if (from.kind === 'step') onGoTo(from.node.id)
    else setSource(from.text)
  }

  return (
    <div>
      {!node && (
        <div style={styles.muted} data-testid="step-not-on-canvas">
          This step is not on the open canvas (or is on it more than once), so every use of {functionName} is judged together.
        </div>
      )}
      <div style={{ ...styles.filters, margin: '6px 0', alignItems: 'center' }}>
        {reply && reply.within_text && (
          <span data-testid="step-within">Within: <b>{reply.within_text}</b></span>
        )}
        {reply?.figures && (
          <span data-testid="step-figures-per">One figure per: <b>{reply.figures.per.join(' › ') || 'the whole dataset'}</b></span>
        )}
        {reply && <Standing parts={reply.verdict.standing} table={table} />}
        {reply && (
          <button type="button" style={styles.linkBtn}
            title="Open the Data view on these variables at every location, whatever this tab is limited to"
            onClick={() => openDataView({ variables: columns.map(c => c.variable), functionName, everything: true })}
          >Show everything ▸</button>
        )}
      </div>
      {reply?.figures?.shared && <div style={styles.warn} data-testid="step-shared-files">⚠ {reply.figures.shared}</div>}
      {error && <div style={styles.error}>{error}</div>}
      {!reply && !error && <div style={styles.muted}>Reading each location…</div>}
      {source && <div style={styles.muted} data-testid="step-input-source">{source}</div>}
      {reply && (
        <div style={{ display: 'flex', alignItems: 'flex-start' }}>
          <div style={{ flex: 1, overflowX: 'auto' }}>
            <LocationTable
              columns={columns}
              table={table}
              run={runColumn}
              selected={selected}
              onSelect={s => { setDid(null); setSelected(s) }}
              onRun={(cell, row) => { setSelected(null); setDid({ cell, row }) }}
              feeds={run?.feeds}
              onFile={openFigure}
              onHeader={openHeader}
              canClick={col => col.role === 'input' && node !== null}
              headerHint="An input. Click to go to the step that made it."
            />
          </div>
          {did && run && <RunPane key={`${run.runId}:${did.row.id}`} run={run} {...did} onClose={() => setDid(null)} />}
          {selected && (
            <CellPane
              selected={selected}
              onChanged={load}
              onClose={() => setSelected(null)}
              onCloseView={() => undefined}
              showPreview
            />
          )}
        </div>
      )}
    </div>
  )
}

/** The figure itself in a browser tab; in VS Code, its place in the file manager. */
function openFigure(path: string) {
  console.info(`[StepView] open figure ${path}`)
  if (isVSCodeMode) void revealInOs(path)
  else window.open(`/api/artifacts/file?path=${encodeURIComponent(path)}`, '_blank', 'noopener')
}

/** The step's standing, in scidb's words (`StepVerdict.standing`). A part
 *  about some rows is a link that keeps only them; again shows all. */
function Standing({ parts, table }: { parts: StandingPart[]; table: LocationRows }) {
  const [only, setOnly] = useState<string | null>(null)
  const pick = (state: string) => {
    const next = only === state ? null : state
    console.info(`[StepView] rows: ${next ?? 'every state'}`)
    setOnly(next)
    table.setStates(next === null ? null : [next as CellState])
  }
  return (
    <span data-testid="step-standing">
      {parts.map((p, i) => (
        <span key={i}>
          {i > 0 && ' · '}
          {p.state
            ? (
              <button type="button" data-standing={p.state} aria-pressed={only === p.state}
                style={{ ...styles.linkBtn, textAlign: 'left', fontWeight: only === p.state ? 700 : 400 }}
                title={only === p.state ? 'Show every row again' : 'Show only these rows'}
                onClick={() => pick(p.state)}
              >{p.text}</button>
            )
            : p.text}
        </span>
      ))}
    </span>
  )
}

/** What the run did at one row, in full: every changed value, before and now.
 *  A run too large to compare up front is compared here, for this row. */
function RunPane({ run, cell, row, onClose }: { run: ShownRun; cell: OutcomeCell; row: Row; onClose: () => void }) {
  const [text, setText] = useState(cell.detail)
  const at = row.path.filter(([k]) => run.column.keys.includes(k))
  const own = at.length === run.column.keys.length
  useEffect(() => {
    if (!cell.compare || !own) return
    let cancelled = false
    setText('Comparing with what was there before…')
    callBackend('run_report', { part: 'changes', run_id: run.runId, location: Object.fromEntries(at) })
      .then(raw => {
        const { entries } = raw as { entries: { label: string; text: string; result: string }[] }
        if (!cancelled) setText(entries.map(e => [e.label, e.text, e.result && e.result !== e.text ? `result: ${e.result}` : ''].filter(Boolean).join('\n')).join('\n'))
      })
      .catch(err => { if (!cancelled) setText((err as Error).message) })
    return () => { cancelled = true }
    // Keyed by run and row: one question per mount.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])
  return (
    <div style={styles.pane} data-testid="run-pane">
      <div style={styles.paneHead}>
        <b>This run</b> at {stepsText(at)}
        <button type="button" style={styles.close} onClick={onClose} title="Close">×</button>
      </div>
      <div style={{ whiteSpace: 'pre-wrap' }}>{text}</div>
    </div>
  )
}
