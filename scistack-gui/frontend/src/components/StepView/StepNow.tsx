/**
 * NOW: how the step stands in the database at this moment. Its verdict, then
 * its inputs and outputs side by side at every location the tab covers.
 *
 * The verdict line paints at once from the node (scidb's, attached by the
 * canvas build); the table is the `step` part of `data_view`, asked with the
 * node's own question (`data.judged_as`), so the two cannot disagree. Every
 * state, count and sentence is scidb's (`scidb.provenance.data_view.step_view`).
 */

import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import type { Node } from '@xyflow/react'
import { callBackend } from '../../api'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { inputSource, type GraphPayload } from '../../sidePanel/pipelineTreeCore'
import { LatestOnly } from '../DAG/latestOnly'
import { statesForReason, type StepVerdict } from '../DAG/stepVerdict'
import CellPane, { type Selected } from '../DataView/CellPane'
import LocationTable, { StateFilter, useLocationRows, type RunBeside } from '../DataView/LocationTable'
import { judgedColumns, notInRun, type Column, type DataViewReply } from '../DataView/dataView'
import { styles } from '../DataView/dataViewStyles'
import { openDataView } from '../DataView/openDataView'

type StepReply = DataViewReply & { verdict: StepVerdict }

interface Props {
  functionName: string
  /** The step's node on the open canvas; null when it is not on it. */
  node: Node | null
  graph: GraphPayload
  onGoTo: (nodeId: string) => void
  /** The run The Diff shows: a column here, whose outcomes filter the rows. */
  run: RunBeside | null
  /** How many of the table's locations that run did not cover. */
  onNotInRun: (n: number | null) => void
}

/** Mounted once per step (its parent keys it). */
export default function StepNow({ functionName, node, graph, onGoTo, run, onNotInRun }: Props) {
  const data = node?.data as { verdict?: StepVerdict; judged_as?: Record<string, unknown> } | undefined
  const [reply, setReply] = useState<StepReply | null>(null)
  const [error, setError] = useState('')
  const [selected, setSelected] = useState<Selected | null>(null)
  const [source, setSource] = useState('')
  const columns = useMemo(() => reply?.columns ?? [], [reply])
  // The tiles are about the step: they filter by what it writes, and their
  // counts are the verdict's own (one per combination, not per input row).
  const judged = useMemo(() => judgedColumns(columns), [columns])
  const table = useLocationRows('StepView', reply, judged, undefined, run)
  const runColumn = run?.column
  const missed = useMemo(() => (reply && runColumn ? notInRun(table.rows, runColumn) : null), [reply, table.rows, runColumn])
  useEffect(() => { onNotInRun(missed) }, [missed, onNotInRun])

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

  const verdict = reply?.verdict ?? data?.verdict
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
      {verdict && (
        <div data-testid="step-now-verdict">
          <b>{verdict.status_line}</b>
          {verdict.reasons.map((r, i) => (
            <div key={i}>
              <button type="button" style={styles.linkBtn} data-testid="step-now-reason"
                title="Show only these locations below"
                onClick={() => {
                  const states = statesForReason(r.kind)
                  table.setStates(states.length ? states : null)
                }}
              >{r.text}</button>
            </div>
          ))}
        </div>
      )}
      <div style={{ ...styles.filters, margin: '6px 0', alignItems: 'center' }}>
        {reply && reply.within_text && (
          <span data-testid="step-within">Within: <b>{reply.within_text}</b></span>
        )}
        {reply && (
          <span data-testid="step-now-unit" title="The tiles count the step's own results, one per combination it runs. Its inputs are columns of the table; their own step's view counts them.">
            {judged.map(c => c.variable).join(', ')}{reply.verdict.level?.length ? ` per ${reply.verdict.level.join(', ')}` : ''}:
          </span>
        )}
        {reply && <StateFilter reply={reply} table={table} who="StepView now" judged={reply.verdict.state_counts} />}
        {reply && (
          <button type="button" style={styles.linkBtn}
            title="Open the Data view on these variables at every location, whatever this tab is limited to"
            onClick={() => openDataView({ variables: columns.map(c => c.variable), functionName, everything: true })}
          >Show everything ▸</button>
        )}
      </div>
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
              onSelect={setSelected}
              onHeader={openHeader}
              canClick={col => col.role === 'input' && node !== null}
              headerHint="An input. Click to go to the step that made it."
            />
          </div>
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
