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

import { useEffect, useMemo, useRef, useState } from 'react'
import { callBackend, isVSCodeMode, revealInOs } from '../../api'
import type { InputSource } from '../../sidePanel/pipelineTreeCore'
import type { StandingPart, StepVerdict } from '../DAG/stepVerdict'
import CellPane, { stepsText, type Selected } from '../DataView/CellPane'
import Leftovers from '../DataView/Leftovers'
import LocationTable, { useLocationRows, type LocationRows, type RunBeside } from '../DataView/LocationTable'
import { judgedColumns, type Column, type DataViewReply, type OutcomeCell, type Row } from '../DataView/dataView'
import { styles } from '../DataView/dataViewStyles'
import { openDataView } from '../DataView/openDataView'
import { useStepReply } from './useStepReply'

type StepReply = DataViewReply & {
  verdict: StepVerdict
  /** A plot step's own (scidb `data_view._figures`): the keys one figure is
   *  drawn per, and a warning when figures share a file. */
  figures?: { per: string[]; shared: string } | null
  /** Why a Run would be refused now (a Parameter with no value, an input with
   *  no data...), in the run's own words (execution_service.cannot_run_reason). */
  cannot_run?: string | null
}

/** What the table needs of the run The Diff shows. */
export interface ShownRun extends RunBeside {
  runId: string
  feeds: Record<string, string[]>
}

interface Props {
  functionName: string
  nodeId: string | null
  /** The question the step's node was judged on (`data.judged_as`). */
  judgedAs: Record<string, unknown> | null
  /** Where an input comes from; null when the step is neither on the open
   *  canvas nor in a submodule on it. */
  sourceOf: ((variable: string) => InputSource) | null
  onGoTo: (source: InputSource) => void
  /** The states whose rows were asked for (`StepTarget.states`). */
  states?: string[]
  /** The run The Diff shows: a column here, whose outcomes filter the rows. */
  run: ShownRun | null
}

/** Mounted once per step (its parent keys it). */
export default function StepNow({ functionName, nodeId, judgedAs, sourceOf, onGoTo, states, run }: Props) {
  const [selected, setSelected] = useState<Selected | null>(null)
  const [source, setSource] = useState('')
  const [did, setDid] = useState<{ cell: OutcomeCell; row: Row } | null>(null)

  // A canvas refresh re-sends the node; only a changed question asks again.
  const { reply, error, load } = useStepReply<StepReply>(
    functionName, JSON.stringify([functionName, nodeId, judgedAs]),
    { part: 'step', function_name: functionName, node_id: nodeId, judged_as: judgedAs },
  )
  const columns = useMemo(() => reply?.columns ?? [], [reply])
  // The sentence is about the step: its counts filter by what it writes.
  const judged = useMemo(() => judgedColumns(columns), [columns])
  const table = useLocationRows('StepView', reply, judged, states, run)
  const runColumn = run?.column
  // Asked for some rows (a chip): bring them into view, past the run above.
  const box = useRef<HTMLDivElement>(null)
  const loaded = reply !== null
  useEffect(() => { if (states && loaded) box.current?.scrollIntoView({ block: 'start' }) }, [states, loaded])

  const openHeader = (col: Column) => {
    if (!sourceOf) return
    const from = sourceOf(col.variable)
    if (from.kind === 'elsewhere') setSource(from.text)
    else onGoTo(from)
  }

  return (
    <div ref={box}>
      {!sourceOf && (
        <div style={styles.muted} data-testid="step-not-on-canvas">
          This step is not on the open canvas (or is on it more than once), so every use of {functionName} is judged together.
        </div>
      )}
      {reply?.cannot_run && (
        <div role="alert" style={styles.error} data-testid="step-cannot-run"><b>✕ This step can&apos;t run:</b> {reply.cannot_run}.</div>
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
      <Leftovers columns={judged} onDeleted={() => { setSelected(null); load() }} />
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
              canClick={col => col.role === 'input' && sourceOf !== null}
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
export function Standing({ parts, table }: { parts: StandingPart[]; table: LocationRows }) {
  const on = (state: string) => table.states?.includes(state) ?? false
  const pick = (state: string | null) => {
    console.info(`[StepView] rows: ${state ?? 'every state'}`)
    table.setStates(state === null ? null : [state])
  }
  // The filtered count went to 0 (a re-run, a delete): its link is gone.
  const stranded = table.states !== null && !parts.some(p => p.state && on(p.state))
  return (
    <span data-testid="step-standing">
      {parts.map((p, i) => (
        <span key={i}>
          {i > 0 && ' · '}
          {p.state
            ? (
              <button type="button" data-standing={p.state} aria-pressed={on(p.state)}
                style={{ ...styles.linkBtn, textAlign: 'left', fontWeight: on(p.state) ? 700 : 400 }}
                title={on(p.state) ? 'Show every row again' : 'Show only these rows'}
                onClick={() => pick(on(p.state) ? null : p.state)}
              >{p.text}</button>
            )
            : p.text}
        </span>
      ))}
      {stranded && <>{' · '}<button type="button" style={styles.linkBtn} data-testid="show-every-row" onClick={() => pick(null)}>Show every row</button></>}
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
