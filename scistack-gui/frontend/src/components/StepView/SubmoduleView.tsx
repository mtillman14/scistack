/**
 * A submodule in the panel below the canvas (docs/claude/submodule-step-view.md):
 * its steps, one line each, then one table of every record that comes out of
 * it, each in the worst state of any step inside that leads to it.
 *
 * The list is the submodule node's own data (`data.inside`), so it cannot
 * disagree with the node's colour. The table is the `submodule` part of
 * `data_view`, asked with those steps' own questions; its counts are the bar's.
 */

import { useEffect, useMemo, useState } from 'react'
import { callBackend } from '../../api'
import { useStepView } from '../../context/StepViewContext'
import type { InputSource } from '../../sidePanel/pipelineTreeCore'
import CellPane, { type Selected } from '../DataView/CellPane'
import LocationTable, { useLocationRows } from '../DataView/LocationTable'
import { judgedColumns, type DataViewReply } from '../DataView/dataView'
import { styles } from '../DataView/dataViewStyles'
import { startedText, type RunSummary } from '../RunReport/runReportTypes'
import StepLine, { TONE_COLOR } from './StepLine'
import { Standing } from './StepNow'
import { standingText, stepsOf, type GroupStatus, type Inside, type InsideSubmodule } from './submodule'
import { useStepReply } from './useStepReply'

type SubmoduleReply = DataViewReply & { group: GroupStatus }

interface Props {
  sub: InsideSubmodule
  boxes: { box: React.CSSProperties; now: React.CSSProperties; title: React.CSSProperties }
  onOpen: (ref: string) => void
  /** Where a variable of the table comes from. */
  sourceOf: (variable: string) => InputSource
  onGoTo: (source: InputSource) => void
}

/** The switch, remembered while the page is open. */
let everythingOn = false

/** Mounted once per submodule (its parent keys it). */
export default function SubmoduleView({ sub, boxes, onOpen, sourceOf, onGoTo }: Props) {
  const steps = useMemo(() => stepsOf(sub), [sub])
  const latest = useLatestRuns(steps.map(s => ({ ref: s.ref, function_name: s.label, outputs: s.judged_as?.outputs ?? [] })))
  const asked = steps.filter(s => s.judged_as)
  return (
    <>
      <div style={boxes.box} data-testid="submodule-steps">
        <div style={boxes.title}>Steps</div>
        {sub.inside.map(e => (
          <StepLine
            key={e.ref}
            testid="submodule-step"
            state={e.state ?? 'none'}
            glyph={glyphOf(e)}
            color={TONE_COLOR[e.state === 'green' ? (glyphOf(e) === '✕' ? 'warn' : 'ok') : e.state === 'red' ? 'bad' : 'neutral']}
            name={e.kind === 'submodule' ? `${e.title} (${stepsOf(e).length} steps)` : e.title}
            text={standingText(e)}
            right={runText(newest(e.kind === 'step' ? [latest[e.ref]] : stepsOf(e).map(s => latest[s.ref])))}
            title={e.kind === 'submodule' ? 'Open this submodule here' : 'Open this step here. The canvas stays where it is.'}
            onClick={() => onOpen(e.ref)}
          />
        ))}
        {sub.inside.length === 0 && <div style={styles.muted}>This submodule has no steps.</div>}
      </div>
      <div style={{ ...boxes.box, ...boxes.now }} data-testid="submodule-now">
        <div style={{ ...boxes.title, color: '#0e7490' }}>How it stands now</div>
        {asked.length > 0
          ? <SubmoduleNow sub={sub} onOpen={onOpen} sourceOf={sourceOf} onGoTo={onGoTo} />
          : <div style={styles.muted}>No step inside names what it writes, so there is nothing to show per record.</div>}
      </div>
    </>
  )
}

function SubmoduleNow({ sub, onOpen, sourceOf, onGoTo }: Omit<Props, 'boxes'>) {
  const [everything, setEverything] = useState(everythingOn)
  const [selected, setSelected] = useState<Selected | null>(null)
  const steps = stepsOf(sub).filter(s => s.judged_as).map(s => ({ ref: s.ref, title: s.title, judged_as: s.judged_as }))
  const drawn = { counts: sub.group?.state_counts ?? null, state: sub.state }
  // The node's counts are part of the question: a refresh that moved the bar
  // asks again, so the two are never of different moments for long.
  const { reply, error, load } = useStepReply<SubmoduleReply>(
    sub.label, JSON.stringify([sub.pipeline_id, sub.output_variables, steps, drawn]),
    { part: 'submodule', pipeline_id: sub.pipeline_id, name: sub.label, variables: sub.output_variables, steps, drawn },
  )
  const columns = useMemo(() => reply?.columns ?? [], [reply])
  const judged = useMemo(() => judgedColumns(columns), [columns])
  const shown = useMemo(() => columns.filter(c => everything || c.role !== 'inside'), [columns, everything])
  const insideOnly = columns.length - columns.filter(c => c.role !== 'inside').length
  const table = useLocationRows('StepView', reply, judged)
  const group = reply?.group
  return (
    <div>
      {sub.why && sub.why.ref === null && (
        <div data-testid="submodule-waits" style={{ margin: '4px 0' }}>
          It {sub.why.text}. Nothing inside needs to run until that is up to date.
        </div>
      )}
      <div style={{ ...styles.filters, margin: '6px 0', alignItems: 'center' }}>
        {reply?.within_text && <span data-testid="step-within">Within: <b>{reply.within_text}</b></span>}
        {group && <Standing parts={group.standing} table={table} />}
        {insideOnly > 0 && (
          <label style={{ cursor: 'pointer' }} title="Adds the variables that are made and used up inside. The bar and the counts stay the same.">
            <input type="checkbox" checked={everything} data-testid="show-inside" onChange={e => {
              console.info(`[StepView] ${sub.label}: every variable inside ${e.target.checked ? 'on' : 'off'}`)
              everythingOn = e.target.checked
              setEverything(everythingOn)
            }} />
            {' '}Show every variable inside ({insideOnly} more)
          </label>
        )}
      </div>
      {group && group.starts_at.length > 0 && (
        <div data-testid="starts-at" style={{ margin: '4px 0' }}>
          <b>Starts at:</b>
          {group.starts_at.map((s, i) => (
            <div key={`${s.ref}:${i}`} style={{ marginLeft: 12 }}>
              <button type="button" style={{ ...styles.linkBtn, textAlign: 'left' }} onClick={() => onOpen(s.ref)}>{s.label}</button>: {s.text}
            </div>
          ))}
        </div>
      )}
      {group && group.to_run.length > 0 && (
        <div data-testid="to-run" style={{ margin: '4px 0' }}><b>Run, in this order:</b> {group.to_run.map(s => s.label).join(', ')}</div>
      )}
      {error && <div style={styles.error}>{error}</div>}
      {!reply && !error && <div style={styles.muted}>Reading each location…</div>}
      {reply && (
        <div style={{ display: 'flex', alignItems: 'flex-start' }}>
          <div style={{ flex: 1, overflowX: 'auto' }}>
            <LocationTable
              columns={shown}
              table={table}
              selected={selected}
              onSelect={setSelected}
              onHeader={col => onGoTo(sourceOf(col.variable))}
              headerHint="Click to go to the step that makes it."
            />
          </div>
          {selected && (
            <CellPane selected={selected} onChanged={load} onClose={() => setSelected(null)} onCloseView={() => undefined} showPreview />
          )}
        </div>
      )}
    </div>
  )
}

const glyphOf = (e: Inside) => (e.kind === 'step' ? e.glyph : e.state === 'green' ? '✓' : e.state === 'red' ? '✕' : '○')

type Latest = Record<string, RunSummary | null>

function newest(runs: (RunSummary | null | undefined)[]): RunSummary | null {
  const known = runs.filter((r): r is RunSummary => Boolean(r))
  return known.reduce<RunSummary | null>((a, b) => (a && (a.started_at ?? '') >= (b.started_at ?? '') ? a : b), null)
}

const runText = (r: RunSummary | null) => (r ? `latest run ${startedText(r.started_at)} · ${r.verdict_glyph} ${r.status_line}` : '')

/** Each step's own newest run, read again when a run ends. */
function useLatestRuns(steps: { ref: string; function_name: string; outputs: string[] }[]): Latest {
  const { runsEnded } = useStepView()
  const [latest, setLatest] = useState<Latest>({})
  const question = JSON.stringify(steps)
  useEffect(() => {
    let left = false
    callBackend('run_report', { part: 'latest', steps: JSON.parse(question) })
      .then(r => { if (!left) setLatest((r as { runs: Latest }).runs) })
      .catch(err => console.warn(`[StepView] latest runs not read: ${(err as Error).message}`))
    return () => { left = true }
  }, [question, runsEnded])
  return latest
}
