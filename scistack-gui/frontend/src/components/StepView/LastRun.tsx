/**
 * THE DIFF: what one stored run of a step did, as it was when it ended. Every
 * combination it covered is in one tile, and the tiles add up to its total; the
 * tiles switch rows of the table below on and off (StepNow's "This run"
 * column). Every count, label and sentence is scidb's
 * (scidb.provenance.run_report and run_outcomes through `run_report`); how the
 * step stands today is the box below it. The summary part costs queries only
 * and paints first; the data part reads the run's records, by itself for a
 * modest run and on request for a large one.
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import { callBackend } from '../../api'
import { useNodeFailures } from '../../context/NodeFailuresContext'
import { useStepView } from '../../context/StepViewContext'
import { openDataPreview } from '../DataPreview/dataPreview'
import { openDataView } from '../DataView/openDataView'
import { OUTCOME_COLOR } from '../DataView/outcomeColors'
import FailureGroups from '../FailureGroups'
import Tiles from '../Tiles'
import { styles } from '../RunReport/runReportStyles'
import {
  attentionOf,
  diffTitle,
  durationText,
  keysText,
  legendText,
  partId,
  settingLines,
  shapeLines,
  shouldAutoRead,
  startedText,
  switchesOf,
  verdictTone,
  type InputCard,
  type NotProduced,
  type OutputCard,
  type RunOutcomes,
  type RunReport,
  type RunReportData,
  type RunSummary,
} from '../RunReport/runReportTypes'

type DataState = RunReportData | 'loading' | { error: string }

function isData(d: DataState | undefined): d is RunReportData {
  return typeof d === 'object' && d !== null && 'rows' in d
}

interface Props {
  functionName: string
  nodeId: string | null
  /** The step's output variables: they tell two uses of one function apart. */
  outputs?: string[]
  /** The run to open on; null = the newest. */
  runId: string | null
  /** Why the step's latest run left nothing stored, when it did. */
  why?: string | null
  /** The outcomes switched on; null = all. */
  on: ReadonlySet<string> | null
  onChange: (on: Set<string>) => void
  /** The run shown, for the table below; null while there is none. */
  onShown: (report: RunReport | null) => void
}

/** Mounted once per step (its parent keys it), so nothing here outlives one. */
export default function LastRun({ functionName, nodeId, outputs, runId: openOn, why, on, onChange, onShown }: Props) {
  const { runsEnded, endedRunsOf } = useStepView()
  const { failures } = useNodeFailures()
  const [runs, setRuns] = useState<RunSummary[] | null>(null)
  const [picked, setPicked] = useState<string | null>(openOn)
  const [report, setReport] = useState<RunReport | null>(null)
  const [data, setData] = useState<Record<string, DataState>>({})
  const [error, setError] = useState('')
  const asked = useRef<Set<string>>(new Set())
  useEffect(() => { if (openOn) setPicked(openOn) }, [openOn])

  const outputsKey = JSON.stringify(outputs ?? null)
  // The step's recorded runs: the picker, and the run to open on. Read again
  // when a run ends: the newest may be a new one.
  useEffect(() => {
    let cancelled = false
    callBackend('run_report', { part: 'list', function_name: functionName, outputs: outputs?.length ? outputs : null })
      .then(raw => { if (!cancelled) setRuns((raw as { runs: RunSummary[] }).runs) })
      .catch(err => { if (!cancelled) setError((err as Error).message) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [functionName, outputsKey, runsEnded])

  // The node's own last run when it ended here: two nodes of one function can
  // share the list above, whose newest may be the other node's.
  const own = nodeId ? endedRunsOf(nodeId) : []
  const latest = own[own.length - 1] ?? runs?.[0]?.run_id ?? null
  const runId = picked ?? latest
  useEffect(() => {
    if (!runId) return
    let cancelled = false
    setError('')
    callBackend('run_report', { part: 'summary', run_id: runId })
      .then(raw => { if (!cancelled) setReport(raw as RunReport) })
      .catch(err => {
        if (cancelled) { console.debug(`[StepView] late reply for run ${runId} dropped`); return }
        setError((err as Error).message)
      })
    return () => { cancelled = true }
  }, [runId])

  const readRecords = useCallback((id: string) => {
    if (asked.current.has(id)) return
    asked.current.add(id)
    const note = (d: DataState) => setData(prev => ({ ...prev, [id]: d }))
    note('loading')
    const t0 = performance.now()
    callBackend('run_report', { part: 'data', run_id: id })
      .then(raw => {
        const d = raw as RunReportData
        console.debug(`[StepView] records of run ${id}: ${d.rows.length}/${d.total_rows} row(s) in ${Math.round(performance.now() - t0)} ms`)
        note(d)
      })
      .catch(err => {
        asked.current.delete(id)
        note({ error: (err as Error).message })
      })
  }, [])
  const shown = report && report.summary.run_id === runId ? report : null
  // A modest run's records are read right away; a large one waits for the button.
  useEffect(() => {
    if (shown && data[shown.summary.run_id] === undefined && shouldAutoRead(shown.summary)) readRecords(shown.summary.run_id)
  }, [shown, data, readRecords])

  const outcomes = shown?.outcomes ?? null
  useEffect(() => { onShown(shown) }, [shown, onShown])

  const live = nodeId ? failures[nodeId]?.groups ?? [] : []
  const none = runs !== null && runs.length === 0 && !runId
  const isLatest = !shown || latest === null || shown.summary.run_id === latest
  return (
    <>
      <div style={styles.diffTitle} data-testid="diff-title">{diffTitle(shown?.summary.started_at ?? null, isLatest)}</div>
      {why && <div style={styles.failedLine} data-testid="step-no-run">Its latest run stored nothing: {why}</div>}
      {error && <div style={styles.error}>{error}</div>}
      {!error && none && (
        <div data-testid="step-last-run-empty">
          <div style={styles.hint}>No runs of <b>{functionName}</b> are recorded yet.</div>
          <FailureGroups groups={live} nodeId={nodeId ?? ''} />
        </div>
      )}
      {!error && !none && !shown && <div style={styles.hint}>Loading…</div>}
      {!error && shown && (
        <RunView
          nodeId={nodeId}
          report={shown}
          runs={runs ?? []}
          dataState={data[shown.summary.run_id]}
          onPickRun={setPicked}
          onReadRecords={() => readRecords(shown.summary.run_id)}
          tiles={outcomes && (
            <OutcomeTiles outcomes={outcomes} on={on} onChange={onChange} />
          )}
        />
      )}
    </>
  )
}

/** Where each combination of the run ended up, and what that adds up to. */
function OutcomeTiles({ outcomes, on, onChange }: {
  outcomes: RunOutcomes; on: ReadonlySet<string> | null; onChange: (on: Set<string>) => void
}) {
  const all = switchesOf(outcomes)
  const { total } = outcomes
  return (
    <div style={{ margin: '8px 0' }}>
      <Tiles
        who="StepView diff"
        testid="diff-tiles"
        dark
        tiles={outcomes.tiles.map(t => ({
          id: t.tile, label: t.saved ? `${t.label} → ${t.saved}` : t.label, glyph: t.glyph, meaning: t.meaning,
          color: OUTCOME_COLOR[t.tone] ?? OUTCOME_COLOR.neutral,
          count: t.recorded ? t.count : null,
          parts: t.parts.map(p => ({ id: partId(t.tile, p.part), label: p.label, count: p.count })),
        }))}
        on={on ?? new Set(all)}
        onChange={onChange}
        only={{
          ...outcomes.differ,
          ids: all.filter(id => id.endsWith('/differ')),
        }}
      />
      <div style={{ marginTop: 4 }} data-testid="diff-total" data-count={total.count ?? ''}>
        <b style={total.unaccounted ? { color: '#ff9a9a' } : undefined}>{total.text}</b>
        {total.others && <span style={styles.dim}> · {total.others}</span>}
      </div>
    </div>
  )
}

interface ViewProps {
  nodeId: string | null
  report: RunReport
  runs: RunSummary[]
  dataState: DataState | undefined
  onPickRun: (runId: string) => void
  onReadRecords: () => void
  tiles: React.ReactNode
}

const TONE_STYLE = {
  ok: { background: '#123d1f', border: '1px solid #2f8f4e', color: '#8ef0a8' },
  warn: { background: '#3d3412', border: '1px solid #b38f1c', color: '#f6d365' },
  bad: { background: '#401818', border: '1px solid #b33a3a', color: '#ff9a9a' },
  neutral: { background: '#262640', border: '1px solid #4a4a6a', color: '#ccc' },
} as const

function RunView({ nodeId, report, runs, dataState, onPickRun, onReadRecords, tiles }: ViewProps) {
  const s = report.summary
  const { failures } = useNodeFailures()
  const { endedRunsOf } = useStepView()
  const data = isData(dataState) ? dataState : undefined
  // Failures and missing input data are listed by reason above.
  const attention = attentionOf(report).filter(a => a.kind !== 'failed' && a.kind !== 'no_data')
  const dataError = typeof dataState === 'object' && dataState !== null && 'error' in dataState ? dataState.error : ''
  const picker = runs.some(r => r.run_id === s.run_id) ? runs : [s, ...runs]
  const glyphOf = (r: RunSummary) => r.verdict_glyph ?? report.verdict_legend?.find(e => e.verdict === r.verdict)?.glyph ?? ''
  const tone = verdictTone(s.verdict)
  // The node's failures in memory belong to the run that ended last on it;
  // for that run they carry tracebacks and replace the stored reasons.
  const live = nodeId && endedRunsOf(nodeId).includes(s.run_id) ? failures[nodeId]?.groups ?? [] : []
  const notProduced = (report.not_produced ?? []).filter(g => g.status !== 'failed' || live.length === 0)

  return (
    <div data-testid="step-last-run-body" data-run={s.run_id} data-verdict={s.verdict}>
      <div style={styles.runLine}>
        <select
          style={styles.select}
          value={s.run_id}
          onChange={e => {
            console.info(`[StepView] pick run ${e.target.value}`)
            onPickRun(e.target.value)
          }}
          title="The recorded runs of this function that wrote these outputs, newest first."
          aria-label="Run"
        >
          {picker.map((r, i) => (
            <option key={r.run_id} value={r.run_id}>
              {i === 0 && runs[0]?.run_id === r.run_id ? 'Latest: ' : ''}
              {startedText(r.started_at)} {glyphOf(r)} {r.short_count}
            </option>
          ))}
        </select>
        <span style={styles.dim}>
          took {durationText(s.duration_ms)}
          {report.run.origin ? ` · from ${report.run.origin}` : ''}
          {report.run.step ? ` · step ${report.run.step}` : ''}
          {' · run '}{s.run_id}
          {s.group_id ? ` · log run=${s.group_id}` : ''}
        </span>
      </div>

      <div style={{ ...styles.banner, ...TONE_STYLE[tone] }} data-testid="run-report-status" data-tone={tone}>
        <div style={styles.bannerHead} title={legendText(report.verdict_legend)}>
          <span style={styles.bannerGlyph}>{glyphOf(s)}</span>
          <span style={styles.bannerLabel}>{s.verdict_label ?? s.verdict}</span>
          {s.ending && <span style={{ color: '#ddd' }}>{s.ending}</span>}
          <span style={styles.bannerInfo} aria-label="What the status icons mean">ⓘ</span>
        </div>
      </div>
      {tiles}
      {[...report.notes, ...(data?.notes ?? [])].map((n, i) => <div key={i} style={styles.note}>{n}</div>)}

      <FailureGroups groups={live} nodeId={nodeId ?? ''} />
      {notProduced.map((g, i) => <NotProducedLine key={i} group={g} />)}

      {attention.length > 0 && (
        <Section title="Problems with this run">
          {attention.map((a, i) => (
            <div key={i} style={a.severity === 'problem' ? styles.attnProblem : styles.attnNote} data-testid="run-report-attention" data-severity={a.severity}>
              <span>{a.severity === 'problem' ? '⚠' : '•'}</span> {a.text}
            </div>
          ))}
        </Section>
      )}

      <Fold title="Inputs, outputs and settings of this run">
        <Details report={report} data={data} />
        {dataState === 'loading' && <div style={styles.hint}>Reading the run's records for their shapes…</div>}
        {dataState === undefined && s.computed > 0 && (
          <div style={styles.hint}>
            Shapes are found by reading the run's {s.saved_records.toLocaleString()} record(s).{' '}
            <button type="button" style={styles.btn} onClick={onReadRecords}>Read the records</button>
          </div>
        )}
        {dataError && <div style={styles.error}>The records could not be read: {dataError}</div>}
      </Fold>
    </div>
  )
}

/** Where the run produced nothing, for one reason. */
function NotProducedLine({ group }: { group: NotProduced }) {
  const failed = group.status === 'failed'
  const more = group.count - group.locations.length
  return (
    <div style={failed ? styles.failedLine : styles.attnNote} data-testid="run-not-produced" data-status={group.status}>
      <b>{failed ? '✕' : '○'} {group.count}</b> {group.status_label}: {group.reason}{' '}
      <span style={styles.dim}>
        {group.locations.map(l => keysText(l)).join('; ')}{more > 0 ? ` (+${more} more)` : ''}
      </span>
    </div>
  )
}

function Fold({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <details style={styles.fold}>
      <summary style={styles.foldTitle}>{title}</summary>
      {children}
    </details>
  )
}

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <div style={styles.section}>
      <div style={styles.sectionTitle}>{title}</div>
      {children}
    </div>
  )
}

function VariableLink({ name }: { name: string }) {
  return (
    <button
      type="button"
      style={styles.varLink}
      onClick={() => openDataPreview({ variable: name })}
      title={`Open the data preview of ${name}`}
    >
      {name}
    </button>
  )
}

/** Icon and colour per kind of item, the same everywhere in the list. */
const KIND_LOOK: Record<InputCard['kind'] | 'setting' | 'code', { icon: string; color: string }> = {
  variable: { icon: '▦', color: '#7dd3fc' },
  parameter: { icon: '◆', color: '#c4b5fd' },
  constant: { icon: '●', color: '#a3a3b8' },
  path_input: { icon: '▤', color: '#fcd34d' },
  code: { icon: 'ƒ', color: '#86efac' },
  setting: { icon: '⚙', color: '#a3a3b8' },
}

/** One item of the run, always in the same six places: which side it is on,
 *  its kind, the argument it fills, what it was, its shape, what to do. */
function DetailRow({ side, kind, kindLabel, name = '', value, shape = '', action, testid, title }: {
  side: 'IN' | 'OUT' | 'SET'
  kind: keyof typeof KIND_LOOK
  kindLabel: string
  name?: string
  value: React.ReactNode
  shape?: React.ReactNode
  action?: React.ReactNode
  testid: string
  title?: string
}) {
  const look = KIND_LOOK[kind]
  return (
    <tr data-testid={testid} data-kind={kind} title={title}>
      <td style={{ ...styles.cell, ...styles.dim }}>{side}</td>
      <td style={{ ...styles.cell, color: look.color, whiteSpace: 'nowrap' }}>{look.icon} {kindLabel}</td>
      <td style={styles.cell}><b>{name}</b></td>
      <td style={{ ...styles.cell, ...styles.mono }}>{value}</td>
      <td style={{ ...styles.cell, ...styles.mono, color: '#aaa' }}>{shape}</td>
      <td style={styles.cell}>{action}</td>
    </tr>
  )
}

/** What the run read, wrote and was set to: one aligned line per item. */
function Details({ report, data }: { report: RunReport; data: RunReportData | undefined }) {
  const st = report.settings
  const { shown, atDefault } = settingLines(st)
  const [code, setCode] = useState<string | null>(null)
  const [defaultsOpen, setDefaultsOpen] = useState(false)
  const opened = st.function_versions.find(v => v.hash === code)
  return (
    <>
      <table style={styles.details}>
        <tbody>
          {report.inputs.map(card => <InputRow key={card.param} card={card} data={data} />)}
          {report.outputs.flatMap(card => outputRows(card, data, report.summary.function_name))}
          {st.function_versions.map(v => (
            <DetailRow key={v.hash} side="SET" kind="code" kindLabel="Code" testid="run-report-setting"
              value={<>{v.hash.slice(0, 12)} <span style={styles.dim}>({v.invocations} call(s))</span></>}
              action={Object.keys(v.source.units).length > 0
                ? (
                  <button type="button" style={styles.linkBtn} onClick={() => setCode(code === v.hash ? null : v.hash)}>
                    {code === v.hash ? 'Hide' : 'Show ▸'}
                  </button>
                )
                : <span style={styles.dim}>not stored</span>}
            />
          ))}
          {[...st.run_options, ...shown].map(line => (
            <DetailRow key={line} side="SET" kind="setting" kindLabel="Setting" value={line} testid="run-report-setting" />
          ))}
          {atDefault.length > 0 && (
            <DetailRow side="SET" kind="setting" kindLabel="Setting" testid="run-report-defaults"
              value={defaultsOpen ? atDefault.map(line => <div key={line}>{line}</div>) : ''}
              action={(
                <button type="button" style={styles.linkBtn} title={atDefault.join('\n')} onClick={() => setDefaultsOpen(!defaultsOpen)}>
                  {defaultsOpen ? 'Hide defaults' : `${atDefault.length} at default ▸`}
                </button>
              )}
            />
          )}
        </tbody>
      </table>
      {opened && Object.entries(opened.source.units).map(([name, source]) => (
        <pre key={name} style={styles.code}>{source}</pre>
      ))}
    </>
  )
}

function InputRow({ card, data }: { card: InputCard; data: RunReportData | undefined }) {
  if (card.kind !== 'variable') {
    const values = card.values ?? []
    return (
      <DetailRow side="IN" kind={card.kind} kindLabel={card.kind_label} name={card.param} testid="run-report-input"
        title={values.join('\n')}
        value={card.folders?.length
          ? <>
              <div data-testid="run-report-read-from">read from {card.folders.join(', ')}</div>
              {values.slice(0, 8).join(', ')}
            </>
          : `${values.slice(0, 8).join(', ')}${values.length > 8 ? `, … (+${values.length - 8})` : ''}`}
        shape={card.name && card.name !== card.param ? card.name : ''}
      />
    )
  }
  const variants = (card.variants ?? []).map(v => (
    'more' in v ? `… +${v.more} more variant(s)` : Object.entries(v.params).map(([k, val]) => `${k}=${val}`).join(', ')
  )).filter(Boolean)
  return (
    <DetailRow side="IN" kind="variable" kindLabel={card.kind_label} name={card.param} testid="run-report-input"
      value={(
        <>
          <VariableLink name={card.variable!} />
          {card.through_glue && <span style={styles.dim}> through glue</span>}
          {(card.selectors ?? []).length > 0 && <span style={styles.dim}> {card.selectors!.join('; ')}</span>}
          {variants.map(text => <div key={text} style={styles.variant}>{text}</div>)}
        </>
      )}
      shape={shapeLines(data?.variables[card.variable!]).map(line => <div key={line}>{line}</div>)}
    />
  )
}

/** A line per variant the run wrote, each opening its records in the Data popup. */
function outputRows(card: OutputCard, data: RunReportData | undefined, functionName: string) {
  const kind = card.data_kind?.summary
  const shapes = shapeLines(data?.variables[card.variable])
  const variants = card.variants?.length ? card.variants : [null]
  return variants.map(v => (
    <DetailRow key={`${card.variable}:${v?.card_id ?? ''}`} side="OUT" kind="variable" kindLabel="Variable" testid="run-report-output"
      value={(
        <>
          {card.label}
          {v && <span style={styles.variantId} title={`Variant ${v.card_id}`}> {v.label}</span>}
          {card.records === 0 && <span style={styles.dim}> nothing written by this run</span>}
        </>
      )}
      shape={shapes.length ? shapes.map(line => <div key={line}>{line}</div>) : kind && kind !== 'unknown' ? kind : ''}
      action={card.records > 0 && card.label === card.variable && (
        <button
          type="button"
          style={styles.linkBtn}
          title={`Show ${card.variable}${v ? ` ${v.label}` : ''} in the Data popup`}
          onClick={() => {
            console.info(`[StepView] open data view var=${card.variable} ${v?.label ?? '(default variant)'}`)
            openDataView({ variables: [card.variable], variant: v?.selection, functionName })
          }}
        >Open ▸</button>
      )}
    />
  ))
}
