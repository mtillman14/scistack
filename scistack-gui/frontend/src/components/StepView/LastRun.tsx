/**
 * LAST RUN: what one stored run of a step did, as it was when it ended. Every
 * count, label and sentence is scidb's (scidb.provenance.run_report through
 * `run_report`); nothing here says how the step stands today, which is the
 * box below it (StepNow). The summary part costs queries only and paints
 * first; the data part reads the run's records, by itself for a modest run
 * and on request for a large one.
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import { callBackend } from '../../api'
import { useNodeFailures } from '../../context/NodeFailuresContext'
import { useStepView } from '../../context/StepViewContext'
import { openDataPreview } from '../DataPreview/dataPreview'
import { openDataView } from '../DataView/openDataView'
import { SHOW_EXPECTED_LOCATIONS } from '../Expectation/expectationTypes'
import FailureGroups from '../FailureGroups'
import { styles } from '../RunReport/runReportStyles'
import {
  attentionOf,
  durationText,
  keysText,
  legendText,
  locationsText,
  shapeLines,
  shouldAutoRead,
  startedText,
  verdictTone,
  type ChangeGroup,
  type InputCard,
  type NotProduced,
  type OutputCard,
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
}

/** Mounted once per step (its parent keys it), so nothing here outlives one. */
export default function LastRun({ functionName, nodeId, outputs, runId: openOn }: Props) {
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
  const runId = picked ?? own[own.length - 1] ?? runs?.[0]?.run_id ?? null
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

  const live = nodeId ? failures[nodeId]?.groups ?? [] : []
  if (error) return <div style={styles.error}>{error}</div>
  if (runs !== null && runs.length === 0 && !runId) {
    return (
      <div data-testid="step-last-run-empty">
        <div style={styles.hint}>No runs of <b>{functionName}</b> are recorded yet.</div>
        <FailureGroups groups={live} nodeId={nodeId ?? ''} />
      </div>
    )
  }
  if (!shown) return <div style={styles.hint}>Loading…</div>
  return (
    <RunView
      nodeId={nodeId}
      report={shown}
      runs={runs ?? []}
      dataState={data[shown.summary.run_id]}
      onPickRun={setPicked}
      onReadRecords={() => readRecords(shown.summary.run_id)}
    />
  )
}

interface ViewProps {
  nodeId: string | null
  report: RunReport
  runs: RunSummary[]
  dataState: DataState | undefined
  onPickRun: (runId: string) => void
  onReadRecords: () => void
}

const TONE_STYLE = {
  ok: { background: '#123d1f', border: '1px solid #2f8f4e', color: '#8ef0a8' },
  warn: { background: '#3d3412', border: '1px solid #b38f1c', color: '#f6d365' },
  bad: { background: '#401818', border: '1px solid #b33a3a', color: '#ff9a9a' },
  neutral: { background: '#262640', border: '1px solid #4a4a6a', color: '#ccc' },
} as const

function RunView({ nodeId, report, runs, dataState, onPickRun, onReadRecords }: ViewProps) {
  const s = report.summary
  const { failures } = useNodeFailures()
  const { endedRunsOf } = useStepView()
  const data = isData(dataState) ? dataState : undefined
  // Failures and missing input data are listed by reason above.
  const attention = attentionOf(report, data).filter(a => a.kind !== 'failed' && a.kind !== 'no_data')
  const dataPending = dataState === undefined || dataState === 'loading'
  const dataError = typeof dataState === 'object' && dataState !== null && 'error' in dataState ? dataState.error : ''
  const picker = runs.some(r => r.run_id === s.run_id) ? runs : [s, ...runs]
  const glyphOf = (r: RunSummary) => r.verdict_glyph ?? report.verdict_legend?.find(e => e.verdict === r.verdict)?.glyph ?? ''
  const tone = verdictTone(s.verdict)
  // The node's failures in memory belong to the run that ended last on it;
  // for that run they carry tracebacks and replace the stored reasons.
  const live = nodeId && endedRunsOf(nodeId).includes(s.run_id) ? failures[nodeId]?.groups ?? [] : []
  const notProduced = (report.not_produced ?? []).filter(g => g.status !== 'failed' || live.length === 0)
  const oddities = attention.length + (report.findings ?? []).length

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
              {startedText(r.started_at)} {glyphOf(r)} {r.computed} computed
              {r.failed ? `, ${r.failed} failed` : ''}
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
          <span style={{ color: '#ddd' }}>{s.status_line}</span>
          <span style={styles.bannerInfo} aria-label="What the status icons mean">ⓘ</span>
        </div>
      </div>
      {[...report.notes, ...(data?.notes ?? [])].map((n, i) => <div key={i} style={styles.note}>{n}</div>)}

      <FailureGroups groups={live} nodeId={nodeId ?? ''} />
      {notProduced.map((g, i) => <NotProducedLine key={i} group={g} />)}

      {(oddities > 0 || dataError || (dataPending && s.computed > 0)) && (
        <Section title="What looks odd?">
          {(report.findings ?? []).map((f, i) => (
            <div key={`f${i}`} style={styles.attnProblem} data-testid="run-report-finding">
              <span>⚠</span> {f.text} <span style={styles.dim}>({keysText(f.location)})</span>
            </div>
          ))}
          {attention.map((a, i) => (
            <div key={i} style={a.severity === 'problem' ? styles.attnProblem : styles.attnNote} data-testid="run-report-attention" data-severity={a.severity}>
              <span>{a.severity === 'problem' ? '⚠' : '•'}</span> {a.text}
            </div>
          ))}
          {dataState === 'loading' && <div style={styles.hint}>Reading the run's records for NaNs and shapes…</div>}
          {dataState === undefined && s.computed > 0 && (
            <div style={styles.hint}>
              NaNs and shapes are found by reading the run's {s.saved_records.toLocaleString()} record(s).{' '}
              <button type="button" style={styles.btn} onClick={onReadRecords}>Read the records</button>
            </div>
          )}
          {dataError && <div style={styles.error}>The records could not be read: {dataError}</div>}
        </Section>
      )}

      {report.combo_changes && (
        <Fold title="Changed since the previous run"><ChangesSection report={report} /></Fold>
      )}
      <Fold title="Inputs, outputs and settings of this run">
        <Section title="Inputs">
          {report.inputs.length === 0 && <div style={styles.hint}>No inputs recorded for this run.</div>}
          {report.inputs.map(card => <InputRow key={card.param} card={card} data={data} />)}
        </Section>
        <Section title="Outputs">
          {report.outputs.map(card => (
            <OutputRow key={card.variable} card={card} data={data} functionName={s.function_name} />
          ))}
        </Section>
      <Section title="What was it run with?">
        <SettingsTable report={report} />
      </Section>

      <Section title="Inclusions and exclusions">
        <div style={styles.kv}>
          <span style={styles.k}>Locations selected</span>
          <span>{locationsText(report.settings.locations)}</span>
        </div>
        <div style={styles.kv}>
          <span style={styles.k}>Excluded when it ran</span>
          <span>
            {report.exclusions.length === 0 && 'nothing'}
            {report.exclusions.map((e, i) => (
              <div key={i}>
                <code>{keysText(e.keys)}</code> — {e.reason}
                {e.changed_at ? <span style={styles.dim}> ({e.changed_at.slice(0, 10)})</span> : null}
              </div>
            ))}
          </span>
        </div>
        {SHOW_EXPECTED_LOCATIONS && report.marks.length > 0 && (
          <div style={styles.kv}>
            <span style={styles.k} title="Marks say what should exist. They never change what runs.">Expected / Not expected marks</span>
            <span>
              {report.marks.map((m, i) => (
                <div key={i}>
                  {m.variable} <code>{keysText(m.keys)}</code>: {m.expected ? 'expected' : 'not expected'} — {m.reason}
                </div>
              ))}
            </span>
          </div>
        )}
      </Section>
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

/** "Changed schema key combinations": per output, what this run added and
 *  removed since the previous run, each with its reason (scidb combo_changes). */
function ChangesSection({ report }: { report: RunReport }) {
  const c = report.combo_changes
  if (!c) return null
  const vs = c.compared_to
    ? `Compared with the previous run (${startedText(c.compared_to.started_at)}). Pick a run above to compare others.`
    : 'The first recorded run of this function: everything it covers is listed as added.'
  return (
    <Section title="Changed schema key combinations">
      <div style={styles.dim}>{vs}</div>
      {c.variables.map(v => (
        <div key={v.variable} style={styles.card} data-testid="run-report-changes">
          <div style={v.added.length || v.removed.length ? styles.changeHeadline : undefined}>{v.headline}</div>
          {v.added.map(g => <ChangeLine key={`+${g.label}`} sign="+" group={g} />)}
          {v.removed.map(g => <ChangeLine key={`-${g.label}`} sign="−" group={g} />)}
        </div>
      ))}
    </Section>
  )
}

function ChangeLine({ sign, group }: { sign: '+' | '−'; group: ChangeGroup }) {
  const where = group.compact.slice(0, 3).join('; ') + (group.compact.length > 3 ? '; …' : '')
  return (
    <div style={sign === '+' ? styles.added : styles.removed} data-testid="run-report-change" data-reason={group.reason}>
      {sign}{group.count.toLocaleString()} {group.label}: <code>{where}</code>
      {group.compact.length > 3 && (
        <details>
          <summary style={styles.dim}>all {group.count.toLocaleString()}</summary>
          {group.compact.map(line => <div key={line}><code>{line}</code></div>)}
        </details>
      )}
    </div>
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

/** One argument, any kind: a kind badge, then its variable or its value(s). */
function InputRow({ card, data }: { card: InputCard; data: RunReportData | undefined }) {
  const shapes = card.variable ? shapeLines(data?.variables[card.variable]) : []
  return (
    <div style={styles.card} data-testid="run-report-input" data-kind={card.kind}>
      <span style={styles.kindBadge}>{card.kind_label}</span>{' '}
      <b>{card.param}</b>
      {card.kind === 'variable' ? (
        <>
          {' ← '}<VariableLink name={card.variable!} />
          {card.through_glue ? <span style={styles.dim}> · through glue</span> : null}
          {(card.selectors ?? []).length > 0 && <span style={styles.dim}> · selection {card.selectors!.join('; ')}</span>}
          {(card.variants ?? []).map((v, i) => (
            'more' in v
              ? <div key={i} style={styles.dim}>… +{v.more} more variant(s)</div>
              : Object.keys(v.params).length > 0 && (
                <div key={i} style={styles.variant}>
                  variant: {Object.entries(v.params).map(([k, val]) => `${k}=${val}`).join(', ')}
                </div>
              )
          ))}
          {shapes.map(line => <div key={line} style={styles.shapeLine}>{line}</div>)}
        </>
      ) : (
        <>
          {card.name ? <span style={styles.dim}> ({card.name})</span> : null}
          {' = '}
          <code>{(card.values ?? []).slice(0, 8).join(', ')}{(card.values ?? []).length > 8 ? `, … (+${card.values!.length - 8})` : ''}</code>
        </>
      )}
    </div>
  )
}

/** One output: name, data kind, shape, the variant(s) the run wrote, and a
 *  button per variant to see its records in the Data popup. */
function OutputRow({ card, data, functionName }: { card: OutputCard; data: RunReportData | undefined; functionName: string }) {
  const kind = card.data_kind?.summary
  const shapes = shapeLines(data?.variables[card.variable])
  const variants = card.variants ?? []
  const open = (selection?: Record<string, unknown>, label?: string) => {
    console.info(`[StepView] open data view var=${card.variable} ${label ?? '(default variant)'}`)
    openDataView({ variables: [card.variable], variant: selection, functionName })
  }
  return (
    <div style={styles.card} data-testid="run-report-output">
      <div>
        <b style={styles.outName}>{card.variable}</b>
        {kind && kind !== 'unknown' && <span style={styles.dim}> · {kind}</span>}
        {card.records === 0 && <span style={styles.dim}> · nothing written by this run</span>}
      </div>
      {shapes.map(line => <div key={line} style={styles.shapeLine}>{line}</div>)}
      {variants.length === 0 && card.records > 0 && (
        <button type="button" style={styles.btn} onClick={() => open()}>Open in Data ▸</button>
      )}
      {variants.map(v => (
        <div key={v.card_id} style={styles.variantRow}>
          <span style={styles.variantId} title={`Variant ${v.card_id}`}>{v.label}</span>
          <button type="button" style={styles.btn} onClick={() => open(v.selection, v.label)}
            title={`Show ${card.variable} ${v.label} in the Data popup`}>Open in Data ▸</button>
        </div>
      ))}
    </div>
  )
}

function SettingsTable({ report }: { report: RunReport }) {
  const st = report.settings
  const [codeOpen, setCodeOpen] = useState<string | null>(null)
  const rows: [string, React.ReactNode][] = []
  for (const v of st.function_versions) {
    const units = Object.entries(v.source.units)
    rows.push([
      'Function version',
      <span key={v.hash}>
        <code>{v.hash.slice(0, 12)}</code> <span style={styles.dim}>({v.invocations} call(s))</span>{' '}
        {units.length > 0
          ? (
            <button type="button" style={styles.linkBtn} onClick={() => setCodeOpen(codeOpen === v.hash ? null : v.hash)}>
              {codeOpen === v.hash ? 'Hide the code' : 'Show the code as it ran'}
            </button>
          )
          : <span style={styles.dim}>code not stored</span>}
        {codeOpen === v.hash && units.map(([name, source]) => (
          <pre key={name} style={styles.code}>{source}</pre>
        ))}
      </span>,
    ])
  }
  // Constants, Parameters, path inputs and selections are under Inputs.
  for (const label of st.run_options) rows.push(['Run options', <code key={label}>{label}</code>])
  rows.push(['where', st.where ? <code key="w">{st.where}</code> : <span key="w" style={styles.dim}>none</span>])
  rows.push([
    'Other',
    <span key="o">
      on_error={st.on_error ?? '?'} · skip_computed={String(st.skip_computed)} · save={String(st.save)}
    </span>,
  ])
  return (
    <>
      {rows.map(([k, v], i) => (
        <div key={i} style={styles.kv}>
          <span style={styles.k}>{k}</span>
          <span style={styles.v}>{v}</span>
        </div>
      ))}
    </>
  )
}
