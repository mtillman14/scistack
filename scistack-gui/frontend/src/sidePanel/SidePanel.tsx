/**
 * SidePanel — the left panel: three tabs over the open pipeline
 * (docs/claude/left-panel.md). The same component in both GUIs: the VS Code
 * Activity Bar "SciStack" view and the browser GUI's left column.
 *
 *   Steps  the step tree (GitHub #28): verdicts, reasons, outputs, exclusions
 *   Runs   stored runs, newest first (`list_runs` → scidb `_run_summary`);
 *          double-click a card for its run report (host.openRunReport)
 *   Data   one card per Variable (`list_data_tables` → scidb Inspector),
 *          coloured by the graph's `pipeline_members` (submodules included)
 *
 * Runs and Data each have "This pipeline only" (on by default): the open
 * pipeline and every submodule placed in it, or every pipeline's.
 *
 * Host (./sideHost.ts): VS Code's extension/src/sidePanel.ts, or the
 * browser page itself. Either supplies {session, graph}, opens the data view
 * and (VS Code only) opens a pipeline. `list_runs` / `list_data_tables` go
 * through callBackend in both.
 *
 * Refresh rule: Runs and Data refetch whenever a new graph arrives. The
 * canvas refetches the graph after every run and every database change, so
 * no notification of their own is needed.
 */

import { useCallback, useEffect, useMemo, useState } from 'react'
import { callBackend } from '../api'
import { statesForReason } from '../components/DAG/stepVerdict'
import { exclusionRows, stepRows, type GraphPayload } from './pipelineTreeCore'
import { startedMinute } from '../components/RunReport/runReportTypes'
import type { SideHost, SideState } from './sideHost'
import {
  DEFAULT_SORT,
  SORT_MODES,
  dataCards,
  isSortMode,
  pipelineCards,
  pipelineRuns,
  runTone,
  shortTime,
  sortCards,
  type DataTableRow,
  type RunRow,
  type SortMode,
  recordsText,
} from './sidePanelCore'

type Tab = 'steps' | 'runs' | 'data'
const TABS: { id: Tab; label: string }[] = [
  { id: 'runs', label: 'Runs' },
  { id: 'data', label: 'Data' },
  { id: 'steps', label: 'Steps' },
]

const TAB_KEY = 'scistack.sidePanel.tab'
const SORT_KEY = 'scistack.sidePanel.sort'
/** "This pipeline only", one per tab; on unless the viewer turned it off. */
const RUNS_SCOPE_KEY = 'scistack.sidePanel.runs.thisPipelineOnly'
const DATA_SCOPE_KEY = 'scistack.sidePanel.data.thisPipelineOnly'

function readStored(key: string): string | null {
  try {
    return window.localStorage.getItem(key)
  } catch {
    return null
  }
}

function writeStored(key: string, value: string): void {
  try {
    window.localStorage.setItem(key, value)
  } catch {
    /* a per-viewer convenience; nothing to do */
  }
}

/** A remembered on/off, true until the viewer turns it off. */
function useStoredFlag(key: string): [boolean, (on: boolean) => void] {
  const [on, setOn] = useState(() => readStored(key) !== 'false')
  const set = useCallback((next: boolean) => {
    setOn(next)
    writeStored(key, String(next))
    console.info(`[side] ${key} = ${next}`)
  }, [key])
  return [on, set]
}

type Reveal = (nodeId: string | null, variables: string[], reasonKind?: string) => void

export default function SidePanel({ host }: { host: SideHost }) {
  const [state, setState] = useState<SideState>({ session: null, graph: null })
  const [tab, setTab] = useState<Tab>(() => {
    const stored = readStored(TAB_KEY)
    return stored === 'steps' || stored === 'runs' || stored === 'data' ? stored : 'runs'
  })

  useEffect(() => {
    console.info(`[side] host=${host.kind}`)
    const off = host.subscribe(setState)
    host
      .getState()
      .then(setState)
      .catch(err => console.warn('[side] getState failed', err))
    return off
  }, [host])

  const reveal: Reveal = useCallback(
    (nodeId, variables, reasonKind) =>
      host.reveal({ node_id: nodeId, variables, states: statesForReason(reasonKind) }),
    [host],
  )

  const chooseTab = (t: Tab) => {
    setTab(t)
    writeStored(TAB_KEY, t)
  }

  const theme = host.kind === 'browser' ? BROWSER_THEME : undefined

  if (!state.session) {
    return (
      <div style={{ ...theme, ...styles.empty }}>
        <p>No pipeline open.</p>
        {host.openPipeline && (
          <button style={styles.button} onClick={host.openPipeline}>
            Open Pipeline
          </button>
        )}
      </div>
    )
  }

  return (
    <div style={{ ...theme, ...styles.root }} data-testid="side-panel">
      <div
        style={styles.header}
        title={host.kind === 'vscode' ? 'The pipeline whose canvas you focused last' : undefined}
      >
        {state.session.label}
      </div>
      <div style={styles.tabs} role="tablist">
        {TABS.map(t => (
          <button
            key={t.id}
            role="tab"
            aria-selected={tab === t.id}
            style={{ ...styles.tab, ...(tab === t.id ? styles.tabActive : {}) }}
            onClick={() => chooseTab(t.id)}
          >
            {t.label}
          </button>
        ))}
      </div>
      <div style={styles.body}>
        {tab === 'steps' && <StepsTab graph={state.graph} reveal={reveal} />}
        {tab === 'runs' && <RunsTab sessionId={state.session.id} graph={state.graph} host={host} />}
        {tab === 'data' && <DataTab sessionId={state.session.id} graph={state.graph} reveal={reveal} />}
      </div>
    </div>
  )
}

// ---------------------------------------------------------------------------
// Steps
// ---------------------------------------------------------------------------

function StepsTab({ graph, reveal }: { graph: GraphPayload | null; reveal: Reveal }) {
  const [open, setOpen] = useState<Record<string, boolean>>({})
  const [exclusionsOpen, setExclusionsOpen] = useState(false)
  if (!graph) return <p style={styles.muted}>Open the canvas to see the steps.</p>
  const rows = stepRows(graph)
  const exclusions = exclusionRows(graph)
  return (
    <div>
      {rows.length === 0 && <p style={styles.muted}>No steps yet.</p>}
      {rows.map(r => {
        const expandable = r.reasons.length > 0 || r.outputs.length > 0
        const isOpen = !!open[r.nodeId]
        return (
          <div key={r.nodeId}>
            <div style={styles.treeRow} title={r.tooltip}>
              <span
                style={styles.twisty}
                onClick={() => expandable && setOpen(o => ({ ...o, [r.nodeId]: !isOpen }))}
              >
                {expandable ? (isOpen ? '▾' : '▸') : ''}
              </span>
              <span
                style={{ ...styles.dot, color: r.needsRunning ? 'var(--side-red)' : 'var(--side-green)' }}
              >
                ●
              </span>
              <span
                style={styles.treeLabel}
                onClick={() => reveal(r.nodeId, r.outputs.map(o => o.variable), r.reasons[0]?.kind)}
              >
                {r.label}
              </span>
              <span style={styles.treeDesc}>{r.description}</span>
            </div>
            {isOpen && (
              <div style={styles.children}>
                {r.reasons.map((reason, i) => (
                  <div
                    key={`r${i}`}
                    style={styles.treeChild}
                    onClick={() => reveal(r.nodeId, r.outputs.map(o => o.variable), reason.kind)}
                  >
                    {reason.text}
                  </div>
                ))}
                {r.outputs.map(o => (
                  <div key={o.variable} style={styles.treeChild} onClick={() => reveal(r.nodeId, [o.variable])}>
                    {o.variable} <span style={styles.treeDesc}>{o.description}</span>
                  </div>
                ))}
              </div>
            )}
          </div>
        )
      })}
      <div style={styles.treeRow}>
        <span style={styles.twisty} onClick={() => exclusions.length && setExclusionsOpen(o => !o)}>
          {exclusions.length ? (exclusionsOpen ? '▾' : '▸') : ''}
        </span>
        <span style={styles.treeLabel}>Exclusions ({exclusions.length})</span>
      </div>
      {exclusionsOpen && (
        <div style={styles.children}>
          {exclusions.map((e, i) => (
            <div key={i} style={styles.treeChild}>
              {e.label} <span style={styles.treeDesc}>{e.description}</span>
            </div>
          ))}
        </div>
      )}
    </div>
  )
}

// ---------------------------------------------------------------------------
// Runs / Data: fetched per session, refetched on every new graph
// ---------------------------------------------------------------------------

function useFetched<T>(method: 'list_runs' | 'list_data_tables', key: string, graph: GraphPayload | null, pick: (raw: unknown) => T) {
  const [value, setValue] = useState<T | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [tick, setTick] = useState(0)
  useEffect(() => {
    let live = true
    const t0 = performance.now()
    callBackend(method)
      .then(raw => {
        if (!live) return
        setValue(pick(raw))
        setError(null)
        console.info(`[side] ${method} in ${Math.round(performance.now() - t0)} ms`)
      })
      .catch(err => live && setError(String(err)))
    return () => {
      live = false
    }
    // `pick` is left out: a stable module-level function at both call sites.
  }, [method, key, graph, tick])
  const refresh = useCallback(() => setTick(t => t + 1), [])
  return { value, error, refresh }
}

const pickRuns = (raw: unknown) => ((raw as { runs?: RunRow[] })?.runs ?? [])
const pickTables = (raw: unknown) => ((raw as { tables?: DataTableRow[] })?.tables ?? [])

function RunsTab({ sessionId, graph, host }: { sessionId: string; graph: GraphPayload | null; host: SideHost }) {
  const { value: runs, error, refresh } = useFetched('list_runs', sessionId, graph, pickRuns)
  const [thisOnly, setThisOnly] = useStoredFlag(RUNS_SCOPE_KEY)
  const { shown, filtered } = useMemo(() => pipelineRuns(runs ?? [], graph, thisOnly), [runs, graph, thisOnly])
  useScopeLog('runs', runs?.length, shown.length, filtered)
  return (
    <div>
      <Toolbar onRefresh={refresh}>
        <ScopeToggle on={thisOnly} onChange={setThisOnly} what="runs" />
      </Toolbar>
      <ScopeNote thisOnly={thisOnly} filtered={filtered} />
      {error && <p style={styles.error}>{error}</p>}
      {runs && runs.length === 0 && <p style={styles.muted}>No runs recorded yet.</p>}
      {runs && runs.length > 0 && shown.length === 0 && (
        <p style={styles.muted}>No runs of this pipeline's functions. Untick “This pipeline only” to see all {runs.length}.</p>
      )}
      {runs && shown.map(r => {
        const tone = runTone(r.verdict)
        return (
          <div
            key={r.run_id}
            data-testid="side-run-card"
            style={{ ...styles.card, ...(tone === 'ok' ? styles.cardGreen : tone === 'failed' ? styles.cardRed : {}) }}
            title={`${r.status_line}\nDouble-click to open it in the step view`}
            onDoubleClick={() => host.openRunReport({ functionName: r.function_name, runId: r.run_id })}
          >
            <div style={styles.cardTitle}>
              <span>{r.function_name}</span>
              <span style={styles.cardTime}>{startedMinute(r.started_at)}</span>
            </div>
            <div style={styles.cardLine}>{r.status_line}</div>
            {r.non_default.length > 0 && (
              <div style={styles.chips}>
                {r.non_default.map(s => (
                  <span key={s} style={styles.chip}>{s}</span>
                ))}
              </div>
            )}
          </div>
        )
      })}
    </div>
  )
}

function DataTab({ sessionId, graph, reveal }: { sessionId: string; graph: GraphPayload | null; reveal: Reveal }) {
  const { value: tables, error, refresh } = useFetched('list_data_tables', sessionId, graph, pickTables)
  const [sort, setSort] = useState<SortMode>(() => {
    const stored = readStored(SORT_KEY)
    return isSortMode(stored) ? stored : DEFAULT_SORT
  })
  const [thisOnly, setThisOnly] = useStoredFlag(DATA_SCOPE_KEY)
  const { shown: cards, filtered } = useMemo(
    () => pipelineCards(sortCards(dataCards(tables ?? [], graph), sort), graph, thisOnly),
    [tables, graph, sort, thisOnly],
  )
  useScopeLog('data', tables?.length, cards.length, filtered)
  return (
    <div>
      <Toolbar onRefresh={refresh}>
        <ScopeToggle on={thisOnly} onChange={setThisOnly} what="variables" />
        <select
          style={styles.select}
          value={sort}
          onChange={e => {
            const next = e.target.value as SortMode
            setSort(next)
            writeStored(SORT_KEY, next)
          }}
        >
          {SORT_MODES.map(m => (
            <option key={m.id} value={m.id}>{m.label}</option>
          ))}
        </select>
      </Toolbar>
      <ScopeNote thisOnly={thisOnly} filtered={filtered} />
      {error && <p style={styles.error}>{error}</p>}
      {tables && tables.length === 0 && <p style={styles.muted}>No variables in this database yet.</p>}
      {tables && tables.length > 0 && cards.length === 0 && (
        <p style={styles.muted}>No variables in this pipeline. Untick “This pipeline only” to see all {tables.length}.</p>
      )}
      {cards.map(c => (
        <div
          key={c.name}
          data-testid="side-data-card"
          style={{
            ...styles.card,
            ...(c.freshness === 'current' ? styles.cardGreen : c.freshness === 'outdated' ? styles.cardRed : {}),
          }}
          title={
            c.freshness === 'unknown'
              ? 'Not in this pipeline or any submodule in it, so not judged up to date or out of date'
              : c.freshness === 'outdated'
                ? `${c.outdated_variants} outdated variant(s)`
                : 'Up to date'
          }
          onClick={() => reveal(null, [c.name])}
        >
          <div style={styles.cardTitle}>
            <span>{c.name}</span>
            <span style={styles.cardTime}>{shortTime(c.last_saved)}</span>
          </div>
          <div style={styles.cardLine}>
            {recordsText(c)} · {c.variant_count} variant(s)
            {c.freshness === 'outdated' && ` · ${c.outdated_variants} outdated`}
            {c.freshness === 'unknown' && ' · not in pipeline'}
          </div>
        </div>
      ))}
    </div>
  )
}

/** "This pipeline only": the open pipeline and every submodule in it
 *  (the graph's pipeline_members), or everything in the database. */
function ScopeToggle({ on, onChange, what }: { on: boolean; onChange: (on: boolean) => void; what: string }) {
  return (
    <label
      style={styles.toggle}
      title={`On: only the ${what} of this pipeline and the submodules in it. Off: every pipeline's.`}
    >
      <input type="checkbox" checked={on} onChange={e => onChange(e.target.checked)} data-testid="side-this-pipeline-only" />
      This pipeline only
    </label>
  )
}

/** Said when the box is ticked but the graph cannot tell what is in it. */
function ScopeNote({ thisOnly, filtered }: { thisOnly: boolean; filtered: boolean }) {
  if (!thisOnly || filtered) return null
  return <p style={styles.muted}>Showing every pipeline: open the canvas to filter to this one.</p>
}

/** One console line whenever what a tab shows changes. */
function useScopeLog(tab: string, total: number | undefined, shown: number, filtered: boolean) {
  useEffect(() => {
    if (total === undefined) return
    console.info(`[side] ${tab}: showing ${shown} of ${total} (${filtered ? 'this pipeline only' : 'all pipelines'})`)
  }, [tab, total, shown, filtered])
}

function Toolbar({ onRefresh, children }: { onRefresh: () => void; children?: React.ReactNode }) {
  return (
    <div style={styles.toolbar}>
      {children}
      <button style={styles.iconButton} onClick={onRefresh} title="Refresh">⟳</button>
    </div>
  )
}

// ---------------------------------------------------------------------------
// Styles: VS Code's own theme variables, so the panel matches the sidebar
// in light and dark themes. The browser GUI has no such variables, so
// BROWSER_THEME defines the ones used below with the canvas's own dark
// palette (App.tsx). This is the one place they are set for the browser.
// ---------------------------------------------------------------------------

const BROWSER_THEME = {
  '--vscode-foreground': '#ccc',
  '--vscode-sideBar-background': '#12122a',
  '--vscode-font-family': 'inherit',
  '--vscode-font-size': '12px',
  '--vscode-panel-border': '#2a2a4a',
  '--vscode-focusBorder': '#7c7cff',
  '--vscode-dropdown-background': '#1a1a2e',
  '--vscode-dropdown-foreground': '#ccc',
  '--vscode-dropdown-border': '#3a3a5a',
  '--vscode-button-background': '#2a2a4a',
  '--vscode-button-foreground': '#ccc',
  '--vscode-badge-background': '#2a2a4a',
  '--vscode-badge-foreground': '#ccc',
  '--vscode-testing-iconPassed': '#6be16b',
  '--vscode-testing-iconFailed': '#e06060',
} as React.CSSProperties

const styles: Record<string, React.CSSProperties> = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    height: '100%',
    color: 'var(--vscode-foreground)',
    background: 'var(--vscode-sideBar-background)',
    fontFamily: 'var(--vscode-font-family)',
    fontSize: 'var(--vscode-font-size)',
    ['--side-green' as string]: 'var(--vscode-testing-iconPassed, #3fb950)',
    ['--side-red' as string]: 'var(--vscode-testing-iconFailed, #f85149)',
  },
  empty: { padding: 12, color: 'var(--vscode-foreground)', fontFamily: 'var(--vscode-font-family)' },
  header: {
    padding: '6px 10px 2px',
    fontWeight: 600,
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
  },
  tabs: { display: 'flex', borderBottom: '1px solid var(--vscode-panel-border, #444)', padding: '0 6px' },
  tab: {
    background: 'none',
    border: 'none',
    borderBottom: '2px solid transparent',
    color: 'var(--vscode-foreground)',
    opacity: 0.7,
    padding: '6px 10px',
    cursor: 'pointer',
    font: 'inherit',
  },
  tabActive: { opacity: 1, borderBottomColor: 'var(--vscode-focusBorder, #007fd4)' },
  body: { flex: 1, overflowY: 'auto', padding: '6px 8px' },
  toolbar: { display: 'flex', gap: 6, alignItems: 'center', justifyContent: 'flex-end', marginBottom: 6 },
  toggle: { display: 'flex', alignItems: 'center', gap: 4, marginRight: 'auto', whiteSpace: 'nowrap', cursor: 'pointer' },
  select: {
    flex: 1,
    background: 'var(--vscode-dropdown-background)',
    color: 'var(--vscode-dropdown-foreground)',
    border: '1px solid var(--vscode-dropdown-border, transparent)',
    padding: '2px 4px',
    font: 'inherit',
  },
  iconButton: {
    background: 'none',
    border: 'none',
    color: 'var(--vscode-foreground)',
    cursor: 'pointer',
    fontSize: 14,
  },
  button: {
    background: 'var(--vscode-button-background)',
    color: 'var(--vscode-button-foreground)',
    border: 'none',
    padding: '4px 10px',
    cursor: 'pointer',
    font: 'inherit',
  },
  card: {
    border: '1px solid var(--vscode-panel-border, #444)',
    borderLeftWidth: 4,
    borderRadius: 4,
    padding: '6px 8px',
    marginBottom: 6,
    cursor: 'default',
  },
  cardGreen: {
    borderLeftColor: 'var(--side-green)',
    background: 'color-mix(in srgb, var(--side-green) 14%, transparent)',
  },
  cardRed: {
    borderLeftColor: 'var(--side-red)',
    background: 'color-mix(in srgb, var(--side-red) 14%, transparent)',
  },
  cardTitle: { display: 'flex', justifyContent: 'space-between', gap: 8, fontWeight: 600, wordBreak: 'break-word' },
  cardTime: { fontWeight: 400, opacity: 0.7, whiteSpace: 'nowrap' },
  cardLine: { opacity: 0.85, marginTop: 2 },
  chips: { display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 4 },
  chip: {
    background: 'var(--vscode-badge-background)',
    color: 'var(--vscode-badge-foreground)',
    borderRadius: 3,
    padding: '0 5px',
    fontSize: '0.9em',
    wordBreak: 'break-all',
  },
  muted: { opacity: 0.7 },
  error: { color: 'var(--side-red)' },
  treeRow: { display: 'flex', alignItems: 'baseline', gap: 4, padding: '2px 0', whiteSpace: 'nowrap' },
  twisty: { width: 12, cursor: 'pointer', flexShrink: 0 },
  dot: { fontSize: 10, flexShrink: 0 },
  treeLabel: { cursor: 'pointer', flexShrink: 0 },
  treeDesc: { opacity: 0.7, overflow: 'hidden', textOverflow: 'ellipsis' },
  children: { paddingLeft: 28 },
  treeChild: { padding: '2px 0', cursor: 'pointer', whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' },
}
