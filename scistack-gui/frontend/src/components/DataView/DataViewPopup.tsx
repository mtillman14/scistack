/**
 * DataViewPopup — "What data do I have?" (GitHub #28).
 *
 * One row per location of the schema hierarchy (scidb's `locations`), then
 * one narrow column per variable in pipeline order, each cell a glyph
 * (✓ ⚠ ↻ ✕ ↓ ＋ ○ ⊘, shapes so they read without colour). The footer holds
 * each column's present/expected count.
 *
 * Focused (a variable's card, a step's chip): only those columns and only
 * their locations. Focused on ONE variable, the tree becomes a flat table of
 * its values, each row coloured by its state (`ValuesTable`, scidb's
 * `table`), with sort, search and where= filter rows. "◂ All variables" goes
 * back to every column; a column header there focuses that variable.
 * Clicking a cell opens the right pane: its value, what made it, why it is
 * in that state, and what you can do about it.
 *
 * Every state, count and sentence is scidb's (`data_view` handler →
 * `scidb.provenance.data_view` / `status`); the rules for which cell a row
 * shows are `dataView.ts`. Replaces Inventory, Coverage, View Schema
 * Locations and Expected locations as GUI entry points (those stay hidden).
 */

import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { callBackend } from '../../api'
import { showMessage } from '../dialogs'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { overlay } from '../modalStyles'
import { LatestOnly } from '../DAG/latestOnly'
import {
  allRowIds,
  dataKindText,
  dataKindTitle,
  ownLocation,
  parseKey,
  plotAtLabel,
  type Column,
  type DataViewReply,
  type Row,
  type Step,
} from './dataView'
import type { DataViewRequest } from './openDataView'
import CellPane, { planAndDelete, plotCell, type Selected } from './CellPane'
import LocationTable, { StateFilter, useLocationRows } from './LocationTable'
import { styles } from './dataViewStyles'
import ValuesTable, { STATE_COLOR } from './ValuesTable'
import { isBlankWhere, type WhereFilter } from '../WhereFilter/WhereFilterRow'
import { openRunReport } from '../RunReport/openRunReport'

export default function DataViewPopup({ request, onClose }: { request: DataViewRequest; onClose: () => void }) {
  const [reply, setReply] = useState<DataViewReply | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [selected, setSelected] = useState<Selected | null>(null)
  // Right-click on a cell: a one-item menu, "Plot…" (plotCell).
  const [menu, setMenu] = useState<{ x: number; y: number; column: Column; path: Step[] } | null>(null)
  const [cleanupOpen, setCleanupOpen] = useState(Boolean(request.cleanup))
  // Every location, not only the tab's "Within: …" (scidb key scope).
  const [everything, setEverything] = useState(Boolean(request.everything))
  // The shown variables: the request's at first; "◂ All variables" clears
  // them, a column header in the full view focuses one.
  const [variables, setVariables] = useState<string[] | null>(request.variables ?? null)
  const requestKey = JSON.stringify(request.variables ?? null)
  useEffect(() => { setVariables(request.variables ?? null) }, [requestKey]) // eslint-disable-line react-hooks/exhaustive-deps
  // The variant of the one variable shown: undefined = scidb's default (the
  // current variant), {} = every variant pooled, else a card's selection.
  const [variant, setVariant] = useState<Record<string, unknown> | undefined>(request.variant)
  const variantRequestKey = JSON.stringify(request.variant ?? null)
  useEffect(() => { setVariant(request.variant) }, [requestKey, variantRequestKey]) // eslint-disable-line react-hooks/exhaustive-deps
  const variablesKey = JSON.stringify(variables)
  const variantKey = JSON.stringify(variant ?? null)
  // The table's where= rows: as typed, and the ones sent (committed with
  // Enter / blur, or removed). Only the sent ones refetch.
  const [whereRows, setWhereRows] = useState<WhereFilter[]>([])
  const [whereSent, setWhereSent] = useState<WhereFilter[]>([])
  const whereKey = JSON.stringify(whereSent)

  const focus = (next: string[] | null) => {
    console.info(next ? `[DataView] focus ${next.join(', ')}` : '[DataView] back to all variables')
    setSelected(null)
    locations.setExpanded(new Set())
    setVariant(undefined)
    setWhereRows([])
    setWhereSent([])
    setVariables(next)
  }

  const fetchView = async (trigger: string, coalesced: number) => {
    if (!mounted.current) return
    const t0 = performance.now()
    const one = variables && variables.length === 1 ? variables[0] : null
    const variants = one && variant !== undefined ? { [one]: variant } : null
    const where = one ? whereSent.filter(w => !isBlankWhere(w)) : []
    // The view was closed, or asks for something else now (another variable,
    // variant or filter): the load for that is waiting, so drop this answer.
    const left = () => {
      if (mounted.current && shownKey.current === viewKey) return false
      console.info(`[DataView] load (${trigger}) dropped after ${Math.round(performance.now() - t0)} ms: the view moved on`)
      return true
    }
    try {
      const r = await callBackend('data_view', {
        part: 'view', everything, variables, variants, ...(where.length ? { where } : {}),
      }) as DataViewReply
      if (left()) return
      setReply(r)
      setError(null)
      console.info(
        `[DataView] ${r.columns.length} column(s), ${r.locations.length} row location(s) in ${Math.round(performance.now() - t0)} ms (${trigger}`
        + `${coalesced ? `, stood in for ${coalesced} more` : ''})`
        + (r.variant ? `; variant ${r.variant.choices.find(c => c.card_id === r.variant!.selected_card_id)?.label ?? 'all pooled'}` : '')
        + (r.table ? `; table ${r.table.rows.length} of ${r.table.n_rows} row(s)${where.length ? `, where ${where.length} filter(s)` : ''}` : ''),
      )
    } catch (err) {
      if (!left()) setError((err as Error).message)
    }
  }

  // One load out and at most one waiting, as on the canvas (LatestOnly). Until
  // 2026-12-22 every exclusion, delete and `dag_updated` sent its own load
  // while the earlier ones were still being built (scistack-debug.log). The
  // waiting one runs the fetch current THEN, so it asks for the open view.
  const viewKey = JSON.stringify([variablesKey, variantKey, whereKey, everything])
  const shownKey = useRef(viewKey)
  shownKey.current = viewKey
  const fetchRef = useRef(fetchView)
  fetchRef.current = fetchView
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  const gate = useRef<LatestOnly | null>(null)
  if (gate.current === null) {
    gate.current = new LatestOnly((trigger, coalesced) => fetchRef.current(trigger, coalesced))
  }
  const load = useCallback((trigger: string = 'change here') => gate.current!.request(trigger), [])

  useEffect(() => { load('view') }, [load, viewKey])
  useBackendMessage(useCallback((msg) => {
    const kind = (msg.type ?? msg.method) as string | undefined
    if (kind === 'dag_updated' || kind === 'run_done') load(kind)
  }, [load]))
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose() }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])

  const columns = useMemo(() => reply?.columns ?? [], [reply])
  const locations = useLocationRows('DataView', reply, columns, request.states)
  // Focused on one variable: the values table replaces the tree.
  const table = reply?.table && columns.length === 1 ? reply.table : null
  const selectTableRow = (row: { location_key: string }) => {
    const col = columns[0]
    const loc = parseKey(row.location_key)
    const path: Step[] = col.keys.filter(k => k in loc).map(k => [k, loc[k]])
    const last = path[path.length - 1]
    const tableRow: Row = { id: row.location_key, key: last?.[0] ?? '', value: last?.[1] ?? '', path, depth: 0, children: [] }
    setSelected({ column: col, row: tableRow, cell: col.cells[row.location_key] ?? null })
  }
  // The shown variant of the one focused variable, whole: every location.
  const deleteVariant = async () => {
    const v = reply?.variant
    const name = variables?.[0]
    if (!v?.selected_card_id || !name) return
    const label = v.choices.find(c => c.card_id === v.selected_card_id)?.label ?? 'variant'
    const done = await planAndDelete(`${name} ${label} (every location)`,
      { variable: name, card_id: v.selected_card_id }, 'erroneous run')
    if (done) { setSelected(null); setVariant(undefined); load() }
  }

  // Everything at the mixed places but each one's newest save.
  const deleteLeftovers = async (col: Column) => {
    const mixed = col.mixed
    if (!mixed) return
    const done = await planAndDelete(
      `${col.variable} left over at ${mixed.places} place(s), keeping the newest save (${mixed.keeps.join(', ')})`,
      { variable: col.variable, record_ids: mixed.leftover_ids }, 'left over from an earlier run')
    if (done) { setSelected(null); load() }
  }

  // The request's step name only while its own variables are shown.
  const title = variables === null
    ? 'Data'
    : variables === request.variables && request.functionName
      ? `Data — ${request.functionName}`
      : `Data — ${variables.join(', ')}`
  return (
    <div style={overlay} onClick={onClose}>
      <div style={styles.dialog} onClick={e => e.stopPropagation()} data-testid="data-view">
        <div style={styles.header}>
          {variables !== null && (
            <button type="button" style={styles.action} onClick={() => focus(null)}
              title="Show every variable">◂ All variables</button>
          )}
          <span style={styles.title}>▦ {title}</span>
          <div style={styles.filters}>
            {reply && <StateFilter reply={reply} table={locations} who="DataView" />}
          </div>
          {!table && (
            <>
              <button type="button" style={styles.action} onClick={() => locations.setExpanded(new Set(allRowIds(locations.shown)))}>Expand all</button>
              <button type="button" style={styles.action} onClick={() => locations.setExpanded(new Set())}>Collapse all</button>
            </>
          )}
          <button type="button" style={styles.action} onClick={() => setCleanupOpen(true)} title="Delete variants made by code that is no longer the function's source">Clean up outdated…</button>
          <button type="button" style={styles.close} onClick={onClose} title="Close">×</button>
        </div>
        {/* The tab's key scope, as its runs use; nothing to say without one. */}
        {reply && (everything || reply.within_text) && (
          <div style={styles.withinLine} data-testid="data-view-within">
            {everything ? 'Every location, whatever this tab is limited to.' : <>Within: <b>{reply.within_text}</b></>}
            {' · '}
            <button type="button" style={styles.linkBtn} onClick={() => {
              console.info(`[DataView] show everything: ${!everything}`)
              setSelected(null)
              setEverything(!everything)
            }}>{everything ? "Only this tab's locations" : 'Show everything'}</button>
          </div>
        )}
        {/* One variable: what its data is (sciduckdb describe_data_kind),
            which variant is shown (scidb data_view._variant_choice) and the
            run that made it. */}
        {reply && columns.length === 1 && (dataKindText(columns[0].data_kind) || reply.variant) && (
          <div style={styles.kindLine} data-testid="data-kind">
            {dataKindText(columns[0].data_kind) && (
              <span title={dataKindTitle(columns[0].data_kind)}>
                <span style={styles.kindLabel}>Data type:</span> {dataKindText(columns[0].data_kind)}
              </span>
            )}
            {reply.variant && reply.variant.choices.length > 0 && (
              <span style={styles.variantBox}>
                <span style={styles.kindLabel}>Variant:</span>
                <select
                  style={styles.variantSelect}
                  value={reply.variant.selected_card_id ?? ''}
                  aria-label="Variant"
                  title="Which variant's records the cells show. ★ = current (what a plain load returns)."
                  onChange={e => {
                    const card = reply.variant!.choices.find(c => c.card_id === e.target.value)
                    console.info(`[DataView] variant ${card ? card.label : 'all pooled'}`)
                    setSelected(null)
                    setVariant(card ? card.selection : {})
                  }}
                >
                  <option value="">All variants (pooled)</option>
                  {reply.variant.choices.map(c => (
                    <option key={c.card_id} value={c.card_id}>{c.label} — {c.records} record(s)</option>
                  ))}
                </select>
                {reply.variant.selected_card_id && (
                  <button
                    type="button"
                    style={{ ...styles.action, ...styles.danger }}
                    title="Delete this variant's data at every location, and everything computed from it"
                    onClick={deleteVariant}
                  >Delete {reply.variant.choices.find(c => c.card_id === reply.variant!.selected_card_id)?.label ?? 'variant'}…</button>
                )}
                {reply.variant.run && (
                  <button
                    type="button"
                    style={styles.action}
                    title="Open the run report of the newest run that wrote this variant"
                    onClick={() => openRunReport({ functionName: reply.variant!.run!.function_name, runId: reply.variant!.run!.run_id })}
                  >Run report ▸</button>
                )}
              </span>
            )}
          </div>
        )}
        {columns.filter(c => c.mixed).map(c => (
          <div key={c.variable} style={styles.mixedLine} data-testid="mixed-line">
            <span>⚠ {c.mixed!.notes.join(' ')}</span>
            <button
              type="button"
              style={{ ...styles.action, ...styles.danger }}
              title={`Keeps the newest save at each place (${c.mixed!.keeps.join(', ')}) and deletes the rest, with everything computed from it. Shows what goes first.`}
              onClick={() => deleteLeftovers(c)}
            >Delete leftovers…</button>
          </div>
        ))}
        {error && <div style={styles.error}>{error}</div>}
        {!reply && !error && <div style={styles.muted}>Loading…</div>}
        {reply && table && (
          <div style={styles.body}>
            <ValuesTable
              table={table}
              ticked={locations.ticked}
              whereRows={whereRows}
              onWhereRows={(rows, send) => {
                setWhereRows(rows)
                if (send) {
                  console.info(`[DataView] where: ${rows.filter(w => !isBlankWhere(w)).length} filter row(s) sent`)
                  setWhereSent(rows)
                }
              }}
              selectedKey={selected?.row.id ?? null}
              onSelect={selectTableRow}
            />
            {selected && (
              <CellPane
                selected={selected}
                onChanged={load}
                onClose={() => setSelected(null)}
                onCloseView={onClose}
                showPreview={false}
              />
            )}
          </div>
        )}
        {reply && !table && (
          <div style={styles.body}>
            <div style={styles.tableWrap}>
              <LocationTable
                columns={columns}
                table={locations}
                selected={selected}
                onSelect={setSelected}
                onMenu={setMenu}
                // In the full view a header focuses its variable.
                onHeader={variables === null ? col => focus([col.variable]) : undefined}
                headerHint="Click to show only this variable."
                only={variables !== null && columns.length === 1}
                footer
              />
            </div>
            {selected && (
              <CellPane
                selected={selected}
                onChanged={load}
                onClose={() => setSelected(null)}
                onCloseView={onClose}
                showPreview
              />
            )}
          </div>
        )}
        {menu && (
          <div style={styles.menuCatcher} onClick={() => setMenu(null)}
            onContextMenu={e => { e.preventDefault(); setMenu(null) }}>
            <div style={{ ...styles.menu, left: menu.x, top: menu.y }} data-testid="data-view-menu">
              <button type="button" style={styles.menuItem}
                onClick={() => { const m = menu; setMenu(null); plotCell(m.column, m.path, onClose) }}
              >{plotAtLabel(ownLocation(menu.column, menu.path))}</button>
            </div>
          </div>
        )}
        {cleanupOpen && <CleanupOutdated variables={variables} onClose={() => { setCleanupOpen(false); load() }} />}
      </div>
    </div>
  )
}

interface Candidate {
  variable: string
  ordinal: number
  text: string
  records: number
  downstream_total: number
  downstream: Record<string, number>
  warn: string[]
  ticked: boolean
  target: Record<string, unknown>
}

function CleanupOutdated({ variables, onClose }: { variables: string[] | null; onClose: () => void }) {
  const [candidates, setCandidates] = useState<Candidate[] | null>(null)
  const [ticked, setTicked] = useState<Set<number>>(new Set())
  const [unknown, setUnknown] = useState(0)
  const [busy, setBusy] = useState(false)

  useEffect(() => {
    callBackend('data_view', { part: 'cleanup_plan', variables })
      .then(raw => {
        const r = raw as { candidates: Candidate[]; unknown: number }
        setCandidates(r.candidates)
        setUnknown(r.unknown)
        setTicked(new Set(r.candidates.map((c, i) => (c.ticked ? i : -1)).filter(i => i >= 0)))
      })
      .catch(async err => { await showMessage((err as Error).message); onClose() })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  const run = async () => {
    if (!candidates) return
    const targets = candidates.filter((_c, i) => ticked.has(i)).map(c => c.target)
    if (targets.length === 0) return
    setBusy(true)
    try {
      await callBackend('cleanup_outdated', { targets, reason: 'clean up outdated variants' })
      onClose()
    } catch (err) {
      await showMessage((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  const total = candidates?.filter((_c, i) => ticked.has(i)).reduce((n, c) => n + c.records + c.downstream_total, 0) ?? 0
  return (
    <div style={styles.cleanup}>
      <div style={styles.paneHead}><b>Clean up outdated…</b>
        <button type="button" style={styles.close} onClick={onClose}>×</button>
      </div>
      {!candidates && <div style={styles.muted}>Looking for variants made by old code…</div>}
      {candidates && candidates.length === 0 && <div style={styles.muted}>Nothing is outdated.</div>}
      {candidates?.map((c, i) => (
        <label key={`${c.variable}-${c.ordinal}`} style={styles.candidate}>
          <input type="checkbox" checked={ticked.has(i)} onChange={() => setTicked(prev => {
            const next = new Set(prev)
            if (next.has(i)) next.delete(i)
            else next.add(i)
            return next
          })} />
          <span><b>{c.variable} V{c.ordinal}</b>: {c.text}; {c.records} record(s)
            {c.downstream_total > 0 && `, ${c.downstream_total} downstream (${Object.entries(c.downstream).map(([v, n]) => `${n} ${v}`).join(', ')})`}
            {c.warn.map(w => <span key={w} style={{ color: STATE_COLOR.failed }}> ⚠ {w}</span>)}
          </span>
        </label>
      ))}
      {unknown > 0 && <div style={styles.muted}>{unknown} variant(s) could not be checked (their current code cannot be read or trusted).</div>}
      <div style={styles.paneActions}>
        <button type="button" style={{ ...styles.action, ...styles.danger }} disabled={busy || ticked.size === 0} onClick={run}>
          Delete {ticked.size} variant(s), {total} record(s) — one Ctrl Z undoes it
        </button>
      </div>
    </div>
  )
}
