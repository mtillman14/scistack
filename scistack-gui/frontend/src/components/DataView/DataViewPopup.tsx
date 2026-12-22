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
import { callBackend, isVSCodeMode } from '../../api'
import { askConfirm, askText, showMessage } from '../dialogs'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { overlay } from '../modalStyles'
import { LatestOnly } from '../DAG/latestOnly'
import {
  allRowIds,
  buildRows,
  cellFor,
  columnHeader,
  dataKindText,
  dataKindTitle,
  defaultStates,
  deletePlanText,
  filterRows,
  isDefaultFilter,
  footerTitle,
  inheritedFrom,
  isRollUp,
  legendEntries,
  ownLocation,
  parseKey,
  plotAtCell,
  plotAtLabel,
  type Cell,
  type CellState,
  type Column,
  type DataViewReply,
  type DeletePlanReply,
  type Row,
  type Step,
} from './dataView'
import { openPlotAt, type DataViewRequest } from './openDataView'
import DataPreviewPopup from '../DataPreview/DataPreviewPopup'
import ValuesTable, { STATE_COLOR } from './ValuesTable'
import { isBlankWhere, type WhereFilter } from '../WhereFilter/WhereFilterRow'
import { openRunReport } from '../RunReport/openRunReport'



/** `subject=1, session=BL`, or "(whole dataset)" for no keys. */
function stepsText(steps: Step[]): string {
  return steps.map(([k, v]) => `${k}=${v}`).join(', ') || '(whole dataset)'
}

/** The one flow of the popup's deletes: scidb's dry run, the confirm text
 *  (`deletePlanText`), a reason, then the delete with the plan's fingerprint
 *  (refused if the database changed). `request` is the `delete_variant_plan`
 *  body. True when something was deleted. */
async function planAndDelete(what: string, request: Record<string, unknown>, suggestion: string): Promise<boolean> {
  try {
    const plan = await callBackend('delete_variant_plan', request) as DeletePlanReply
    console.info(`[DataView] delete plan ${what}: ${plan.total_records} record(s)`, plan.by_variable,
      `removed locations ${plan.removed_location_count ?? 0}`)
    if (!plan.total_records) { await showMessage(`Nothing to delete for ${what}.`); return false }
    if (!await askConfirm(deletePlanText(what, plan), 'Delete')) return false
    const reason = await askText('Why is this data being deleted?', suggestion)
    if (!reason) return false
    await callBackend('delete_variant', { ...request, reason, fingerprint: plan.fingerprint })
    console.info(`[DataView] deleted ${what} reason=${reason}`)
    return true
  } catch (err) {
    await showMessage((err as Error).message)
    return false
  }
}

interface Selected {
  column: Column
  row: Row
  cell: Cell | null
}

interface CellRecord {
  record_id: string
  made_by: string
  saved_at?: string | null
  findings: { kind: string; label: string; text: string }[]
  checked: boolean
}

export default function DataViewPopup({ request, onClose }: { request: DataViewRequest; onClose: () => void }) {
  const [reply, setReply] = useState<DataViewReply | null>(null)
  const [error, setError] = useState<string | null>(null)
  // The ticked states. null = the opening filter (every state but
  // excluded, dataView.defaultStates), worked out once the legend is known.
  // A chip's request names its own; [] (no reason) means the opening one.
  const [states, setStates] = useState<string[] | null>(request.states?.length ? request.states : null)
  const [expanded, setExpanded] = useState<Set<string>>(new Set())
  const [selected, setSelected] = useState<Selected | null>(null)
  // Right-click on a cell: a one-item menu, "Plot…" (plotCell).
  const [menu, setMenu] = useState<{ x: number; y: number; column: Column; path: Step[] } | null>(null)
  const [cleanupOpen, setCleanupOpen] = useState(Boolean(request.cleanup))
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
    setExpanded(new Set())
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
        part: 'view', variables, variants, ...(where.length ? { where } : {}),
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
  const viewKey = JSON.stringify([variablesKey, variantKey, whereKey])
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

  const columns = reply?.columns ?? []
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
  const rows = useMemo(() => (reply ? buildRows(
    reply.locations,
    reply.schema_keys,
    i => reply.orders?.[reply.location_orders?.[i] ?? 0],
  ) : []), [reply])
  const allStates = useMemo(() => (reply ? legendEntries(reply).map(e => e.state) : []), [reply])
  const ticked = useMemo(() => states ?? defaultStates(allStates), [states, allStates])
  const shown = useMemo(() => filterRows(rows, columns, ticked), [rows, columns, ticked])
  const changedFilter = ticked.length > 0 && !isDefaultFilter(ticked, allStates)
  // A filter the user (or a chip) chose opens every row it kept, so the bad
  // locations are in view. The opening filter leaves rows as they are.
  useEffect(() => { if (changedFilter) setExpanded(new Set(allRowIds(shown))) }, [changedFilter, shown])
  useEffect(() => {
    if (reply) console.info(`[DataView] filter: ${ticked.join(', ') || '(none: every row)'}${states === null ? ' (opening default)' : ''}; ${allRowIds(shown).length} of ${allRowIds(rows).length} row(s) shown`)
  }, [reply, ticked, states, shown, rows])

  const toggleFilter = (f: CellState[]) => {
    setStates(prev => {
      const cur = prev ?? defaultStates(allStates)
      const on = f.every(s => cur.includes(s))
      return on ? cur.filter(s => !(f as string[]).includes(s)) : [...new Set([...cur, ...f])]
    })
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

  const renderRow = (row: Row): JSX.Element[] => {
    const open = expanded.has(row.id)
    const out = [
      <tr key={row.id}>
        <td style={{ ...styles.locCell, paddingLeft: 6 + row.depth * 14 }}>
          {row.children.length > 0 ? (
            <button type="button" style={styles.twisty} onClick={() => setExpanded(prev => {
              const next = new Set(prev)
              if (next.has(row.id)) next.delete(row.id)
              else next.add(row.id)
              return next
            })}>{open ? '▾' : '▸'}</button>
          ) : <span style={styles.twistySpace} />}
          <span style={styles.keyName}>{row.key}</span> {row.value}
        </td>
        {columns.map(col => {
          const cell = cellFor(col, row.path)
          // A coarser variable on a finer row (subject-level on a trial):
          // dimmed, since it is saved at its own location, not here.
          const from = inheritedFrom(col, row.path)
          const fromText = from ? stepsText(from) : ''
          // A finer variable on a coarser row (trial-level on a subject):
          // less prominent, since the glyph sums up what is under the row.
          const rollUp = isRollUp(col, row.path)
          const isSel = selected?.column.variable === col.variable && selected.row.id === row.id
          return (
            <td
              key={col.variable}
              style={{ ...styles.glyphCell, ...(isSel ? styles.selectedCell : {}) }}
              title={cell
                ? `${col.variable}: ${cell.detail || cell.state}${from ? ` (saved at ${fromText}, not per ${row.key})` : ''}${rollUp ? ` (the worst of what is under this ${row.key}; saved per ${col.keys[col.keys.length - 1]})` : ''}`
                : `${col.variable}: not at this level`}
              onClick={() => setSelected({ column: col, row, cell })}
              onContextMenu={e => {
                if (!cell) return
                e.preventDefault()
                setSelected({ column: col, row, cell })
                setMenu({ x: e.clientX, y: e.clientY, column: col, path: row.path })
              }}
              data-inherited={from ? 'true' : undefined}
              data-rollup={rollUp ? 'true' : undefined}
              data-variable={col.variable}
              data-state={cell?.state ?? 'none'}
            >
              {cell
                ? <span style={{ color: STATE_COLOR[cell.state], ...(from ? styles.inherited : {}), ...(rollUp ? styles.rollUp : {}) }}>{cell.glyph}</span>
                : <span style={styles.none}>·</span>}
            </td>
          )
        })}
      </tr>,
    ]
    if (open) for (const c of row.children) out.push(...renderRow(c))
    return out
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
            {/* The legend is the filter row: every state, its meaning on hover. */}
            {reply && legendEntries(reply).map(e => (
              <button
                key={e.state}
                type="button"
                style={{ ...styles.filter, ...(ticked.includes(e.state) ? styles.filterOn : {}) }}
                onClick={() => toggleFilter([e.state])}
                title={`${e.meaning} Click to show or hide these.`}
              ><span style={{ color: STATE_COLOR[e.state] }}>{e.glyph}</span> {e.label}</button>
            ))}
          </div>
          {!table && (
            <>
              <button type="button" style={styles.action} onClick={() => setExpanded(new Set(allRowIds(shown)))}>Expand all</button>
              <button type="button" style={styles.action} onClick={() => setExpanded(new Set())}>Collapse all</button>
            </>
          )}
          <button type="button" style={styles.action} onClick={() => setCleanupOpen(true)} title="Delete variants made by code that is no longer the function's source">Clean up outdated…</button>
          <button type="button" style={styles.close} onClick={onClose} title="Close">×</button>
        </div>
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
              ticked={ticked}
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
              <table style={styles.table}>
                <thead>
                  <tr>
                    <th style={styles.locHead}>Location</th>
                    {columns.map(col => {
                      // In the full view a header focuses its variable.
                      const canFocus = variables === null
                      return (
                        <th
                          key={col.variable}
                          style={{ ...styles.colHead, ...(canFocus ? styles.colHeadLink : {}) }}
                          title={[col.variable, col.data_kind && col.data_kind.summary !== 'unknown' ? col.data_kind.summary : '', ...(col.notes ?? []), col.error ?? '', canFocus ? 'Click to show only this variable.' : ''].filter(Boolean).join('\n')}
                          onClick={canFocus ? () => focus([col.variable]) : undefined}
                        >
                          <div style={styles.vertical}>{columnHeader(col, variables !== null && columns.length === 1)}</div>
                        </th>
                      )
                    })}
                  </tr>
                </thead>
                <tbody>{shown.flatMap(renderRow)}</tbody>
                <tfoot>
                  <tr>
                    <td style={styles.footHead} title="Locations with the variable saved / locations where it should exist (excluded ones not counted)">present / expected</td>
                    {columns.map(col => (
                      <td key={col.variable} style={styles.footCell} title={footerTitle(col)}>
                        {col.error ? '!' : col.footer}
                      </td>
                    ))}
                  </tr>
                </tfoot>
              </table>
              {shown.length === 0 && <div style={styles.muted}>No location matches the filter.</div>}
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

/** "Plot…" on a cell (the pane's button and the right-click menu): Plot
 *  Studio at the level the variable is selected at, ON this location. In a
 *  browser the studio is a modal behind this one, so the data view closes;
 *  in VS Code it is its own tab and the data view stays. */
function plotCell(column: Column, path: Step[], closeView: () => void): void {
  const target = plotAtCell(column, path)
  if (!target) return
  openPlotAt(target)
  if (!isVSCodeMode) closeView()
}

function CellPane({ selected, onChanged, onClose, onCloseView, showPreview }: {
  selected: Selected
  onChanged: () => void
  onClose: () => void
  onCloseView: () => void
  /** False in the values table: the values are already on screen. */
  showPreview: boolean
}) {
  const { column, row, cell } = selected
  const [records, setRecords] = useState<CellRecord[] | null>(null)
  const [previewOpen, setPreviewOpen] = useState(false)
  const loc: Step[] = ownLocation(column, row.path)
  const locText = stepsText(loc)
  const from = inheritedFrom(column, row.path)
  const ids = cell?.record_ids ?? []

  useEffect(() => {
    setRecords(null)
    setPreviewOpen(false)
    if (ids.length === 0) return
    callBackend('data_view', { part: 'cell', variable: column.variable, record_ids: ids })
      .then(r => setRecords((r as { records: CellRecord[] }).records))
      .catch(err => console.debug('[DataView] cell detail unavailable', err))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [column.variable, row.id])

  const change = async (method: 'exclude_schema_combo' | 'include_schema_combo', variable: string | null) => {
    if (loc.length === 0) { await showMessage('Pick a cell at a location (not the whole dataset).'); return }
    const scope = variable ? `, ${variable} only` : ', every variable'
    const suggestion = method === 'exclude_schema_combo' && variable ? 'missing on purpose' : ''
    const reason = await askText(`Why? (${locText}${scope})`, suggestion)
    if (!reason) return
    try {
      await callBackend(method, {
        columns: loc.map(([k]) => k), row: loc.map(([, v]) => v), reason, variable,
      })
      console.info(`[DataView] ${method} ${locText} variable=${variable ?? '(everything)'} reason=${reason}`)
      onChanged()
    } catch (err) {
      await showMessage((err as Error).message)
    }
  }

  const deleteHere = async () => {
    if (ids.length === 0) return
    if (await planAndDelete(`${column.variable} at ${locText}`,
      { variable: column.variable, record_ids: ids }, 'erroneous run')) onChanged()
  }

  // The ROW's location (its full path, not the column's projection), across
  // every variable: e.g. subject=01 stored beside subject=1 because the key
  // was not numeric. scidb also stops counting it as a location.
  const rowText = stepsText(row.path)
  const deleteEverywhere = async () => {
    if (await planAndDelete(`${rowText} from every variable`,
      { location: Object.fromEntries(row.path) }, 'wrong schema key value')) { onClose(); onChanged() }
  }

  return (
    <div style={styles.pane}>
      <div style={styles.paneHead}>
        <b>{column.variable}</b> at {locText}
        <button type="button" style={styles.close} onClick={onClose} title="Close">×</button>
      </div>
      {from && (
        <div style={styles.muted}>Saved per {column.keys.join(', ')}: the same value on every {row.key} under {locText}.</div>
      )}
      {cell ? (
        <div style={{ color: STATE_COLOR[cell.state], margin: '4px 0' }}>{cell.glyph} {cell.detail || cell.state}</div>
      ) : (
        <div style={styles.muted}>{column.variable} is not at this level.</div>
      )}
      {records?.map(r => (
        <div key={r.record_id} style={styles.record}>
          <div>{r.made_by}</div>
          {r.saved_at && <div style={styles.muted}>saved {r.saved_at}</div>}
          {!r.checked && <div style={styles.muted}>not checked (saved outside a run)</div>}
          {r.findings.map(f => <div key={f.kind} style={{ color: STATE_COLOR.warning }}>⚠ {f.text}</div>)}
        </div>
      ))}
      <div style={styles.paneActions}>
        {cell && (
          <button type="button" style={styles.action} data-testid="data-view-plot"
            onClick={() => plotCell(column, row.path, onCloseView)}
            title={`Plot Studio on ${column.variable}, opened on ${locText || 'the whole dataset'}; ◀ ▶ step through the others`}
          >{plotAtLabel(loc)}</button>
        )}
        {showPreview && ids.length > 0 && (
          <button type="button" style={styles.action} onClick={() => setPreviewOpen(true)}
            title="The values here, column by column, as a function receives them">Preview…</button>
        )}
        {/* One word, exclude / include: "missing on purpose" is an exclusion
            scoped to this variable (scidb.store.exclusions). */}
        {cell?.state === 'excluded' ? (
          <>
            <button type="button" style={styles.action} onClick={() => change('include_schema_combo', null)}
              title="Remove an exclusion that covers every variable here">Include again…</button>
            <button type="button" style={styles.action} onClick={() => change('include_schema_combo', column.variable)}
              title={`Count ${column.variable} here again, and everything computed from it, even if what it was made from stays excluded`}>Include {column.variable} again…</button>
          </>
        ) : (
          <>
            <button type="button" style={styles.action} onClick={() => change('exclude_schema_combo', null)}
              title="Skip this location in every step (e.g. a subject who withdrew)">Exclude here…</button>
            <button type="button" style={styles.action} onClick={() => change('exclude_schema_combo', column.variable)}
              title={`${column.variable} is bad or missing on purpose here: skip this location for it and everything computed from it; other steps still run`}>Exclude {column.variable} only…</button>
          </>
        )}
        {ids.length > 0 && (
          <button type="button" style={{ ...styles.action, ...styles.danger }} onClick={deleteHere}>Delete this variant here…</button>
        )}
        {row.path.length > 0 && (
          <button type="button" style={{ ...styles.action, ...styles.danger }} onClick={deleteEverywhere}
            title={`Delete every variable's data at ${rowText} (and below), and what was computed from it; the row leaves the Data view. For a wrong key value, e.g. 01 beside 1 when a key was not ticked numeric.`}
          >Delete {rowText} everywhere…</button>
        )}
      </div>
      {previewOpen && (
        <DataPreviewPopup
          target={{ variable: column.variable, location: Object.fromEntries(loc) }}
          onClose={() => setPreviewOpen(false)}
        />
      )}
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

const styles: Record<string, React.CSSProperties> = {
  dialog: {
    position: 'relative', background: '#fff', color: '#1f2937', borderRadius: 8, width: '92vw', maxWidth: 1400,
    height: '86vh', display: 'flex', flexDirection: 'column', overflow: 'hidden',
    boxShadow: '0 10px 40px rgba(0,0,0,0.4)', fontSize: 12,
  },
  header: {
    display: 'flex', alignItems: 'center', gap: 8, padding: '8px 12px',
    background: '#ecfeff', borderBottom: '1px solid #a5f3fc', flexWrap: 'wrap',
  },
  title: { fontWeight: 700, fontSize: 15, color: '#0e7490', marginRight: 8 },
  filters: { display: 'flex', gap: 4, flexWrap: 'wrap', flex: 1 },
  filter: { border: '1px solid #cbd5e1', borderRadius: 10, background: '#fff', fontSize: 11, padding: '1px 8px', cursor: 'pointer' },
  filterOn: { background: '#0e7490', color: '#fff', borderColor: '#0e7490' },
  action: { border: '1px solid #cbd5e1', borderRadius: 4, background: '#f8fafc', fontSize: 11, padding: '2px 8px', cursor: 'pointer' },
  danger: { borderColor: '#dc2626', color: '#b91c1c' },
  close: { border: 'none', background: 'none', fontSize: 18, cursor: 'pointer', marginLeft: 'auto' },
  error: { color: '#b91c1c', padding: 12 },
  muted: { color: '#6b7280', padding: '4px 0' },
  body: { display: 'flex', flex: 1, minHeight: 0 },
  tableWrap: { flex: 1, overflow: 'auto', padding: '0 8px' },
  table: { borderCollapse: 'collapse' },
  locHead: { textAlign: 'left', position: 'sticky', top: 0, background: '#fff', padding: 4, minWidth: 180 },
  colHead: { position: 'sticky', top: 0, background: '#fff', padding: '4px 2px', verticalAlign: 'bottom', width: 26 },
  colHeadLink: { cursor: 'pointer' },
  mixedLine: { display: 'flex', alignItems: 'center', gap: 12, padding: '4px 12px', borderBottom: '1px solid #fcd34d', background: '#fffbeb', color: '#92400e', fontSize: 12 },
  kindLine: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 16, padding: '4px 12px', borderBottom: '1px solid #e2e8f0', background: '#f8fafc', fontSize: 12 },
  variantBox: { display: 'inline-flex', alignItems: 'center', gap: 6 },
  variantSelect: { fontSize: 12, padding: '1px 4px', border: '1px solid #cbd5e1', borderRadius: 4, background: '#fff' },
  kindLabel: { color: '#6b7280', marginRight: 4 },
  vertical: { writingMode: 'vertical-rl', transform: 'rotate(180deg)', whiteSpace: 'nowrap', maxHeight: 140, overflow: 'hidden', textOverflow: 'ellipsis', fontWeight: 600 },
  locCell: { whiteSpace: 'nowrap', padding: '1px 4px', borderBottom: '1px solid #f1f5f9' },
  keyName: { color: '#94a3b8', fontSize: 10 },
  twisty: { border: 'none', background: 'none', cursor: 'pointer', width: 14, padding: 0 },
  twistySpace: { display: 'inline-block', width: 14 },
  glyphCell: { textAlign: 'center', cursor: 'pointer', borderBottom: '1px solid #f1f5f9', borderLeft: '1px solid #f8fafc', fontSize: 13 },
  selectedCell: { outline: '2px solid #0e7490' },
  none: { color: '#e2e8f0' },
  inherited: { opacity: 0.35 },
  rollUp: { opacity: 0.5 },
  footHead: { fontWeight: 600, padding: 4, position: 'sticky', bottom: 0, background: '#f8fafc' },
  footCell: { textAlign: 'center', fontSize: 10, padding: '4px 2px', position: 'sticky', bottom: 0, background: '#f8fafc', whiteSpace: 'nowrap' },
  pane: { width: 340, borderLeft: '1px solid #e2e8f0', padding: 10, overflow: 'auto' },
  paneHead: { display: 'flex', alignItems: 'center', gap: 6 },
  paneActions: { display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 10 },
  menuCatcher: { position: 'fixed', inset: 0, zIndex: 10 },
  menu: { position: 'fixed', background: '#fff', border: '1px solid #cbd5e1', borderRadius: 4, boxShadow: '0 2px 8px rgba(0,0,0,0.15)', padding: 2 },
  menuItem: { display: 'block', border: 'none', background: 'none', fontSize: 12, padding: '4px 10px', cursor: 'pointer', textAlign: 'left', whiteSpace: 'nowrap' },
  record: { borderTop: '1px solid #f1f5f9', padding: '6px 0' },
  cleanup: {
    position: 'absolute', right: 24, top: 60, width: 520, maxHeight: '70vh', overflow: 'auto',
    background: '#fff', border: '1px solid #cbd5e1', borderRadius: 6, padding: 12,
    boxShadow: '0 6px 24px rgba(0,0,0,0.25)',
  },
  candidate: { display: 'flex', gap: 6, alignItems: 'flex-start', padding: '4px 0' },
}

