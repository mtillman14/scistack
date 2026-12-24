/**
 * One clicked cell of a location table: its value, what made it, why it is in
 * that state, and what you can do about it (plot, preview, exclude, delete).
 * Used by the Data popup and by the step view; every sentence is scidb's.
 */

import { useEffect, useState } from 'react'
import { callBackend, isVSCodeMode } from '../../api'
import { askConfirm, askText, showMessage } from '../dialogs'
import DataPreviewPopup from '../DataPreview/DataPreviewPopup'
import {
  deletePlanText,
  inheritedFrom,
  ownLocation,
  plotAtCell,
  plotAtLabel,
  type Cell,
  type Column,
  type DeletePlanReply,
  type Row,
  type Step,
} from './dataView'
import { openPlotAt } from './openDataView'
import { styles } from './dataViewStyles'
import { STATE_COLOR } from './ValuesTable'

/** `subject=1, session=BL`, or "(whole dataset)" for no keys. */
export function stepsText(steps: Step[]): string {
  return steps.map(([k, v]) => `${k}=${v}`).join(', ') || '(whole dataset)'
}

/** The one flow of these deletes: scidb's dry run, the confirm text
 *  (`deletePlanText`), a reason, then the delete with the plan's fingerprint
 *  (refused if the database changed). `request` is the `delete_variant_plan`
 *  body. True when something was deleted. */
export async function planAndDelete(what: string, request: Record<string, unknown>, suggestion: string): Promise<boolean> {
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

export interface Selected {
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

/** "Plot…" on a cell (the pane's button and the right-click menu): Plot
 *  Studio at the level the variable is selected at, ON this location. In a
 *  browser the studio is a modal behind this one, so the data view closes;
 *  in VS Code it is its own tab and the data view stays. */
export function plotCell(column: Column, path: Step[], closeView: () => void): void {
  const target = plotAtCell(column, path)
  if (!target) return
  openPlotAt(target)
  if (!isVSCodeMode) closeView()
}

export default function CellPane({ selected, onChanged, onClose, onCloseView, showPreview }: {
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
