/**
 * DataPreviewPopup: what a variable or an input port's column selection holds.
 *
 * Opened from a data view cell's Preview… (narrowed to that location), the
 * preview button on an input in the function settings panel, and the run
 * report. (A Variable node's right-click "Preview data…" was folded into the
 * data view, 2026-11-21.) Everything shown comes from
 * `scidb.inspect.preview` through `get_data_preview`, which reads with the
 * loader `for_each` uses, so this is what a function receives.
 */

import { useEffect, useState } from 'react'
import { callBackend } from '../../api'
import * as modalStyles from '../modalStyles'
import {
  cellText,
  columnSummary,
  columnTitle,
  needsLook,
  type DataPreviewResult,
  type DataPreviewTarget,
} from './dataPreview'

/** Rows asked for: enough to scroll through, few enough to draw at once. */
const ROW_LIMIT = 500

export default function DataPreviewPopup({
  target,
  onClose,
}: {
  target: DataPreviewTarget
  onClose: () => void
}) {
  const [location, setLocation] = useState<Record<string, string>>(target.location ?? {})
  const [result, setResult] = useState<DataPreviewResult | null>(null)
  const columnsKey = JSON.stringify(target.columns ?? null)
  const keepKey = JSON.stringify(target.keep ?? null)
  const locationKey = JSON.stringify(location)

  useEffect(() => {
    let cancelled = false
    setResult(null)
    callBackend('get_data_preview', {
      variable: target.variable,
      columns: target.columns?.length ? target.columns : null,
      keep: target.keep ?? null,
      location,
      limit: ROW_LIMIT,
    })
      .then(raw => { if (!cancelled) setResult(raw as DataPreviewResult) })
      .catch(err => {
        if (!cancelled) setResult({ ok: false, error: String(err) })
      })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [target.variable, columnsKey, keepKey, locationKey])

  const levels = result?.levels ?? {}
  const rows = result?.rows ?? []
  const rowColumns = rows.length ? Object.keys(rows[0]) : []
  const byName = new Map((result?.columns ?? []).map(c => [c.name, c]))
  const title = target.param ? `${target.param}: ${target.variable}` : target.variable

  return (
    <div style={modalStyles.overlay} onClick={onClose}>
      <div style={styles.dialog} onClick={e => e.stopPropagation()} data-testid="data-preview">
        <div style={styles.header}>
          <span style={modalStyles.dialogTitle}>Data preview: {title}</span>
          <button style={styles.close} onClick={onClose} title="Close" type="button">×</button>
        </div>

        <div style={styles.filters}>
          {(result?.schema_keys ?? Object.keys(levels)).filter(k => levels[k]?.length).map(key => (
            <label key={key} style={styles.filter}>
              {key}
              <select
                value={location[key] ?? ''}
                onChange={e => {
                  const next = { ...location }
                  if (e.target.value) next[key] = e.target.value
                  else delete next[key]
                  setLocation(next)
                }}
              >
                <option value="">all</option>
                {levels[key].map(level => <option key={level} value={level}>{level}</option>)}
              </select>
            </label>
          ))}
        </div>

        {!result && <div style={styles.message}>Loading…</div>}
        {result && !result.ok && <div style={styles.error}>{result.error}</div>}
        {result?.ok && (
          <div style={styles.body}>
            <div style={styles.message}>
              {result.n_records} record(s), {result.n_rows} row(s){result.truncated ? `, the first ${rows.length} shown` : ''}. As a function receives them.
            </div>
            {result.note && <div style={styles.message}>{result.note}</div>}
            {!!result.missing_columns?.length && (
              <div style={styles.error}>
                Not columns of this variable: {result.missing_columns.join(', ')}
              </div>
            )}
            <table style={styles.table} data-testid="data-preview-rows">
              <thead>
                <tr>
                  {rowColumns.map(name => {
                    const c = byName.get(name)
                    return (
                      <th key={name} style={styles.th} data-column={name} title={c ? columnSummary(c) : undefined}>
                        <div>
                          {c && needsLook(c) && <span style={styles.look}>⚠ </span>}
                          {c ? columnTitle(target.variable, name) : name}
                        </div>
                        <div style={styles.type}>{c ? c.stored_type : 'schema key'}</div>
                      </th>
                    )
                  })}
                </tr>
              </thead>
              <tbody>
                {rows.map((row, i) => (
                  <tr key={i}>
                    {rowColumns.map(c => <td key={c} style={styles.td}>{cellText(row[c])}</td>)}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  dialog: {
    ...modalStyles.dialog,
    width: '80vw',
    maxWidth: 1400,
    maxHeight: '88vh',
    display: 'flex',
    flexDirection: 'column',
  },
  header: { display: 'flex', justifyContent: 'space-between', alignItems: 'center' },
  close: { background: 'none', border: 'none', color: 'inherit', fontSize: 18, cursor: 'pointer' },
  filters: { display: 'flex', flexWrap: 'wrap', gap: 12, margin: '8px 0' },
  filter: { display: 'flex', gap: 4, alignItems: 'center', fontSize: 12 },
  body: { overflow: 'auto', flex: 1, minHeight: 0 },
  message: { fontSize: 12, margin: '6px 0' },
  error: { fontSize: 12, margin: '6px 0', color: '#f87171' },
  table: { borderCollapse: 'collapse', fontSize: 12, marginBottom: 8 },
  th: {
    textAlign: 'left', padding: '3px 8px', borderBottom: '1px solid #555', whiteSpace: 'nowrap',
    position: 'sticky', top: 0, background: modalStyles.dialog.background,
  },
  type: { fontWeight: 400, fontSize: 11, opacity: 0.7 },
  look: { color: '#fbbf24' },
  td: { padding: '3px 8px', borderBottom: '1px solid #333', whiteSpace: 'nowrap' },
}
