/**
 * The Data view focused on ONE variable: its values as a flat table, like a
 * database result grid (.claude/plan-data-view-table.md).
 *
 * Rows, values, states and the cell text are scidb's (`data_view` reply
 * `table`, from `scidb.provenance.data_view.focused_table`); this component
 * only sorts, searches and filters them (`dataView.ts`) and draws them. A
 * where= row is sent back to scidb (`filter_report` decides pass / fail), so
 * the parent owns those rows and refetches when one is committed.
 */

import { useEffect, useMemo, useState } from 'react'
import { callBackend } from '../../api'
import {
  filterTableRows,
  searchTableRows,
  sortTableRows,
  tableCellText,
  type CellState,
  type FocusedTable,
  type TableRow,
  type TableSort,
} from './dataView'
import { describeLoadedTypes } from '../DataPreview/previewCells'
import WhereFilterRow, { WHERE_VARIABLES_LIST, type WhereFilter } from '../WhereFilter/WhereFilterRow'

/** Each state's colour: the row's left edge and its glyph. */
export const STATE_COLOR: Record<CellState, string> = {
  present: '#16a34a',
  warning: '#d97706',
  outdated: '#d97706',
  failed: '#dc2626',
  missing: '#dc2626',
  missing_input: '#dc2626',
  new: '#2563eb',
  not_run: '#6b7280',
  excluded: '#9ca3af',
}

/** The status cell's text is clipped here; the whole sentence is on hover
 *  and in the side pane. */
const STATUS_CHARS = 80

interface Props {
  table: FocusedTable
  /** The legend row's ticked states. */
  ticked: string[]
  /** The where= rows as typed (draft) and as sent to scidb. */
  whereRows: WhereFilter[]
  onWhereRows: (rows: WhereFilter[], send: boolean) => void
  selectedKey: string | null
  onSelect: (row: TableRow) => void
}

export default function ValuesTable({ table, ticked, whereRows, onWhereRows, selectedKey, onSelect }: Props) {
  const [sort, setSort] = useState<TableSort | null>(null)
  const [search, setSearch] = useState('')
  const [variableNames, setVariableNames] = useState<string[]>([])
  useEffect(() => {
    callBackend('get_variables_list')
      .then(d => setVariableNames((d as { variable_name: string }[]).map(v => v.variable_name).sort()))
      .catch(err => console.debug('[DataView] variable names unavailable', err))
  }, [])

  const keys = table.keys
  const dataColumns = table.columns.map(c => c.name)
  const shown = useMemo(
    () => sortTableRows(searchTableRows(filterTableRows(table.rows, ticked), search, keys, dataColumns), sort, keys),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [table, ticked, search, sort],
  )
  useEffect(() => {
    console.info(
      `[DataView] table: sort=${sort ? `${sort.column} ${sort.desc ? 'desc' : 'asc'}` : 'none'} `
      + `search=${JSON.stringify(search)} states=${ticked.join(',')} → ${shown.length} of ${table.rows.length} row(s)`
      + (table.truncated ? ` (first ${table.rows.length} of ${table.n_rows})` : ''),
    )
  }, [shown, sort, search, ticked, table])

  const sortBy = (column: string) => setSort(prev => (
    prev?.column === column ? (prev.desc ? null : { column, desc: true }) : { column, desc: false }
  ))
  const arrow = (column: string) => (sort?.column === column ? (sort.desc ? ' ▼' : ' ▲') : '')

  const update = (index: number, patch: Partial<WhereFilter>, send: boolean) =>
    onWhereRows(whereRows.map((r, i) => (i === index ? { ...r, ...patch } : r)), send)

  return (
    <div style={styles.wrap} data-testid="data-view-table">
      <div style={styles.toolbar}>
        <input
          style={styles.search}
          placeholder="Search values, keys, status…"
          value={search}
          onChange={e => setSearch(e.target.value)}
          aria-label="Search the table"
        />
        <button type="button" style={styles.action}
          title="Keep only rows whose location passes a where= filter, as a function node's Filters do"
          onClick={() => onWhereRows([...whereRows, { variable: '', op: '==', value: '' }], false)}
        >+ Filter</button>
      </div>
      {whereRows.length > 0 && (
        <div style={styles.filters} data-testid="data-view-where">
          {whereRows.map((f, i) => (
            <WhereFilterRow
              key={i}
              resetKey={`data-view-${table.variable}-${i}`}
              index={i}
              filter={f}
              variableNames={variableNames}
              onUpdateCanvas={(idx, patch) => update(idx, patch, false)}
              onUpdate={(idx, patch) => update(idx, patch, true)}
              onRemove={idx => onWhereRows(whereRows.filter((_r, j) => j !== idx), true)}
              isValidVar={f.variable === '' || variableNames.length === 0 || variableNames.includes(f.variable)}
            />
          ))}
          <datalist id={WHERE_VARIABLES_LIST}>
            {variableNames.map(v => <option key={v} value={v} />)}
          </datalist>
          {table.where_error && <div style={styles.whereError}>{table.where_error}</div>}
          {table.where?.map(w => (
            <div key={w.text} style={styles.muted}>
              {w.text}: {w.pass} location(s) pass, {w.fail} fail, {w['no value']} no value
            </div>
          ))}
          {whereRows.length > 1 && <div style={styles.muted}>A row must pass every filter.</div>}
        </div>
      )}
      {table.truncated && (
        <div style={styles.banner}>
          First {table.rows.length.toLocaleString()} of {table.n_rows.toLocaleString()} rows. Sort and search cover these rows only; a filter covers every row.
        </div>
      )}
      <div style={styles.scroll}>
        <table style={styles.table}>
          <thead>
            <tr>
              <th style={styles.head} onClick={() => sortBy('status')} title="Click to sort by status">status{arrow('status')}</th>
              {keys.map(k => (
                <th key={k} style={styles.head} onClick={() => sortBy(k)} title={`Click to sort by ${k}`}>{k}{arrow(k)}</th>
              ))}
              {table.columns.map(c => (
                <th
                  key={c.name}
                  style={styles.head}
                  onClick={() => sortBy(c.name)}
                  title={[
                    c.name,
                    `stored: ${c.stored_type}`,
                    `loaded: ${describeLoadedTypes(c.loaded_types)}`,
                    `${c.non_null}/${c.n_rows} not blank`,
                    c.cells?.description ?? '',
                    'Click to sort.',
                  ].filter(Boolean).join('\n')}
                >{c.name}{arrow(c.name)}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {shown.map((row, i) => {
              const status = row.detail || row.state
              const selected = row.location_key === selectedKey
              return (
                <tr
                  key={`${row.location_key}#${i}`}
                  style={{ ...styles.row, ...(selected ? styles.selected : {}) }}
                  onClick={() => onSelect(row)}
                  data-state={row.state}
                  data-location={row.location_key}
                >
                  <td style={{ ...styles.status, borderLeft: `4px solid ${STATE_COLOR[row.state]}` }} title={status}>
                    <span style={{ color: STATE_COLOR[row.state] }}>{row.glyph}</span>{' '}
                    {status.length > STATUS_CHARS ? status.slice(0, STATUS_CHARS) + '…' : status}
                  </td>
                  {keys.map(k => <td key={k} style={styles.key}>{tableCellText(row, k, keys)}</td>)}
                  {table.columns.map(c => <td key={c.name} style={styles.value}>{tableCellText(row, c.name, keys)}</td>)}
                </tr>
              )
            })}
          </tbody>
        </table>
        {shown.length === 0 && <div style={styles.muted}>No row matches.</div>}
      </div>
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  wrap: { display: 'flex', flexDirection: 'column', minWidth: 0, flex: 1, overflow: 'hidden' },
  toolbar: { display: 'flex', gap: 6, alignItems: 'center', marginBottom: 6 },
  search: { flex: 1, maxWidth: 360, fontSize: 12, padding: '3px 6px', border: '1px solid #cbd5e1', borderRadius: 4 },
  action: { border: '1px solid #cbd5e1', borderRadius: 4, background: '#fff', fontSize: 11, padding: '2px 8px', cursor: 'pointer' },
  filters: { background: '#1e1e3a', borderRadius: 4, padding: 6, marginBottom: 6, maxWidth: 560 },
  whereError: { color: '#fca5a5', fontSize: 11, margin: '2px 0' },
  banner: { background: '#fef3c7', color: '#92400e', fontSize: 11, padding: '3px 8px', borderRadius: 4, marginBottom: 6 },
  scroll: { overflow: 'auto', flex: 1 },
  table: { borderCollapse: 'collapse', fontSize: 12 },
  head: {
    position: 'sticky', top: 0, background: '#f1f5f9', textAlign: 'left', padding: '3px 8px',
    borderBottom: '1px solid #cbd5e1', cursor: 'pointer', whiteSpace: 'nowrap', fontWeight: 600,
  },
  row: { cursor: 'pointer', borderBottom: '1px solid #f1f5f9' },
  selected: { background: '#e0f2fe' },
  status: { padding: '2px 8px', whiteSpace: 'nowrap', maxWidth: 420, overflow: 'hidden', textOverflow: 'ellipsis', color: '#475569' },
  key: { padding: '2px 8px', whiteSpace: 'nowrap', color: '#334155' },
  value: { padding: '2px 8px', whiteSpace: 'nowrap', fontFamily: 'monospace', fontSize: 11 },
  muted: { color: '#94a3b8', fontSize: 11, padding: '2px 0' },
}
