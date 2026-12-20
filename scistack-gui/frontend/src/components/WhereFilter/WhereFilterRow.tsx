/**
 * One where= filter row: `variable / [column] / op / value`, the row a
 * function node's Filters section stores (`whereFilters`) and the Data
 * view's table filters by. One editor for both; what a filter MEANS is
 * scidb's (`scidb.model.filters`: `filter_from_dict`, `filter_report`).
 *
 * The variable box autocompletes from a `<datalist id={WHERE_VARIABLES_LIST}>`
 * the parent renders once.
 */

import { useEffect, useState } from 'react'
import { callBackend } from '../../api'
import { useCommittedInput } from '../../hooks/useCommittedInput'

export interface WhereFilter {
  variable: string
  // One column of a table variable (`Gait["Side"] == "L"`); absent or
  // empty = the variable's own value.
  column?: string | null
  op: string
  value: string
}

// The comparisons scidb.model.filters.FILTER_OPS accepts.
export const OPERATORS = ['==', '!=', '<', '<=', '>', '>='] as const

/** The id of the variable-name `<datalist>` the parent renders. */
export const WHERE_VARIABLES_LIST = 'where-filter-variables'

interface WhereFilterRowProps {
  /** Resets the text inputs when it changes (a node id plus the row index). */
  resetKey: string
  index: number
  filter: WhereFilter
  variableNames: string[]
  onUpdateCanvas: (index: number, patch: Partial<WhereFilter>) => void
  onUpdate: (index: number, patch: Partial<WhereFilter>) => void
  onRemove: (index: number) => void
  isValidVar: boolean
}

export default function WhereFilterRow({ resetKey, index, filter, variableNames, onUpdateCanvas, onUpdate, onRemove, isValidVar }: WhereFilterRowProps) {
  const varInput = useCommittedInput({
    initialValue: filter.variable,
    resetKey: `${resetKey}-var`,
    onLiveChange: val => onUpdateCanvas(index, { variable: val }),
    onSave: val => onUpdate(index, { variable: val }),
  })

  const valInput = useCommittedInput({
    initialValue: filter.value,
    resetKey: `${resetKey}-val`,
    onLiveChange: val => onUpdateCanvas(index, { value: val }),
    onSave: val => onUpdate(index, { value: val }),
  })

  // A table variable's columns, read live like the Inputs section's picker
  // (variable_service.input_columns). A variable holding one value has one
  // column and gets no picker.
  const [columns, setColumns] = useState<string[]>([])
  useEffect(() => {
    let stale = false
    if (!isValidVar || filter.variable === '') { setColumns([]); return }
    callBackend('get_variable_columns', { variable_type: filter.variable })
      .then(d => { if (!stale) setColumns((d as { data_columns?: string[] }).data_columns ?? []) })
      .catch(() => { if (!stale) setColumns([]) })
    return () => { stale = true }
  }, [filter.variable, isValidVar])
  const column = filter.column ?? ''
  const showColumn = columns.length > 1 || column !== ''

  return (
    <div style={filterRowStyle}>
      <input
        list={WHERE_VARIABLES_LIST}
        style={{
          ...filterVarInputStyle,
          ...(filter.variable !== '' && !isValidVar ? { borderColor: '#dc2626' } : {}),
        }}
        placeholder="Variable"
        {...varInput}
      />
      {showColumn && (
        <select
          style={filterColumnSelectStyle}
          value={column}
          title="Which column of the table to compare"
          onChange={e => onUpdate(index, { column: e.target.value || null })}
        >
          <option value="">column&</option>
          {column !== '' && !columns.includes(column) && (
            <option value={column}>{column}</option>
          )}
          {columns.map(c => (
            <option key={c} value={c}>{c}</option>
          ))}
        </select>
      )}
      <select
        style={filterOpSelectStyle}
        value={filter.op}
        onChange={e => onUpdate(index, { op: e.target.value })}
      >
        {OPERATORS.map(op => (
          <option key={op} value={op}>{op}</option>
        ))}
      </select>
      <input
        style={filterValueInputStyle}
        placeholder="value"
        {...valInput}
      />
      <button
        style={filterRemoveBtnStyle}
        onClick={() => onRemove(index)}
        title="Remove filter"
      >&times;</button>
    </div>
  )
}

const filterRowStyle: React.CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  gap: 3,
  marginBottom: 4,
}
const filterVarInputStyle: React.CSSProperties = {
  flex: '3 1 0',
  minWidth: 0,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#b2ded9',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 4px',
}
const filterColumnSelectStyle: React.CSSProperties = {
  flex: '2 1 0',
  minWidth: 0,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#ccc',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 2px',
}
const filterOpSelectStyle: React.CSSProperties = {
  flex: '0 0 auto',
  width: 42,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#ccc',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 2px',
  textAlign: 'center',
}
const filterValueInputStyle: React.CSSProperties = {
  flex: '4 1 0',
  minWidth: 0,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#b2ded9',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 4px',
}
const filterRemoveBtnStyle: React.CSSProperties = {
  background: 'none',
  border: 'none',
  color: '#dc2626',
  fontSize: 14,
  cursor: 'pointer',
  padding: '0 2px',
  lineHeight: 1,
}

/** A row added and not filled in: not a filter yet, so it is not sent
 *  (scidb's `is_blank_filter_dict` skips it too). */
export function isBlankWhere(f: WhereFilter): boolean {
  return f.variable.trim() === '' && String(f.value ?? '').trim() === ''
}
