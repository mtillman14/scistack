/**
 * The table of locations: one row per location of the schema hierarchy, one
 * narrow column per variable, a glyph per cell. The Data popup and the step
 * view both draw it, from the same reply shape (scidb.provenance.data_view);
 * which cell a row shows is `dataView.ts`.
 *
 * `useLocationRows` holds what the user did to it: the ticked states and the
 * opened rows. `StateFilter` is the legend, which is also the filter row.
 */

import { useEffect, useMemo, useState } from 'react'
import type React from 'react'
import {
  allRowIds,
  buildRows,
  cellFor,
  columnHeader,
  defaultStates,
  filterRows,
  footerTitle,
  inheritedFrom,
  isDefaultFilter,
  isRollUp,
  legendEntries,
  type CellState,
  type Column,
  type DataViewReply,
  type Row,
  type Step,
} from './dataView'
import { stepsText, type Selected } from './CellPane'
import { styles } from './dataViewStyles'
import { STATE_COLOR } from './ValuesTable'

export interface LocationRows {
  rows: Row[]
  /** The rows the ticked states keep. */
  shown: Row[]
  ticked: string[]
  toggle: (state: CellState) => void
  /** Show exactly these states; null = the opening filter. */
  setStates: React.Dispatch<React.SetStateAction<string[] | null>>
  expanded: Set<string>
  setExpanded: React.Dispatch<React.SetStateAction<Set<string>>>
}

/** *opening* names the first ticked states; none = the opening filter (every
 *  state but excluded, dataView.defaultStates), known once the legend is. */
export function useLocationRows(
  who: string,
  reply: DataViewReply | null,
  columns: Column[],
  opening?: string[],
): LocationRows {
  const [states, setStates] = useState<string[] | null>(opening?.length ? opening : null)
  const [expanded, setExpanded] = useState<Set<string>>(new Set())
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
    if (reply) console.info(`[${who}] filter: ${ticked.join(', ') || '(none: every row)'}${states === null ? ' (opening default)' : ''}; ${allRowIds(shown).length} of ${allRowIds(rows).length} row(s) shown`)
  }, [who, reply, ticked, states, shown, rows])
  const toggle = (state: CellState) => setStates(prev => {
    const cur = prev ?? defaultStates(allStates)
    return cur.includes(state) ? cur.filter(s => s !== state) : [...cur, state]
  })
  return { rows, shown, ticked, toggle, setStates, expanded, setExpanded }
}

/** The legend is the filter row: every state, its meaning on hover. */
export function StateFilter({ reply, table }: { reply: DataViewReply; table: LocationRows }) {
  return (
    <>
      {legendEntries(reply).map(e => (
        <button
          key={e.state}
          type="button"
          style={{ ...styles.filter, ...(table.ticked.includes(e.state) ? styles.filterOn : {}) }}
          onClick={() => table.toggle(e.state)}
          title={`${e.meaning} Click to show or hide these.`}
        ><span style={{ color: STATE_COLOR[e.state] }}>{e.glyph}</span> {e.label}</button>
      ))}
    </>
  )
}

interface Props {
  columns: Column[]
  table: LocationRows
  selected: Selected | null
  onSelect: (s: Selected) => void
  /** Right-click on a cell. */
  onMenu?: (m: { x: number; y: number; column: Column; path: Step[] }) => void
  onHeader?: (column: Column) => void
  /** Which headers can be clicked; absent = all, when `onHeader` is given. */
  canClick?: (column: Column) => boolean
  headerHint?: string
  /** One variable focused: its header is written in full. */
  only?: boolean
  /** The present / expected row. The step view leaves it out: its status
   *  line counts "up to date", which is not the same thing. */
  footer?: boolean
}

export default function LocationTable({
  columns, table, selected, onSelect, onMenu, onHeader, canClick, headerHint = '', only = false, footer = false,
}: Props) {
  const renderRow = (row: Row): JSX.Element[] => {
    const open = table.expanded.has(row.id)
    const out = [
      <tr key={row.id}>
        <td style={{ ...styles.locCell, paddingLeft: 6 + row.depth * 14 }}>
          {row.children.length > 0 ? (
            <button type="button" style={styles.twisty} onClick={() => table.setExpanded(prev => {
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
              onClick={() => onSelect({ column: col, row, cell })}
              onContextMenu={e => {
                if (!cell || !onMenu) return
                e.preventDefault()
                onSelect({ column: col, row, cell })
                onMenu({ x: e.clientX, y: e.clientY, column: col, path: row.path })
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

  return (
    <>
      <table style={styles.table}>
        <thead>
          <tr>
            <th style={styles.locHead}>Location</th>
            {columns.map(col => {
              const canFocus = Boolean(onHeader) && (canClick?.(col) ?? true)
              return (
                <th
                  key={col.variable}
                  style={{ ...styles.colHead, ...(canFocus ? styles.colHeadLink : {}) }}
                  title={[col.variable, col.data_kind && col.data_kind.summary !== 'unknown' ? col.data_kind.summary : '', ...(col.notes ?? []), col.error ?? '', canFocus ? headerHint : ''].filter(Boolean).join('\n')}
                  onClick={canFocus ? () => onHeader!(col) : undefined}
                >
                  <div style={styles.vertical}>{columnHeader(col, only)}</div>
                </th>
              )
            })}
          </tr>
        </thead>
        <tbody>{table.shown.flatMap(renderRow)}</tbody>
        {footer && <tfoot>
          <tr>
            <td style={styles.footHead} title="Locations with the variable saved / locations where it should exist (excluded ones not counted)">present / expected</td>
            {columns.map(col => (
              <td key={col.variable} style={styles.footCell} title={footerTitle(col)}>
                {col.error ? '!' : col.footer}
              </td>
            ))}
          </tr>
        </tfoot>}
      </table>
      {table.shown.length === 0 && <div style={styles.muted}>No location matches the filter.</div>}
    </>
  )
}
