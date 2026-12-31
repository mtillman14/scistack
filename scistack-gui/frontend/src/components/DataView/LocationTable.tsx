/**
 * The table of locations: one row per location of the schema hierarchy, one
 * narrow column per variable, a glyph per cell. The Data popup and the step
 * view both draw it, from the same reply shape (scidb.provenance.data_view);
 * which cell a row shows is `dataView.ts`.
 *
 * `useLocationRows` holds what the user did to it: the states switched on and
 * the opened rows. `StateFilter` is the legend, whose tiles are the filter.
 * Beside a run (the step view), the first column says what the run did at each
 * location, and its outcomes filter the rows too.
 */

import { useEffect, useMemo, useState } from 'react'
import type React from 'react'
import {
  allRowIds,
  buildRows,
  cellFor,
  columnHeader,
  filterRows,
  footerTitle,
  inheritedFrom,
  isRollUp,
  legendEntries,
  outcomeFor,
  runOnlyLocations,
  stateCounts,
  type Column,
  type DataViewReply,
  type OutcomeCell,
  type OutcomeColumn,
  type Row,
  type Step,
} from './dataView'
import { stepsText, type Selected } from './CellPane'
import { styles } from './dataViewStyles'
import { STATE_COLOR } from './ValuesTable'
import { OUTCOME_COLOR } from './outcomeColors'
import Tiles from '../Tiles'

export interface LocationRows {
  rows: Row[]
  /** The rows the switched-on tiles keep. */
  shown: Row[]
  ticked: string[]
  /** The states asked for; null = no filter. */
  states: string[] | null
  /** Show exactly these states; null = all of them. */
  setStates: React.Dispatch<React.SetStateAction<string[] | null>>
  expanded: Set<string>
  setExpanded: React.Dispatch<React.SetStateAction<Set<string>>>
}

/** The run beside the table: its outcome per location, and those switched on. */
export interface RunBeside {
  column: OutcomeColumn
  on: ReadonlySet<string>
  /** Whether any outcome is switched off. */
  filtered: boolean
}

/** *opening* names the states switched on; none = all of them. A new list is
 *  a new request (a chip clicked while the view is open), and is applied. */
export function useLocationRows(
  who: string,
  reply: DataViewReply | null,
  columns: Column[],
  opening?: string[],
  run?: RunBeside | null,
): LocationRows {
  const [states, setStates] = useState<string[] | null>(opening?.length ? opening : null)
  useEffect(() => { if (opening) setStates(opening.length ? opening : null) }, [opening])
  const [expanded, setExpanded] = useState<Set<string>>(new Set())
  const runColumn = run?.column ?? null
  const rows = useMemo(() => (reply ? buildRows(
    runColumn ? [...reply.locations, ...runOnlyLocations(runColumn, reply.locations, reply.within)] : reply.locations,
    reply.schema_keys,
    i => reply.orders?.[reply.location_orders?.[i] ?? 0],
  ) : []), [reply, runColumn])
  const allStates = useMemo(() => (reply ? legendEntries(reply).map(e => e.state) : []), [reply])
  const ticked = useMemo(() => states ?? allStates, [states, allStates])
  const outcomesOn = run?.on
  const shown = useMemo(
    () => filterRows(rows, columns, ticked, runColumn && outcomesOn ? { column: runColumn, on: outcomesOn } : null),
    [rows, columns, ticked, runColumn, outcomesOn],
  )
  const changedFilter = ticked.length < allStates.length || Boolean(run?.filtered)
  // A filter the user (or a chip) chose opens every row it kept, so the bad
  // locations are in view. With everything on, rows stay as they are.
  useEffect(() => { if (changedFilter) setExpanded(new Set(allRowIds(shown))) }, [changedFilter, shown])
  useEffect(() => {
    if (reply) console.info(`[${who}] filter: ${ticked.length === allStates.length ? 'every state' : ticked.join(', ') || 'no state'}; ${allRowIds(shown).length} of ${allRowIds(rows).length} row(s) shown`)
  }, [who, reply, ticked, allStates, shown, rows])
  return { rows, shown, ticked, states, setStates, expanded, setExpanded }
}

/** Every state as a tile: how many locations are in it, its meaning on hover.
 */
export function StateFilter({ reply, table, who }: { reply: DataViewReply; table: LocationRows; who: string }) {
  const counts = useMemo(() => stateCounts(table.rows, reply.columns), [table.rows, reply])
  return (
    <Tiles
      who={who}
      testid="state-tiles"
      tiles={legendEntries(reply).map(e => ({ ...e, id: e.state, count: counts[e.state] ?? 0, color: STATE_COLOR[e.state] }))}
      on={new Set(table.ticked)}
      onChange={on => table.setStates([...on])}
    />
  )
}

/** What the run did at one row's location. Dimmed when it is the outcome of a
 *  coarser place, or the worst of what is under the row. */
function OutcomeCellView({ run, row, onPick }: { run: OutcomeColumn; row: Row; onPick?: (cell: OutcomeCell, row: Row) => void }) {
  const cell = outcomeFor(run, row.path)
  const own = run.keys.length === row.path.length
  return (
    <td style={{ ...styles.outcomeCell, ...(cell && onPick ? { cursor: 'pointer' } : {}) }}
      onClick={cell && onPick ? () => onPick(cell, row) : undefined}
      title={cell?.detail ?? 'This location was not part of this run.'}
      data-outcome={cell?.state ?? 'not_in_run'}>
      {cell
        ? (
          <span style={own ? undefined : styles.rollUp}>
            <span style={{ color: OUTCOME_COLOR[cell.tone], fontWeight: 700 }}>{cell.glyph}</span> {cell.label}
            {cell.text && <span style={styles.why}> · {cell.text}</span>}
            {cell.result && <span style={styles.why}> · result {cell.result}</span>}
            {cell.note && <span style={styles.keyName}> · {cell.note}</span>}
          </span>
        )
        : <span style={styles.none}>·</span>}
    </td>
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
  /** The run beside it: a first column with its outcome at each location. */
  run?: OutcomeColumn | null
  /** A click on what the run did at a row. */
  onRun?: (cell: OutcomeCell, row: Row) => void
  /** The arguments each input fed in that run, under its name. */
  feeds?: Record<string, string[]>
  /** Shows a figure's file, when it can be. */
  onFile?: (path: string) => void
  /** One variable focused: its header is written in full. */
  only?: boolean
  /** The present / expected row. The step view leaves it out: its status
   *  line counts "up to date", which is not the same thing. */
  footer?: boolean
}

export default function LocationTable({
  columns, table, selected, onSelect, onMenu, onHeader, canClick, headerHint = '', only = false, footer = false, run = null,
  onRun, feeds, onFile,
}: Props) {
  const renderRow = (row: Row): JSX.Element[] => {
    const open = table.expanded.has(row.id)
    const changed = run ? outcomeFor(run, row.path)?.changed ?? [] : []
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
        {run && <OutcomeCellView run={run} row={row} onPick={onRun} />}
        {columns.map(col => {
          const cell = cellFor(col, row.path)
          // A coarser variable on a finer row (subject-level on a trial):
          // dimmed, since it is saved at its own location, not here.
          const from = inheritedFrom(col, row.path)
          const fromText = from ? stepsText(from) : ''
          // A finer variable on a coarser row (trial-level on a subject):
          // less prominent, since the glyph sums up what is under the row.
          const rollUp = isRollUp(col, row.path)
          const file = !from && !rollUp ? cell?.file : undefined
          const isChanged = col.role === 'input' && changed.includes(col.variable)
          const isSel = selected?.column.variable === col.variable && selected.row.id === row.id
          return (
            <td
              key={col.variable}
              style={{ ...styles.glyphCell, ...(file || cell?.cause ? { textAlign: 'left', whiteSpace: 'nowrap' } : {}), ...(isChanged ? styles.changedCell : {}), ...(isSel ? styles.selectedCell : {}) }}
              title={cell
                ? `${columnHeader(col, false)}: ${cell.detail || cell.state}${isChanged ? ' (changed since the run before)' : ''}${from ? ` (saved at ${fromText}, not per ${row.key})` : ''}${rollUp ? ` (the worst of what is under this ${row.key}; saved per ${col.keys[col.keys.length - 1]})` : ''}`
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
              data-changed={isChanged ? 'true' : undefined}
              data-variable={col.variable}
              data-state={cell?.state ?? 'none'}
            >
              {cell
                ? <span style={{ color: STATE_COLOR[cell.state], ...(from ? styles.inherited : {}), ...(rollUp ? styles.rollUp : {}) }}>{cell.glyph}</span>
                : <span style={styles.none}>·</span>}
              {cell?.cause && <span style={{ ...styles.file, ...styles.cause, ...(rollUp ? styles.rollUp : {}) }} title={cell.cause.label} data-testid="cell-cause"> {cell.cause.label}</span>}
              {file && (
                <span style={styles.file} data-testid="figure-file" data-file-state={file.state}>
                  {file.name}
                  {file.text && <span style={{ color: '#b45309' }}> · ⚠ {file.text}</span>}
                  {onFile && file.exists && (
                    <> <button type="button" style={styles.linkBtn} title={file.path}
                      onClick={e => { e.stopPropagation(); onFile(file.path) }}>Open</button></>
                  )}
                </span>
              )}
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
            {run && <th style={{ ...styles.locHead, minWidth: 120 }} title="What the run shown above did here. The other columns say how things stand now.">This run</th>}
            {columns.map(col => {
              const canFocus = Boolean(onHeader) && (canClick?.(col) ?? true)
              return (
                <th
                  key={col.variable}
                  style={{ ...styles.colHead, ...(canFocus ? styles.colHeadLink : {}) }}
                  title={[columnHeader(col, false), col.data_kind && col.data_kind.summary !== 'unknown' ? col.data_kind.summary : '', ...(col.notes ?? []), col.error ?? '', canFocus ? headerHint : ''].filter(Boolean).join('\n')}
                  onClick={canFocus ? () => onHeader!(col) : undefined}
                >
                  <div style={col.label ? undefined : styles.vertical}>
                    {columnHeader(col, only)}
                    {feeds?.[col.variable] && col.role === 'input' && (
                      <span style={styles.feeds} data-testid="input-feeds"> {feeds[col.variable].join(', ')}</span>
                    )}
                  </div>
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
