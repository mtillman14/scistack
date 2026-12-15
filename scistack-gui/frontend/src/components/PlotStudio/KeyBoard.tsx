/**
 * The key board: ONE place that says where each key of the plot goes
 * (plan .claude/plan-plot-studio-key-board.md). Pinned above the Layers and
 * Figure tabs.
 *
 * Every key is a chip in exactly one of four rows. The top two are the whole
 * figure's (Separate figures, Separate panels: every layer); the bottom two
 * are the selected layer's own (Separate lines, Averaged together). A chip
 * moves by drag and drop, or by a click on it and then on a row. While a
 * chip is held, every other row says what dropping it there would draw.
 *
 * It replaced "One figure per", each layer's "One line per" chips and
 * Figure > Panels "One panel per" (scistack-debug.log 2026-12-14: 18
 * configurations to make three key moves across those controls).
 *
 * Nothing is decided here. The rows, the counts and what a move writes are
 * the backend's (`capabilities.board`, `scistackplot.model.board`): a drop
 * dispatches the patch the report carries for that move.
 */
import { useEffect, useState } from 'react'

import { callBackend } from '../../api'
import type { PlotStudioState } from './usePlotStudio'
import { Section } from '../Studio/RailGroup'
import { styles } from './plotStudioStyles'
import { keyLabel, selectedLayerName } from './layers'
import { DIFFER, EQUAL, comparisonKeyNames, keptOutcome, type DerivedKeys, type Outcome } from './derivedKeys'
import { LayerRowsRow } from './LayerRowsRow'
import {
  FIGURE_ROWS, LAYER_ROWS, ORIGIN_GLYPH, ROW_TITLE, boardLayerName, chipCountText, countsText, moveOf,
  memberTitle, namedText, rowCountText, rowsWith, type BoardLayer, type BoardReport, type BoardRow, type MarkMembers,
} from './keyBoardCore'

/** What an empty row draws. */
const EMPTY_ROW: Record<BoardRow, (mark: string) => string> = {
  figure: () => 'one figure for the whole dataset',
  panel: () => 'one panel per figure',
  mark: mark => `one ${mark} per panel`,
  average: () => 'nothing is averaged',
}

const HINT =
  'Each key is in one row. Separate figures and Separate panels belong to the whole figure, so every layer shares them. '
  + 'Separate lines and Averaged together belong to the selected layer. Drag a key to another row, or click it and then '
  + 'a row: each row shows what it would become, and the line under the board says the whole result, before you drop. '
  + 'The number on a key is how many values it has in the rows plotted.'

export function KeyBoard({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, dispatchSpec, selectedLayer } = s
  const board = capabilities?.board
  // The key being held (clicked, or dragged) and the row it is over.
  const [held, setHeld] = useState<string | null>(null)
  const [over, setOver] = useState<BoardRow | null>(null)
  // A drop shows at once; the backend's next report replaces it. Until it
  // does, the moves on offer describe the placement BEFORE the drop (each
  // patch is whole), so a second move waits: `pending`.
  // Only a report that SHOWS the drop ends the wait: the answer to a
  // request sent before it (the opening resolve) is a new report too, and
  // still describes the old placement (e2e, 2026-12-14).
  const [dropped, setDropped] = useState<{ key: string; row: BoardRow; layer: string } | null>(null)
  useEffect(() => {
    if (dropped && board?.layers[dropped.layer]?.rows?.[dropped.row]?.includes(dropped.key)) setDropped(null)
  }, [board, dropped])
  // No such report came (the plot could not be drawn, or the request was
  // lost): the board is usable again.
  useEffect(() => {
    if (!dropped) return
    if (s.specError && !s.busy) { setDropped(null); return }
    const giveUp = window.setTimeout(() => {
      console.warn('[Plot Studio] board_move: no report showed', dropped.key, 'in', dropped.row, 'after 20 s; the board is unlocked')
      setDropped(null)
    }, 20000)
    return () => window.clearTimeout(giveUp)
  }, [dropped, s.specError, s.busy])
  const pending = dropped !== null
  // "What is in each line?", open or not.
  const [inspecting, setInspecting] = useState(false)
  if (!spec || !board) return null
  if (!board.available) {
    // A plot from before levels: say so, and offer the way onto the board.
    if (!board.start) return null
    return (
      <Section title="Where each key goes" hint={HINT}>
        <div style={styles.hint} data-testid="key-board-start">
          {board.reason}{' '}
          <button
            type="button"
            style={styles.linkButton}
            title="Start from one figure holding every key, then move each key to its row. The roles this plot stores are replaced."
            onClick={() => {
              console.info('[Plot Studio] board_start: one figure, every key inside it')
              dispatchSpec({ type: 'applyBoardMove', patch: board.start! })
            }}
          >
            Place its keys on the board
          </button>
        </div>
      </Section>
    )
  }
  const selected = selectedLayerName(spec, selectedLayer)
  const layerName = boardLayerName(board, selected)
  const layer = layerName ? board.layers[layerName] : null
  const note = selected && selected !== layerName ? board.layers[selected]?.reason : null
  if (!layerName || !layer?.rows || !layer.counts) {
    return (
      <Section title="Where each key goes" hint={HINT}>
        <div style={styles.hint} data-testid="key-board-empty">{note ?? 'No layer has keys to place yet.'}</div>
      </Section>
    )
  }
  const mark = layer.mark ?? 'mark'
  const rows = dropped ? rowsWith(layer.rows, dropped.key, dropped.row) : layer.rows
  const heldRow = held ? (Object.keys(rows) as BoardRow[]).find(row => rows[row].includes(held)) ?? null : null

  const move = (key: string, row: BoardRow) => {
    const chosen = moveOf(board, layerName, key, row)
    setHeld(null)
    setOver(null)
    if (pending || !chosen?.available || !chosen.patch) return
    console.info('[Plot Studio] board_move', key, '->', row, `(${layerName})`, 'predicted', countsText(chosen.counts, mark))
    setDropped({ key, row, layer: layerName })
    dispatchSpec({ type: 'applyBoardMove', patch: chosen.patch })
  }

  /** Show the editor a key is made in: its tab, opened and scrolled to. */
  const reveal = (tab: 'layers' | 'figure', selector: string) => {
    s.showRailTab(tab, 'add a key from the key board')
    window.setTimeout(() => {
      const editor = document.querySelector(selector)
      if (editor instanceof HTMLDetailsElement) editor.open = true
      editor?.scrollIntoView({ block: 'center' })
    }, 0)
  }

  const renderRow = (row: BoardRow) => {
    const target = held && heldRow !== row ? moveOf(board, layerName, held, row) : undefined
    const open = Boolean(target?.available) && !pending
    // Nothing in a row changes size while a key is held (a row that grew
    // under the pointer moved the drop): the row's own count becomes what
    // it would be, in the same place; the whole sentence is the status line.
    return (
      <div
        key={row}
        data-testid="board-row"
        data-row={row}
        role={open ? 'button' : undefined}
        tabIndex={open ? 0 : undefined}
        aria-label={open ? `Move ${keyLabel(capabilities, held!)} to ${ROW_TITLE[row](mark)}` : undefined}
        style={{ ...local.row, ...(target ? local.rowOpen : null), ...(open && over === row ? local.rowOver : null), ...(open ? { cursor: 'pointer' } : null) }}
        onClick={() => { if (open) move(held!, row) }}
        onKeyDown={e => { if (open && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); move(held!, row) } }}
        onMouseEnter={() => { if (target) setOver(row) }}
        onMouseLeave={() => setOver(now => (now === row ? null : now))}
        onDragOver={e => {
          if (!target) return
          setOver(row)
          if (open) e.preventDefault()
        }}
        onDragLeave={() => setOver(now => (now === row ? null : now))}
        onDrop={e => {
          e.preventDefault()
          const key = e.dataTransfer.getData('text/plain') || held
          if (key) move(key, row)
        }}
      >
        <div style={local.rowHead}>
          <span style={local.rowTitle}>{ROW_TITLE[row](mark)}</span>
          {target ? (
            <span
              data-testid="board-target"
              data-row={row}
              data-available={target.available ? '1' : '0'}
              title={target.reason ?? countsText(target.counts, mark)}
              style={{ ...local.rowCount, ...(target.available && !target.counts.too_many ? local.countAfter : local.countWarn) }}
            >
              {target.available ? `→ ${rowCountText(row, target.counts, mark)}` : 'not here'}
            </span>
          ) : (
            <span style={local.rowCount} data-testid="board-count" data-row={row}>{rowCountText(row, layer.counts!, mark)}</span>
          )}
        </div>
        <div style={styles.chipGrid}>
          {rows[row].map(key => (
            <BoardChip
              key={key}
              name={key}
              row={row}
              board={board}
              layer={layer}
              held={held === key}
              onPick={() => setHeld(now => (now === key ? null : key))}
              onDragStart={() => setHeld(key)}
              onDragEnd={() => { setHeld(null); setOver(null) }}
            />
          ))}
          {rows[row].length === 0 && <span style={local.empty}>{EMPTY_ROW[row](mark)}</span>}
        </div>
      </div>
    )
  }

  // One line under the board, always there: what the plot draws now, or,
  // while a key is held, what the row under the pointer would make it.
  const aimed = held && over && over !== heldRow ? moveOf(board, layerName, held, over) : undefined
  const status = !held
    ? `Now: ${countsText(layer.counts, mark)}.`
    : !aimed
      ? `${keyLabel(capabilities, held)}: choose a row. Each one shows what it would become.`
      : !aimed.available
        ? aimed.reason
        : `${keyLabel(capabilities, held)} → ${ROW_TITLE[over!](mark)}: ${countsText(aimed.counts, mark)}`
          + `${FIGURE_ROWS.includes(over!) ? ', in every layer' : ''}.${aimed.counts.too_many ? ' Too many to read.' : ''}`
  const statusWarn = Boolean(aimed && (!aimed.available || aimed.counts.too_many))

  // The layer's Colour by key, when it is averaged (`group_by_report`).
  const unpainted = capabilities?.layers?.find(l => l.name === layerName)?.group_by?.unpainted ?? null
  const own = (spec.derived_keys ?? {}) as DerivedKeys
  const comparisons = comparisonKeyNames(own)
  const pairs = (spec.key_matches ?? []) as string[][]
  return (
    <div
      data-testid="key-board"
      data-layer={layerName}
      data-order={Object.keys(board.keys).join(',')}
      data-pending={pending ? '1' : '0'}
      style={pending ? { opacity: 0.6, pointerEvents: 'none' } : undefined}
      onKeyDown={e => { if (e.key === 'Escape') setHeld(null) }}
    >
      <Section title="Where each key goes" hint={HINT}>
        <div style={local.half}>Whole figure · every layer</div>
        {FIGURE_ROWS.map(renderRow)}
        {/* Which rows the figure keeps: each named where= (its definition
            is Figure > Filters), and the unnamed pairs, said. */}
        {comparisons.map(name => (
          <label key={name} style={styles.factorRow}>
            <span style={styles.factorName}>Only where</span>
            <select
              data-testid="comparison-key-keep"
              data-key={name}
              aria-label={`Which rows of ${name} are plotted`}
              value={keptOutcome(spec, name) ?? ''}
              style={styles.wideSelect}
              title={`Plot every row, or only one outcome of ${name}, in every layer. ${name} is defined under Figure > Filters.`}
              onChange={e => {
                const outcome = (e.target.value || null) as Outcome | null
                console.info('[Plot Studio] comparison_key keep', name, outcome ?? 'all')
                dispatchSpec({ type: 'keepComparisonOutcome', name, outcome })
              }}
            >
              <option value="">{name}: all rows</option>
              {([EQUAL, DIFFER] as Outcome[]).filter(outcome => own[name].levels?.[outcome]).map(outcome => (
                <option key={outcome} value={outcome}>{name}: only {own[name].levels?.[outcome]}</option>
              ))}
            </select>
          </label>
        ))}
        {pairs.length > 0 && (
          <div style={styles.hint} data-testid="board-where">
            Only where {pairs.map(([left, right, op]) => `${keyLabel(capabilities, left)} ${op === 'ne' ? '≠' : '='} ${keyLabel(capabilities, right)}`).join(' and ')}.{' '}
            <button type="button" style={styles.linkButton} onClick={() => s.showRailTab('figure', 'where= from the key board')}>Edit in Figure</button>
          </div>
        )}
        <div style={{ ...local.half, ...local.layerHalf }} data-testid="board-layer">This layer · {layerName}</div>
        {note && <div style={styles.hint}>{selected}: {note}</div>}
        {LAYER_ROWS.map(renderRow)}
        {unpainted && (
          <div style={styles.hint} data-testid="board-unpainted">
            Colour by {keyLabel(capabilities, unpainted)} paints nothing while {keyLabel(capabilities, unpainted)} is averaged.{' '}
            <button type="button" style={styles.linkButton} data-testid="board-unpainted-fix" onClick={() => move(unpainted, 'mark')}>
              Move it to {ROW_TITLE.mark(mark)}
            </button>
          </div>
        )}
        {/* Which rows THIS layer keeps of a named where= (`Layer.where`). */}
        <LayerRowsRow s={s} layer={layerName} />
        <div
          data-testid="board-status"
          aria-live="polite"
          style={{ ...local.status, ...(held ? local.statusHeld : null), ...(statusWarn ? local.countWarn : null) }}
        >
          {status}
        </div>
        {/* A key the plot does not have yet is made in its one editor. */}
        <div style={styles.hint} data-testid="board-add-key">
          Add a key:{' '}
          <button type="button" style={styles.linkButton} title="Read a key from the column names of this layer's variable (Layers tab, Derived keys)"
                  onClick={() => reveal('layers', '[data-testid="layer-derived-keys"]')}>from column names</button>
          {' · '}
          <button type="button" style={styles.linkButton} title="Compare two keys and name the outcomes: a named where= (Figure tab, Filters)"
                  onClick={() => reveal('figure', '[data-testid="comparison-keys"]')}>by comparing two keys</button>
          {!s.csvPath && s.groupableVariables.length > 0 && (
            <>
              {' · '}
              <button type="button" style={styles.linkButton} title="Group the records by the values of another variable"
                      onClick={() => s.setGroupPickerOpen(true)}>from a variable</button>
            </>
          )}
        </div>
        <button
          type="button"
          style={styles.linkButton}
          data-testid="board-inspect"
          aria-expanded={inspecting}
          title={`List, for each ${mark} of ${layerName} in the figure shown, the records it is made of`}
          onClick={() => setInspecting(open => !open)}
        >
          {inspecting ? '▾' : '▸'} What is in each {mark}?
        </button>
        {inspecting && <MarkMembersList s={s} layer={layerName} />}
      </Section>
    </div>
  )
}

/** "What is in each line?": for the figure shown, each mark of `layer` and
 *  the records it averages. The backend's list (`plot_mark_members`,
 *  `scistackplot.mark_members`), asked for when opened and again whenever
 *  the plot or the figure shown changes. */
function MarkMembersList({ s, layer }: { s: PlotStudioState; layer: string }) {
  const { spec, capabilities, sourceParams, figures } = s
  const [members, setMembers] = useState<MarkMembers | null>(null)
  const [error, setError] = useState<string | null>(null)
  const figure = figures[0]?.key ?? null
  const figureKey = JSON.stringify(figure)
  const board = capabilities?.board
  useEffect(() => {
    if (!spec) return
    let current = true
    setError(null)
    callBackend('plot_mark_members', { spec, layer, figure, ...sourceParams })
      .then(answer => {
        if (!current) return
        const got = answer as MarkMembers
        console.info('[Plot Studio] mark_members', layer, got.figure, got.marks.map(m => m.records), got.unequal ? '(unequal)' : '')
        setMembers(got)
      })
      .catch(err => { if (current) setError(String((err as Error)?.message ?? err)) })
    return () => { current = false }
    // The board changes exactly when the plot's keys or rows do.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [board, layer, figureKey])
  if (error) return <div style={styles.hint} data-testid="board-members-error">Could not list the records: {error}</div>
  if (!members) return <div style={styles.hint}>Listing…</div>
  if (!members.available) return <div style={styles.hint} data-testid="board-members">{members.reason}</div>
  const label = (key: string) => keyLabel(capabilities, key)
  const mark = members.mark ?? 'mark'
  const averaged = members.averaged ?? []
  return (
    <div data-testid="board-members" data-layer={layer} style={local.members}>
      <div style={styles.hint}>
        {namedText(members.figure ?? {}, label) || 'The whole dataset'}
        {(members.figures ?? 1) > 1 ? ` (the figure shown, of ${members.figures})` : ''}
      </div>
      {members.unequal && (
        <div style={{ ...styles.hint, color: 'var(--ps-warn)' }} data-testid="board-members-unequal">
          The {mark}s do not all average the same number of records.
        </div>
      )}
      {members.marks.map((entry, index) => (
        <details key={index} data-testid="board-member" data-records={entry.records}>
          <summary style={local.memberTitle}>{memberTitle(entry, mark, label)}</summary>
          {averaged.length > 0 && (
            <table style={local.memberTable}>
              <thead><tr>{averaged.map(key => <th key={key} style={local.memberCell}>{label(key)}</th>)}</tr></thead>
              <tbody>
                {entry.rows.map((row, r) => (
                  <tr key={r}>{row.map((value, c) => <td key={c} style={local.memberCell}>{String(value ?? '—')}</td>)}</tr>
                ))}
              </tbody>
            </table>
          )}
          {entry.truncated && <div style={styles.hint}>The first {entry.rows.length} of {entry.records}.</div>}
        </details>
      ))}
    </div>
  )
}

function BoardChip({ name, row, board, layer, held, onPick, onDragStart, onDragEnd }: {
  name: string
  row: BoardRow
  board: BoardReport
  layer: BoardLayer
  held: boolean
  onPick: () => void
  onDragStart: () => void
  onDragEnd: () => void
}) {
  const info = board.keys[name]
  const count = chipCountText(layer, name, row)
  return (
    <button
      type="button"
      draggable
      data-testid="board-chip"
      data-key={name}
      data-row={row}
      aria-pressed={held}
      title={`${info?.text ?? 'Key'}. Drag to another row, or click and then choose a row.`}
      style={{ ...styles.chip, ...(held ? styles.chipOn : styles.chipOther), cursor: 'grab' }}
      // Not the row's click: picking another key is not a move.
      onClick={e => { e.stopPropagation(); onPick() }}
      onDragStart={e => {
        e.dataTransfer.effectAllowed = 'move'
        e.dataTransfer.setData('text/plain', name)
        onDragStart()
      }}
      onDragEnd={onDragEnd}
    >
      {ORIGIN_GLYPH[info?.kind ?? 'schema']}{info?.label ?? name}{count && <span style={local.chipCount}> · {count}</span>}
    </button>
  )
}

const local: Record<string, React.CSSProperties> = {
  half: { fontSize: 10, color: 'var(--ps-text-secondary)', fontWeight: 700, margin: '2px 0 3px' },
  layerHalf: { borderTop: '1px solid var(--ps-border)', paddingTop: 5, marginTop: 5 },
  row: { border: '1px solid transparent', borderRadius: 4, padding: '2px 4px', marginBottom: 2 },
  rowOpen: { border: '1px dashed var(--ps-accent-border)' },
  rowOver: { background: 'var(--ps-accent-bg-strong)' },
  rowHead: { display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: 6 },
  rowTitle: { fontSize: 11, color: 'var(--ps-text-control)' },
  rowCount: { fontSize: 10, color: 'var(--ps-text-faint)', fontVariantNumeric: 'tabular-nums', whiteSpace: 'nowrap' },
  empty: { fontSize: 10, color: 'var(--ps-text-faint)', fontStyle: 'italic' },
  chipCount: { opacity: 0.7 },
  countAfter: { color: 'var(--ps-accent-text)', fontWeight: 700 },
  countWarn: { color: 'var(--ps-warn)' },
  // Two lines tall whatever it says, so nothing below it moves.
  status: { fontSize: 10, color: 'var(--ps-text-faint)', minHeight: 28, lineHeight: '14px', margin: '3px 0 2px' },
  statusHeld: { color: 'var(--ps-accent-text)' },
}
