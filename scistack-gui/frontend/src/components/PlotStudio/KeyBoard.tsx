/**
 * The key board: ONE place that says where each key of the plot goes
 * (plan .claude/plan-plot-studio-key-board.md). Pinned above the Layers and
 * Figure tabs.
 *
 * A fifth row, "Not used", holds the project's derived keys this plot does
 * not use (`spec.uses`, .claude/plan-derived-keys-window.md): such a key
 * does nothing to the plot. A click on one uses it; a used key is dropped
 * there to stop using it (the backend's patch, `board.unuse`). Keys are
 * made and edited in the Derived keys window, opened from here.
 * A key of the data (a schema key, ColName) can be dropped there too: it is
 * then averaged in every layer and shown only in that row (`board.aside`,
 * `board.set_aside`); a click brings it back to "Averaged together".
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
import { DerivedKeysButton } from './DerivedKeysButton'
import {
  keptLevels, keptOutcome, keyText, levelKeysInUse, namedOutcomes, notUsed, toggledLevel, usedButAbsent, whereKeysInUse,
  type Outcome, type ProjectKey,
} from './projectKeys'
import { LayerRowsRow } from './LayerRowsRow'
import {
  FIGURE_ROWS, LAYER_ROWS, ORIGIN_GLYPH, ROW_TITLE, boardLayerName, chipCountText, countsText, moveOf, neighbourInRow, halfSummary, notUsedOffer, placedBeside, placingStep,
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
  + 'The number on a key is how many values it has in the rows plotted. '
  + 'The first key of a row is the outermost: hold a key and use ◀ ▶, or drop it on another key of its row, to reorder. '
  + 'Not used holds the project’s derived keys this plot ignores: drag one to a row (or click it) to use it, drop a used one there to stop. '
  + 'Only the keys that apply to the plotted data are listed. '
  + 'ColName can be dropped there too: the columns are then averaged into each mark in every layer and kept out of the rows above (“What is in each …?” says so). '
  + 'Under the figure’s rows, each derived key in use lists its levels: click one to leave it out of the plot (a where= key: all rows, or one outcome).'


export function KeyBoard({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, dispatchSpec, selectedLayer, openGroups, toggleGroup } = s
  const board = capabilities?.board
  // The key being held (clicked, or dragged) and the row it is over.
  const [held, setHeld] = useState<string | null>(null)
  const [over, setOver] = useState<BoardRow | null>(null)
  // The pointer is over "Not used" (not one of the four rows).
  const [overUnused, setOverUnused] = useState(false)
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
  // A project key dragged from "Not used" straight to a row: it is used
  // first (the backend has no move for a key that is not in the table),
  // and placed when the next report shows it on the board.
  const [placing, setPlacing] = useState<{ key: string; row: BoardRow } | null>(null)
  useEffect(() => {
    if (!placing || !spec) return
    const layerNow = boardLayerName(board, selectedLayerName(spec, selectedLayer))
    const next = placingStep(board, layerNow, placing.key, placing.row)
    if (next.step === 'wait') return
    setPlacing(null)
    if (next.step === 'refused') console.info('[Plot Studio] board: used', placing.key, 'but it cannot go to', placing.row, '-', next.reason)
    if (next.step !== 'move' || !layerNow) return
    console.info('[Plot Studio] board_move (from Not used)', placing.key, '->', placing.row, `(${layerNow})`)
    setDropped({ key: placing.key, row: placing.row, layer: layerNow })
    dispatchSpec({ type: 'applyBoardMove', patch: next.move.patch! })
  }, [placing, board, spec, selectedLayer, dispatchSpec])
  useEffect(() => {
    if (!placing) return
    const giveUp = window.setTimeout(() => {
      console.warn('[Plot Studio] board: no report showed', placing.key, 'on the board after 20 s; it is used but not placed')
      setPlacing(null)
    }, 20000)
    return () => window.clearTimeout(giveUp)
  }, [placing])
  const pending = dropped !== null || placing !== null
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
        <DerivedKeysButton s={s} />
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
        <DerivedKeysButton s={s} />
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

  // --- "Not used": the project's derived keys this plot does not use ---------
  const project: ProjectKey[] = s.csvPath ? [] : s.projectDerivedKeys.keys
  const onBoard = Object.keys(board.keys)
  const unused = notUsed(project, spec.uses, onBoard)
  const absent = usedButAbsent(spec.uses, onBoard)
  // What dropping the held key on "Not used" does (the backend's offer).
  const offer = notUsedOffer(board, held)
  const unusePatch = offer?.patch ?? undefined
  // The keys of the data that are set aside, each with its way back.
  const parked = Object.keys(board.set_aside ?? {})
  /** Why a variable key cannot be used by THIS plot, or null: the backend's
   *  offer for the plotted variable (`describe.groupable_variables`). */
  const cannotUse = (key: ProjectKey): string | null => {
    const variable = key.variable?.variable
    if (key.kind !== 'variable' || !variable) return null
    if (s.groupableVariables.some(c => c.variable === variable)) return null
    return s.describe?.groupable_refused?.[variable]
      ?? `${variable} is not recorded at or above this data's level, so its values cannot label these rows.`
  }
  // A key that cannot mean anything for this plot's data is not listed
  // (the backend's reason; a variable key's is `cannotUse`).
  const whyNot = (key: ProjectKey): string | null => capabilities?.project_keys?.[key.name] ?? cannotUse(key)
  const offered = unused.filter(key => whyNot(key) === null)
  const notApplying = unused.filter(key => whyNot(key) !== null)
  const heldUnused = held !== null && offered.some(key => key.name === held)
  /** Use the project's key `name` and put it in `row` (a drag from "Not used"). */
  const useAndPlace = (name: string, row: BoardRow) => {
    setHeld(null)
    setOver(null)
    if (pending) return
    console.info('[Plot Studio] derived key used, to be placed in', row, name)
    setPlacing({ key: name, row })
    dispatchSpec({ type: 'useDerivedKey', name, project })
  }
  /** A key dropped on (or clicked into) `row`, wherever it came from. */
  const dropIn = (key: string, row: BoardRow) => {
    if (offered.some(k => k.name === key)) useAndPlace(key, row)
    else move(key, row)
  }
  const use = (name: string) => {
    console.info('[Plot Studio] derived key used', name)
    dispatchSpec({ type: 'useDerivedKey', name, project })
  }
  const unuse = (name: string) => {
    const dropped = notUsedOffer(board, name)
    setHeld(null)
    setOver(null)
    if (pending || !dropped?.patch) {
      if (dropped && !dropped.patch) console.info('[Plot Studio] board: not used refused', name, dropped.reason)
      return
    }
    console.info(dropped.derived ? '[Plot Studio] derived key not used any more' : '[Plot Studio] board: key set aside (averaged in every layer)', name)
    dispatchSpec({ type: 'applyBoardMove', patch: dropped.patch })
  }
  const bringBack = (name: string) => {
    const patch = board.set_aside?.[name]
    if (pending || !patch) return
    console.info('[Plot Studio] board: key used again (Averaged together)', name)
    dispatchSpec({ type: 'applyBoardMove', patch })
  }

  // --- the order of the keys WITHIN a row (which nests outside which) ---------
  // One order for the whole plot (`key_order`), every layer; the figures'
  // keys have their own (`figure_by`). The edit only moves a name in a list.
  const nestingOrder = (capabilities?.nesting ?? []).map(r => r.name)
  const fullOrder = nestingOrder.length > 0 ? nestingOrder : capabilities?.key_order ?? []
  const reorder = (key: string, target: string, after: boolean) => {
    const row = heldRow
    setHeld(null)
    setOver(null)
    if (pending || !row) return
    if (row === 'figure') {
      const next = placedBeside(spec.figure_by ?? rows.figure, key, target, after)
      if (!next) return
      console.info('[Plot Studio] board: figures reordered', next)
      dispatchSpec({ type: 'setFigureOrder', order: next })
      return
    }
    const next = placedBeside(fullOrder, key, target, after)
    if (!next) return
    console.info('[Plot Studio] board: key order', fullOrder, '->', next)
    dispatchSpec({ type: 'setKeyOrder', order: next, dataset: s.schemaKeys.map(f => f.name) })
  }
  const nudge = (delta: -1 | 1) => {
    const beside = held && heldRow ? neighbourInRow(rows[heldRow], held, delta) : null
    if (held && beside) reorder(held, beside, delta === 1)
  }

  const renderRow = (row: BoardRow) => {
    const target = held && heldRow !== row ? moveOf(board, layerName, held, row) : undefined
    const open = (Boolean(target?.available) || heldUnused) && !pending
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
        style={{ ...local.row, ...(target || heldUnused ? local.rowOpen : null), ...(open && over === row ? local.rowOver : null), ...(open ? { cursor: 'pointer' } : null) }}
        onClick={() => { if (open) dropIn(held!, row) }}
        onKeyDown={e => { if (open && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); dropIn(held!, row) } }}
        onMouseEnter={() => { if (target || heldUnused) setOver(row) }}
        onMouseLeave={() => setOver(now => (now === row ? null : now))}
        onDragOver={e => {
          if (!target && !heldUnused) return
          setOver(row)
          if (open) e.preventDefault()
        }}
        onDragLeave={() => setOver(now => (now === row ? null : now))}
        onDrop={e => {
          e.preventDefault()
          const key = e.dataTransfer.getData('text/plain') || held
          if (key) dropIn(key, row)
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
          ) : heldUnused ? (
            <span data-testid="board-target" data-row={row} data-available="1" style={{ ...local.rowCount, ...local.countAfter }}>→ use it here</span>
          ) : held && heldRow === row && rows[row].length > 1 ? (
            <span style={local.rowCount} data-testid="board-reorder" data-row={row}>
              {([-1, 1] as const).map(delta => (
                <button
                  key={delta}
                  type="button"
                  style={styles.linkButton}
                  data-testid={delta < 0 ? 'board-earlier' : 'board-later'}
                  disabled={neighbourInRow(rows[row], held, delta) === null}
                  title={`Put ${keyLabel(capabilities, held)} ${delta < 0 ? 'before' : 'after'} its neighbour: the first key of a row is the outermost, in every layer.`}
                  onClick={e => { e.stopPropagation(); nudge(delta) }}
                >
                  {delta < 0 ? '◀ outer' : 'inner ▶'}
                </button>
              ))}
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
              // A key dropped on another key of its own row goes before it.
              onDropOn={held && held !== key && heldRow === row ? () => reorder(held, key, false) : undefined}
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
    : heldUnused
      ? over ? `${held} → ${ROW_TITLE[over](mark)}: this plot uses it, placed here.` : `${held}: drop it on a row to use it there.`
    : overUnused && offer
      ? offer.patch
        ? `${keyLabel(capabilities, held)} → Not used: ${offer.derived ? 'this plot ignores it' : 'averaged in every layer, and kept out of the rows above'}.`
        : offer.reason
    : !aimed
      ? `${keyLabel(capabilities, held)}: choose a row. Each one shows what it would become.`
      : !aimed.available
        ? aimed.reason
        : `${keyLabel(capabilities, held)} → ${ROW_TITLE[over!](mark)}: ${countsText(aimed.counts, mark)}`
          + `${FIGURE_ROWS.includes(over!) ? ', in every layer' : ''}.${aimed.counts.too_many ? ' Too many to read.' : ''}`
  // Each half folds on its own (`sidebarGroups`, kept per viewer). A held
  // key opens both: a folded half has no row to drop it on.
  const figureOpen = openGroups.boardFigure || held !== null
  const layerOpen = openGroups.boardLayer || held !== null
  const label = (key: string) => keyLabel(capabilities, key)
  const statusWarn = Boolean((aimed && (!aimed.available || aimed.counts.too_many)) || (held && overUnused && offer && !offer.patch))

  // The layer's Colour by key, when it is averaged (`group_by_report`).
  const unpainted = capabilities?.layers?.find(l => l.name === layerName)?.group_by?.unpainted ?? null
  // The where keys the plot uses and this plot's data has.
  const whereKeys = whereKeysInUse(project, spec.uses).filter(key => onBoard.includes(key.name))
  // The other derived keys in use, each with its levels in the data BEFORE
  // the plot's filters (`capabilities.factors`), so an unticked level stays
  // listed to be ticked again.
  const levelKeys = levelKeysInUse(project, spec.uses)
    .filter(key => onBoard.includes(key.name))
    .map(key => {
      const all = (capabilities?.factors?.find(f => f.name === key.name)?.levels ?? []).map(String)
      const kept = keptLevels(spec, key.name)
      // A kept level the data no longer shows stays listed, to be unticked.
      return { key, all: [...all, ...(kept ?? []).filter(level => !all.includes(level))], kept }
    })
    .filter(entry => entry.all.length > 1)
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
        <HalfHeader
          id="figure"
          title="Whole figure · every layer"
          open={figureOpen}
          forced={held !== null && !openGroups.boardFigure}
          summary={halfSummary(rows, FIGURE_ROWS, mark, label)}
          onToggle={() => toggleGroup('boardFigure')}
        />
        <div style={{ display: figureOpen ? 'block' : 'none' }} data-testid="board-half-body" data-half="figure">
        {FIGURE_ROWS.map(renderRow)}
        {/* Which rows the figure keeps of each where key it uses (the key
            is defined in the Derived keys window). */}
        {whereKeys.map(key => (
          <label key={key.name} style={styles.factorRow}>
            <span style={styles.factorName}>Only where</span>
            <select
              data-testid="where-key-keep"
              data-key={key.name}
              aria-label={`Which rows of ${key.name} are plotted`}
              value={keptOutcome(spec, key) ?? ''}
              style={styles.wideSelect}
              title={`Plot every row, or only one outcome of ${key.name} (${key.formula}), in every layer.`}
              onChange={e => {
                const outcome = (e.target.value || null) as Outcome | null
                console.info('[Plot Studio] where key keep', key.name, outcome ?? 'all')
                dispatchSpec({ type: 'keepWhereOutcome', key, outcome })
              }}
            >
              <option value="">{key.name}: all rows</option>
              {namedOutcomes(key).map(outcome => (
                <option key={outcome} value={outcome}>{key.name}: only {key.levels?.[outcome]}</option>
              ))}
            </select>
          </label>
        ))}
        {/* Which LEVELS the figure plots of each other derived key it uses:
            the same stored filter as "Only where". All of them unless said. */}
        {levelKeys.map(({ key, all, kept }) => (
          <div key={key.name} style={styles.factorRow} data-testid="key-levels" data-key={key.name} data-kept={(kept ?? all).join(',')}>
            <span style={styles.factorName} title={`Which levels of ${key.name} are plotted, in every layer. Click a level to leave it out or put it back; at least one stays.`}>
              Only {key.name}
            </span>
            <span style={styles.chipGrid}>
              {all.map(level => {
                const on = (kept ?? all).includes(level)
                return (
                  <button
                    key={level}
                    type="button"
                    role="checkbox"
                    aria-checked={on}
                    aria-label={`${key.name} ${level}`}
                    data-testid="key-level"
                    data-level={level}
                    style={{ ...styles.chip, ...(on ? styles.chipOn : styles.chipOther), ...(on ? null : { opacity: 0.6, textDecoration: 'line-through' }) }}
                    onClick={() => {
                      const next = toggledLevel(all, kept, level)
                      console.info('[Plot Studio] key levels', key.name, next.length === all.length ? 'all' : next)
                      dispatchSpec({ type: 'keepKeyLevels', key: key.name, levels: next, all })
                    }}
                  >
                    {level}
                  </button>
                )
              })}
            </span>
          </div>
        ))}
        </div>
        <div style={local.layerHalf} data-testid="board-layer">
          <HalfHeader
            id="layer"
            title={`This layer · ${layerName}`}
            open={layerOpen}
            forced={held !== null && !openGroups.boardLayer}
            summary={halfSummary(rows, LAYER_ROWS, mark, label) + (offered.length + parked.length > 0 ? ` · Not used: ${offered.length + parked.length}` : '')}
            onToggle={() => toggleGroup('boardLayer')}
          />
        </div>
        <div style={{ display: layerOpen ? 'block' : 'none' }} data-testid="board-half-body" data-half="layer">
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
        {/* The project's derived keys this plot does not use: part of the
            layer's half, so it folds with it (user, 2026-12-15). */}
        {!s.csvPath && (
          <div
            data-testid="board-row"
            data-row="unused"
            role={unusePatch && !pending ? 'button' : undefined}
            tabIndex={unusePatch && !pending ? 0 : undefined}
            aria-label={unusePatch ? `Stop using ${keyLabel(capabilities, held!)} in this plot` : undefined}
            title={offer && !offer.patch ? offer.reason ?? undefined : undefined}
            style={{ ...local.row, ...local.layerHalf, ...(unusePatch ? { ...local.rowOpen, cursor: 'pointer' } : null) }}
            onClick={() => { if (unusePatch && held) unuse(held) }}
            onKeyDown={e => { if (unusePatch && held && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); unuse(held) } }}
            onMouseEnter={() => setOverUnused(true)}
            onMouseLeave={() => setOverUnused(false)}
            onDragOver={e => { setOverUnused(true); if (unusePatch && !pending) e.preventDefault() }}
            onDragLeave={() => setOverUnused(false)}
            onDrop={e => {
              e.preventDefault()
              const key = e.dataTransfer.getData('text/plain') || held
              if (key) unuse(key)
            }}
          >
            <div style={local.rowHead}>
              <span style={local.rowTitle}>Not used</span>
              <span
                style={{ ...local.rowCount, ...(offer && !offer.patch ? local.countWarn : null) }}
                data-testid={offer ? 'board-unused-target' : undefined}
                data-available={offer ? (offer.patch ? '1' : '0') : undefined}
              >
                {!offer ? <DerivedKeysButton s={s} /> : !offer.patch ? 'not here' : offer.derived ? '→ ignored by this plot' : '→ averaged in every layer'}
              </span>
            </div>
            <div style={styles.chipGrid}>
              {parked.map(name => (
                <button
                  key={name}
                  type="button"
                  data-testid="board-aside-chip"
                  data-key={name}
                  draggable
                  aria-pressed={held === name}
                  onDragStart={e => { e.dataTransfer.effectAllowed = 'move'; e.dataTransfer.setData('text/plain', name); setHeld(name) }}
                  onDragEnd={() => { setHeld(null); setOver(null) }}
                  title={`${board.keys[name]?.text ?? 'Key'}. Not used: averaged in every layer. Drag it to a row, or click to return it to Averaged together.`}
                  style={{ ...styles.chip, ...styles.chipOther, ...local.unusedChip }}
                  onClick={e => { e.stopPropagation(); bringBack(name) }}
                >
                  {ORIGIN_GLYPH[board.keys[name]?.kind ?? 'schema']}{board.keys[name]?.label ?? name}
                </button>
              ))}
              {offered.map(key => (
                <button
                  key={key.name}
                  type="button"
                  draggable
                  data-testid="board-unused-chip"
                  data-key={key.name}
                  data-kind={key.kind}
                  aria-pressed={held === key.name}
                  title={`${keyText(key)}. Drag it to a row to use it there, or click to use it where the plot puts it.`}
                  style={{ ...styles.chip, ...(held === key.name ? styles.chipOn : styles.chipOther), ...local.unusedChip, cursor: 'grab' }}
                  onClick={e => { e.stopPropagation(); use(key.name) }}
                  onDragStart={e => { e.dataTransfer.effectAllowed = 'move'; e.dataTransfer.setData('text/plain', key.name); setHeld(key.name) }}
                  onDragEnd={() => { setHeld(null); setOver(null) }}
                >
                  {key.name}
                </button>
              ))}
              {absent.map(name => (
                <button
                  key={name}
                  type="button"
                  data-testid="board-absent-chip"
                  data-key={name}
                  title={`${name} is used by this plot, but ${project.some(key => key.name === name) ? 'does not apply to its data (no row has it)' : 'the project no longer has it'}. Click to stop using it.`}
                  style={{ ...styles.chip, ...styles.chipOther, ...local.unusedChip, color: 'var(--ps-warn)' }}
                  onClick={e => {
                    e.stopPropagation()
                    console.info('[Plot Studio] derived key dropped (not on the board)', name)
                    dispatchSpec({ type: 'dropDerivedKey', name })
                  }}
                >
                  {name} ✕
                </button>
              ))}
              {offered.length === 0 && absent.length === 0 && parked.length === 0 && (
                <span style={local.empty}>{project.length === 0 ? 'the project has no derived key yet' : notApplying.length > 0 ? 'no other key applies to this data' : 'every derived key is used'}</span>
              )}
            </div>
            {/* The project's keys that cannot mean anything for this data
                are not listed; one line says how many, the tooltip which and why. */}
            {notApplying.length > 0 && (
              <div
                style={local.empty}
                data-testid="board-not-applying"
                data-keys={notApplying.map(key => key.name).join(',')}
                title={notApplying.map(key => `${key.name}: ${whyNot(key)}`).join('\n')}
              >
                {notApplying.length} project key{notApplying.length === 1 ? '' : 's'} not shown: {notApplying.length === 1 ? 'it does' : 'they do'} not apply to this data
              </div>
            )}
          </div>
        )}
        </div>
        <div
          data-testid="board-status"
          aria-live="polite"
          style={{ ...local.status, ...(held ? local.statusHeld : null), ...(statusWarn ? local.countWarn : null) }}
        >
          {status}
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
      {members.columns_note && (
        <div style={{ ...styles.hint, color: 'var(--ps-warn)' }} data-testid="board-members-columns">
          {members.columns_note}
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

/** The heading of one half of the board, which folds it. Folded, it says
 *  the half's rows in one line. */
function HalfHeader({ id, title, open, forced, summary, onToggle }: {
  id: 'figure' | 'layer'
  title: string
  open: boolean
  /** Open only because a key is held: it folds again when the key is let go. */
  forced: boolean
  summary: string
  onToggle: () => void
}) {
  return (
    <button
      type="button"
      data-testid="board-half-toggle"
      data-half={id}
      aria-expanded={open}
      title={open ? (forced ? 'Open while a key is held' : 'Fold these rows away') : summary}
      style={local.halfButton}
      onClick={() => { console.info('[Plot Studio] board half', id, open && !forced ? 'folded' : 'opened'); onToggle() }}
    >
      <span style={local.halfChevron}>{open ? '▾' : '▸'}</span>
      <span style={local.halfTitle}>{title}</span>
      {!open && <span style={local.halfSummary} data-testid="board-half-summary" data-half={id}>{summary}</span>}
    </button>
  )
}

function BoardChip({ name, row, board, layer, held, onPick, onDragStart, onDragEnd, onDropOn }: {
  name: string
  row: BoardRow
  board: BoardReport
  layer: BoardLayer
  held: boolean
  onPick: () => void
  onDragStart: () => void
  onDragEnd: () => void
  onDropOn?: () => void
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
      title={`${info?.text ?? 'Key'}. Drag to another row, or click and then choose a row. Drop it on a key of its own row to put it before that key.`}
      style={{ ...styles.chip, ...(held ? styles.chipOn : styles.chipOther), cursor: 'grab' }}
      // Not the row's click: picking another key is not a move.
      onClick={e => { e.stopPropagation(); onPick() }}
      onDragStart={e => {
        e.dataTransfer.effectAllowed = 'move'
        e.dataTransfer.setData('text/plain', name)
        onDragStart()
      }}
      onDragEnd={onDragEnd}
      onDragOver={e => { if (onDropOn) { e.preventDefault(); e.stopPropagation() } }}
      onDrop={e => { if (onDropOn) { e.preventDefault(); e.stopPropagation(); onDropOn() } }}
    >
      {ORIGIN_GLYPH[info?.kind ?? 'schema']}{info?.label ?? name}{count && <span style={local.chipCount}> · {count}</span>}
    </button>
  )
}

const local: Record<string, React.CSSProperties> = {
  halfButton: {
    display: 'flex', alignItems: 'baseline', gap: 5, width: '100%', minWidth: 0, padding: 0, margin: '2px 0 3px',
    background: 'none', border: 'none', cursor: 'pointer', textAlign: 'left',
  },
  halfChevron: { fontSize: 9, color: 'var(--ps-text-muted)', flexShrink: 0, width: 9 },
  halfTitle: { fontSize: 10, color: 'var(--ps-text-secondary)', fontWeight: 700, flexShrink: 0 },
  halfSummary: { fontSize: 10, color: 'var(--ps-text-faint)', minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' },
  layerHalf: { borderTop: '1px solid var(--ps-border)', paddingTop: 5, marginTop: 5 },
  row: { border: '1px solid transparent', borderRadius: 4, padding: '2px 4px', marginBottom: 2 },
  rowOpen: { border: '1px dashed var(--ps-accent-border)' },
  rowOver: { background: 'var(--ps-accent-bg-strong)' },
  rowHead: { display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: 6 },
  rowTitle: { fontSize: 11, color: 'var(--ps-text-control)' },
  rowCount: { fontSize: 10, color: 'var(--ps-text-faint)', fontVariantNumeric: 'tabular-nums', whiteSpace: 'nowrap' },
  empty: { fontSize: 10, color: 'var(--ps-text-faint)', fontStyle: 'italic' },
  chipCount: { opacity: 0.7 },
  unusedChip: { borderStyle: 'dashed', cursor: 'pointer' },
  countAfter: { color: 'var(--ps-accent-text)', fontWeight: 700 },
  countWarn: { color: 'var(--ps-warn)' },
  // Two lines tall whatever it says, so nothing below it moves.
  status: { fontSize: 10, color: 'var(--ps-text-faint)', minHeight: 28, lineHeight: '14px', margin: '3px 0 2px' },
  statusHeld: { color: 'var(--ps-accent-text)' },
}
