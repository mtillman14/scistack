// Figure-level pieces of the rail: the key order (FigureSettings), the
// parked "Colours by key", the role caption over the preview and the shelves.
// Every edit is a `plotSpecReducer` action (layers.ts); every sentence about
// what the figure DOES is the backend's, shown verbatim (NOTE 3). Axis lines
// are layers: they are in the Layers list.
import { useEffect, useState } from 'react'
import type { PlotStudioState } from './usePlotStudio'
import { Section } from '../Studio/RailGroup'
import { paintedBy } from './sidebarGroups'
import { styles } from './plotStudioStyles'
import type { Colorable } from './colorEdit'
import type { NestingRow } from './plotStudioTypes'
import { keyLabel, automaticColourLabel, insideKeys, layerColourNote, layerNames, moveKey, moveKeyTo, shelvesOf, SHELF_LABELS, SHELF_ROLE, type Shelf } from './layers'

const ROW_TITLES: Record<NestingRow['kind'], string> = {
  key: 'A schema key of the dataset',
  variable: 'A variable stored in the database, grouped by like a key',
  layers: 'The layers drawn together: above a key, each layer is its own cluster; below, every tick holds one mark per layer',
}

function rowLabel(row: NestingRow, capabilities?: PlotStudioState['capabilities']): string {
  return row.kind === 'layers' ? 'Layers' : keyLabel(capabilities, row.name)
}

/** "Grouping order" (Figure settings): the plot's one nesting order of keys
 *  and grouped-by variables. It applies to every layer: "One figure per",
 *  each layer's Group by and the panels all nest in it. */
export function GroupingOrderSection({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, schemaKeys, dispatchSpec, setGroupPickerOpen, groupableVariables, describe, csvPath } = s
  // The row being dragged and the row it would land on, for the drop line.
  const [dragged, setDragged] = useState<string | null>(null)
  const [over, setOver] = useState<number | null>(null)
  if (!spec || !spec.figure_level) return null
  const dataset = schemaKeys.map(f => f.name)
  const keys = capabilities?.key_order ?? dataset
  // The one grouping order: schema keys, the variables grouped by, and the
  // layers when two or more are drawn together (the backend's rows).
  // The keys that are a figure each (`PlotSpec.figure_by`, the key board's)
  // always nest outermost: the backend puts them first whatever is written
  // here, so moving one only orders the figures.
  const rows: NestingRow[] = capabilities?.nesting ?? keys.map(name => ({ name, kind: 'key' as const }))
  const variables = rows.filter(row => row.kind === 'variable')
  const refused = Object.entries(describe?.groupable_refused ?? {})
  const move = (name: string, delta: -1 | 1) => {
    const names = rows.map(row => row.name)
    const next = moveKey(names, name, delta)
    console.info('[Plot Studio] key_order', names, '->', next)
    dispatchSpec({ type: 'setKeyOrder', order: next, dataset })
  }
  const drop = (name: string, index: number) => {
    const names = rows.map(row => row.name)
    const next = moveKeyTo(names, name, index)
    if (next === names) return
    console.info('[Plot Studio] key_order (drag)', names, '->', next)
    dispatchSpec({ type: 'setKeyOrder', order: next, dataset })
  }
  const order = spec.key_order?.length ? keys : null
  return (
    <Section
      title="Key order · every layer"
      hint="Which key is outside which: the figures, the panels and the legend nest in this order, for every layer. WHERE each key goes (figures, panels, lines, averaged) is the board above; this only orders them. The keys that are a figure each always come first."
    >
      <details data-testid="key-order" open={Boolean(order) || variables.length > 0}>
        <summary style={styles.hint}>
          {rows.map(row => rowLabel(row, capabilities)).join(' › ')}{order ? ' (this plot’s own)' : ''}
        </summary>
        <div style={styles.hint}>
          Read top to bottom, outermost first: keys and the variables you group by alike. Drag a row, or use ↑ ↓, to put it above another.
        </div>
        {rows.map((row, index) => (
          <div
            key={row.name}
            style={{
              ...styles.factorRow,
              ...(over === index && dragged !== null && dragged !== row.name ? styles.layerRowDrop : null),
              ...(dragged === row.name ? { opacity: 0.5 } : null),
            }}
            data-testid="key-order-row"
            data-key={row.name}
            data-kind={row.kind}
            draggable
            onDragStart={e => {
              e.dataTransfer.effectAllowed = 'move'
              e.dataTransfer.setData('text/plain', row.name)
              setDragged(row.name)
            }}
            onDragOver={e => {
              if (dragged === null) return
              e.preventDefault()
              setOver(index)
            }}
            onDrop={e => {
              e.preventDefault()
              if (dragged !== null) drop(dragged, index)
              setDragged(null)
              setOver(null)
            }}
            onDragEnd={() => {
              setDragged(null)
              setOver(null)
            }}
          >
            <span style={styles.factorName} title={`${ROW_TITLES[row.kind]}. Drag to reorder.`}>
              <span style={styles.layerGrip} aria-hidden="true">⋮⋮</span>{' '}
              {index + 1}. {rowLabel(row, capabilities)}
              {row.kind === 'variable' && <span style={styles.variantTag}>variable</span>}
            </span>
            <span>
              <button
                type="button"
                style={styles.linkButton}
                data-testid="key-up"
                disabled={index === 0}
                onClick={() => move(row.name, -1)}
                title={`Move ${rowLabel(row, capabilities)} above ${rows[index - 1] ? rowLabel(rows[index - 1], capabilities) : ''}`}
              >
                ↑
              </button>
              <button
                type="button"
                style={styles.linkButton}
                data-testid="key-down"
                disabled={index === rows.length - 1}
                onClick={() => move(row.name, 1)}
                title={`Move ${rowLabel(row, capabilities)} below ${rows[index + 1] ? rowLabel(rows[index + 1], capabilities) : ''}`}
              >
                ↓
              </button>
              {row.kind === 'variable' && (
                <button
                  type="button"
                  style={styles.variantRemove}
                  data-testid="grouping-remove"
                  onClick={() => {
                    console.info('[Plot Studio] grouping_remove', row.name)
                    dispatchSpec({ type: 'removeGroupingVariable', name: row.name })
                  }}
                  title={`Stop grouping by ${rowLabel(row, capabilities)}`}
                >
                  ✕
                </button>
              )}
            </span>
          </div>
        ))}
        {!csvPath && (
          <button
            type="button"
            style={styles.variantAdd}
            data-testid="grouping-add"
            onClick={() => setGroupPickerOpen(true)}
            disabled={groupableVariables.length === 0}
            title={groupableVariables.length === 0
              ? 'No variable is recorded at keys this data’s records also name.'
              : 'A variable stored in the database (a label per subject, per trial…) becomes a key: a row of this list, like a schema key.'}
          >
            + Use a variable as a key…
          </button>
        )}
        {refused.length > 0 && (
          <details data-testid="grouping-refused">
            <summary style={styles.hint}>{refused.length} variable(s) cannot group this plot</summary>
            {refused.map(([label, reason]) => (
              <div key={label} style={styles.refusedRow} title={reason}>{label}: {reason}</div>
            ))}
          </details>
        )}
        {order && (
          <button
            type="button"
            style={styles.linkButton}
            data-testid="key-order-reset"
            onClick={() => dispatchSpec({ type: 'setKeyOrder', order: [], dataset })}
            title="Back to the default order: the dataset's keys, each variable just above the key it is recorded at, the layers innermost"
          >
            use the default order
          </button>
        )}
      </details>
    </Section>
  )
}

/** "Colour by" a key inside the figure. Parked with the Grouping work (rail
 *  plan, D7): it sits in "Not yet redesigned" until that is redesigned. */
export function ColourByKeySection({ s }: { s: PlotStudioState }) {
  const { spec, schemaKeys, dispatchSpec, figures } = s
  if (!spec || !spec.figure_level) return null
  const inside = insideKeys(schemaKeys.map(f => f.name), spec.figure_level)
  // What paints the marks, as the backend reports it (the Colours section's source).
  const colorable = (figures[0]?.figure?.layout?.meta as { colorable?: Colorable[] } | undefined)?.colorable ?? []
  const colourNote = layerColourNote(spec.color, layerNames(spec).length)
  return (
    <Section title="Colours by key" hint="Which key inside the figure paints the marks. Each layer's own colour is in its Layer settings.">
      <label style={styles.factorRow}>
        <span style={styles.factorName}>Colour by</span>
        <select
          value={spec.color ?? ''}
          onChange={e => dispatchSpec({ type: 'setColor', factor: e.target.value || null })}
          style={styles.select}
        >
          <option value="">{automaticColourLabel(spec.color, colorable)}</option>
          {inside.map(key => (
            <option key={key} value={key}>
              {keyLabel(s.capabilities, key)}
            </option>
          ))}
        </select>
      </label>
      {colourNote && <div style={styles.hint}>{colourNote}</div>}
    </Section>
  )
}

/** `layout.meta.caption`: one `{key, value}` per idea, in the user's words. */
export interface CaptionItem {
  key: string
  value: string
}

/** The line above the preview saying what each key is doing. Displays the
 *  backend's caption verbatim; nothing when there is none (no plot level). */
export function RoleCaption({ caption }: { caption?: CaptionItem[] }) {
  if (!caption?.length) return null
  return (
    <div data-testid="role-caption" style={{ ...styles.hint, fontStyle: 'normal', padding: '4px 12px', margin: 0 }}>
      {caption.map((item, index) => (
        <span key={item.key}>
          {index > 0 ? ' · ' : ''}
          <span style={{ color: 'var(--ps-text-faint)' }}>{item.key}:</span> {item.value}
        </span>
      ))}
    </div>
  )
}

/** Structure as shelves (Stage 10): with a plot level on a categorical plot,
 *  each key inside the figure sits on x, Panels or Average over — as the
 *  backend placed it (`mark_plan`). Moving a key writes its role through
 *  `setRole`, and an explicit role wins over the plot level's. The sample a
 *  spread is drawn over is the backend's (`collapse.sample`). */
export function ShelvesSection({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, schemaKeys, setRole } = s
  const inside = insideKeys(schemaKeys.map(f => f.name), spec?.figure_level)
  const placed = shelvesOf(inside, capabilities?.marks?.[0])
  const sample = capabilities?.collapse?.sample
  return (
    <Section
      title="Shelves"
      hint="Inside each figure, every key is on x, in panels, or averaged over. Move a key to another shelf to change what the figure compares."
    >
      {(Object.keys(SHELF_LABELS) as Shelf[]).map(shelf => (
        <div key={shelf}>
          <div style={styles.factorName}>
            {SHELF_LABELS[shelf]}
            {shelf === 'x' && paintedBy(capabilities) ? ` (● ${paintedBy(capabilities)})` : ''}
          </div>
          {placed[shelf].length === 0 && <div style={styles.hint}>—</div>}
          {placed[shelf].map(key => (
            <label key={key} style={styles.factorRow}>
              <span style={styles.factorName}>
                {keyLabel(capabilities, key)}
                {shelf === 'average' && key === sample ? ' (the sample)' : ''}
              </span>
              <select
                value={shelf}
                onChange={e => {
                  const to = e.target.value as Shelf
                  console.info('[Plot Studio] shelf', key, shelf, '->', to)
                  setRole(key, SHELF_ROLE[to])
                }}
                style={styles.select}
              >
                {(Object.keys(SHELF_LABELS) as Shelf[]).map(option => (
                  <option key={option} value={option}>
                    {SHELF_LABELS[option]}
                  </option>
                ))}
              </select>
            </label>
          ))}
        </div>
      ))}
    </Section>
  )
}
