// Section 1 of the three-section rail (.claude/plan-plot-studio-three-section-rail.md):
// every layer of the plot, in the order it is drawn. Tick = part of the
// figure (unticked keeps every setting); click = select, for the Layer
// settings below; drag (or Alt+↑/↓) = reorder; ✕ or Delete = remove.
//
// The list shows the SPEC (it updates on the keystroke); what a layer drew
// is the backend's report (`capabilities.layers`), matched by name. Every
// edit is a `plotSpecReducer` action (layers.ts).
import { useState } from 'react'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { KIND_LABELS } from './plotStudioTypes'
import { duplicateLayer, isAxisLine, isFilled, isShown, layersOf, leadLayer, neighbourAfterRemoval, selectedLayerName } from './layers'
import type { Layer } from '../../generated/api-types'

/** What draws a layer, in the list's words. */
export function functionLabel(layer: Layer): string {
  if (!layer.kind) return 'no type yet'
  if (isAxisLine(layer)) return 'Axis line'
  if (layer.kind === 'custom') return layer.custom?.function ?? 'Your function'
  return KIND_LABELS[layer.kind] ?? layer.kind
}

export function LayersList({ s }: { s: PlotStudioState }) {
  const {
    spec, capabilities, dispatchSpec, selectedLayer, setSelectedLayer, addBlankLayer,
  } = s
  // The row a dragged layer would land on, for the drop line.
  const [dragged, setDragged] = useState<string | null>(null)
  const [over, setOver] = useState<number | null>(null)
  if (!spec) return null
  const layers = layersOf(spec)
  const selected = selectedLayerName(spec, selectedLayer)
  const lead = leadLayer(spec)?.name ?? null
  const at = layers.findIndex(l => l.name === selected)

  const select = (name: string) => {
    if (name === selected) return
    console.info('[Plot Studio] layer_select', name)
    setSelectedLayer(name)
  }
  const move = (name: string, index: number) => {
    const from = layers.findIndex(l => l.name === name)
    if (from < 0 || index < 0 || index >= layers.length || index === from) return
    console.info('[Plot Studio] layer_move', name, from, '->', index)
    dispatchSpec({ type: 'moveLayer', layer: name, index })
  }
  const show = (name: string, visible: boolean) => {
    console.info('[Plot Studio] layer_visible', name, visible)
    dispatchSpec({ type: 'setLayerVisible', layer: name, visible })
  }
  const remove = (name: string) => {
    const next = neighbourAfterRemoval(spec, name)
    console.info('[Plot Studio] layer_remove', name, 'then selected:', next)
    dispatchSpec({ type: 'removeLayer', name })
    setSelectedLayer(next)
  }
  const duplicate = () => {
    if (!selected) return
    // The name the reducer's copy takes: the same pure edit on the same spec.
    const copy = duplicateLayer(spec, selected).name
    console.info('[Plot Studio] layer_duplicate', selected, '->', copy)
    dispatchSpec({ type: 'duplicateLayer', layer: selected })
    if (copy) setSelectedLayer(copy)
  }
  const onKeyDown = (e: React.KeyboardEvent) => {
    // Keys typed into a control inside a row are that control's.
    if (e.target !== e.currentTarget || at < 0 || !selected) return
    if (e.altKey && e.key === 'ArrowUp') move(selected, at - 1)
    else if (e.altKey && e.key === 'ArrowDown') move(selected, at + 1)
    else if (e.key === 'ArrowUp' && at > 0) select(layers[at - 1].name)
    else if (e.key === 'ArrowDown' && at < layers.length - 1) select(layers[at + 1].name)
    else if (e.key === 'Delete' || e.key === 'Backspace') remove(selected)
    else if (e.key === ' ') show(selected, !isShown(layers[at]))
    else return
    e.preventDefault()
  }

  return (
    <div style={styles.layersBlock} data-testid="layers-list-section">
      <div style={styles.layersHead}>
        <span style={styles.groupTitle}>Layers</span>
        <span style={styles.groupSummary}>drawn top to bottom · the last is on top</span>
      </div>
      <div
        role="listbox"
        aria-label="Layers"
        tabIndex={0}
        style={styles.layersList}
        data-testid="layers-list"
        onKeyDown={onKeyDown}
        title="Click a layer to edit it below. Drag, or Alt+↑/↓, to reorder. Space shows or hides it; Delete removes it."
      >
        {layers.length === 0 && <div style={styles.hint}>No layers yet: add one below.</div>}
        {layers.map((layer, index) => {
          const info = capabilities?.layers?.find(e => e.name === layer.name)
          const shown = isShown(layer)
          const isSelected = layer.name === selected
          return (
            <div
              key={layer.name}
              role="option"
              aria-selected={isSelected}
              data-testid="layer-row"
              data-layer={layer.name}
              draggable
              onDragStart={e => {
                e.dataTransfer.effectAllowed = 'move'
                e.dataTransfer.setData('text/plain', layer.name)
                setDragged(layer.name)
              }}
              onDragOver={e => {
                if (dragged === null) return
                e.preventDefault()
                setOver(index)
              }}
              onDrop={e => {
                e.preventDefault()
                if (dragged !== null) move(dragged, index)
                setDragged(null)
                setOver(null)
              }}
              onDragEnd={() => {
                setDragged(null)
                setOver(null)
              }}
              onClick={() => select(layer.name)}
              style={{
                ...styles.layerRow,
                ...(isSelected ? styles.layerRowSelected : null),
                ...(over === index && dragged !== null && dragged !== layer.name ? styles.layerRowDrop : null),
                ...(shown ? null : styles.layerRowHidden),
              }}
            >
              <span style={styles.layerGrip} aria-hidden="true">⋮⋮</span>
              <input
                type="checkbox"
                checked={shown}
                data-testid="layer-visible"
                onClick={e => e.stopPropagation()}
                onChange={e => show(layer.name, e.target.checked)}
                title={shown ? 'Shown. Untick to leave it out of the figure and keep its settings.' : 'Hidden: not in the figure or the exported code. Its settings are kept.'}
              />
              <span style={styles.layerRowName} title={layer.name}>{layer.name}</span>
              {layer.name === lead && layers.length > 1 && (
                <span style={styles.variantUnsetTag} title="The first shown layer sets the figures: which records each one holds, and the axes the others are drawn on.">
                  first
                </span>
              )}
              {!isFilled(layer) && !isAxisLine(layer) && (
                <span
                  style={styles.variantUnsetTag}
                  data-testid="layer-no-variable"
                  title="No variable yet: choose one under Data. Until then this layer is not drawn."
                >
                  no variable
                </span>
              )}
              {/* An axis line has no rows of its own (it is joined onto the
                  other layers' rows), so "no data" would sit on every one
                  that draws. Its row says when it has something to tell. */}
              {shown && isFilled(layer) && !isAxisLine(layer) && info?.rows === 0 && (
                <span style={styles.variantEmptyTag} title={info.notes.join('\n') || 'This layer drew no records'}>no data</span>
              )}
              {shown && isAxisLine(layer) && (info?.notes?.length ?? 0) > 0 && (
                <span style={styles.variantEmptyTag} data-testid="layer-note-tag" title={info!.notes.join('\n')}>note</span>
              )}
              <span style={styles.layerRowKind} data-testid="layer-kind">
                {/* The backend's name for it: a line and its mean are one type. */}
                {info?.kind && !isAxisLine(layer) && layer.kind !== 'custom' ? KIND_LABELS[info.kind] ?? info.kind : functionLabel(layer)}
              </span>
              <button
                type="button"
                style={styles.variantRemove}
                data-testid="layer-remove"
                onClick={e => {
                  e.stopPropagation()
                  remove(layer.name)
                }}
                title="Remove this layer (Delete)"
              >
                ✕
              </button>
            </div>
          )
        })}
      </div>
      <div style={styles.layersFoot}>
        {/* A blank layer: what it draws and how are chosen in its settings
            below, in that order (levels-first plan, Stage 2). */}
        <button
          type="button"
          style={styles.variantAdd}
          data-testid="add-layer"
          onClick={addBlankLayer}
          title="Add a blank layer. Then choose its data, its plot type and its level in the Layer settings below."
        >
          + Add layer
        </button>
        <button
          type="button"
          style={styles.variantAdd}
          data-testid="layer-duplicate"
          disabled={!selected}
          onClick={duplicate}
          title="A copy of the selected layer, every setting kept: change the copy's input to compare two variants"
        >
          Duplicate
        </button>
      </div>
    </div>
  )
}
