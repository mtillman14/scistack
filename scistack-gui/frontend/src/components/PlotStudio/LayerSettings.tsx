// Section 2 of the three-section rail (.claude/plan-plot-studio-three-section-rail.md):
// the settings of the layer selected in the Layers list. Its name, the
// function that draws it, the level one call of that function gets ("Call
// once per"), its inputs (each picked on the pipeline canvas), where it is
// drawn, and its look.
//
// Nothing here decides what a function, level or style MEANS: which
// functions and levels are offered, what choosing one sets, which style
// settings a type has and every sentence shown are the backend's
// (`capabilities.layers[]`: scistackplot model/capability.py, levels.py,
// slots.py). Every edit is a `plotSpecReducer` action.
import { useEffect, useRef, useState } from 'react'
import type { PlotStudioState } from './usePlotStudio'
import { Group, Section } from '../Studio/RailGroup'
import { styles } from './plotStudioStyles'
import { StepperInput, WeightInput } from './PlotStudioControls'
import { KIND_LABELS, MARK_WORDS, type LayerInfo } from './plotStudioTypes'
import { VALUE_SLOT, WHOLE_DATASET, X_SLOT, keyLabel, isAxisLine, layersOf, leadLayer, selectedLayerName, toggleColumn } from './layers'
import type { ErrorBand } from '../../generated/api-types'
import { ColourByRow } from './ColourByRow'
import { DerivedKeysEditor } from './DerivedKeysEditor'
import { GroupByRow } from './GroupByRow'
import { LayerRowsRow } from './LayerRowsRow'
import { drawnLayerColour, type Colorable } from './colorEdit'
import { ChartGroup } from './PlotStudioRail'
import { functionLabel } from './LayersList'
import { weightTitle } from './markWeights'

const SLOT_LABELS: Record<string, string> = { value: 'Variable', x: 'x', y: 'y' }

/** A level in the rail's words. */
export function levelName(level: string): string {
  return level === WHOLE_DATASET ? 'the whole dataset' : level
}
/** `Layer` defaults (scistackplot.model.spec.Layer), shown as placeholders. */
const DEFAULT_ALPHA = 0.85
const DEFAULT_MARKER = 36

export function LayerSettings({ s }: { s: PlotStudioState }) {
  const {
    spec, capabilities, csvPath, dispatchSpec, selectedLayer, setSelectedLayer, setInputEditor,
    openGroups, toggleGroup, layerRows, figures, markWeights, fillLayerInput, addable,
  } = s
  if (!spec) return null
  // The derived keys the plot's table has (the backend's report).
  const derivedKeyNames = (capabilities?.factors ?? []).filter(f => f.derived_from).map(f => f.name)
  const name = selectedLayerName(spec, selectedLayer)
  const layer = layersOf(spec).find(l => l.name === name)
  if (!layer || name === null) {
    return (
      <Group bare title="Layer" open={openGroups.layer} onToggle={() => toggleGroup('layer')} summary="none selected">
        <div style={styles.hint}>Add a layer in the list above, then choose its data, its plot type and what one mark is here.</div>
      </Group>
    )
  }
  const info: LayerInfo | undefined = capabilities?.layers?.find(e => e.name === name)
  const row = layerRows.find(r => r.name === name)
  const isLead = leadLayer(spec)?.name === name
  const axisLine = isAxisLine(layer)
  const blank = !layer.kind
  // The type as the backend names it: a stored band under a figure level
  // is a line (the level says whether it is averaged).
  const shownKind = (!blank && info?.kind) || layer.kind || ''
  const kinds = info?.kinds ?? []
  const current = kinds.find(k => k.kind === shownKind && (!k.function || k.selected))
  // The type's inputs, from the backend (`slots.slots_of`): this layer's
  // own report, else the "+ Add layer" list's entry for its type (a layer
  // just added, or the only one and still empty, has no report yet). A
  // blank layer has one: its data.
  const ofType = capabilities?.add_layer?.find(k => k.kind === layer.kind)
  const slotNames = blank ? [VALUE_SLOT] : current?.slots ?? ofType?.slots ?? Object.keys(layer.slots ?? {})
  const style = info?.style ?? ofType?.style ?? []
  const markWord = MARK_WORDS[shownKind] ?? 'mark'
  const colorable = (figures[0]?.figure?.layout?.meta as { colorable?: Colorable[] } | undefined)?.colorable ?? []
  const drawnColour = layer.colour ?? drawnLayerColour(colorable, name)
  const others = layersOf(spec).filter(l => !isAxisLine(l)).map(l => l.name)
  const datasetKeys = (capabilities?.figure_levels ?? [])
    .filter(l => l.kind === 'key' && l.level !== WHOLE_DATASET)
    .map(l => l.level)
  const first = others[0]
  // What the layer draws, in the backend's words. The report is per VARIABLE,
  // so it is shown for the first shown layer only: two layers of one variable
  // (a line and its mean) would otherwise both read as the first.
  const mark = isLead ? capabilities?.marks?.find(m => m.variable === row?.variable) : undefined

  // Shared by a drawn layer's Style section and an axis line's own rows.
  const colourRow = (
                <div style={styles.factorRow}>
                  <span style={styles.factorName}>Colour</span>
                  <span style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                    <input
                      type="color"
                      data-testid="layer-colour"
                      value={drawnColour ?? undefined}
                      onChange={e => dispatchSpec({ type: 'setLayerColour', layer: name, colour: e.target.value })}
                      title={layer.colour ? `This layer's colour (${layer.colour})` : "This layer's colour (automatic until you pick one)"}
                      style={{ width: 28, height: 20, padding: 0, border: 'none', background: 'none' }}
                    />
                    {layer.colour
                      ? <button type="button" style={styles.linkButton} onClick={() => dispatchSpec({ type: 'setLayerColour', layer: name, colour: null })} title="Back to the automatic colour">auto</button>
                      : <span style={styles.hint}>automatic</span>}
                  </span>
                </div>
  )
  const alphaRow = (
                <label style={styles.factorRow} title="How solid the marks are: 0 is invisible, 1 is solid">
                  <span style={styles.factorName}>Opacity</span>
                  <StepperInput
                    value={layer.alpha ?? null}
                    fallback={DEFAULT_ALPHA}
                    step={0.05}
                    min={0.05}
                    decimals={2}
                    allowBlank
                    placeholder={String(DEFAULT_ALPHA)}
                    onChange={value => dispatchSpec({ type: 'setLayerStyle', layer: name, field: 'alpha', value: value === null ? null : Math.min(1, value) })}
                  />
                </label>
  )
  return (
    <Group
      bare
      title="Layer"
      open={openGroups.layer}
      onToggle={() => toggleGroup('layer')}
      summary={`${name} · ${functionLabel(layer)}`}
    >
      <div data-testid="layer-settings" data-layer={name}>
        <label style={styles.factorRow}>
          <span style={styles.factorName}>Name</span>
          <input
            key={`name-${name}`}
            defaultValue={name}
            data-testid="layer-name"
            onBlur={e => {
              const to = e.target.value.trim()
              if (!to || to === name) return
              if (layersOf(spec).some(l => l.name === to)) {
                console.warn('[Plot Studio] layer_rename refused: the name is taken', to)
                e.target.value = name
                return
              }
              console.info('[Plot Studio] layer_rename', name, '->', to)
              dispatchSpec({ type: 'renameLayer', from: name, to })
              setSelectedLayer(to)
            }}
            onKeyDown={e => { if (e.key === 'Enter') (e.target as HTMLInputElement).blur() }}
            style={styles.variantNameInput}
            title="The layer's name: its legend entry"
          />
        </label>

        {/* 1. Data: the variable, its variant and (for a table) its columns.
            Always here, for every type, so it can always be changed. */}
        <Section title="Data" hint="What this layer draws: a variable and the one variant of it (the latest code unless you choose), picked on the pipeline canvas. For a table, also which of its columns.">
          {slotNames.map(slot => {
            const filled = layer.slots?.[slot]
            const slotInfo = info?.slots?.[slot]
            const label = slotInfo?.label
            const offered = row?.candidates[slot] ?? []
            const allColumns = slotInfo?.all_columns ?? []
            const chosen = filled?.columns ?? null
            return (
              <div key={slot}>
                <div style={styles.factorRow}>
                  <span style={styles.factorName}>{SLOT_LABELS[slot] ?? slot}</span>
                  {csvPath ? (
                    // A CSV has one table and no canvas: the column, from a list.
                    <select
                      data-testid={`layer-input-${slot}`}
                      value={filled?.variable ?? ''}
                      onChange={e => {
                        if (slot === X_SLOT) dispatchSpec({ type: 'setXMeasure', name: e.target.value || null, layer: name })
                        else if (e.target.value) fillLayerInput(name, slot, e.target.value, {})
                      }}
                      style={styles.wideSelect}
                    >
                      {!filled?.variable && <option value="">choose…</option>}
                      {[...new Set([...(filled?.variable ? [filled.variable] : []), ...offered, ...(blank ? addable : [])])].map(v => (
                        <option key={v} value={v}>{v}</option>
                      ))}
                    </select>
                  ) : (
                    <button
                      type="button"
                      data-testid={`layer-input-${slot}`}
                      data-empty={filled?.variable ? undefined : 'true'}
                      data-variable={filled?.variable ?? ''}
                      style={styles.inputButton}
                      onClick={() => {
                        console.info('[Plot Studio] layer_input open', name, slot)
                        setInputEditor({ layer: name, slot })
                      }}
                      title={filled?.variable
                        ? 'Change the variable or its variant on the pipeline canvas'
                        : 'Nothing chosen yet. Click to choose the variable and its variant on the pipeline canvas.'}
                    >
                      {filled?.variable ? `⋔ ${filled.variable}${label ? ` · ${label}` : ''}` : '+ Variable Variant'}
                    </button>
                  )}
                </div>
                {filled?.variable && allColumns.length > 0 && (
                  <details style={{ margin: '2px 0 6px' }} data-testid={`layer-columns-${slot}`}>
                    <summary style={styles.hint} data-testid={`layer-columns-summary-${slot}`}>
                      Columns: {chosen && chosen.length > 0 ? `${chosen.length} of ${allColumns.length} (${chosen.join(', ')})` : `all ${allColumns.length}`}
                    </summary>
                    <div style={{ maxHeight: 140, overflowY: 'auto', padding: '2px 0 2px 8px' }}>
                      {allColumns.map(column => {
                        const on = !chosen || chosen.length === 0 || chosen.includes(column)
                        return (
                          <label key={column} style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                            <input
                              type="checkbox"
                              data-testid="layer-column"
                              data-column={column}
                              checked={on}
                              onChange={e => {
                                const next = toggleColumn(chosen, allColumns, column, e.target.checked)
                                console.info('[Plot Studio] layer_columns', name, slot, next)
                                dispatchSpec({ type: 'setSlotColumns', layer: name, slot, columns: next, all: allColumns })
                              }}
                            />
                            <span>{column}</span>
                          </label>
                        )
                      })}
                      <button
                        type="button"
                        style={styles.linkButton}
                        data-testid="layer-columns-only"
                        disabled={!chosen || chosen.length === 0}
                        onClick={() => dispatchSpec({ type: 'setSlotColumns', layer: name, slot, columns: null })}
                        title="Draw every column of this variable"
                      >
                        all columns
                      </button>
                    </div>
                  </details>
                )}
                {filled?.variable && slot !== X_SLOT && (
                  <DerivedKeysEditor s={s} variable={filled.variable} columns={allColumns} />
                )}
              </div>
            )
          })}
          {row && Object.keys(row.frozen).length > 0 && (
            <div style={styles.hint}>
              This saved plot shows the code version it was saved with (
              {Object.entries(row.frozen).map(([column, level]) => `${column.replace(/^Code:/, '')} ${level}`).join(', ')}
              ). Choose a variant to change it.
            </div>
          )}
          {row?.followLatest && <div style={styles.hint}>This saved plot always shows the latest code version.</div>}
          {!blank && info?.rows === 0 && !axisLine && (
            <div style={styles.customWarn} data-testid="layer-notes">{info.notes.join(' ') || 'This layer drew no records.'}</div>
          )}
          {(blank || axisLine || info?.rows !== 0) && (info?.notes ?? []).map(note => <div key={note} style={styles.hint} data-testid="layer-notes">{note}</div>)}
        </Section>

        {/* 2. Plot type: what the chosen data can be drawn as. */}
        <label style={styles.factorRow}>
          <span style={styles.factorName}>Plot type</span>
          <select
            data-testid="layer-function"
            disabled={blank}
            value={blank ? '' : current ? current.id ?? current.kind : shownKind}
            onChange={e => {
              const entry = kinds.find(k => (k.id ?? k.kind) === e.target.value)
              if (!entry) return
              console.info('[Plot Studio] layer_function', name, layer.kind, '->', entry.kind, { slots: entry.slots })
              dispatchSpec({ type: 'setLayerFunction', layer: name, entry })
            }}
            style={styles.wideSelect}
            title={blank
              ? 'Choose the data first: the plot types offered are the ones that can draw it'
              : 'How this layer is drawn: a built-in plot type, an axis line, or a plot_ function of yours'}
          >
            {blank && <option value="">choose the data first</option>}
            {!blank && !current && <option value={shownKind}>{functionLabel(layer)}</option>}
            {!blank && kinds.map(k => {
              // Greyed with the backend's reason: it cannot draw this
              // data, or cannot go on top of the layer it shares a panel with.
              const refused = (!k.available || Boolean(k.on_top)) && k !== current
              return (
                <option key={k.id ?? k.kind} value={k.id ?? k.kind} disabled={refused} title={(k.on_top || k.reason) ?? undefined} data-reason={(k.on_top || k.reason) ?? undefined}>
                  {k.label ?? KIND_LABELS[k.kind] ?? k.kind}
                </option>
              )
            })}
          </select>
        </label>

        {axisLine && (
          <label style={styles.factorRow}>
            <span style={styles.factorName}>Direction</span>
            <select
              data-testid="layer-axis"
              value={layer.axis ?? 'x'}
              onChange={e => dispatchSpec({ type: 'setAxisLineAxis', layer: name, axis: e.target.value as 'x' | 'y' })}
              style={styles.wideSelect}
              title="A one-number variable draws one line per trace, in the trace's colour"
            >
              <option value="x">Vertical (x = value)</option>
              <option value="y">Horizontal (y = value)</option>
            </select>
          </label>
        )}
        {axisLine && (
          <label style={styles.factorRow}>
            <span style={styles.factorName}>Draw as</span>
            <select
              data-testid="layer-span"
              value={layer.span ?? ''}
              onChange={e => {
                console.info('[Plot Studio] layer_span', name, layer.span ?? '(lines)', '->', e.target.value || '(lines)')
                dispatchSpec({ type: 'setLayerSpan', layer: name, span: (e.target.value || null) as 'mask' | 'pairs' | null })
              }}
              style={styles.wideSelect}
              title="Lines at each value, or shaded regions across the axis. A region needs a list per record: a true / false value per sample (each run of true is shaded), or start and end positions"
            >
              <option value="">Lines</option>
              <option value="mask">Shaded regions: true / false per sample</option>
              <option value="pairs">Shaded regions: start, end, start, end…</option>
            </select>
          </label>
        )}
        {axisLine && style.includes('colour') && colourRow}
        {axisLine && layer.span && style.includes('alpha') && alphaRow}
        {axisLine && !csvPath && layer.slots?.[VALUE_SLOT]?.variable && (
          <ColourByRow
            layer={name}
            variable={layer.slots[VALUE_SLOT].variable}
            value={layer.colour_by}
            // The DATASET's keys (`capabilities.figure_levels`), not the
            // first layer's: a line recorded per cycle on a per-trial trace
            // is coloured by cycle.
            schemaKeys={datasetKeys.length > 0 ? datasetKeys : s.schemaKeyNames ?? []}
            sourceParams={s.sourceParams ?? {}}
            onChange={choice => dispatchSpec({ type: 'setLayerColourBy', layer: name, choice })}
          />
        )}

        {!axisLine && !blank && (
          <>
            {/* 3. Group by: the keys that split this layer's marks. What is
                left out is averaged (model.partition, the owner). */}
            {info?.group_by && (
              <GroupByRow
                layer={name}
                info={info.group_by}
                levelName={level => keyLabel(capabilities, levelName(level))}
                onChange={keys => dispatchSpec({ type: 'setLayerGroupBy', layer: name, keys })}
                onKeyOrder={() => {
                  s.showRailTab('figure', 'key order of a Group by')
                  window.setTimeout(() => {
                    const order = document.querySelector('[data-testid="key-order"]') as HTMLDetailsElement | null
                    if (order) { order.open = true; order.scrollIntoView({ block: 'center' }) }
                  }, 0)
                }}
              />
            )}
            {/* Rows: which outcome of a named comparison this layer draws
                (`Layer.where`); the other layers are not filtered. */}
            <LayerRowsRow s={s} layer={name} />
            {/* 4. Colour by: this layer's own, independent of the others. A
                key its Group by leaves out still splits the marks (the
                sentence above says so; model.partition, the owner). */}
            {info?.group_by && !csvPath && (layer.slots?.[VALUE_SLOT]?.variable ?? layer.slots?.y?.variable) && (
              <ColourByRow
                layer={name}
                variable={(layer.slots?.[VALUE_SLOT]?.variable ?? layer.slots?.y?.variable) as string}
                value={layer.colour_by}
                schemaKeys={datasetKeys.length > 0 ? datasetKeys : s.schemaKeyNames ?? []}
                derivedKeys={derivedKeyNames}
                sourceParams={s.sourceParams ?? {}}
                onChange={choice => dispatchSpec({ type: 'setLayerColourBy', layer: name, choice })}
                noneLabel="The figure's colour"
                hint="What paints this layer's marks, whatever the other layers are painted by: a schema key, a column of its own table, or another recorded variable"
              />
            )}
            {(info?.averages?.length ?? 0) > 0 && (
              <label style={styles.factorRow}>
                <span style={styles.factorName}>Spread</span>
                <select
                  data-testid="layer-spread"
                  value={layer.aggregate?.error ?? 'sd'}
                  onChange={e => dispatchSpec({ type: 'setAggregate', patch: { error: e.target.value as ErrorBand }, layer: name })}
                  style={styles.wideSelect}
                  title="What is drawn around each mean"
                >
                  <option value="sd">± SD</option>
                  <option value="sem">± SEM</option>
                  <option value="ci95">95% CI</option>
                  <option value="iqr">IQR</option>
                  <option value="none">None</option>
                </select>
              </label>
            )}
            {mark && <div style={styles.hint} data-testid="layer-mark-text">{mark.text}</div>}
            {info?.coarser_than_figure && (
              <div style={styles.customWarn} data-testid="layer-coarser">{info.coarser_than_figure}</div>
            )}

            {Boolean(spec.figure_level) && others.length > 1 && (
              <Section title="Placement" hint="Where this layer is drawn: on top of the first layer (the default), in a panel of its own, or in another layer's panel.">
                <label style={styles.factorRow}>
                  <span style={styles.factorName}>Panel</span>
                  <select
                    data-testid="layer-panel-select"
                    value={layer.panel ?? ''}
                    onChange={e => dispatchSpec({ type: 'setLayerPanel', layer: name, anchor: e.target.value || null })}
                    style={styles.wideSelect}
                  >
                    <option value="">{name === first ? 'Own panel' : `On top of ${first}`}</option>
                    {name !== first && <option value={name}>Own panel</option>}
                    {others.filter(o => o !== name && o !== first).map(o => <option key={o} value={o}>With {o}</option>)}
                  </select>
                </label>
                {row?.panelConflict && <div style={{ ...styles.hint, color: 'var(--ps-error)' }}>{row.panelConflict}</div>}
              </Section>
            )}

            <Section title="Style">
              {style.length === 0 && (
                <div style={styles.hint}>
                  {layer.kind === 'custom'
                    ? 'A function of yours sets its own look, in its code.'
                    : 'This type has no style settings of its own.'}
                </div>
              )}
              {style.includes('colour') && colourRow}
              {style.includes('alpha') && alphaRow}
              {style.includes('line_weight') && (
                <WeightInput
                  label="Line thickness"
                  value={layer.line_weight ?? null}
                  title={isLead ? weightTitle(markWeights?.lines, 'lines') : 'A multiplier on the line width the figure chose'}
                  onChange={value => dispatchSpec({ type: 'setLayerStyle', layer: name, field: 'line_weight', value })}
                />
              )}
              {style.includes('marker_size') && (
                <label style={styles.factorRow} title="The points' area, in points squared (matplotlib's s)">
                  <span style={styles.factorName}>Point size</span>
                  <StepperInput
                    value={layer.marker_size ?? null}
                    fallback={DEFAULT_MARKER}
                    step={4}
                    min={1}
                    allowBlank
                    placeholder={String(DEFAULT_MARKER)}
                    onChange={value => dispatchSpec({ type: 'setLayerStyle', layer: name, field: 'marker_size', value })}
                  />
                </label>
              )}
              {style.includes('shade') && (
                <label style={styles.factorRow} title="One colour for every record, or light → dark through them">
                  <span style={styles.factorName}>Shade</span>
                  <select
                    value={layer.shade ?? 'mono'}
                    onChange={e => dispatchSpec({ type: 'setShade', shade: e.target.value as 'gradient' | 'mono', layer: name })}
                    style={styles.wideSelect}
                  >
                    <option value="mono">One colour</option>
                    <option value="gradient">Light → dark</option>
                  </select>
                </label>
              )}
            </Section>

            {/* The type's own options (bins, fit line, a plot_ function's
                options, a new function file). The backend reports them for
                the first shown layer only, so they are shown for that one. */}
            {isLead && <ChartGroup s={s} bare />}
          </>
        )}
      </div>
    </Group>
  )
}

/**
 * The popup for a layer called at a level ABOVE the figure's (rail plan, D6:
 * allowed, with a popup). Shown once when a choice makes it so: the sentence
 * is the backend's (`capabilities.layers[].coarser_than_figure`), and it stays
 * in the Layer settings afterwards.
 */
export function CoarserNotice({ s }: { s: PlotStudioState }) {
  const layers = s.capabilities?.layers
  // What each layer said last time; null until the first report (a plot
  // opened this way does not greet the user with a popup).
  const seen = useRef<Record<string, string | null> | null>(null)
  const [shown, setShown] = useState<string | null>(null)
  useEffect(() => {
    if (!layers) return
    const now: Record<string, string | null> = {}
    for (const layer of layers) now[layer.name] = layer.coarser_than_figure ?? null
    const before = seen.current
    seen.current = now
    if (before === null) return
    const fresh = Object.entries(now).find(([name, said]) => said && name in before && !before[name])
    if (fresh) {
      console.info('[Plot Studio] coarser_than_figure', fresh[0], fresh[1])
      setShown(fresh[1])
    }
  }, [layers])
  if (!shown) return null
  return (
    <div style={styles.noticeBackdrop} onClick={() => setShown(null)} data-testid="coarser-notice">
      <div style={styles.noticeBox} role="alertdialog" aria-label="This layer is coarser than the figure" onClick={e => e.stopPropagation()}>
        <div style={{ fontWeight: 700, marginBottom: 8 }}>This layer covers more than one figure</div>
        <div>{shown}</div>
        <div style={{ textAlign: 'right', marginTop: 12 }}>
          <button type="button" autoFocus style={styles.variantSelectButton} onClick={() => setShown(null)}>OK</button>
        </div>
      </div>
    </div>
  )
}
