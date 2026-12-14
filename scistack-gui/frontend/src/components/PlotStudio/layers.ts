/**
 * The layers' and the Figure group's spec edits: add / remove / rename a
 * layer, its plot type and slots, its own settings, axis lines, plot level,
 * Individual / Summary, shade (layers plan, Stage 9;
 * docs/claude/plot-studio-vs-ggplot2.md).
 *
 * React-free, so `npm test` runs it (`layers.test.ts`). The backend decides
 * everything these fields MEAN (`roles.figure_level_roles`, `mark_plan`,
 * `panel_assignment`, `reference`); this module only edits the fields and
 * reads back what the backend reported. Nothing here decides a role.
 */

import type { Layer, PlotKind, PlotSpec, Slot } from '../../generated/api-types.js'
import { layersFollowingKey } from './derivedKeys.js'

/** `scistackplot.WHOLE_DATASET`: one figure for everything. */
export const WHOLE_DATASET = '*'

/** "One figure per …" choices: "(not set)" keeps per-factor roles as before. */
export interface LevelOption {
  value: string | null
  label: string
}

/** The plot level's dropdown, outermost key first. */
export function figureLevelOptions(schemaKeys: string[]): LevelOption[] {
  return [
    { value: null, label: 'Not set (choose each key’s role)' },
    { value: WHOLE_DATASET, label: 'Whole dataset' },
    ...schemaKeys.map(key => ({ value: key, label: key })),
  ]
}

/** Setting a plot level hands the roles to the backend's rule: the spec's
 *  per-key roles are cleared (an explicit role would win over the level, which
 *  is the opposite of what picking a level asks for). Clearing the level keeps
 *  whatever roles the backend reports next. */
export function setFigureLevel<S extends PlotSpec>(spec: S, level: string | null, keys?: string[], innermost: string[] = []): S {
  if (level === null) {
    const next = { ...spec }
    delete next.figure_level
    return next
  }
  const next = { ...spec, figure_level: level, roles: {}, groups: [] }
  // A key read from column names (`innermost`: the derived keys in effect
  // whose source is column names) starts innermost: a column is inside a
  // record. One figure per it means per IT, not per subject x trial x it,
  // so it moves to the front of the plot's key order (where the Grouping
  // order shows it and it can be moved again).
  const derived = innermost.includes(level)
  if (derived && keys && keys[0] !== level) {
    next.key_order = [level, ...keys.filter(key => key !== level)]
  }
  // The figure's default mark level cannot be above the figure: it goes
  // back to automatic (`keys`: the plot's key order, outermost first).
  const mark = spec.mark_level
  if (mark && keys && level !== WHOLE_DATASET && (mark === WHOLE_DATASET || keys.indexOf(mark) < keys.indexOf(level))) {
    delete next.mark_level
  }
  return next
}

// --- Levels first (.claude/plan-plot-studio-levels-first-rail.md) -------------
// What a level MEANS is the backend's (`scistackplot.model.levels`); these
// only write the fields.


/** The plot's own key order (`PlotSpec.key_order`), outermost first. The
 *  dataset's own order (`dataset`) is the default and is dropped.
 *
 *  Where a key was placed ("Arranged as": between panels, or on the axes)
 *  is KEPT for every key still inside the figure: the order only nests the
 *  keys of each placement. Every other stored role is cleared, as is the
 *  placement of a key the new order lifts to or above the figure's level
 *  (it makes figures now). Until 2026-12-12 every role was cleared, when
 *  the order alone decided which keys were panels: reordering two panel
 *  keys then silently put them back on the axes. */
export function setKeyOrder<S extends PlotSpec>(spec: S, order: string[], dataset: string[]): S {
  const level = spec.figure_level
  const from = level === WHOLE_DATASET ? 0 : order.indexOf(level ?? '') + 1
  const inside = new Set(level && (level === WHOLE_DATASET || from > 0) ? order.slice(from) : [])
  const roles = Object.fromEntries(
    Object.entries(spec.roles ?? {}).filter(
      ([key, role]) => (role === 'facet' || role === 'group') && (inside.has(key) || !order.includes(key)),
    ),
  )
  const groups = (spec.groups ?? []).filter(key => roles[key] === 'group')
  const next = { ...spec, roles: roles as S['roles'], groups }
  if (order.length === 0 || order.join('\u0000') === dataset.join('\u0000')) delete next.key_order
  else next.key_order = order
  return next
}

/** `order` with `key` moved one place up (-1) or down (+1); unchanged at an end. */
export function moveKey(order: string[], key: string, delta: -1 | 1): string[] {
  const from = order.indexOf(key)
  const to = from + delta
  if (from < 0 || to < 0 || to >= order.length) return order
  const next = [...order]
  next.splice(from, 1)
  next.splice(to, 0, key)
  return next
}

/** `scistackplot.model.spec.LAYER_FACTOR`: the row of the grouping order
 *  that stands for the layers themselves (two or more drawn together). */
export const LAYER_ROW = 'Layer'

/** The name a grouping variable has in the plot (`FactorVariable.factor_name`:
 *  its column, else the variable). */
export function groupingName(group: { variable: string; column?: string | null }): string {
  return group.column ?? group.variable
}

/** Stop grouping by the recorded variable `name` (the ✕ of its row in the
 *  grouping order). Everything that named it goes with it: its role, its
 *  place in the order, the colour. A level that was AT it falls back: the
 *  figure to the whole dataset, a mark level to the default. */
export function removeGroupingVariable<S extends PlotSpec>(spec: S, name: string): S {
  const kept = (spec.factor_variables ?? []).filter(group => groupingName(group) !== name)
  if (kept.length === (spec.factor_variables ?? []).length) return spec
  const roles = { ...(spec.roles ?? {}) }
  delete roles[name]
  const next = {
    ...spec,
    factor_variables: kept,
    roles,
    groups: (spec.groups ?? []).filter(group => group !== name),
    color: spec.color === name ? null : spec.color,
    // A layer's own Group by and Colour by let go of it too.
    layers: layersFollowingKey(layersOf(spec), name, null).map(l => (l.level === name ? withoutKey(l, 'level') : l)),
  }
  if (spec.key_order) {
    const order = spec.key_order.filter(key => key !== name)
    if (order.length > 0) next.key_order = order
    else delete next.key_order
  }
  if (spec.figure_level === name) next.figure_level = WHOLE_DATASET
  if (spec.mark_level === name) delete next.mark_level
  return next
}

/** `order` with `key` moved to position `index` (dragging its row onto the
 *  row at `index`, as the Layers list does). Unchanged for no such key, an
 *  index out of range, or its own place. */
export function moveKeyTo(order: string[], key: string, index: number): string[] {
  const from = order.indexOf(key)
  if (from < 0 || index < 0 || index >= order.length || index === from) return order
  const next = [...order]
  next.splice(from, 1)
  next.splice(index, 0, key)
  return next
}

/** Where a key the layers are grouped by splits the marks ("Arranged as"):
 *  WITHIN the panel, on the same axes, or BETWEEN panels. Group by decides
 *  whether a key splits at all; this only places it. (Until 2026-12-12 there
 *  were also "Automatic" and "by colour": the first now always means the
 *  default below, and colour is each layer's Colour by.) */
export type Arrangement = 'axes' | 'panels'

export const ARRANGEMENT_LABELS: Record<Arrangement, string> = {
  axes: 'On the same axes',
  panels: 'In separate panels',
}

/** Where `key` goes: its stored role, else `byDefault` (the backend's
 *  default, `levels.inside_roles`: a key shares the axes; a table's columns
 *  are a panel each, `roles.figure_level_roles`). */
export function arrangementOf(spec: PlotSpec, key: string, byDefault: Arrangement = 'axes'): Arrangement {
  const role = spec.roles?.[key]
  if (role === 'facet') return 'panels'
  if (role === 'group') return 'axes'
  return byDefault
}

/** Place `key`: nothing is stored for the default, an explicit role for the
 *  other choice, and the grouping order kept in the keys' order (`keys`,
 *  outermost first). The colour is not touched: it is paint. */
export function setArrangement<S extends PlotSpec>(
  spec: S, key: string, how: Arrangement, keys: string[], byDefault: Arrangement = 'axes',
): S {
  const roles: Record<string, string> = { ...(spec.roles ?? {}) }
  if (how === byDefault) delete roles[key]
  else roles[key] = how === 'panels' ? 'facet' : 'group'
  const grouped = new Set((spec.groups ?? []).filter(name => name !== key))
  if (roles[key] === 'group') grouped.add(key)
  const ordered = [...keys.filter(name => grouped.has(name)), ...[...grouped].filter(name => !keys.includes(name))]
  return { ...spec, roles: roles as S['roles'], groups: ordered }
}

/** The keys "Arranged as" is asked for: the ones some shown layer is grouped
 *  by (`groupedBy`: each layer's reported Group by keys), in the keys' order.
 *  A key no layer is grouped by is averaged, so there is nothing to place. */
export function groupedKeys(keys: string[], groupedBy: (string[] | null | undefined)[]): string[] {
  const named = new Set(groupedBy.flatMap(list => list ?? []))
  return keys.filter(key => named.has(key))
}

/** The table columns' factors (`ColName`) "One panel per" lists after the
 *  keys. A table's columns are a panel each, so the factor is always listed
 *  ... unless keys are read from the column names (`derivedFrom`: each
 *  factor's `derived_from`): then the columns are averaged within each mark
 *  until some layer's "One … per" ticks the factor (`groupedBy`), and there
 *  is nothing to place before that. The rule is the backend's
 *  (`levels.split_fields`); this only hides a row that would do nothing. */
export function panelFields(
  fields: string[],
  derivedFrom: (string | null | undefined)[],
  groupedBy: (string[] | null | undefined)[],
): string[] {
  const keyed = new Set(derivedFrom.filter(Boolean) as string[])
  const named = new Set(groupedBy.flatMap(list => list ?? []))
  return fields.filter(name => !keyed.has(name) || named.has(name))
}

/** The keys "Arranged as" is asked for: below the figure's level, down to
 *  the first shown layer's mark level (`markLevel`; the keys below that are
 *  averaged, the ones at or above the figure's make figures). */
export function arrangedKeys(keys: string[], figureLevel: string | null | undefined, markLevel: string | null | undefined): string[] {
  if (!figureLevel) return []
  const from = figureLevel === WHOLE_DATASET ? 0 : keys.indexOf(figureLevel) + 1
  if (figureLevel !== WHOLE_DATASET && from === 0) return []
  const to = markLevel && keys.includes(markLevel) ? keys.indexOf(markLevel) + 1 : keys.length
  return keys.slice(from, Math.max(from, to))
}

/** One `[key, value]` step: a location the Data view opened Plot Studio ON. */
export type FigureStep = [string, string]

/** "The level the variable is selected at": the location's deepest key,
 *  or the whole dataset for no location. */
export function levelOf(at: FigureStep[]): string {
  return at.length > 0 ? at[at.length - 1][0] : WHOLE_DATASET
}

/** The opening spec for "Plot…" in the Data view
 *  (.claude/plan-data-view-plot-at-level.md): one figure per the selected
 *  level, unfiltered. Which figure it opens ON is `figureAtRequest`, sent with
 *  the first resolve. */
export function openedAtFigure<S extends PlotSpec>(spec: S, at: FigureStep[]): S {
  return setFigureLevel(spec, levelOf(at))
}

/** `plot_resolve`'s `figure_at`: null when there is no location to seek. */
export function figureAtRequest(at: FigureStep[] | null | undefined): Record<string, string> | null {
  return at && at.length > 0 ? Object.fromEntries(at) : null
}

// --- Layers ---------------------------------------------------------------------
// The wire vocabulary of `scistackplot.model.slots` (its owner). Which slots a
// KIND has is never decided here: the capability report's kind entries carry
// `slots` (`capability._add_slot_names`).

/** A layer of this kind draws a line across the panels, never marks. */
export const AXIS_LINE: PlotKind = 'axis_line'
/** A one-value layer's slot, and an x–y layer's y. */
export const VALUE_SLOT = 'value'
export const Y_SLOT = 'y'
export const X_SLOT = 'x'

export function layersOf(spec: PlotSpec | null | undefined): Layer[] {
  return spec?.layers ?? []
}

export function isAxisLine(layer: Layer): boolean {
  return layer.kind === AXIS_LINE
}

/** Whether a layer is part of the figure (the Layers list's checkbox;
 *  `scistackplot.model.slots.shown_layers`, the owner). Absent = shown. */
export function isShown(layer: Layer): boolean {
  return layer.visible !== false
}

/** Whether a layer has a variable to draw: its value / y slot is filled (a
 *  plot_ function's layer always counts: its unchosen inputs are its own
 *  report). `scistackplot.model.slots.is_filled`, the
 *  owner: a layer added from "+ Add layer" starts with every input empty and
 *  is not part of the figure until this is true. */
export function isFilled(layer: Layer): boolean {
  if (!layer.kind) return false
  if (layer.kind === 'custom') return true
  const slots = layer.slots ?? {}
  return Boolean(slots[Y_SLOT]?.variable || slots[VALUE_SLOT]?.variable)
}

/** `compiled.lead_layer`: the first SHOWN drawn layer (axis lines, hidden
 *  layers and layers with no variable yet never lead). The table follows its
 *  reduction settings. */
export function leadLayer(spec: PlotSpec | null | undefined): Layer | null {
  return layersOf(spec).find(l => isShown(l) && isFilled(l) && !isAxisLine(l)) ?? null
}

/** The name of a layer's value / y slot (`compiled.slot_of(layer, "y")`); a
 *  plot type's first data parameter. */
export function valueSlotName(layer: Layer): string | null {
  const names = Object.keys(layer.slots ?? {})
  if (names.includes(Y_SLOT)) return Y_SLOT
  if (names.includes(VALUE_SLOT)) return VALUE_SLOT
  return names.find(n => n !== X_SLOT) ?? null
}

/** The variable a layer draws (its value / y slot's), or ''. */
export function layerVariable(layer: Layer | null | undefined): string {
  if (!layer) return ''
  const slot = valueSlotName(layer)
  return (slot && layer.slots?.[slot]?.variable) || ''
}

/** `lead_variable`: what a one-variable caller names the plot by. */
export function leadVariable(spec: PlotSpec | null | undefined): string {
  return layerVariable(leadLayer(spec))
}

/** The kind the lead layer draws: what a figure-wide control (Summary, the
 *  kind's own options section) speaks for. */
export function leadKind(spec: PlotSpec | null | undefined): PlotKind | null {
  return leadLayer(spec)?.kind ?? null
}

/** Every variable any slot draws, in layer order, once each. */
export function plottedVariables(spec: PlotSpec | null | undefined): string[] {
  const out: string[] = []
  for (const layer of layersOf(spec)) {
    for (const slot of Object.values(layer.slots ?? {})) {
      if (slot.variable && !out.includes(slot.variable)) out.push(slot.variable)
    }
  }
  return out
}

/** The layers a plot draws (axis lines are not layers of marks). */
export function layerNames(spec: PlotSpec): string[] {
  return layersOf(spec).filter(l => !isAxisLine(l)).map(l => l.name)
}

/** `base`, or `base · label`, or `base (2)`, `base (3)`… — the first name no
 *  layer of `spec` has (the same style as `scistackplotdb.unique_plot_name`).
 *
 *  `label` is what tells this layer's variant apart from the other layers of
 *  its variable (`plot_layer_label` → `variants.distinguishing_label`, the
 *  backend owns the words): "FilteredEMG · low_hz=50" says what " (2)"
 *  does not. Composed once, at creation, so a later variant change never
 *  renames the layer. */
export function uniqueLayerName(spec: PlotSpec, base: string, label = ''): string {
  const taken = new Set(layersOf(spec).map(l => l.name))
  const wanted = base.trim() || 'Layer'
  if (!taken.has(wanted)) return wanted
  const labelled = label.trim() ? `${wanted} · ${label.trim()}` : ''
  if (labelled && !taken.has(labelled)) return labelled
  const match = /^(.*) \((\d+)\)$/.exec(wanted)
  const stem = match ? match[1] : wanted
  let n = 2
  while (taken.has(`${stem} (${n})`)) n += 1
  return `${stem} (${n})`
}

function mapLayer<S extends PlotSpec>(spec: S, name: string, edit: (layer: Layer) => Layer): S {
  return { ...spec, layers: layersOf(spec).map(l => (l.name === name ? edit(l) : l)) }
}

/** Append `layer` (e.g. the default layer `plot_describe` gives a variable),
 *  renamed if its name is taken. */
export function addLayer<S extends PlotSpec>(spec: S, layer: Layer, label = ''): S {
  const named = { ...layer, name: uniqueLayerName(spec, layer.name, label) }
  return { ...spec, layers: [...layersOf(spec), named] }
}

/** A NEW layer, its type chosen first ("+ Add layer", Stage 8 of
 *  plan-plot-per-layer-reduction): `variable` at `variant` in the type's
 *  value / y slot (`slots`, the backend's `capabilities.add_layer[].slots`).
 *  An x–y type borrows the lead's x when the lead has one ("another y against
 *  the same x"); otherwise its x is the user's to pick on the row. */
export function newLayer(
  lead: Layer | null | undefined,
  kind: PlotKind,
  slots: string[],
  variable: string,
  variant: Record<string, string>,
  name: string,
): Layer {
  const value = slots.includes(Y_SLOT) ? Y_SLOT : slots.includes(VALUE_SLOT) ? VALUE_SLOT
    : slots.find(n => n !== X_SLOT) ?? VALUE_SLOT
  const next: Record<string, Slot> = { [value]: { variable, variant } }
  const x = lead?.slots?.[X_SLOT]
  if (slots.includes(X_SLOT) && x) next[X_SLOT] = x
  return { name, kind, slots: next }
}

/** A NEW layer with every input empty ("+ Add layer", user 2026-12-10): it
 *  is in the list and its settings show at once; each input is a
 *  "+ Variable Variant" button until chosen. Named after its type until its
 *  value is chosen (`fillSlot`). */
export function emptyLayer(spec: PlotSpec, kind: PlotKind, typeLabel: string): Layer {
  return { name: uniqueLayerName(spec, typeLabel), kind, slots: {} }
}

/** The name a blank layer has until its variable names it. */
export const BLANK_LAYER_NAME = 'Layer'

/** A BLANK layer ("+ Add layer", levels-first plan Stage 2): no plot type
 *  and no variable. Choosing its variable gives it both a name and a type
 *  (`plot_layer_label` → `roles.default_layer_kind`, the backend's). */
export function blankLayer(spec: PlotSpec): Layer {
  return { name: uniqueLayerName(spec, BLANK_LAYER_NAME), slots: {} }
}

/** The columns one slot draws of a table-valued variable (`Slot.columns`;
 *  `reduce.layers.select_columns` owns what it means). Null, none, or every
 *  one of `all` = every column, and the field is dropped. */
export function setSlotColumns<S extends PlotSpec>(
  spec: S, layer: string, slot: string, columns: string[] | null, all: string[] = [],
): S {
  return mapLayer(spec, layer, l => {
    const current = l.slots?.[slot]
    if (!current) return l
    const next: Slot = { ...current }
    const every = !columns || columns.length === 0 || (all.length > 0 && all.every(c => columns.includes(c)))
    if (every) delete next.columns
    else next.columns = all.length > 0 ? all.filter(c => columns.includes(c)) : columns
    return { ...l, slots: { ...l.slots, [slot]: next } }
  })
}

/** One column ticked or unticked. The last ticked column stays ticked: a
 *  slot that draws no column draws nothing. */
export function toggleColumn(chosen: string[] | null | undefined, all: string[], column: string, on: boolean): string[] {
  const current = chosen && chosen.length > 0 ? chosen : all
  const next = on ? all.filter(c => c === column || current.includes(c)) : current.filter(c => c !== column)
  return next.length > 0 ? next : current
}

/** Whether `layer` still has the name `emptyLayer` gave it ("Line",
 *  "Line (2)"), so choosing the variable may rename the layer after it. */
function hasTypeName(layer: Layer, typeLabel: string): boolean {
  const stem = /^(.*) \(\d+\)$/.exec(layer.name)?.[1] ?? layer.name
  return Boolean(typeLabel) && stem === typeLabel
}

/** Fill one input of a layer: `variable` at `variant`. The layer's FIRST
 *  variable (its value / y) also names it, while it still has the name it
 *  was added with (`typeLabel`, its type's label): the legend reads
 *  "KneeAngle", not "Line". `label` is what tells it from another layer of
 *  the same variable (`uniqueLayerName`). */
export function fillSlot<S extends PlotSpec>(
  spec: S, layer: string, slot: string, variable: string, variant: Record<string, string>,
  typeLabel = '', label = '',
): S {
  const before = layersOf(spec).find(l => l.name === layer)
  if (!before) return spec
  // Another variant of the same variable keeps the columns chosen of it.
  const kept = before.slots?.[slot]?.variable === variable ? before.slots?.[slot]?.columns : undefined
  const next = setSlot(spec, layer, slot, kept ? { variable, variant, columns: kept } : { variable, variant })
  const after = layersOf(next).find(l => l.name === layer)!
  if (isFilled(before) || !isFilled(after) || !hasTypeName(before, typeLabel)) return next
  return renameLayer(next, layer, uniqueLayerName(next, variable, label))
}

/** Remove a layer. Another layer sharing its panel goes back on top of the
 *  first layer (no anchor); the last layer removed leaves an empty plot,
 *  which is valid. */
export function removeLayer<S extends PlotSpec>(spec: S, name: string): S {
  const layers = layersOf(spec)
    .filter(l => l.name !== name)
    .map(l => (l.panel === name ? withoutKey(l, 'panel') : l))
  return { ...spec, layers }
}

/** Show or hide a layer (its checkbox). Every other setting is kept; shown
 *  is the default and is dropped, as the backend's `to_dict` drops it. */
export function setLayerVisible<S extends PlotSpec>(spec: S, name: string, visible: boolean): S {
  return mapLayer(spec, name, l => (visible ? withoutKey(l, 'visible') : { ...l, visible: false }))
}

/** Move layer `name` to position `index` of the list (dragging its row).
 *  The list's order is the draw order: the first is drawn first, the last is
 *  on top (`scistackplot.render.base.draw_units`). Out of range or no such
 *  layer: unchanged. */
export function moveLayer<S extends PlotSpec>(spec: S, name: string, index: number): S {
  const layers = [...layersOf(spec)]
  const from = layers.findIndex(l => l.name === name)
  if (from < 0 || index < 0 || index >= layers.length || index === from) return spec
  const [moved] = layers.splice(from, 1)
  layers.splice(index, 0, moved)
  return { ...spec, layers }
}

/** A copy of layer `name`, placed right after it, with every setting and a
 *  new unique name: the quick way to compare two variants of one variable
 *  (duplicate, then change the copy's input). Its panel placement is kept
 *  (a layer in its own panel stays in its own, under its new name). */
export function duplicateLayer<S extends PlotSpec>(spec: S, name: string): { spec: S; name: string | null } {
  const layers = layersOf(spec)
  const at = layers.findIndex(l => l.name === name)
  if (at < 0) return { spec, name: null }
  const source = layers[at]
  const copyName = uniqueLayerName(spec, source.name)
  const copy: Layer = { ...source, name: copyName }
  if (source.panel === source.name) copy.panel = copyName
  const next = [...layers.slice(0, at + 1), copy, ...layers.slice(at + 1)]
  return { spec: { ...spec, layers: next }, name: copyName }
}

/** The row to select after `name` is removed: the one that takes its place
 *  in the list, else the one before it, else none. */
export function neighbourAfterRemoval(spec: PlotSpec | null | undefined, name: string): string | null {
  const names = layersOf(spec).map(l => l.name)
  const at = names.indexOf(name)
  if (at < 0) return null
  return names[at + 1] ?? names[at - 1] ?? null
}

/** Rename a layer, and every reference to it (another layer's panel, the
 *  colours keyed by `Layer`). A taken or empty name is refused (unchanged). */
export function renameLayer<S extends PlotSpec>(spec: S, from: string, to: string): S {
  const name = to.trim()
  if (!name || name === from || layersOf(spec).some(l => l.name === name)) return spec
  const layers = layersOf(spec).map(l => {
    const renamed = l.name === from ? { ...l, name } : l
    return renamed.panel === from ? { ...renamed, panel: name } : renamed
  })
  const byLayer = spec.colors?.Layer
  const colors = byLayer && from in byLayer
    ? { ...spec.colors, Layer: Object.fromEntries(Object.entries(byLayer).map(([k, v]) => [k === from ? name : k, v])) }
    : spec.colors
  return { ...spec, layers, ...(colors ? { colors } : {}) }
}

/** One slot's variable and variant. A new variable starts at its default
 *  variant (an empty `variant`: latest code, first level of every other axis). */
export function setSlot<S extends PlotSpec>(spec: S, layer: string, slot: string, value: Slot): S {
  return mapLayer(spec, layer, l => ({ ...l, slots: { ...(l.slots ?? {}), [slot]: value } }))
}

export function setSlotVariable<S extends PlotSpec>(spec: S, layer: string, slot: string, variable: string): S {
  return setSlot(spec, layer, slot, { variable })
}

export function setSlotVariant<S extends PlotSpec>(
  spec: S, layer: string, slot: string, variant: Record<string, string>,
): S {
  return mapLayer(spec, layer, l => {
    const current = l.slots?.[slot]
    if (!current) return l
    return { ...l, slots: { ...l.slots, [slot]: { ...current, variant } } }
  })
}

/** A new plot type for a layer, its slots re-keyed onto `slots` (the kind
 *  entry's `slots`, from the backend): the value / y variable moves to the
 *  new value / y slot, `x` stays only when the new kind has one, and a slot of
 *  the same name keeps its variable. A slot left unfilled is the user's to
 *  fill (the layer reports it until then). */
export function setLayerKind<S extends PlotSpec>(
  spec: S, layer: string, kind: PlotKind, slots: string[], custom?: Layer['custom'],
): S {
  return mapLayer(spec, layer, l => {
    const old = l.slots ?? {}
    const oldValue = valueSlotName(l)
    const nextValue = slots.includes(Y_SLOT) ? Y_SLOT : slots.includes(VALUE_SLOT) ? VALUE_SLOT
      : slots.find(n => n !== X_SLOT) ?? null
    const next: Record<string, Slot> = {}
    for (const name of slots) {
      if (name in old) next[name] = old[name]
      else if (name === nextValue && oldValue && old[oldValue]) next[name] = old[oldValue]
    }
    const edited: Layer = { ...l, kind, slots: next }
    if (kind === 'custom' && custom) edited.custom = custom
    else if (kind !== 'custom') delete edited.custom
    // An axis line's direction is that type's alone.
    if (kind !== AXIS_LINE) delete edited.axis
    return edited
  })
}

/** A layer's own setting (colour, weights, aggregate, its kind's options…). */
export function setLayerSetting<S extends PlotSpec, K extends keyof Layer>(
  spec: S, layer: string, field: K, value: Layer[K] | undefined,
): S {
  return mapLayer(spec, layer, l => (value === undefined ? withoutKey(l, field) : { ...l, [field]: value }))
}

/** The lead layer's setting: what a figure-wide control writes (the table
 *  follows the lead, `compiled.lead_notes`). */
export function setLeadSetting<S extends PlotSpec, K extends keyof Layer>(
  spec: S, field: K, value: Layer[K] | undefined,
): S {
  const lead = leadLayer(spec)
  return lead ? setLayerSetting(spec, lead.name, field, value) : spec
}

function withoutKey<T extends object, K extends keyof T>(obj: T, key: K): T {
  const next = { ...obj }
  delete next[key]
  return next
}

/** Individual / Summary is each layer's own (plan-plot-per-layer-reduction,
 *  Stage 1), set on its row (Stage 8). `layer` names one; without it every
 *  drawn layer is set (the step-by-step flow's one question).
 *  The mark follows the mode for a vector: a line per record, or a band. */
export function setSummary<S extends PlotSpec>(spec: S, summary: boolean, layer?: string): S {
  const layers = layersOf(spec).map(l => {
    if (isAxisLine(l) || (layer !== undefined && l.name !== layer)) return l
    const kind: Layer['kind'] = l.kind === 'line' && summary ? 'band' : l.kind === 'band' && !summary ? 'line' : l.kind
    const next: Layer = summary ? { ...l, kind, summary: true } : withoutKey({ ...l, kind }, 'summary')
    return next
  })
  return { ...spec, layers }
}

/** A layer's shade (`layer` one, else every drawn layer); "mono" is the
 *  default and is dropped, as the backend's `to_dict` drops it. */
export function setShade<S extends PlotSpec>(spec: S, shade: 'gradient' | 'mono', layer?: string): S {
  const layers = layersOf(spec).map(l => {
    if (isAxisLine(l) || (layer !== undefined && l.name !== layer)) return l
    return shade === 'mono' ? withoutKey(l, 'shade') : { ...l, shade }
  })
  return { ...spec, layers }
}

/** "Group by": the keys that split a layer's records into marks
 *  (`scistackplot.model.partition`, the owner of what a set means). The set
 *  replaces the older level and Summary switch, which are dropped so one
 *  field says it. */
export function setLayerGroupBy<S extends PlotSpec>(spec: S, name: string, keys: string[]): S {
  return mapLayer(spec, name, l => ({ ...withoutKey(withoutKey(l, 'level'), 'summary'), group_by: [...keys] }))
}

/** What the backend says about one function a layer may be drawn by
 *  (`capabilities.layers[].kinds[]`): the fields choosing it writes. */
export interface FunctionChoice {
  kind: string
  slots?: string[]
  function?: string
  /** Whether it summarises (a mean ± spread) rather than drawing its records. */
  summary?: boolean
  /** The level choosing it sets, when it summarises. */
  level?: string | null
}

/** Choose a layer's function (the Layer settings' Function select). The type,
 *  its slots, whether it summarises and the level that goes with it are ONE
 *  choice: the entry is the backend's, so nothing here decides what a
 *  function means. A drawing function keeps the layer's level. */
export function chooseLayerFunction<S extends PlotSpec>(spec: S, name: string, entry: FunctionChoice): S {
  const custom = entry.function ? { function: entry.function } : undefined
  const typed = setLayerKind(spec, name, entry.kind as PlotKind, entry.slots ?? [VALUE_SLOT], custom)
  return mapLayer(typed, name, l => {
    const next: Layer = entry.summary ? { ...l, summary: true } : withoutKey(l, 'summary')
    if (entry.summary && entry.level) next.level = entry.level
    return next
  })
}

/** The layer the Layer settings show: the selected one while it exists,
 *  else the first shown drawn layer, else the first layer, else none. */
export function selectedLayerName(spec: PlotSpec | null | undefined, selected: string | null): string | null {
  const layers = layersOf(spec)
  if (selected !== null && layers.some(l => l.name === selected)) return selected
  return leadLayer(spec)?.name ?? layers[0]?.name ?? null
}

/** Layer `name` shares `anchor`'s panel: null is the default, on top of the
 *  first drawn layer; `name` itself is a panel of its own
 *  (`panel_assignment.anchor_of`, decision D1 2026-12-10). */
export function setLayerPanel<S extends PlotSpec>(spec: S, name: string, anchor: string | null): S {
  return setLayerSetting(spec, name, 'panel', anchor === null ? undefined : anchor)
}

// --- Axis lines: layers of kind axis_line -----------------------------------

export function axisLines(spec: PlotSpec | null | undefined): Layer[] {
  return layersOf(spec).filter(isAxisLine)
}

export function addAxisLine<S extends PlotSpec>(spec: S, variable: string, axis: 'x' | 'y' = 'x'): S {
  if (axisLines(spec).some(l => l.slots?.[VALUE_SLOT]?.variable === variable)) return spec
  return addLayer(spec, { name: variable, kind: AXIS_LINE, axis, slots: { [VALUE_SLOT]: { variable } } })
}

export function setAxisLineAxis<S extends PlotSpec>(spec: S, name: string, axis: 'x' | 'y'): S {
  return setLayerSetting(spec, name, 'axis', axis)
}

/** An axis line drawn as shaded regions (`Layer.span`; what the two
 *  readings mean is `scistackplot.reduce.reference.spans_of`'s). Null =
 *  lines, and the key is dropped. */
export function setLayerSpan<S extends PlotSpec>(spec: S, name: string, span: 'mask' | 'pairs' | null): S {
  return setLayerSetting(spec, name, 'span', span ?? undefined)
}

/** "Colour by" on one layer (`Layer.colour_by`): a schema key's name, a
 *  grouping, or null for none (the key is then absent, as the backend
 *  writes it). */
export function setLayerColourBy<S extends PlotSpec>(
  spec: S, name: string, choice: Layer['colour_by'] | null
): S {
  return setLayerSetting(spec, name, 'colour_by', choice === null ? undefined : choice)
}

/** One line for the collapsed Figure group. Displays the spec only. */
export function figureSummary(spec: PlotSpec | null): string {
  if (!spec?.figure_level) return 'Per-key roles'
  const level = spec.figure_level === WHOLE_DATASET ? 'one figure' : `one figure per ${spec.figure_level}`
  const parts = [level, leadLayer(spec)?.summary ? 'summary' : 'individual']
  const refs = axisLines(spec).length
  if (refs) parts.push(`${refs} axis line${refs === 1 ? '' : 's'}`)
  return parts.join(' · ')
}

// --- Structure as shelves (Stage 10) ------------------------------------------

/** Where a key inside a categorical figure goes. */
export type Shelf = 'x' | 'panels' | 'average'

export const SHELF_LABELS: Record<Shelf, string> = { x: 'x', panels: 'Panels', average: 'Average over' }

/** The role a shelf writes: an explicit role wins over the plot level's. */
export const SHELF_ROLE: Record<Shelf, 'group' | 'facet' | 'collapse'> = {
  x: 'group',
  panels: 'facet',
  average: 'collapse',
}

/** The keys inside the figure on each shelf, as the BACKEND placed them
 *  (`mark_plan`: `panels`, `averaged`); the rest are on x. Never derived here. */
export function shelvesOf(
  inside: string[],
  mark: { panels: string[]; averaged: string[] } | undefined,
): Record<Shelf, string[]> {
  const panels = inside.filter(k => mark?.panels.includes(k))
  const average = inside.filter(k => mark?.averaged.includes(k))
  const x = inside.filter(k => !panels.includes(k) && !average.includes(k))
  return { x, panels, average }
}

/** The keys inside a figure at `level`, outermost first. */
export function insideKeys(schemaKeys: string[], level: string | null | undefined): string[] {
  if (!level) return []
  if (level === WHOLE_DATASET) return schemaKeys
  const at = schemaKeys.indexOf(level)
  return at < 0 ? [] : schemaKeys.slice(at + 1)
}

// --- Layer colours ------------------------------------------------------------

/** What Colour by's empty option reads. With no colour chosen the backend may
 *  still paint by a factor of its own (`Variant` with 2+ layers: one colour per
 *  layer); `colorable` (`layout.meta.colorable`) reports it, so say so rather
 *  than "Nothing". Never decided here. */
export function automaticColourLabel(
  color: string | null | undefined,
  colorable: { factor: string | null; role: string; name: string }[],
): string {
  if (color) return 'Nothing'
  const painted = colorable.find(entry => entry.role === 'colour' && entry.factor)
  return painted ? `Automatic: ${painted.name}` : 'Nothing'
}

/** The note under Colour by when a chosen key would override the layers'
 *  own colours (2+ layers share one colour channel). */
export function layerColourNote(color: string | null | undefined, layerCount: number): string | null {
  if (!color || layerCount < 2) return null
  return `Colouring by ${color} replaces each layer's own colour. Choose the automatic option to colour each layer, then set its hex in Appearance › Colours.`
}

/** What the key `name` is CALLED in the rail: the backend's text
 *  (`capabilities.key_labels`, from `LongTable.display_of`), so a joined
 *  column reads `SegmentedEMG.side` on every chip, row and option, and the
 *  name itself for every other key. THE one reader: a component that prints
 *  a key asks here. Identity (what is written to the spec, `data-key`) stays
 *  the raw name. */
export function keyLabel(
  capabilities: { key_labels?: Record<string, string> } | null | undefined,
  name: string,
): string {
  return capabilities?.key_labels?.[name] ?? name
}
