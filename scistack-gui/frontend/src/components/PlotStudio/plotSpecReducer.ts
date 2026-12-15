/**
 * The spec edits of Plot Studio as one pure reducer (design review 07 G7).
 *
 * Plot Studio keeps the figure's spec in one undoable state
 * (`useHistoryState`); each control used to edit it with its own inline
 * `setSpec(prev => ...)` updater, spread through a 7,000-line component. The
 * edits that are plain field changes live here instead, as typed actions
 * grouped by the rail group whose controls send them
 * (`sidebarGroups.ts`): Data, Figure, Chart, Structure, Statistics, Appearance.
 * `PlotStudio` dispatches them through `setSpec(prev => plotSpecReducer(prev,
 * action))`, so every action is still one undo step.
 *
 * A LAYER's setting (its summary, sample, kind options, Compare) names the
 * layer it edits (`layer`); without one it edits the lead layer, the one the
 * table's reduction follows (`compiled.lead_notes`).
 *
 * No React and no DOM, so `npm test` runs it (`plotSpecReducer.test.ts`).
 * Edits that need component state (a backend report, a picked location, the
 * schema keys) stay in the component for now.
 */

import { kindForXMeasure, type HistogramOptions, type KdeOptions, type RegressionOptions } from './continuousKinds.js'
import type { Comparison } from './compare.js'
import type { DifferenceBar } from './differenceBars.js'
import { setStatMarks, toggleHiddenBracket, type StatMarks } from './statMarks.js'
import type { PanelOverride, YTitles } from './panelOverrides.js'
import { joinSetting, sampleColorSetting, toggleShowSample, type JoinChoice } from './showSample.js'
import type { SpecAliases } from './aliasEdit.js'
import type { SpecColors } from './colorEdit.js'
import { applyBoardPatch, type BoardPatch } from './keyBoardCore.js'
import { followingProjectKeys, withKeptLevels, withKeptOutcome, withKeyUsed, withLayerKeptOutcome, withoutKeyUsed, type Outcome, type ProjectKey } from './projectKeys.js'
import {
  X_SLOT,
  Y_SLOT,
  VALUE_SLOT,
  addAxisLine,
  addLayer,
  chooseLayerFunction,
  duplicateLayer,
  moveLayer,
  setLayerVisible,
  setKeyOrder,
  setSlotColumns,
  type FunctionChoice,
  layersOf,
  leadLayer,
  removeLayer,
  renameLayer,
  setAxisLineAxis,
  setLayerSpan,
  setLayerColourBy,
  setLayerKind,
  setLayerPanel,
  setLayerSetting,
  setShade,
  setSlotVariable,
  fillSlot,
  setSlotVariant,
  setSummary,
  valueSlotName,
  figuresFollowingKey,
  layersFollowingKey,
} from './layers.js'

import type {
  Aggregation,
  CategoricalOptions,
  FactorVariable,
  FacetOptions,
  Layer,
  MatchOp,
  Matcher,
  PlotKind,
  PlotSpec,
  Statistic,
  StyleOptions,
  YAxis,
} from '../../generated/api-types.js'

// The spec's types are GENERATED from the backend's wire models
// (scistack_gui.api.spec_wire, the shape of PlotSpec.to_dict()).
export type { FacetOptions, MatchOp, Matcher, YAxis }

/** The `StyleOptions` fields this reducer's Appearance actions edit. The
 *  tick settings are null for "fitted" (scistackplot.fit_labels) and a
 *  value for "fixed". */
export type StylePatch = Partial<
  Pick<
    StyleOptions,
    'width' | 'height' | 'tick_rotation' | 'tick_every' | 'hide_legend_ticks' | 'not_plotted_note' | 'y_titles' | 'legend' | 'legend_panel'
  >
>

/** The spec this reducer edits: the generated `PlotSpec`. */
export type PlotSpecFields = PlotSpec

/** The layer a layer setting edits; absent = the lead layer. */
type OnLayer = { layer?: string }

/** One spec edit. Grouped by the rail group that sends it. */
export type PlotSpecAction =
  // Data: layers (layers.ts)
  | { type: 'addLayer'; layer: Layer }
  | { type: 'removeLayer'; name: string }
  | { type: 'setLayerVisible'; layer: string; visible: boolean }
  | { type: 'moveLayer'; layer: string; index: number }
  | { type: 'duplicateLayer'; layer: string }
  | { type: 'renameLayer'; from: string; to: string }
  | { type: 'setLayerKind'; layer: string; kind: PlotKind; slots: string[]; custom?: Layer['custom'] }
  | { type: 'setSlotVariable'; layer: string; slot: string; variable: string }
  /** An input chosen on the canvas: variable and variant at once
   *  (`layers.fillSlot`: a layer's first variable also names it). */
  | { type: 'fillSlot'; layer: string; slot: string; variable: string; variant: Record<string, string>; typeLabel?: string }
  /** "+ Add layer": a blank layer, already named (`layers.blankLayer`). */
  | { type: 'addBlankLayer'; layer: Layer }
  | { type: 'setSlotVariant'; layer: string; slot: string; variant: Record<string, string> }
  | { type: 'setLayerColour'; layer: string; colour: string | null }
  /** A key moved on the key board: the backend's patch for that move
   *  (`capabilities.board.moves[].patch`), applied verbatim. */
  | { type: 'applyBoardMove'; patch: BoardPatch }
  | { type: 'setLayerFunction'; layer: string; entry: FunctionChoice }
  | { type: 'setLayerStyle'; layer: string; field: 'alpha' | 'line_weight' | 'marker_size'; value: number | null }
  | ({ type: 'setXMeasure'; name: string | null } & OnLayer)
  | { type: 'setTimeZone'; mode: string }
  // Figure (layers.ts)
  // Levels first (layers.ts)
  | { type: 'setKeyOrder'; order: string[]; dataset: string[] }
  /** The figures' keys in a new order (the key board's Figures row): the
   *  same set, so what a figure IS does not change; the level is written as
   *  the backend lowers the set (its last key). */
  | { type: 'setFigureOrder'; order: string[] }
  | { type: 'setSlotColumns'; layer: string; slot: string; columns: string[] | null; all?: string[] }
  /** The project's derived key `name` used by this plot (out of the key
   *  board's "Not used" row; `projectKeys.ts`). Taking one out that is on
   *  the board is the backend's patch (`applyBoardMove`, `board.unuse`). */
  | { type: 'useDerivedKey'; name: string; project?: ProjectKey[] }
  /** A used key the board does not show (deleted, or not this data's) let go. */
  | { type: 'dropDerivedKey'; name: string }
  /** Plot only the rows of one outcome of a where key (null: all). */
  | { type: 'keepWhereOutcome'; key: ProjectKey; outcome: Outcome | null }
  /** Which LEVELS of a derived key the figure plots (null: all): an
   *  ordinary filter on the key. `all` is the key's levels in the data. */
  | { type: 'keepKeyLevels'; key: string; levels: string[] | null; all: string[] }
  /** The same for ONE layer's rows (`Layer.where`). */
  | { type: 'keepLayerWhereOutcome'; layer: string; key: ProjectKey; outcome: Outcome | null }
  /** The project's keys changed (the Derived keys window saved). */
  | { type: 'followProjectKeys'; keys: ProjectKey[] }
  | { type: 'setSummary'; summary: boolean; layer?: string }
  | { type: 'setShade'; shade: 'gradient' | 'mono'; layer?: string }
  | { type: 'setLayerPanel'; layer: string; anchor: string | null }
  | { type: 'addAxisLine'; variable: string; axis?: 'x' | 'y' }
  | { type: 'setAxisLineAxis'; layer: string; axis: 'x' | 'y' }
  | { type: 'setLayerSpan'; layer: string; span: 'mask' | 'pairs' | null }
  | { type: 'setLayerColourBy'; layer: string; choice: Layer['colour_by'] | null }
  // Chart
  | ({ type: 'setCategorical'; patch: CategoricalOptions } & OnLayer)
  | ({ type: 'setBarStack'; stack: boolean } & OnLayer)
  | ({ type: 'setHistogram'; patch: HistogramOptions } & OnLayer)
  | ({ type: 'setKde'; patch: KdeOptions } & OnLayer)
  | ({ type: 'setRegression'; patch: RegressionOptions } & OnLayer)
  // Structure
  | { type: 'setColor'; factor: string | null }
  | { type: 'setFacet'; patch: Partial<FacetOptions> }
  | ({ type: 'setComparison'; comparison: Comparison | null | undefined } & OnLayer)
  // Statistics
  | ({ type: 'setCellStatistic'; statistic: Statistic } & OnLayer)
  | ({ type: 'setAggregate'; patch: Aggregation } & OnLayer)
  | ({ type: 'setShowSample'; name: string; on: boolean } & OnLayer)
  | ({ type: 'setJoinSample'; choice: JoinChoice } & OnLayer)
  | ({ type: 'setSampleColor'; choice: string } & OnLayer)
  | ({ type: 'setSampleInLegend'; on: boolean } & OnLayer)
  | { type: 'setDifferenceBars'; bars: DifferenceBar[] }
  | { type: 'setStatMarks'; patch: Partial<StatMarks> }
  | { type: 'toggleHiddenBracket'; id: string }
  // Appearance
  | { type: 'setShowMissingLevels'; on: boolean }
  | { type: 'setNotPlottedNote'; on: boolean }
  | { type: 'setYAxis'; patch: Partial<YAxis> }
  | { type: 'setStyle'; patch: StylePatch }
  | { type: 'setPanelOverrides'; overrides: PanelOverride[] }
  | { type: 'setAliases'; aliases: SpecAliases }
  | { type: 'setColors'; colors: SpecColors }

/** `edit` applied to the named layer, or the lead layer; unchanged when
 *  there is none (an empty plot). */
function onLayer<S extends PlotSpecFields>(spec: S, name: string | undefined, edit: (layer: Layer) => Layer): S {
  const target = name ?? leadLayer(spec)?.name
  if (!target) return spec
  return { ...spec, layers: layersOf(spec).map(l => (l.name === target ? edit(l) : l)) }
}

/** A layer with its x slot set (or cleared): the kind follows
 *  (`kindForXMeasure`), the y variable keeps its slot object (variant and
 *  all) under the x–y name `y`, or `value` without an x. */
function withX(layer: Layer, x: string | null): Layer {
  const kind = kindForXMeasure(layer.kind ?? undefined, x)
  const valueName = valueSlotName(layer)
  const y = valueName ? layer.slots?.[valueName] : undefined
  const slots: Record<string, NonNullable<Layer['slots']>[string]> = {}
  if (y) slots[x ? Y_SLOT : VALUE_SLOT] = y
  if (x) slots[X_SLOT] = layer.slots?.[X_SLOT]?.variable === x ? layer.slots[X_SLOT] : { variable: x }
  return { ...layer, kind, slots }
}

/** The spec after `action`; `null` (no spec loaded yet) stays `null`. */
export function plotSpecReducer<S extends PlotSpecFields>(spec: S | null, action: PlotSpecAction): S | null {
  if (!spec) return spec
  switch (action.type) {
    case 'addLayer':
      return addLayer(spec, action.layer)
    case 'removeLayer':
      return removeLayer(spec, action.name)
    case 'setLayerVisible':
      return setLayerVisible(spec, action.layer, action.visible)
    case 'moveLayer':
      return moveLayer(spec, action.layer, action.index)
    case 'duplicateLayer':
      return duplicateLayer(spec, action.layer).spec
    case 'renameLayer':
      return renameLayer(spec, action.from, action.to)
    case 'setLayerKind':
      return setLayerKind(spec, action.layer, action.kind, action.slots, action.custom)
    case 'setSlotVariable':
      return setSlotVariable(spec, action.layer, action.slot, action.variable)
    case 'fillSlot':
      return fillSlot(spec, action.layer, action.slot, action.variable, action.variant, action.typeLabel)
    case 'setSlotVariant':
      return setSlotVariant(spec, action.layer, action.slot, action.variant)
    case 'setLayerColour':
      return setLayerSetting(spec, action.layer, 'colour', action.colour ?? undefined)
    case 'applyBoardMove':
      return applyBoardPatch(spec, action.patch)
    case 'setLayerFunction':
      return chooseLayerFunction(spec, action.layer, action.entry)
    case 'setLayerStyle':
      return setLayerSetting(spec, action.layer, action.field, action.value ?? undefined)
    case 'setXMeasure':
      // With an x variable only the x–y kinds draw, so the kind follows
      // (continuousKinds.kindForXMeasure).
      return onLayer(spec, action.layer, l => (l.kind ? withX(l, action.name) : l))
    case 'setTimeZone':
      return { ...spec, time_zone: action.mode }
    case 'setFigureOrder':
      return action.order.length === 0 ? spec : { ...spec, figure_by: action.order, figure_level: action.order[action.order.length - 1] }
    case 'setKeyOrder':
      return setKeyOrder(spec, action.order, action.dataset)
    case 'useDerivedKey':
      return withKeyUsed(spec, action.name, action.project)
    case 'dropDerivedKey': {
      // Everything that named it lets go: its filters (`withoutKeyUsed`),
      // the figures, the order, each layer's Group by and Colour by.
      const next = { ...withoutKeyUsed(spec, action.name), ...figuresFollowingKey(spec, action.name, null) }
      if (next.key_order) next.key_order = next.key_order.filter(key => key !== action.name)
      if (next.layers) next.layers = layersFollowingKey(next.layers, action.name, null)
      return next
    }
    case 'keepWhereOutcome':
      return withKeptOutcome(spec, action.key, action.outcome)
    case 'keepKeyLevels':
      return withKeptLevels(spec, action.key, action.levels, action.all)
    case 'keepLayerWhereOutcome':
      return withLayerKeptOutcome(spec, action.layer, action.key, action.outcome)
    case 'followProjectKeys':
      return followingProjectKeys(spec, action.keys)
    case 'setSlotColumns':
      return setSlotColumns(spec, action.layer, action.slot, action.columns, action.all)
    case 'addBlankLayer':
      return addLayer(spec, action.layer)
    case 'setSummary':
      return setSummary(spec, action.summary, action.layer)
    case 'setShade':
      return setShade(spec, action.shade, action.layer)
    case 'setLayerPanel':
      return setLayerPanel(spec, action.layer, action.anchor)
    case 'addAxisLine':
      return addAxisLine(spec, action.variable, action.axis)
    case 'setAxisLineAxis':
      return setAxisLineAxis(spec, action.layer, action.axis)
    case 'setLayerSpan':
      return setLayerSpan(spec, action.layer, action.span)
    case 'setLayerColourBy':
      return setLayerColourBy(spec, action.layer, action.choice)
    case 'setCategorical':
      return onLayer(spec, action.layer, l => ({ ...l, categorical: { ...(l.categorical ?? {}), ...action.patch } }))
    case 'setBarStack':
      return onLayer(spec, action.layer, l => ({ ...l, bar: { ...(l.bar ?? {}), stack: action.stack } }))
    case 'setHistogram':
      return onLayer(spec, action.layer, l => ({ ...l, histogram: { ...(l.histogram ?? {}), ...action.patch } }))
    case 'setKde':
      return onLayer(spec, action.layer, l => ({ ...l, kde: { ...(l.kde ?? {}), ...action.patch } }))
    case 'setRegression':
      return onLayer(spec, action.layer, l => ({ ...l, regression: { ...(l.regression ?? {}), ...action.patch } }))
    case 'setColor':
      return { ...spec, color: action.factor }
    case 'setFacet':
      return { ...spec, facet: { ...(spec.facet ?? {}), ...action.patch } }
    case 'setComparison':
      return onLayer(spec, action.layer, l => ({ ...l, comparison: action.comparison ?? null }))
    case 'setCellStatistic':
      return onLayer(spec, action.layer, l => ({ ...l, cell_statistic: action.statistic }))
    case 'setAggregate':
      return onLayer(spec, action.layer, l => ({
        ...l,
        aggregate: { statistic: 'mean', error: 'sd', ...(l.aggregate ?? {}), ...action.patch },
      }))
    case 'setShowSample':
      return onLayer(spec, action.layer, l => ({ ...l, show_sample: toggleShowSample(l.show_sample, action.name, action.on) }))
    case 'setJoinSample':
      return onLayer(spec, action.layer, l => ({ ...l, join_sample: joinSetting(action.choice) }))
    case 'setSampleColor':
      return onLayer(spec, action.layer, l => ({ ...l, sample_color: sampleColorSetting(action.choice) }))
    case 'setSampleInLegend':
      return onLayer(spec, action.layer, l => ({ ...l, sample_in_legend: action.on }))
    case 'setDifferenceBars':
      return { ...spec, difference_bars: action.bars }
    case 'setStatMarks':
      return { ...spec, stat_marks: setStatMarks(spec, action.patch).stat_marks }
    case 'toggleHiddenBracket':
      return { ...spec, stat_marks: toggleHiddenBracket(spec, action.id).stat_marks }
    case 'setShowMissingLevels':
      return { ...spec, show_missing_levels: action.on }
    case 'setNotPlottedNote': {
      // Absent = off: the flag is removed rather than stored as false.
      const style = { ...(spec.style ?? {}) }
      if (action.on) style.not_plotted_note = true
      else delete style.not_plotted_note
      return { ...spec, style }
    }
    case 'setYAxis':
      return { ...spec, y_axis: { ...(spec.y_axis ?? {}), ...action.patch } }
    case 'setStyle':
      return { ...spec, style: { ...(spec.style ?? {}), ...action.patch } }
    case 'setPanelOverrides':
      return { ...spec, panel_overrides: action.overrides }
    case 'setAliases':
      return { ...spec, aliases: action.aliases }
    case 'setColors':
      return { ...spec, colors: action.colors }
  }
}
