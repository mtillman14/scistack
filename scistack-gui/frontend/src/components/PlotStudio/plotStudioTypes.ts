// PlotStudio: the wire types and the small pure helpers over them.
// Moved verbatim out of PlotStudio.tsx (grug stage plotstudio_split,
// docs/claude/grugbrain-principles.md); PlotStudio.tsx is the consumer.
import type { PlotTypeSummary, SlotChoice } from './plotTypes'
import type { GroupByInfo } from './groupBy'
import type { BoardReport } from './keyBoardCore.js'
export type { GroupByInfo, GroupByOffer } from './groupBy'
import { type Role as PlotSpecRole, type FactorVariable as GeneratedFactorVariable, type Filter as GeneratedFilter, type PlotSpec } from '../../generated/api-types'
import { type KindTile } from './kindTiles'
import { type PlotInstance } from './plotInstance'
import { type SampleOverlay } from './showSample'
import { type CompareCapability } from './compare'
import { type TimeZoneCapability } from './timeZone'
import { type HistogramCapability, type RegressionCapability, type KdeCapability } from './continuousKinds'
import { type MatchOp } from './plotSpecReducer'
import { type PathStep } from './SchemaLocationPicker'
import { rolesAfterPick } from './locationSelection'
import { type AspectPreset } from './figureSize'
import { type CustomPreviewPayload } from './CustomFigure'
import { type OmissionReport, type NotPlottedTotal } from './notPlotted'

/** The dpi `plot_save` renders a raster at when the request names none
 *  (`api/plot.py` SaveRequest). Only the readout uses it; the save itself
 *  takes the backend's default. */
export const SAVE_DPI = 200

/** Four roles, two panes (docs/claude/grouping-and-collapse.md):
 *  `group` is the Grouping section's — an ordered list, innermost first, one
 *  entry optionally coloured — and the Factors dropdown offers the other
 *  three: Separate figures, Separate panels, Collapse. */
export type Role = PlotSpecRole

/** One entry of a factor's role dropdown, as the backend reports it.
 *
 *  There is deliberately no constant list here. The panel used to offer every
 *  role for every factor while `roles.validate` refused several of them, so
 *  picking one could produce an error instead of a plot. Both label and
 *  legality are answered by `capability.role_options`, which derives them by
 *  asking `validate` itself, so this component renders whatever it is given
 *  (CLAUDE.md NOTE 3). */
export interface RoleOption {
  role: Role
  label: string
  hint: string
  available: boolean
  /** validate's own message, naming the one-line fix. Null when available. */
  reason: string | null
}

/** The dropdown's contents when the backend has not reported any — which only
 *  happens before the first capability report lands. One entry, the role the
 *  spec already holds, so the control shows the truth instead of being empty.
 *  Never a guess at what else is legal: that is exactly the question this
 *  stage moved to the backend. */
export function fallbackRoles(current: Role | undefined): RoleOption[] {
  const role = current ?? 'iterate'
  return [{ role, label: role, hint: '', available: true, reason: null }]
}

export const KIND_LABELS: Record<string, string> = {
  scatter: 'Scatter',
  point: 'Points',
  connected: 'Points + line',
  strip: 'Strip (jittered)',
  spaghetti: 'Spaghetti (paired lines)',
  line: 'Line',
  axis_line: 'Axis line',
  box: 'Box',
  violin: 'Violin',
  bar: 'Bar + error',
  hbar: 'Horizontal bar + error',
  band: 'Mean ± spread',
  heatmap: 'Heatmap',
  histogram: 'Histogram',
  kde: 'Density (KDE)',
  regression: 'Regression (fit line)',
}

export interface FactorInfo {
  name: string
  display: string
  levels: (string | number)[]
  level_count: number
  is_variant: boolean
  /** Levels are the measure's own struct/dict fields, not a condition. */
  is_field: boolean
  /** A dataset schema key (subject, session, …) rather than a variant or a
   *  struct field. Reported by the backend so the panel never works it out by
   *  intersecting two lists. */
  is_schema_key?: boolean
  /** Levels surviving `spec.filters`, measured with the same function the
   *  figure uses. Absent on the pre-filter (`describe`) view. */
  selected?: (string | number)[]
  /** What this factor's dropdown offers, and what it refuses. */
  roles?: RoleOption[]
  /** Whether this factor may join the grouping — the Grouping section's
   *  question, reported apart from `roles` because `group` is not in that
   *  menu. */
  group_available?: boolean
  group_reason?: string | null
  /** How many schema keys pin one of this factor's values — 1 for `subject`
   *  and for a subject-level grouping column, 2 for `session`. A key derived from
   *  another sits just above its source (e.g. 0.5). Null for a variant axis, which is not a
   *  place in the hierarchy. The sort key for the grouping list; see `groups.ts`. */
  depth?: number | null
  /** On a derived key: the key (or the column-name factor) it is read from. */
  derived_from?: string | null
  /** On a COMPARISON key: the key its `derived_from` is compared with
   *  (`DerivedKey.compare_with`). It nests innermost, like a column-name key. */
  compared_with?: string | null
}

/** A variable joined in as a factor, or one column of it.
 *
 *  `column: null` is the single-data-column case (a per-subject Condition). A
 *  named column is how a wide sheet groups a figure: Demographics as a whole
 *  holds Age, Sex and InterventionGroup at once and so has no value to group
 *  by. The factor lands in the table under the COLUMN's own name, which is
 *  what `name` carries — roles, filters and y-scoping all key on that. */
export type FactorVariable = GeneratedFactorVariable

/** A variable that MAY group this figure — one entry per variable, never per
 *  column.
 *
 *  `kind` says which question comes next. A single-data-column variable
 *  ("categorical"/"numeric") is offerable as it stands and arrives with its
 *  ready-made `offer`. A wide sheet ("columns") needs `plot_grouping_columns`
 *  to say which of its columns qualify — asked when the user opens it, because
 *  answering for every wide variable on every panel open cost ~8 s on a real
 *  project (two EMG variables that offer nothing). */
export interface GroupableVariableInfo {
  variable: string
  kind: 'categorical' | 'numeric' | 'columns'
  label: string
  column_count: number
  offer?: GroupableInfo
  /** A column of the plotted variable itself — see `GroupingCandidate.own`. */
  own?: boolean
}

/** One offer in the Grouping section: a FactorVariable plus what it looks like. */
export interface GroupableInfo extends Omit<FactorVariable, 'column'> {
  /** The offer always names it: null is the variable itself. */
  column: string | null
  /** Qualified, for display: `Demographics.InterventionGroup`. */
  label: string
  /** The factor name it will occupy in the table. */
  name: string
  levels: string[]
  level_count: number
}

/** A row filter, applied before anything else is reduced (generated). */
export type Filter = GeneratedFilter

export interface TableInfo {
  factors: FactorInfo[]
  measures: { name: string; shape: string }[]
  row_count: number
}

/** One kind of the plot-type grid: a tile (`kindTiles.KindTile`, the one owner
 *  of the tile fields) plus what the grid shows about it. */
export interface KindInfo extends KindTile {
  reason: string | null
  /** A plot_ function's name, for its one entry (custom plot kinds). */
  label?: string
  /** A user plot type's function (`custom.plot_type_entries`); absent on a built-in. */
  function?: string
  /** A user plot type's summary: its section, description, options. */
  type?: PlotTypeSummary
  /** Whether picking this kind reduces a 1-D measure to one value per record
   *  first. The kind IS the request to collapse; there is no separate toggle. */
  collapses?: boolean
  /** The slots a layer of this kind has (`capability._add_slot_names`): the
   *  rail re-keys a layer onto them when its kind changes. */
  slots?: string[]
}

/** A kind as ONE layer may use it (`capability.layer_summary`). */
export interface LayerKindInfo extends KindInfo {
  available: boolean
  /** An x–y kind on a layer without an x slot: picking it asks for an x. */
  needs_x?: boolean
  /** Another kind on a layer with an x: picking it drops the x. */
  drops_x?: boolean
  /** Why this kind could not be drawn on top of the layer this one shares a
   *  panel with (`slots.scale_problem`), or null. */
  on_top?: string | null
  /** Whether it summarises (a mean ± spread): choosing it sets
   *  `Layer.summary` (`scistackplot.model.levels.summarises`). */
  summary?: boolean
  /** The level choosing it sets on the layer, when it summarises. */
  level?: string | null
}

/** One choice of "Call once per" (`levels.level_report`). */
export interface LayerLevelChoice {
  level: string
  available: boolean
  reason: string | null
  /** The keys a mark at this level averages over (`levels.averaged_keys`). */
  averages?: string[]
}

/** One level of "One figure per" / the figure's default "One mark per"
 *  (`capability.level_lists`): greyed with the backend's reason. */
export interface FigureLevelChoice {
  level: string
  available: boolean
  reason?: string | null
  /** A schema key, or a recorded variable joined in to group by. */
  kind?: 'key' | 'variable'
}

/** One row of the grouping order (`capability.level_lists` → `nesting`):
 *  a schema key, a grouping variable, or the layers themselves. */
export interface NestingRow {
  name: string
  kind: 'key' | 'variable' | 'layers'
}

/** What one mark of a plot type is called, for "One … per". */
export const MARK_WORDS: Record<string, string> = {
  line: 'line', band: 'line', bar: 'bar', hbar: 'bar', box: 'box', violin: 'violin',
  point: 'point', strip: 'point', scatter: 'point', connected: 'point', spaghetti: 'line',
  regression: 'point',
}

/** A type a NEW layer may take on top of the first layer
 *  (`capability.add_layer_kinds`; decision D1: refused with the reason). */
export interface AddLayerKind {
  kind: string
  /** The type's slots (`slots.slots_of`): an x–y type's are x and y. */
  slots: string[]
  /** The type's style settings (`slots.style_settings`): what a layer just
   *  added shows before its own report (`LayerInfo.style`) arrives. */
  style?: string[]
  available: boolean
  reason: string | null
}

/** One slot of a layer as loaded: its variable, the variant it states, the
 *  levels it resolved to ("latest" as the ordinal it was) and that in words. */
export interface LayerSlotInfo {
  variable: string
  variant: Record<string, string>
  resolved: Record<string, string>
  label: string
  /** The columns it draws of a table-valued variable (null: every one),
   *  and the ones there are to choose from (`plot_service.with_slot_columns`;
   *  empty for a single-column variable). */
  columns?: string[] | null
  all_columns?: string[]
}

/** One layer of the figure (`capability.layer_summary`, the one owner). */
export interface LayerInfo {
  name: string
  /** The plot type as the rail names it: `line` for a stored band under a
   *  figure level, null for a blank layer. */
  kind: string | null
  /** Levels first: the level the layer names itself (null: it uses the
   *  figure's), the one it would inherit, and what its marks average over. */
  averages?: string[]
  /** "Group by": the keys that split this layer's marks, the offers and the
   *  sentence (`model.levels.group_by_report`). Null without a plot level. */
  group_by?: GroupByInfo | null
  /** Its reduction group's position (`compiled.reduction_groups`; 0 = the
   *  lead's): layers of one group are reduced together, other groups apart
   *  and overlaid. Null for an axis line. */
  group: number | null
  axis_line: boolean
  /** False: added, its value input not chosen yet (`slots.is_filled`). */
  filled?: boolean
  lead: boolean
  slots: Record<string, LayerSlotInfo>
  /** Whether its rows are in the figure, how many, and every reason the
   *  loader gave (left out, locations not run at its variant). */
  drawn: boolean
  rows: number
  notes: string[]
  /** Always null since 2026-12-10 (a layer that reduces differently is
   *  reduced on its own); kept for the wire shape. */
  follows: string | null
  kinds: LayerKindInfo[]
  /** Whether its checkbox is ticked (`slots.shown_layers`). */
  visible?: boolean
  summary?: boolean
  /** "Call once per": the level in effect, and what may be chosen. Empty
   *  without a plot level or for a type with no level. */
  level?: string | null
  levels?: LayerLevelChoice[]
  /** Set when the layer's level is above the figure's: what is drawn, in
   *  one sentence the rail shows in a popup. */
  coarser_than_figure?: string | null
  /** The style settings this layer's type has, as `Layer` field names
   *  (`slots.STYLE_SETTINGS`); empty for a function of the user's. */
  style?: string[]
}

export interface SpanInfo {
  /** The function whose versions disagree, without the `Code:` prefix. */
  function: string
  /** Version -> how many rows of this variant it built. */
  versions: Record<string, number>
  /** Version -> the schema locations holding it, capped backend-side. */
  locations: Record<string, string[]>
  /** What a location string means, outermost first (`["subject","session"]`),
   *  so `01/pre` can be read without guessing. */
  schema_levels: string[]
  /** True when some version's location list was cut short. */
  truncated: boolean
}

/** One span as a sentence. Mirrors `scistackplot.variants.describe_span` — the
 *  backend log, this tag and the figure banner must not word the same span
 *  three different ways. */
export function describeSpan(span: SpanInfo): string {
  const parts = Object.entries(span.versions).map(([version, count]) => {
    const where = span.locations?.[version] ?? []
    if (where.length === 0) return `${version} (${count} row(s))`
    const listed = where.join(', ')
    return `${version} (${span.truncated ? `${listed}, …` : listed})`
  })
  return `${span.function}: ${parts.join('; ')}`
}

/** What the title badge says about the measure.
 *
 *  While a collapse is in effect it names BOTH — `1d → scalar (mean)` — because
 *  a violin of trial means and a violin of raw samples look identical, and a
 *  figure must never claim to be drawing the samples it summarized. */
export function shapeBadge(capabilities?: Capabilities | null): string | undefined {
  if (!capabilities) return undefined
  const collapse = capabilities.cell_collapse
  if (!collapse?.active) return capabilities.shape
  return `${capabilities.raw_shape ?? '1d'} → ${capabilities.shape} (${collapse.statistic})`
}

/** One choice in the "Save data" depth picker (`scistackplot.export.DataDepth`):
 *  the deepest key kept as a column (null = nothing collapsed, the rows as
 *  plotted), what is averaged away first, and the header the file will have. */
export interface DataDepth {
  key: string | null
  label: string
  averaged: string[]
  columns: string[]
  /** The header with one column per struct field, or null when this depth
   *  has no field factor to spread. */
  wide_columns: string[] | null
  /** What the file's header READS (compared value columns named after what
   *  they hold); shown instead of `columns` / `wide_columns`. */
  header?: string[]
  wide_header?: string[] | null
}

/** "Save data": the plot's long table as CSV — whether it can be written
 *  (scalar plots only), why not, and the depths, default first. Decided by
 *  `scistackplot.data_export_options`; the panel only displays it. */
export interface DataExport {
  available: boolean
  reason: string | null
  depths: DataDepth[]
  default: string | null
  chain: string[]
  sample: string[]
  pooled: boolean
  /** The struct field factor (`ColName`) the "one column per field"
   *  checkbox spreads; null when no depth keeps one (no checkbox). */
  field_factor: string | null
}

/** `capabilities.custom` (scistackplot.custom.custom_capabilities). */
export interface CustomCapabilities {
  function: string
  level: 'panel' | 'figure'
  layout_input: string
  layout_kind: string
  reason: string | null
  accepts_context: boolean
  inputs: { param: string; variable: string; shape: string; keys: string[]; as_table: boolean }[]
  constants: string[]
  notes?: string[]
  /** The type's summary (`CustomSignature.summary`): options, slots, section. */
  type?: PlotTypeSummary
  /** The option values the call passes (the ones set, read against today's function). */
  option_values?: Record<string, unknown>
  /** A stored option the function no longer takes, or no longer of its type. */
  option_notes?: string[]
  /** The slots after the first, with the variables each may hold. */
  slots?: SlotChoice[]
}

/** `describe_function`'s `plot_node`: the node Plot Studio opened on. */
export interface PlotNodeInfo {
  node_id: string
  function: string
  level: 'panel' | 'figure'
  inputs: Record<string, string>
  layout_input: string | null
  notes: string[]
}

export interface Capabilities {
  /** Set when a plot_ function draws the figure. */
  custom?: CustomCapabilities
  /** What the FIGURE is: `scalar` while a 1-D measure is being collapsed. The
   *  scalar-only controls key off this, and they apply to the collapsed value. */
  shape: string
  /** What the DATA is. Differs from `shape` only during a collapse. */
  raw_shape?: string
  /** Whether this 1-D measure's CELLS can be collapsed to one value each,
   *  whether they are being, and by which statistic. Not the collapse chain. */
  cell_collapse?: { applies: boolean; active: boolean; statistic: string }
  /** The collapse chain as the figure runs it: `order` deepest first, the
   *  last one the `sample` — what error bars, boxes and bands are drawn over
   *  — and whether the spec pools instead. */
  collapse?: { order: string[]; sample: string | null; pooled: boolean }
  /** "Show sample": the collapsed keys as checkboxes, what one point is, and
   *  the join decision — all decided by `roles`, displayed here. */
  sample_overlay?: SampleOverlay
  /** Whether this plot type can carry difference bars, and why not
   *  (`scistackplot.diffbars.unavailable`). */
  difference_bars?: {
    available: boolean
    reason: string | null
    /** `scistackplot.reduce.diffbars.STAT_PAIRS` / `STAT_LABELS`. */
    stat_pairs?: string[]
    stat_labels?: string[]
  }
  /** Compare to reference: the layers + levels it may name, the default,
   *  and the current comparison's state (`scistackplot.compare`). */
  comparison?: CompareCapability
  /** Data > Time zone: whether a datetime is in play, the mode, the zones the
   *  data holds (`scistackplot.temporal.time_zone_summary`). */
  time_zone?: TimeZoneCapability
  /** Chart > Histogram / Regression (capability.histogram_summary / regression_summary). */
  histogram?: HistogramCapability
  regression?: RegressionCapability
  /** Chart > Density curve (capability.kde_summary). */
  kde?: KdeCapability
  /** Chart > Categories: a text measure's mode, its categories and why it
   *  cannot be drawn (`capability.categorical_summary`). */
  categorical?: {
    applies: boolean
    mode?: string | null
    stat?: string
    level?: string | null
    level_applies?: boolean
    levels?: string[]
    problem?: string | null
  }
  /** Chart > Bars: stacking and what it turns off (`capability.bar_summary`). */
  bar?: { applies: boolean; stack: boolean; note: string | null }
  /** Data > X variable: the current x measure and whether it is a datetime. */
  x_measure?: { current: string | null; temporal: boolean }
  /** Whether any factor is collapsed, i.e. whether there is a sample. */
  has_sample: boolean
  /** "Save data (CSV)": availability and the depth picker's choices. */
  data_export?: DataExport
  /** "Export code" / "Add to pipeline": unavailable in a where= check, with why
   *  (`capability.py` `code_export`). */
  code_export?: { available: boolean; reason: string | null }
  default: string
  available: string[]
  kinds: KindInfo[]
  /** Factors of the RESOLVED table — the synthetic `Variant` factor included,
   *  and the columns its selections consumed excluded. The panel renders these
   *  rather than `describe.table.factors`, which is the pre-selection view. */
  factors?: FactorInfo[]
  grouping?: GroupingInfo
  /** For each of the project's derived keys: why it cannot mean anything
   *  for THIS plot (a per-muscle key beside joint angles), or null when it
   *  applies (`plot_service.project_key_relevance`). Follows the layers. */
  project_keys?: Record<string, string | null>
  /** One entry per layer, axis lines included (`capability.layer_summary`). */
  layers?: LayerInfo[]
  /** The types "+ Add layer" offers, each refused with its reason when it
   *  cannot go on top of the first layer (`capability.add_layer_kinds`). */
  add_layer?: AddLayerKind[]
  /** "One figure per": every level, the impossible ones with a reason. */
  figure_levels?: FigureLevelChoice[]
  /** The figure's default "One mark per": the levels inside a figure. */
  /** The schema keys in this plot's order (`PlotSpec.key_order` applied). */
  key_order?: string[]
  /** What a key is CALLED where that differs from its name: a joined column
   *  reads `Variable.column` (`LongTable.key_labels`, the backend's). Read
   *  through `keyLabel` in layers.ts, never built here. */
  key_labels?: Record<string, string>
  /** The rows of the rail's grouping order, outermost first. */
  nesting?: NestingRow[]
  /** Set on an empty spec (no variable plotted): the blank studio. */
  empty?: boolean
  /** How each layer draws under a plot level (`capability.mark_plan`); `text`
   *  is shown verbatim. Empty without a plot level. */
  marks?: MarkPlan[]
  /** Each row's panel and, for a refused share, why (`panel_report`). */
  panels?: { labels: Record<string, string>; conflicts: Record<string, string> }
  /** Figure > "One panel per": every key inside the figure and whether it
   *  is a panel each (`capability.panel_key_report`, the one list). */
  panel_keys?: { key: string; panel: boolean }[]
  /** The key board: every key's row, and what each move would draw and
   *  write (`scistackplot.model.board`, the one owner). */
  board?: BoardReport
  /** Axis lines, each with why it is not drawn, or null. */
  references?: { variable: string; axis: string; problem: string | null }[]
}

/** `scistackplot.model.capability.MarkPlan.to_dict()`. */
export interface MarkPlan {
  variable: string
  kind: string
  color: string | null
  shade: string | null
  panels: string[]
  averaged: string[]
  summary: boolean
  reference: boolean
  text: string
}

/** The Grouping section's data model: which factors get one mark per level
 *  combination, in what order, and how the current kind reads that list.
 *
 *  The list is innermost first. For a categorical-x kind the layers are
 *  nested ticks (the coloured one dodges, labelled by the legend); for a 1-D
 *  measure or an x-y plot they are series; for a spaghetti the first entry is
 *  the lines. The backend decides; this panel renders the answer. */
export interface GroupingInfo {
  available: boolean
  /** Why nothing may group (a 2-D measure). Null when it may. */
  reason: string | null
  /** The grouping layers, innermost first — membership and order already
   *  reconciled the same way the figure does it. */
  layers: string[]
  /** The layer labelled by the legend, or null. */
  color?: string | null
  /** How this kind reads the list: tick layers in drawing order, series ids. */
  ticks?: string[]
  series?: string[]
  /** Tick layers labelled below the axis (the coloured one is not), and the
   *  cap on them. */
  labelled_layers?: number
  max_labelled_layers: number
  /** What the list means for this kind, in the figure's own words. */
  hint?: string
  /** The role a grouping ticked right now would take (`roles.role_for_new_
   *  grouping`). Published per SPEC, not per grouping: the factor is not in
   *  the table yet, so the answer does not depend on which one — which is what
   *  keeps a checkbox from costing a round trip. */
  new_grouping_role?: Role
}


export const MATCH_OPS: { value: MatchOp; label: string }[] = [
  { value: 'starts_with', label: 'starts with' },
  { value: 'ends_with', label: 'ends with' },
  { value: 'contains', label: 'contains' },
  { value: 'not_contains', label: 'does not contain' },
  { value: 'equals', label: 'is exactly' },
  { value: 'regex', label: 'matches regex' },
]


/**
 * What the backend actually laid out, echoed back on every figure.
 *
 * The panel never computes a grid itself: `rows`/`cols` here are the EFFECTIVE
 * numbers (so setting one of them visibly fills in the other), and
 * `layout_notes` carries anything the layout had to do that the rules did not
 * ask for — a panel spilled out of a claimed cell, a grid grown to fit.
 */
export interface GridMeta {
  rows?: number
  cols?: number
  panels?: number
  layout_notes?: string[]
  /** The factors a y-limit scope may name, AS RESOLVED by the backend: the
   *  figure's ITERATE keys then its FACET factors, including a schema key
   *  promoted to ITERATE or a facet the table defaulted — neither of which
   *  `spec.roles` mentions. */
  panel_factors?: string[]
  y_scope?: string[]
  /** The plot's x levels this figure has no data for
   *  (ResolvedPlot.missing_x); the "Show missing levels" box appears only
   *  when this is non-empty. */
  missing_x?: string[]
  /** Which side of each panel the logical x / y axes are drawn on
   *  (scistackplot render.base.axis_sides): a horizontal bar puts x (the
   *  categories) at the left and y (the values) along the bottom. */
  axis_sides?: { x: AxisSide; y: AxisSide }
}

export type AxisSide = 'bottom' | 'left'

/** The figure's spec: `PlotSpec.to_dict()` (GENERATED from the backend's wire
 *  model, scistack_gui.api.spec_wire; each field is documented there). */
export type Spec = PlotSpec

/**
 * Show one schema location and nothing else.
 *
 * Module-level and pure because two callers need it and must not drift: the
 * picker inside this panel, and a location handed over from the canvas, which
 * is applied to the opening spec before the first resolve.
 *
 * Two things happen together, and the second is the one worth explaining.
 * Picking `subject=01` leaves `trial` unanswered, and a trial factor sitting on
 * AGGREGATE would collapse the very thing the user opened the picker to look at
 * — every trial's own values. So any schema key the selection does NOT name is
 * moved off AGGREGATE onto FREE (replicates), and one with no role at all gets
 * FREE too.
 *
 * Deliberately NOT a blanket reassignment: a key already on X, COLOR or FACET
 * is drawing its levels individually, which is what was asked for, and stamping
 * over a chosen x axis because a location was clicked would be astonishing.
 */
export function applyPickedLocation(spec: Spec, path: PathStep[], schemaKeys: string[]): Spec {
  return {
    ...spec,
    roles: rolesAfterPick(spec.roles, path, schemaKeys),
    // A picked row answers "which places", and says nothing about which
    // levels are omitted — so the standing rule survives the pick.
    location_filter: {
      keys: schemaKeys,
      include: [path],
      exclude_levels: spec.location_filter?.exclude_levels ?? {},
    },
  }
}

export interface DescribeResponse {
  /** Opened on an instance of a saved plot's generated function (plotInstance.ts). */
  plot_instance?: PlotInstance
  catalog: {
    measures: {
      name: string
      shape: string
      plottable: boolean
      columns?: string[]
      /** On a "Var (text)" entry: the variable whose text fields it holds. */
      text_of?: string
    }[]
  }
  variable: string | null
  eligible?: boolean
  reason?: string | null
  table?: TableInfo
  spec?: Spec
  capabilities?: Capabilities
  /** `scistackplot.model.design.design_paths`: the spec fields a test result depends on. */
  design_fields?: string[]
  /** Variables that can supply an x axis (joined). */
  joinable_with?: string[]
  /** Variables that can be plotted as another series (stacked) — same shape,
   *  same schema level. What the Variants rows' variable dropdown offers. */
  stackable_with?: string[]
  /** Why each OTHER variable is not offered, `{name: reason}`. The variant
   *  picker draws every variable node on the canvas, so one it cannot offer has
   *  to say why in place — an un-clickable node with no explanation is
   *  indistinguishable from a broken dialog. */
  stackable_refused?: Record<string, string>
  /** VARIABLES usable as a grouping — one recorded at or above this variable's
   *  level, so each row gets exactly one of its values. One entry per variable,
   *  never per column: `describe` no longer enumerates any wide table's
   *  columns, which is what made opening the panel cost seconds. */
  groupable_variables?: GroupableVariableInfo[]
  /** Why a column of an otherwise eligible variable is not offered,
   *  `{label: reason}`. A user can see the column in their spreadsheet, so its
   *  absence from the list has to be explained where they look for it. */
  groupable_refused?: Record<string, string>
  /** File types this matplotlib can write. Asked of the backend rather than
   *  listed here, so the dropdown and the save cannot disagree. */
  image_formats?: string[]
  /** Aspect-ratio presets for the figure size, in dropdown order. scistackplot
   *  owns the list (`figsize.ASPECT_PRESETS`); the panel only does the
   *  arithmetic (`figureSize.ts`). */
  figure_presets?: AspectPreset[]
  /** Set when Plot Studio opened on a plot_ node. */
  plot_node?: PlotNodeInfo
}

export interface FigurePayload {
  /** Position in the whole fan-out — not in `figures`, which holds one entry
   *  while the navigator is showing a single figure. */
  index: number
  key: Record<string, unknown>
  label: string
  /** The plotly figure; null when a plot_ function drew it (`custom_preview`). */
  figure: { data: unknown[]; layout: Record<string, unknown> } | null
  /** A plot_ function's figure: a PNG or its own plotly figure. */
  custom_preview?: CustomPreviewPayload
  row_count: number
  downsampled_from: number | null
  /** What this figure leaves out (scistackplot.omissions), for the popup. */
  omissions?: OmissionReport | null
}

/** What `plot_resolve` returns. The fan-out is described in full (labels,
 *  count) while only the selected figure carries a payload — a 1-D measure
 *  across thirty subjects is megabytes per figure. */
export interface ResolveResponse {
  ok: boolean
  error: string | null
  figures: FigurePayload[]
  figure_labels: string[]
  figure_count: number
  figure_index: number
  /** Notes about the FIGURE SET: schema keys promoted to ITERATE because a
   *  nested key iterates. Never silently — a user who asked for one figure per
   *  trial and got one per subject-and-trial would think it was broken. */
  notes: string[]
  /** Problems with the DATA (e.g. every value NaN), each shown once as a
   *  VS Code popup — `scistackplot.cell.all_nan_warning`. */
  data_warnings?: string[]
  /** The "Not plotted" button for the figures sent (omissions.combine). */
  not_plotted?: NotPlottedTotal
}

