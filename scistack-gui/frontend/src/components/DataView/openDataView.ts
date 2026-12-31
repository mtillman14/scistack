/**
 * Who asks for the data view, and with what filter (GitHub #28). The same
 * window-event pattern as `openDataPreview`: the header's Data button, a
 * variable's right-click and the left panel's variables all call
 * `openDataView`; App mounts the one popup. It is about Variables: a function
 * node and its chips open the Step view (StepViewContext).
 */

/**
 * The GUI entry points the data view replaces: 📋 Inventory, ✅ Coverage and
 * 🗂 View Schema Locations. Hidden, not deleted (Chesterton's fence); the
 * scidb code and CLI are unchanged. Expected locations has its own switch,
 * `SHOW_EXPECTED_LOCATIONS` (expectationTypes.ts).
 */
export const SHOW_LEGACY_DATA_ENTRIES = false

export interface DataViewRequest {
  /** Columns to show (pipeline order is the backend's); null = every variable. */
  variables?: string[] | null
  /** Show only rows where a column has one of these states. */
  states?: string[]
  /** The step the Step view was showing, for the title. */
  functionName?: string | null
  /** Every location, not only the asking tab's "Within: …". */
  everything?: boolean
  /** Open "Clean up outdated…" straight away. */
  cleanup?: boolean
  /** Show one variant of the one variable shown: a variant card's
   *  `selection` (the run report's outputs pass the run's). Absent = the
   *  current variant (scidb `data_view._variant_choice`); `{}` = all pooled. */
  variant?: Record<string, unknown>
}

export const OPEN_DATA_VIEW_EVENT = 'scistack:open-data-view'

export function openDataView(req: DataViewRequest = {}): void {
  console.info('[DataView] open', req)
  window.dispatchEvent(new CustomEvent(OPEN_DATA_VIEW_EVENT, { detail: req }))
}

/**
 * "Plot…" on a data view cell: Plot Studio at the level the variable is
 * selected at, opened ON that location (dataView.ts `plotAtCell`). The data
 * view is mounted by App, the plot funnel lives in PipelineDAG (`openPlot`),
 * so it crosses as a window event, like a where= check.
 */
export interface PlotAtRequest {
  variable: string
  /** The location, outermost first; [] = the whole dataset. */
  figureAt: [string, string][]
}

export const OPEN_PLOT_AT_EVENT = 'scistack:open-plot-at'

export function openPlotAt(req: PlotAtRequest): void {
  console.info('[DataView] plot at', req)
  window.dispatchEvent(new CustomEvent(OPEN_PLOT_AT_EVENT, { detail: req }))
}

export interface TryRequest {
  nodeId: string
  functionName: string
  outputs: string[]
}

export const OPEN_TRY_EVENT = 'scistack:open-try'

/** "🧪 Try on…" from a function node's right-click. */
export function openTry(req: TryRequest): void {
  console.info('[Try] open', req)
  window.dispatchEvent(new CustomEvent(OPEN_TRY_EVENT, { detail: req }))
}
