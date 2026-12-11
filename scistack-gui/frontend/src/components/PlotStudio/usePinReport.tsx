// PlotStudio state, part 4 of 8: what the canvas has to report about the pin.
import { useMemo } from 'react'
import { GridMeta, FigurePayload } from './plotStudioTypes'
import { type MarkWeightsMeta } from './markWeights'
import { type PanelOverrideMeta, overrideCount } from './panelOverrides'
import { type DifferenceMeta, highlightShapes } from './differenceBars'
import { type CompareMeta } from './compare'
import { type TemporalMeta } from './timeZone'
import { type BinsMeta, type PanelFitsMeta } from './continuousKinds'
import { type RugMeta } from './showSample'
import { PLOT_THEMES } from './plotTheme'
import { leadKind } from './layers'
import type { StudioCoreState } from './useStudioCore'
import type { StepByStepState } from './useStepByStep'
import type { CombinesState } from './useCombines'

/** PlotStudio: what the canvas has to report about the pin. Moved verbatim out of usePlotStudio (grug
 *  plotstudio_split); called in order by usePlotStudio. */
export function usePinReport(s: StudioCoreState & StepByStepState & CombinesState) {
  const {
    spec,
    capabilities,
    theme,
    figures,
    picking,
    hoverTick,
    pickedFigure,
  } = s

  // --- what the canvas has to report about the layers -----------------------
  // Off `capabilities.layers` (`layer_summary`), measured from the stack the
  // renderer drew, so the figure and the message about it cannot disagree.
  // The figure is empty AND the layers are why: every drawn layer has no rows.
  // With one layer drawn and another empty, the row's own note is the right
  // weight; replacing a real figure with an explanation would be worse.
  const emptyLayers = useMemo(() => {
    // Not the layers left out on purpose: a hidden one, or one added and its
    // variable not chosen yet (`slots.shown_layers`). They drew no records
    // because they were not asked to, and "choose another variant" is no remedy.
    const drawnLayers = (capabilities?.layers ?? [])
      .filter(l => !l.axis_line && l.visible !== false && l.filled !== false)
    return drawnLayers.length > 0 && drawnLayers.every(l => l.rows === 0) ? drawnLayers : []
  }, [capabilities])

  const summarizing = ['bar', 'hbar', 'band'].includes(leadKind(spec) ?? '')
  const faceted = Object.values(spec?.roles ?? {}).includes('facet')

  // The grid the backend actually built. Read back rather than recomputed: the
  // "set one, the other follows" arithmetic is grid_shape_for's, in
  // scistackplot, and a second copy of it here would be the thing that drifts.
  const gridMeta = (figures[0]?.figure?.layout?.meta ?? {}) as GridMeta
  // Which weight knob applies and what it resolves to (scistackplot.weights).
  const markWeights = (figures[0]?.figure?.layout?.meta as { mark_weights?: MarkWeightsMeta } | undefined)
    ?.mark_weights
  const effRows = Math.max(1, gridMeta.rows ?? 1)
  const effCols = Math.max(1, gridMeta.cols ?? 1)
  // One panel (nothing separates panels, or one level between the factors
  // that do): the backend lays out 1 x 1 whatever is pinned
  // (reduce.plan_layout), and the boxes say so instead of showing stale pins.
  const singlePanel = gridMeta.panels !== undefined && gridMeta.panels <= 1
  const layoutNotes = gridMeta.layout_notes ?? []
  // Every faceted panel, its drawn title and range, and its matched override
  // (render.base.panel_override_meta) — the Panels section lists these.
  const panelMeta = (figures[0]?.figure?.layout?.meta as
    | { panel_overrides?: PanelOverrideMeta }
    | undefined)?.panel_overrides
  const panelOverrideCount = overrideCount(spec?.panel_overrides)
  // What Statistics > Difference bars lists and what a click on the preview
  // picks from (scistackplot.diffbars.difference_meta).
  const diffMeta =
    (figures[0]?.figure?.layout?.meta as { difference_bars?: DifferenceMeta | null } | undefined)
      ?.difference_bars ?? null
  // What Structure > Compare says about the drawn figure: paired or not, and
  // what was dropped (scistackplot.compare.comparison_meta).
  const compareMeta =
    (figures[0]?.figure?.layout?.meta as { comparison?: CompareMeta | null } | undefined)
      ?.comparison ?? null
  // What Data > Time zone says about the drawn figure: its datetime axis and
  // notes (scistackplot.temporal.TemporalAxis); null for a number axis.
  const temporalMeta =
    (figures[0]?.figure?.layout?.meta as { temporal?: TemporalMeta | null } | undefined)
      ?.temporal ?? null
  // What Chart > Histogram / Regression say about the drawn figure: its bins
  // (bins.BinEdges) and fits (fits.PanelFit), never computed here.
  const binsMeta =
    (figures[0]?.figure?.layout?.meta as { bins?: BinsMeta | null } | undefined)?.bins ?? null
  // A histogram / KDE rug's shading scale (bins.rug_tables), never computed here.
  const rugMeta =
    (figures[0]?.figure?.layout?.meta as { rug?: RugMeta | null } | undefined)?.rug ?? null
  const fitsMeta =
    (figures[0]?.figure?.layout?.meta as { fits?: PanelFitsMeta[] | null } | undefined)?.fits ??
    null
  const figureDiffMeta = (figure: FigurePayload) =>
    (figure.figure?.layout?.meta as { difference_bars?: DifferenceMeta | null } | undefined)
      ?.difference_bars ?? null
  /** A figure's displayed layout, with the picking highlight added while
   *  "+ Add difference bar" is active: view-only, never in the figure. */
  const withPickingBands = (figure: FigurePayload, layout: Record<string, unknown>) => {
    if (picking.phase === 'idle') return layout
    const hover = hoverTick && hoverTick.figure === figure.index ? hoverTick : null
    const picked =
      picking.phase === 'second' && pickedFigure === figure.index
        ? { panelIndex: picking.panelIndex, slot: picking.first.slot }
        : null
    const bands = highlightShapes(figureDiffMeta(figure), hover, picked, PLOT_THEMES[theme].accent)
    return bands.length
      ? { ...layout, shapes: [...((layout.shapes as unknown[] | undefined) ?? []), ...bands] }
      : layout
  }

  // Only factors that separate PANELS can separate y limits — a colour or
  // replicate factor lives inside one panel, so splitting on it would ask one
  // axis for two ranges. Offering only these is how the control cannot be put
  // into a state the backend has to refuse (it drops them with a warning).
  //
  // Read back off the figure, not derived from `spec.roles`: the backend
  // completes roles the spec never states (a schema key promoted to ITERATE
  // because a nested key iterates, a `Variable` facet by default), and a
  // panel factor with no checkbox was one the user could never scale apart.
  // `spec.roles` is only the fallback before the first figure arrives.
  const yScopeFactors = gridMeta.panel_factors ?? Object.entries(spec?.roles ?? {})
    .filter(([, role]) => role === 'iterate' || role === 'facet')
    .map(([name]) => name)
  const yScope = (spec?.y_axis?.scope ?? []).filter(n => yScopeFactors.includes(n))
  // The limits the backend actually applied, read back off the figure so the
  // number on screen and the number in the box cannot disagree.
  // On a log axis plotly's `range` is in log10 units (render.base.axis_range);
  // the box shows data units, as the backend computed them.
  const plotlyYRange = (
    figures[0]?.figure?.layout?.yaxis as { range?: [number, number]; type?: string } | undefined
  )
  const appliedYLimits: [number, number] | undefined =
    plotlyYRange?.range && plotlyYRange.type === 'log'
      ? [10 ** plotlyYRange.range[0], 10 ** plotlyYRange.range[1]]
      : plotlyYRange?.range

  return {
    emptyLayers,
    summarizing,
    faceted,
    gridMeta,
    markWeights,
    effRows,
    effCols,
    singlePanel,
    layoutNotes,
    panelMeta,
    panelOverrideCount,
    diffMeta,
    compareMeta,
    temporalMeta,
    binsMeta,
    rugMeta,
    fitsMeta,
    figureDiffMeta,
    withPickingBands,
    yScopeFactors,
    yScope,
    plotlyYRange,
    appliedYLimits,
  }
}

export type PinReportState = ReturnType<typeof usePinReport>
