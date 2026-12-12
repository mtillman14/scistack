// Section 3 of the three-section rail (.claude/plan-plot-studio-three-section-rail.md):
// what belongs to the whole figure and to no one layer. "One figure per" is
// pinned above the Layers list (levels-first plan); here: what is inside
// each figure (the default mark level, how the keys in between are laid
// out, the key order), then how the figure reads: axes and
// their limits, tick labels, colours, text sizes, titles and labels, size.
//
// The sections are the ones the Appearance group always had, mounted here
// without their own header (moves only: every field they write is unchanged).
import type { PlotStudioState } from './usePlotStudio'
import { Group } from '../Studio/RailGroup'
import { AppearanceGroup, DataGroup, StructureGroup, StatisticsGroup } from './PlotStudioRail'
import { ColourByKeySection, InsideFigureSection } from './FigureGroup'
import { WHOLE_DATASET } from './layers'

export function FigureSettings({ s }: { s: PlotStudioState }) {
  const { spec, openGroups, toggleGroup, figWidth, figHeight } = s
  if (!spec) return null
  const level = spec.figure_level
  const per = !level ? 'roles set per key' : level === WHOLE_DATASET ? 'one figure' : `one figure per ${level}`
  return (
    <Group
      title="Figure"
      open={openGroups.figure}
      onToggle={() => toggleGroup('figure')}
      summary={`${per} · ${figWidth}×${figHeight}`}
    >
      <InsideFigureSection s={s} />
      <AppearanceGroup s={s} bare />
    </Group>
  )
}

/**
 * "Not yet redesigned" (rail plan, D4): the controls the three-section rail
 * has not taken in — which records are drawn (location, filters, time zone),
 * each key's role, grouping and combine, statistics, compare and difference
 * bars, and colour by key. They work exactly as before; they are closed by
 * default so the rail reads as Layers, Layer, Figure.
 */
export function ParkedGroup({ s }: { s: PlotStudioState }) {
  const { capabilities, openGroups, toggleGroup, summarizing } = s
  return (
    <Group
      title="Not yet redesigned"
      open={openGroups.parked}
      onToggle={() => toggleGroup('parked')}
      summary="filters · grouping · statistics · colour by key"
    >
      <ColourByKeySection s={s} />
      <DataGroup s={s} layers={false} />
      <StructureGroup s={s} />
      {(summarizing || capabilities?.sample_overlay || capabilities?.difference_bars?.available) && (
        <StatisticsGroup s={s} />
      )}
    </Group>
  )
}
