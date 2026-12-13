// Section 3 of the three-section rail (.claude/plan-plot-studio-three-section-rail.md):
// what belongs to the whole figure and to no one layer. "One figure per" is
// pinned above the Layers list (levels-first plan); here: what is inside
// each figure (the default mark level, how the keys in between are laid
// out, the key order), which rows it holds (Filters), then how the figure reads: axes and
// their limits, tick labels, colours, text sizes, titles and labels, size.
//
// The sections are the ones the Appearance group always had, mounted here
// without their own header (moves only: every field they write is unchanged).
import type { PlotStudioState } from './usePlotStudio'
import { Group } from '../Studio/RailGroup'
import { AppearanceGroup, DataGroup, FigurePanelsSection, FiltersSection, SchemaKeysSection, StructureGroup, StatisticsGroup } from './PlotStudioRail'
import { ColourByKeySection, GroupingOrderSection } from './FigureGroup'
import { WHOLE_DATASET } from './layers'

export function FigureSettings({ s }: { s: PlotStudioState }) {
  const { spec, openGroups, toggleGroup, figWidth, figHeight } = s
  if (!spec) return null
  const level = spec.figure_level
  const per = !level ? 'roles set per key' : level === WHOLE_DATASET ? 'one figure' : `one figure per ${level}`
  return (
    <Group
      bare
      title="Figure"
      open={openGroups.figure}
      onToggle={() => toggleGroup('figure')}
      summary={`${per} · ${figWidth}×${figHeight}`}
    >
      {/* First, which records the figure holds: locations, then value
          filters and `where=`. Then how they are laid out. */}
      <SchemaKeysSection s={s} />
      <FiltersSection s={s} />
      <FigurePanelsSection s={s} />
      <GroupingOrderSection s={s} />
      <AppearanceGroup s={s} bare />
    </Group>
  )
}

/**
 * "Not yet redesigned" (rail plan, D4): what the three-section rail has not
 * taken in. Since 2026-12-13 that is Compare (Structure), Statistics, Time
 * zone, and the link to a wide variable's other half. Schema keys and
 * Filters moved to the Figure section, the panel Layout to Figure › Panels.
 *
 * For a plot WITH a figure level the Grouping section, the key-by-key roles
 * and "Colours by key" are not shown: "One figure per", each layer's Group
 * by and Colour by, and Figure › Panels and Grouping order replace them. They are
 * still shown where nothing replaces them: a plot saved before levels (no
 * figure level) keeps Grouping and the roles, and a CSV plot keeps "Colours
 * by key", because a layer's Colour by is not offered for a CSV yet.
 */
export function ParkedGroup({ s }: { s: PlotStudioState }) {
  const { spec, csvPath, capabilities, openGroups, toggleGroup, summarizing } = s
  return (
    <Group
      title="Not yet redesigned"
      open={openGroups.parked}
      onToggle={() => toggleGroup('parked')}
      summary="compare · statistics"
    >
      {csvPath && <ColourByKeySection s={s} />}
      <DataGroup s={s} bare layers={false} locations={false} filters={false} />
      <StructureGroup s={s} legacy={!spec?.figure_level} layout={false} />
      {(summarizing || capabilities?.sample_overlay || capabilities?.difference_bars?.available) && (
        <StatisticsGroup s={s} />
      )}
    </Group>
  )
}
