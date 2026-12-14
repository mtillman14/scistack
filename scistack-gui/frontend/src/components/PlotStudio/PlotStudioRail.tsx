// The five groups of PlotStudio's controls rail, one component each, moved
// verbatim out of PlotStudio.tsx (grug stage plotstudio_split). Each reads
// what it needs from the one PlotStudioState (usePlotStudio).
import type { PlotStudioState } from './usePlotStudio'
import { Group, Section } from '../Studio/RailGroup'
import { dataSummary, chartSummary, paintedBy, structureSummary, statisticsSummary, appearanceSummary, textSizeColumns } from './sidebarGroups'
import { styles } from './plotStudioStyles'
import { LayerRows, LevelPicker, RangeFilter, groupingPlacement, GroupingList, GridSizeInput, RuleSlots, sampleNote, LimitInput, WeightInput, SizeInput, StepperInput } from './PlotStudioControls'
import { HistogramSection, KdeSection, RegressionSection } from './ContinuousSections'
import TimeZoneSection from './TimeZoneSection'
import { KIND_LABELS, Role, fallbackRoles } from './plotStudioTypes'
import { type Statistic, type ErrorBand } from '../../generated/api-types'
import { compareSummary } from './compare'
import CompareSection from './CompareSection'
import { barCount } from './differenceBars'
import { isLocked, isTicked, rugScaleNote, joinTooltip, joinChoice, type JoinChoice, sampleColorChoice, MARK_COLOR } from './showSample'
import DifferenceBarsSection from './DifferenceBarsSection'
import TestResultsSection from './TestResultsSection'
import { textTarget, fixedTickNote, basePlaceholder, baseTitle, textTargets, hasFixedSizes, textSizeRows, textSizeOf, rowTitle, placeholderFor, autoSummary, hasTextTables, proportionRows, formatPt, drawnLabel } from './textSizes'
import { formatLimit } from './timeZone'
import { offersPanels, type YTitles } from './panelOverrides'
import PanelsSection from './PanelsSection'
import { weightTitle } from './markWeights'
import { Fragment } from 'react'
import LabelsSection from './LabelsSection'
import InstanceBar from './InstanceBar'
import { type Labelable } from './aliasEdit'
import ColorsSection from './ColorsSection'
import FigureHooksSection from './FigureHooksSection'
import { NewFileForm, PlotTypePanel } from './PlotTypeControls'
import { withOption, withSlot } from './plotTypes'
import { type Colorable, drawnLayerColour, plotMarkColor } from './colorEdit'
import { leadKind, leadLayer, leadVariable } from './layers'
import { ShelvesSection, PanelKeys, offersPanelKeys } from './FigureGroup'
import { KeyComparisons } from './KeyComparisons'
import { ComparisonKeysEditor } from './ComparisonKeysEditor'

/** A rail group, or just its sections (`bare`) when another group of the
 *  three-section rail holds them (LayerSettings, FigureSettings). */
function MaybeGroup({ bare, children, ...group }: { bare?: boolean } & Parameters<typeof Group>[0]) {
  return bare ? <>{children}</> : <Group {...group}>{children}</Group>
}

/** The rail's Data group, moved verbatim out of PlotStudio's render. */
/** `layers`, `locations`, `filters`: off where another part of the rail
 *  holds that section (the full studio: the Layers list, and Figure ›
 *  Schema keys / Filters). What is left is the link to a wide variable's
 *  other half and Time zone. */
export function DataGroup({ s, bare, layers = true, locations = true, filters = true }: { s: PlotStudioState; bare?: boolean; layers?: boolean; locations?: boolean; filters?: boolean }) {
  const {
    csvPath,
    variable,
    setVariable,
    describe,
    spec,
    capabilities,
    setVariantEditor,
    setAddingVariant,
    openGroups,
    toggleGroup,
    title,
    setTimeZone,
    removeLayerRow,
    editLayerRow,
    setLayerRowKind,
    schemaKeys,
    locationSummary,
    layerRows,
    temporalMeta,
    dispatchSpec,
    startAddLayer,
    addAxisLineLayer,
    axisCandidates,
    addKinds,
  } = s
  const nameAt = (index: number) => layerRows[index]?.name
  return (
    <MaybeGroup
      bare={bare}
      title="Data"
      open={openGroups.data}
      onToggle={() => toggleGroup('data')}
      summary={dataSummary({
        variantCount: layerRows.length,
        locations: schemaKeys.length > 0 ? locationSummary : null,
        filterCount: (spec?.filters ?? []).length,
      })}
    >
      {(() => {
        // A wide variable with text AND other fields is two measures
        // (the catalog's `text_of`): one link to the other half, so no
        // field is out of reach from the panel.
        const measures = describe?.catalog?.measures ?? []
        const current = describe?.variable ?? variable
        const textHalf = measures.find(m => m.text_of === current)
        const numericHalf = measures.find(m => m.name === current)?.text_of
        const other = textHalf?.name ?? numericHalf
        if (!other || csvPath) return null
        return (
          <div style={styles.hint}>
            {textHalf
              ? `Its text fields (${(textHalf.columns ?? []).join(', ')}) are plotted as `
              : 'Its other fields are plotted as '}
            <button
              type="button"
              style={styles.linkButton}
              onClick={() => {
                console.info('[Plot Studio] switch_measure', current, '->', other)
                setVariable(other)
              }}
            >
              {other}
            </button>
          </div>
        )
      })()}
      {spec && layers && (
        <Section
          title="Layers"
          hint="Each layer is a plot type and the variable it draws, narrowed to one variant (latest code unless you choose). A new layer is drawn on top of the first; each sets its own Individual / Summary, panel and colour."
        >
          <LayerRows
            rows={layerRows}
            onRename={(index, name) => editLayerRow(index, { name })}
            onSetVariable={(index, variable) => editLayerRow(index, { variable })}
            onSetKind={setLayerRowKind}
            onSetX={(index, x) => {
              const row = layerRows[index]
              if (!row) return
              console.info('[Plot Studio] layer x', row.name, '->', x)
              dispatchSpec({ type: 'setXMeasure', name: x, layer: row.name })
            }}
            onEdit={index => setVariantEditor(index)}
            onRemove={removeLayerRow}
            onAdd={() => setAddingVariant(true)}
            addKinds={addKinds}
            axisCandidates={axisCandidates}
            onAddKind={startAddLayer}
            onAddAxisLine={addAxisLineLayer}
            panels={Boolean(spec.figure_level) && layerRows.length > 1}
            onSetSummary={(index, summary) => {
              const layer = nameAt(index)
              if (layer) dispatchSpec({ type: 'setSummary', summary, layer })
            }}
            onSetShade={(index, shade) => {
              const layer = nameAt(index)
              if (layer) dispatchSpec({ type: 'setShade', shade, layer })
            }}
            onSetPanel={(index, anchor) => {
              const layer = nameAt(index)
              if (layer) dispatchSpec({ type: 'setLayerPanel', layer, anchor })
            }}
            drawnColourOf={name =>
              drawnLayerColour(
                (s.figures[0]?.figure?.layout?.meta as { colorable?: Colorable[] } | undefined)?.colorable ?? [],
                name,
              )
            }
            onSetColour={(index, colour) => {
              const layer = nameAt(index)
              if (layer) dispatchSpec({ type: 'setLayerColour', layer, colour })
            }}
          />
        </Section>
      )}

      {locations && <SchemaKeysSection s={s} />}

      {filters && <FiltersSection s={s} />}

      {/* Only when a datetime is in play: where values holding several
          zones sit (`PlotSpec.time_zone`, scistackplot.temporal). */}
      {capabilities?.time_zone?.applies && (
        <Section
          title="Time zone"
          hint="Datetimes recorded in different zones (a subject in Berlin, another in New York) can be placed at each one's own local clock time, so times of day compare, or converted to one zone, so instants line up. Values with no zone are placed as recorded."
        >
          <TimeZoneSection
            mode={spec?.time_zone}
            capability={capabilities.time_zone}
            meta={temporalMeta}
            onChange={setTimeZone}
          />
        </Section>
      )}
    </MaybeGroup>
  )
}

/** The Schema keys section: which locations are plotted (the location
 *  picker; `PlotSpec.location_filter`). Like Filters, one component with two
 *  homes, never both in one rail: the Figure section of the full studio and
 *  the Data group of the design-only rail. */
export function SchemaKeysSection({ s }: { s: PlotStudioState }) {
  const { schemaKeys, locationSummary, setLocationPickerOpen } = s
  if (schemaKeys.length === 0) return null
  return (
    <Section
      title="Schema keys"
      hint="Which records to plot, and whether each location's data is sound. Omit a level everywhere (by key), or pick locations one by one. Everything is included until you say otherwise."
    >
      {/* One button, and nothing else. The flat per-key LevelPickers
          that used to live here are gone, not hidden: they could only
          express a Cartesian product, they said nothing about whether
          the data at a location was any good, and keeping them beside
          the picker would be two controls answering one question — the
          way the Variants/Factors duplication went wrong. */}
      <button
        type="button"
        style={styles.locationButton}
        onClick={() => setLocationPickerOpen(true)}
      >
        {locationSummary}
      </button>
    </Section>
  )
}

/** The Filters section: which rows are drawn. Value filters (a level picker
 *  per filterable factor, a range on a scalar measure) and the key
 *  comparisons (`KeyComparisons`). One component with two homes, never both
 *  in one rail: the Figure section of the full studio (`FigureSettings`),
 *  and the Data group of the design-only rail (StatStudio's). */
export function FiltersSection({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, otherFilterable, setLevelFilter, setRangeFilter } = s
  const lead = leadVariable(spec)
  return (
    <Section title="Filters" hint="Narrow what is drawn without changing what anything means.">
      {otherFilterable.map(factor => (
        <LevelPicker
          key={factor.name}
          factor={factor}
          onChange={levels => setLevelFilter(factor.name, levels)}
        />
      ))}
      {/* A range on a datetime measure would be typed as numbers of
          ms; not offered (plan-plot-datetimes). */}
      {spec && lead && capabilities?.shape === 'scalar' && !capabilities?.time_zone?.measure && (
        <RangeFilter
          measure={lead}
          filter={(spec.filters ?? []).find(f => f.column === lead)}
          onChange={(minimum, maximum) =>
            setRangeFilter(lead, minimum, maximum)
          }
        />
      )}
      {/* Rows where two keys compare (`key_matches`): MuscleSide =
          SegmentedEMG.side keeps each muscle on its own leg's cycles. */}
      <KeyComparisons s={s} />
      {/* A NAMED where=: a comparison key and which of its two outcomes is
          plotted (`ComparisonKeysEditor`, its one home). */}
      <ComparisonKeysEditor s={s} />
    </Section>
  )
}

/** The rail's Chart group, moved verbatim out of PlotStudio's render. */
export function ChartGroup({ s, bare }: { s: PlotStudioState; bare?: boolean }) {
  const {
    csvPath,
    describe,
    spec,
    capabilities,
    openGroups,
    toggleGroup,
    setInputAsTable,
    setCellStatistic,
    setCategorical,
    setBarStack,
    setHistogram,
    setKde,
    setRegression,
    binsMeta,
    fitsMeta,
    setSpec,
    capsSpecRef,
  } = s
  const custom = capabilities?.custom
  // A plot type made just now: select it, and re-ask for the grid so it is listed.
  const selectNewType = (fn: string) => {
    capsSpecRef.current = null
    setSpec(prev => (prev ? { ...prev, kind: 'custom', custom: { function: fn } } : prev))
  }
  return (
    <MaybeGroup
      bare={bare}
      title="Chart"
      open={openGroups.chart}
      onToggle={() => toggleGroup('chart')}
      summary={chartSummary({
        kindLabel: (k => (k ? KIND_LABELS[k] ?? k : null))(leadKind(spec)),
        perRecord: capabilities?.cell_collapse?.active ? leadLayer(spec)?.cell_statistic ?? 'mean' : null,
      })}
    >
      <Section title="Plot type" hint="Each layer's type is chosen on its row in Data → Layers (a new layer: + Add layer). Here: a new plot type of your own, and the chosen type's options.">
        {/* The tile grid that set the lead layer's type was removed in Stage 8
            of plan-plot-per-layer-reduction (NOTE 4: one control per concept,
            the row's type select). */}
        {!csvPath && <NewFileForm kind="plot_type" onCreated={selectNewType} />}
        {custom?.type && custom.level === 'panel' && (
          <PlotTypePanel
            type={custom.type}
            optionValues={leadLayer(spec)?.custom?.options ?? undefined}
            optionNotes={custom.option_notes}
            slots={custom.slots}
            reason={custom.reason}
            onOption={(name, value) => setSpec(prev => (prev ? withOption(prev, name, value) : prev))}
            onSlot={(param, variable) => setSpec(prev => (prev ? withSlot(prev, param, variable) : prev))}
          />
        )}
        {custom && custom.level === 'figure' && (() => {
          // A figure-level plot_ function draws this figure from its node's
          // wiring (it is not a plot type). What it is called with, and why
          // it cannot be drawn, come from scistackplot.custom.
          const all = custom.inputs.map(i => i.param)
          const notes = [...(describe?.plot_node?.notes ?? []), ...(custom.notes ?? [])]
          return (
            <div>
              <div style={styles.hint}>
                {`Returns a whole figure per call (no 'ax' parameter): separate panels are not available.`}
              </div>
              {custom.inputs.map(input => (
                <label key={input.param} style={styles.factorRow} title={`${input.variable} — ${input.shape}, keys ${input.keys.join(', ') || 'none'}`}>
                  <span style={styles.factorName}>{input.param} ← {input.variable}</span>
                  <input
                    type="checkbox"
                    checked={input.as_table}
                    onChange={e => setInputAsTable(input.param, e.target.checked, all)}
                  />
                  <span style={{ marginLeft: 4 }}>as table</span>
                </label>
              ))}
              {custom.reason && <div style={styles.customWarn}>{custom.reason}</div>}
              {[...new Set(notes)].map(note => (
                <div key={note} style={styles.hint}>{note}</div>
              ))}
            </div>
          )
        })()}
        {/* Shown only for a 1-D measure, because only there is there
            anything to reduce. No on/off switch beside it: the KIND says
            whether the vectors are drawn or summarized, so "collapse on,
            kind = line" is a state that cannot be expressed rather than one
            the panel has to adjudicate. */}
        {capabilities?.cell_collapse?.applies && (
          <>
            <label style={styles.factorRow}>
              <span style={styles.factorName}>Per-record value</span>
              <select
                value={leadLayer(spec)?.cell_statistic ?? 'mean'}
                onChange={e => setCellStatistic(e.target.value as Statistic)}
                style={styles.select}
              >
                <option value="mean">Mean</option>
                <option value="median">Median</option>
              </select>
            </label>
            <div style={styles.hint}>
              {capabilities.cell_collapse.active
                ? `Each vector is reduced to its ${
                    leadLayer(spec)?.cell_statistic ?? 'mean'
                  } — one value per record — and plotted like any scalar.`
                : 'Applies to scatter, strip, spaghetti, box, violin, bar, horizontal bar and histogram: each vector becomes one value per record.'}
            </div>
          </>
        )}
      </Section>
      {capabilities?.categorical?.applies && (
        <Section
          title="Categories"
          hint="This variable holds text. Count bars count its records per category; proportion bars average each unit's % (the last collapsed key is the unit). Collapse POOLS records for text — nothing is averaged before the %."
        >
          {capabilities.categorical.problem && (
            <div style={styles.note}>{capabilities.categorical.problem}</div>
          )}
          {capabilities.categorical.level_applies && (
            <label style={styles.factorRow}>
              <span style={styles.factorName}>Show</span>
              <select
                value={leadLayer(spec)?.categorical?.level ?? ''}
                onChange={e => setCategorical({ level: e.target.value || null })}
                style={styles.select}
              >
                <option value="">Every category</option>
                {(capabilities.categorical.levels ?? []).map(level => (
                  <option key={level} value={level}>Only {level}</option>
                ))}
              </select>
            </label>
          )}
        </Section>
      )}
      {capabilities?.bar?.applies && (
        <Section title="Bars" hint="Stack the coloured layer's bars on one tick instead of one tick each — with a text measure's % on colour, the 100% stacked bar.">
          <label style={styles.factorRow}>
            <input
              type="checkbox"
              checked={!!leadLayer(spec)?.bar?.stack}
              onChange={e => setBarStack(e.target.checked)}
              style={{ marginRight: 6 }}
            />
            <span>Stack the colour levels</span>
          </label>
          {capabilities.bar.note && <div style={styles.hint}>{capabilities.bar.note}</div>}
        </Section>
      )}
      {leadLayer(spec)?.kind === 'histogram' && (
        <Section
          title="Histogram"
          hint="The measure's values binned along x. Bins are shared by every panel of the figure. Percent and density are within each colour, so groups of different sizes compare by shape."
        >
          <HistogramSection
            options={leadLayer(spec)?.histogram ?? undefined}
            capability={capabilities?.histogram}
            meta={binsMeta}
            onChange={setHistogram}
          />
        </Section>
      )}
      {leadLayer(spec)?.kind === 'kde' && (
        <Section
          title="Density curve"
          hint="A smoothed histogram: a Gaussian kernel density estimate of the measure, one curve per colour, each with area 1 so groups of different sizes compare by shape. Finer than bins, but it smooths over gaps and spikes (a pile of zeros reads as a bump)."
        >
          <KdeSection options={leadLayer(spec)?.kde ?? undefined} capability={capabilities?.kde} onChange={setKde} />
        </Section>
      )}
      {leadLayer(spec)?.kind === 'regression' && (
        <Section
          title="Regression"
          hint="A least-squares line through each colour's points (or all of a panel's), with R², p (slope ≠ 0) and n on the plot."
        >
          <RegressionSection
            options={leadLayer(spec)?.regression ?? undefined}
            capability={capabilities?.regression}
            fits={fitsMeta}
            onChange={setRegression}
          />
        </Section>
      )}
    </MaybeGroup>
  )
}

/** The rail's Structure group, moved verbatim out of PlotStudio's render. */
/** The panel grid: N rows / N columns and what belongs in each row and
 *  column slot (`PlotSpec.facet`). One component, two homes, never both in
 *  one rail: Figure › Panels in the full studio, Structure › Layout in the
 *  design-only rail. */
export function PanelGridControls({ s }: { s: PlotStudioState }) {
  const { spec, setFacet, setRuleAt, effRows, effCols, singlePanel, layoutNotes } = s
  return (
    <div data-testid="panel-grid">
    <div style={styles.gridSizeRow}>
      <GridSizeInput
        label="N rows"
        value={spec?.facet?.n_rows ?? null}
        effective={effRows}
        locked={singlePanel}
        onChange={n => setFacet({ n_rows: n })}
      />
      <GridSizeInput
        label="N columns"
        value={spec?.facet?.n_cols ?? null}
        effective={effCols}
        locked={singlePanel}
        onChange={n => setFacet({ n_cols: n })}
      />
    </div>

    {singlePanel ? (
      <div style={styles.hint}>
        One panel, so the grid is 1 × 1. Rows, columns and slots you
        set apply again once there is more than one panel.
      </div>
    ) : (
      <>
        <RuleSlots
          title="Rows"
          count={effRows}
          rules={spec?.facet?.rows ?? []}
          onEdit={(i, patch) => setRuleAt('rows', i, patch)}
        />
        <RuleSlots
          title="Columns"
          count={effCols}
          rules={spec?.facet?.cols ?? []}
          onEdit={(i, patch) => setRuleAt('cols', i, patch)}
        />
      </>
    )}

    {/* Never let the layout quietly disobey a rule: if a subplot had
        to move, or the grid had to grow, say which and why. */}
    {layoutNotes.map((note, index) => (
      <div key={index} style={styles.layoutNote}>{note}</div>
    ))}
    </div>
  )
}

/** `legacy` (default on): the Grouping section and the key-by-key roles.
 *  The full studio turns them off for a plot with a figure level, where
 *  "One figure per", each layer's Group by and Colour by, and Figure › Inside
 *  each figure replace them (`FigureSettings.ParkedGroup`). The design-only
 *  rail (StatStudio) and a plot saved before levels still use them. Compare
 *  has no other home yet. `layout` off: the panel grid is in Figure › Panels. */
export function StructureGroup({ s, legacy = true, layout = true }: { s: PlotStudioState; legacy?: boolean; layout?: boolean }) {
  const {
    design,
    describe,
    spec,
    capabilities,
    factors,
    grouping,
    openGroups,
    toggleGroup,
    setRole,
    moveGroupLayer,
    setColor,
    setComparison,
    groupLayers,
    groupableVariables,
    setGroupPickerOpen,
    faceted,
    compareMeta,
  } = s
  if (!legacy && !capabilities?.comparison && !(layout && faceted)) return null
  return (
    <Group
      title="Structure"
      open={openGroups.structure}
      onToggle={() => toggleGroup('structure')}
      summary={structureSummary({
        grouped: groupLayers,
        color: paintedBy(s.capabilities) || null,
        roles: (spec?.roles ?? {}) as Record<string, string>,
        compare: compareSummary(leadLayer(spec)?.comparison),
      })}
    >
      {legacy && (
      <>
      {/* Grouping: what groups EXIST, then which of them group the x axis.
          These were two sections with near-identical names ("Groups" and
          an "X grouping" list that only appeared once two factors already
          held X, making it unreachable until the user found the role
          dropdown). One question, one place, read top to bottom. */}
      <Section
        title="Grouping"
        hint="Grouping the data already records (Group by…) and the factors that group the marks."
      >
        {/* Refusals count towards showing this: if every column of a sheet
            was rejected, the reasons are the only thing that explains an
            otherwise empty section. */}
        {(groupableVariables.length > 0 ||
          Object.keys(describe?.groupable_refused ?? {}).length > 0) && (
          <>
            {/* One button, and the groupings it produced. The flat list of
                every column of every wide variable that used to live here
                did not scale — a demographics sheet is 18 checkboxes and
                ~100 queries on every panel open — and it could not express
                WHICH version of the sheet supplies the labels. Both are the
                picker's job now, on the canvas the user already knows. */}
            <button
              type="button"
              style={styles.locationButton}
              onClick={() => setGroupPickerOpen(true)}
              disabled={groupableVariables.length === 0}
              title={
                groupableVariables.length === 0
                  ? 'No variable is recorded at or above this data’s level.'
                  : 'Choose what stratifies this figure'
              }
            >
              {(spec?.factor_variables ?? []).length === 0
                ? 'Group by…'
                : `Group by: ${(spec?.factor_variables ?? [])
                    .map(f => f.column ?? f.variable)
                    .join(', ')}`}
            </button>
            {(spec?.factor_variables ?? []).map(group => {
              const name = group.column ?? group.variable
              return (
                <div key={name} style={styles.kindRow}>
                  <span style={styles.factorName}>{name}</span>
                  <span style={styles.groupRole}>
                    {groupingPlacement(spec, groupLayers, factors, name)}
                  </span>
                </div>
              )
            })}
            {/* Variables refused in place, for the reason the variant
                picker shows them: one a user expected to group by, absent
                with no explanation, is indistinguishable from a bug. */}
            {Object.entries(describe?.groupable_refused ?? {}).map(
              ([label, reason]) => (
                <div key={label} style={styles.refusedRow} title={reason}>
                  {label} — {reason}
                </div>
              )
            )}
          </>
        )}

        {/* The grouping list: one mark per level combination, innermost
            first, one layer optionally coloured. What a "mark" is — a
            bar, a line, a spaghetti line — is the kind's reading, and the
            backend says it in `hint`. A 2-D measure refuses with a reason. */}
        {grouping?.available ? (
          <GroupingList
            factors={factors}
            layers={groupLayers}
            color={spec?.color ?? null}
            hint={grouping.hint}
            labelled={grouping.labelled_layers ?? groupLayers.length}
            maxLabelled={grouping.max_labelled_layers}
            onToggle={(name, on) => setRole(name, on ? 'group' : 'iterate')}
            onMove={moveGroupLayer}
            onColor={setColor}
          />
        ) : (
          grouping?.reason && (
            <div style={styles.hint}>
              <strong>Grouping:</strong> {grouping.reason}
            </div>
          )
        )}
      </Section>
      </>
      )}

      {/* Compare: a grouping layer's levels relative to one of them, as a
          difference or a % change. Right under Grouping because the
          reference is a level of a grouping layer. */}
      {capabilities?.comparison && (
        <Section
          title="Compare"
          hint="Show each level of a grouping layer relative to a reference level: the difference, or the % change. The reference sits at 0. Paired when each unit (a subject) has its own reference value, the rule Show sample uses to join points; otherwise each value is compared with the reference's centre. Every other control still applies."
        >
          <CompareSection
            comparison={leadLayer(spec)?.comparison}
            capability={capabilities.comparison}
            meta={compareMeta}
            onChange={setComparison}
          />
        </Section>
      )}

      {/* Hidden, not removed (levels-first plan, Stage 5): with a figure
          level, "One figure per", each layer's level and Figure › Inside
          each figure say what these said key by key. Folded away here. */}
      {legacy && (
      <details data-testid="older-key-roles" open={!spec?.figure_level}>
      <summary style={styles.hint}>{spec?.figure_level ? 'Roles key by key (replaced by the levels)' : 'Roles key by key'}</summary>
      {spec?.figure_level && (capabilities?.raw_shape ?? capabilities?.shape) !== '1d' && !leadLayer(spec)?.slots?.x?.variable ? (
        <ShelvesSection s={s} />
      ) : (
      <Section
        title="Factors"
        hint="Everything not grouped: separate figures, separate panels, or collapsed (averaged). The last collapsed key is the sample the error bars are drawn over."
      >
        {factors.filter(factor => spec?.roles?.[factor.name] !== 'group').map(factor => (
          <label key={factor.name} style={styles.factorRow}>
            <span style={styles.factorName}>
              {factor.display}
              {factor.is_variant && <span style={styles.variantTag} title="A pipeline variant, not a replicate">variant</span>}
              {factor.is_field && <span style={styles.fieldTag} title="The fields of this struct/dict variable — one subplot each by default">fields</span>}
              <span style={styles.levelCount}>{factor.level_count}</span>
            </span>
            <select
              value={spec?.roles?.[factor.name] ?? 'iterate'}
              onChange={e => setRole(factor.name, e.target.value as Role)}
              style={styles.select}
            >
              {/* `factors` falls back to describe's raw table, which
                  carries no role report — an empty <select> would be a
                  dead control, so show at least what it is set to. */}
              {(factor.roles ?? fallbackRoles(spec?.roles?.[factor.name])).map(option => (
                <option
                  key={option.role}
                  value={option.role}
                  // Disabled rather than hidden: a role that is unavailable
                  // BECAUSE of another choice ("something else already has
                  // Color") has to stay visible, or the control silently
                  // shrinks and the user cannot see what to undo.
                  disabled={!option.available}
                  title={option.reason ?? option.hint}
                >
                  {design?.roleLabels?.[option.role] ?? option.label}
                  {option.available ? '' : ' —'}
                </option>
              ))}
            </select>
          </label>
        ))}
      </Section>
      )}
      </details>
      )}

      {layout && faceted && (
        <Section
          title="Layout"
          hint="Set rows or columns — the other follows from the number of subplots. Then name what belongs in each one; blank takes whatever is left, in order."
        >
          <PanelGridControls s={s} />
        </Section>
      )}
    </Group>
  )
}

/** The rail's Statistics group, moved verbatim out of PlotStudio's render. */
export function StatisticsGroup({ s }: { s: PlotStudioState }) {
  const {
    spec,
    capabilities,
    openGroups,
    toggleGroup,
    setAggregate,
    setShowSample,
    setJoinSample,
    setSampleColor,
    setSampleInLegend,
    setDifferenceBars,
    setStatMarksPatch,
    toggleHiddenTestBracket,
    marksState,
    picking,
    setPicking,
    diffPanel,
    setDiffPanel,
    cancelPicking,
    summarizing,
    diffMeta,
    rugMeta,
  } = s
  return (
    <Group
        title="Statistics"
        open={openGroups.statistics}
        onToggle={() => toggleGroup('statistics')}
        summary={statisticsSummary({
          summarizing,
          centre: leadLayer(spec)?.aggregate?.statistic ?? 'mean',
          spread: leadLayer(spec)?.aggregate?.error ?? 'sd',
          pooled: leadLayer(spec)?.aggregate?.pooled ?? false,
          shown: capabilities?.sample_overlay?.shown ?? [],
          differenceBars: barCount(spec?.difference_bars),
        })}
      >
        {summarizing && (
          <Section title="Summary">
            <label style={styles.factorRow}>
              <span style={styles.factorName}>Centre</span>
              <select
                value={leadLayer(spec)?.aggregate?.statistic ?? 'mean'}
                onChange={e => setAggregate({ statistic: e.target.value as Statistic })}
                style={styles.select}
              >
                <option value="mean">Mean</option>
                <option value="median">Median</option>
              </select>
            </label>
            <label style={styles.factorRow}>
              <span style={styles.factorName}>Spread</span>
              <select
                value={leadLayer(spec)?.aggregate?.error ?? 'sd'}
                onChange={e => setAggregate({ error: e.target.value as ErrorBand })}
                style={styles.select}
              >
                <option value="sd">SD</option>
                <option value="sem">SEM</option>
                <option value="ci95" title="t-based: centre ± t(0.975, n−1)·SD/√n">95% CI (t-based)</option>
                <option value="iqr">IQR</option>
                <option value="none">None</option>
              </select>
            </label>
            {/* The chain, as the figure runs it: nested and unweighted by
                default, each subject counting once however many trials it
                has; pooled is the deliberate alternative (weight by N). */}
            <label style={styles.factorRow} title="Drop every collapsed factor in one step, so a subject with more trials weighs more">
              <span style={styles.factorName}>Weight by N</span>
              <input
                type="checkbox"
                checked={leadLayer(spec)?.aggregate?.pooled ?? false}
                onChange={e => setAggregate({ pooled: e.target.checked })}
              />
            </label>
            <div style={styles.hint}>{sampleNote(capabilities, spec)}</div>
          </Section>
        )}

        {capabilities?.sample_overlay && (
          <Section
            title="Show sample"
            hint={
              capabilities.sample_overlay.available
                ? "Overlay the collapsed keys' data as points: tick a key to see one point per level of it. Deeper keys imply the shallower ones."
                : undefined
            }
          >
            {/* The collapsed keys' data drawn on top of the marks — for the
                distribution behind a bar, and for the raw data behind it.
                Python decides what a tick means (a deeper key implies the
                shallower ones: a trial is a trial OF a subject), whether the
                points are joined and why; this section displays the answer.
                Its Weight lives with the other mark weights, in Appearance. */}
            {!capabilities.sample_overlay.available ? (
              <div style={styles.hint}>{capabilities.sample_overlay.reason}</div>
            ) : (
              <>
                {capabilities.sample_overlay.factors.map(factor => (
                  <label
                    key={factor.name}
                    style={styles.factorRow}
                    title={isLocked(factor) ? `Implied by a deeper key — part of every point's identity` : undefined}
                  >
                    <span style={styles.factorName}>{factor.name}</span>
                    <input
                      type="checkbox"
                      checked={isTicked(factor)}
                      disabled={isLocked(factor)}
                      onChange={e => setShowSample(factor.name, e.target.checked)}
                    />
                  </label>
                ))}
                {capabilities.sample_overlay.shown.length > 0 &&
                  capabilities.sample_overlay.form === 'rug' && (
                    <div style={styles.hint}>{rugScaleNote(rugMeta)}</div>
                  )}
                {capabilities.sample_overlay.shown.length > 0 &&
                  capabilities.sample_overlay.form !== 'rug' && (
                  <>
                    <label
                      style={styles.factorRow}
                      title={joinTooltip(capabilities.sample_overlay.join)}
                    >
                      <span style={styles.factorName}>Join points</span>
                      <select
                        value={joinChoice(leadLayer(spec)?.join_sample)}
                        onChange={e => setJoinSample(e.target.value as JoinChoice)}
                        style={styles.select}
                      >
                        <option value="auto">
                          Auto ({capabilities.sample_overlay.join.automatic
                            ? capabilities.sample_overlay.join.join ? 'lines' : 'points'
                            : '…'})
                        </option>
                        <option value="lines">Lines</option>
                        <option value="points">Points</option>
                      </select>
                    </label>
                    {/* The overlay's own colour — one per level of a shown
                        key, independent of the Grouping colour (a shown key
                        is collapsed, a coloured layer groups; no factor is
                        both). With it, a joined line runs across the marks'
                        colours: pre → post inside one group. */}
                    <label
                      style={styles.factorRow}
                      title="Colour the points (and their lines) by one of the shown keys, separately from the marks' colour. Lines then join a subject across the coloured bars."
                    >
                      <span style={styles.factorName}>Colour points by</span>
                      <select
                        value={sampleColorChoice(leadLayer(spec)?.sample_color)}
                        onChange={e => setSampleColor(e.target.value)}
                        style={styles.select}
                      >
                        <option value={MARK_COLOR}>Mark's colour</option>
                        {capabilities.sample_overlay.color.options.map(name => (
                          <option key={name} value={name}>{name}</option>
                        ))}
                        {(() => {
                          const own = leadLayer(spec)?.sample_color
                          return own && !capabilities.sample_overlay.color.options.includes(own)
                            ? <option value={own}>{own} (not shown)</option>
                            : null
                        })()}
                      </select>
                    </label>
                    {/* Listing the overlay's levels can take half the
                        figure's width (14 subjects); unticked, the legend
                        reads as though nothing were shown. Only an
                        overlay with its OWN colour is ever listed. */}
                    <label
                      style={styles.factorRow}
                      title={
                        capabilities.sample_overlay.color.active
                          ? "List the points' colours in the legend. Unticked, the legend reads as though nothing were shown here; the points keep their colours."
                          : "The points take their mark's colour, so the legend has nothing to list for them. Colour them by a shown key to use this."
                      }
                    >
                      <span style={styles.factorName}>Show in legend</span>
                      <input
                        type="checkbox"
                        checked={leadLayer(spec)?.sample_in_legend !== false}
                        disabled={!capabilities.sample_overlay.color.active}
                        onChange={e => setSampleInLegend(e.target.checked)}
                      />
                    </label>
                    <div style={styles.hint}>{capabilities.sample_overlay.granularity}</div>
                  </>
                )}
                {capabilities.sample_overlay.ignored.length > 0 && (
                  <div style={styles.hint}>
                    Not collapsed right now, so not shown: {capabilities.sample_overlay.ignored.join(', ')}
                  </div>
                )}
              </>
            )}
          </Section>
        )}
        {capabilities?.difference_bars && (
          <Section
            title="Test results"
            hint="Draw the recommended statistical test on the figure: brackets between groups, an omnibus line per panel, a caption. The test is chosen from the data; what ran is shown below."
          >
            <TestResultsSection
              marks={spec?.stat_marks}
              capability={capabilities.difference_bars}
              state={marksState}
              onChange={setStatMarksPatch}
              onToggleHidden={toggleHiddenTestBracket}
            />
          </Section>
        )}
        {/* Bars joining two marks of a panel, labelled ("*"): a test's
            result. Picked by clicking marks in the preview; placed by
            Python (scistackplot.diffbars), listed from layout.meta. */}
        {capabilities?.difference_bars && (
          <Section
            title="Difference bars"
            hint="Mark two groups as different: + Add difference bar, then click a mark in each (a bar, a box or any of its sample points). Bars are placed above everything drawn, and the y axis grows to hold them. A bar belongs to this figure's panel only."
          >
            <DifferenceBarsSection
              meta={diffMeta}
              bars={spec?.difference_bars}
              capability={capabilities.difference_bars}
              picking={picking}
              panelIndex={diffPanel}
              onPanel={setDiffPanel}
              onStartPicking={() => {
                console.info('[Plot Studio] difference_bar_picking_started')
                setPicking({ phase: 'first' })
              }}
              onCancelPicking={cancelPicking}
              onBars={setDifferenceBars}
            />
          </Section>
        )}
      </Group>
  )
}

/** Figure > Panels: everything about panels, in the order it is decided.
 *  Which keys are a panel each (`PanelKeys`), the grid they are laid on
 *  (`PanelGridControls`), then one panel's own y limits and y title
 *  (`PanelsSection`). Nothing when the figure has none of the three. */
export function FigurePanelsSection({ s }: { s: PlotStudioState }) {
  const { spec, faceted, panelMeta, setPanelOverrides, setStyle } = s
  const perPanel = offersPanels(panelMeta) && panelMeta
  if (!offersPanelKeys(s) && !faceted && !perPanel) return null
  return (
    <Section
      title="Panels"
      hint="Which keys get a panel per level; then the grid: set rows or columns (the other follows from the number of panels) and name what belongs in each one, blank takes whatever is left, in order; then settings for one panel over the figure's. A panel is named by its facet values, so a setting applies to that panel in every separate figure."
    >
      <PanelKeys s={s} />
      {faceted && <PanelGridControls s={s} />}
      {perPanel && (
      <PanelsSection
          meta={panelMeta}
          overrides={spec?.panel_overrides}
          yTitles={(spec?.style?.y_titles as YTitles | undefined) ?? 'every_panel'}
          onOverrides={setPanelOverrides}
          onYTitles={value => setStyle({ y_titles: value })}
          renderLimit={(label, value, placeholder, onChange) => (
            <LimitInput
              label={label}
              value={value}
              placeholder={placeholder}
              onChange={onChange}
            />
          )}
        />
      )}
    </Section>
  )
}

/** The rail's Appearance group, moved verbatim out of PlotStudio's render. */
export function AppearanceGroup({ s, bare }: { s: PlotStudioState; bare?: boolean }) {
  const {
    csvPath,
    describe,
    spec,
    capabilities,
    figures,
    openGroups,
    toggleGroup,
    railWidth,
    setShowMissingLevels,
    setYAxis,
    setStyle,
    setPanelOverrides,
    setWeight,
    setTextSize,
    resetText,
    setTextTable,
    resetProportions,
    setTextTarget,
    setTitleText,
    setAliases,
    setColors,
    setMarkColor,
    writeProjectAlias,
    writeProjectColor,
    toggleYScope,
    gridMeta,
    markWeights,
    faceted,
    panelMeta,
    panelOverrideCount,
    temporalMeta,
    yScopeFactors,
    yScope,
    appliedYLimits,
    presets,
    figWidth,
    figHeight,
    fontSize,
    textMeta,
    drawnFont,
    autosizeText,
    autosizing,
    autosized,
    aspect,
    onAspect,
  } = s
  // What sized the text: the render's own report (the default reference), or,
  // once Auto-size typed its reference into Font, what that search found.
  const textSummary =
    autoSummary(textMeta) ??
    (autosized && fontSize === autosized.reference ? autoSummary({ auto: autosized }) : null)
  return (
    <MaybeGroup
      bare={bare}
      title="Appearance"
      open={openGroups.appearance}
      onToggle={() => toggleGroup('appearance')}
      summary={appearanceSummary({
        width: figWidth,
        height: figHeight,
        font: fontSize,
        fontTarget: textTarget(spec?.style?.text),
        yMin: spec?.y_axis?.minimum ?? null,
        yMax: spec?.y_axis?.maximum ?? null,
        panelOverrides: panelOverrideCount,
      })}
    >
      {/* Appearance by scale (layers plan, Stage 11): one section per thing
          the reader decodes — x, y, colour — then text and marks, then size.
          Moves only: every field these write is unchanged. */}
      {/* x tick labels: fitted by default (strip a shared ID prefix,
          wrap, shrink, rotate, every k-th). Any of these may be fixed;
          a fixed value is kept even where it overlaps, and the notice
          below says so. */}
      <Section title="X axis">
        {(() => {
          // Offered only when it would change something: the plot holds
          // x levels this figure has no data for (ResolvedPlot.missing_x).
          const missing = gridMeta.missing_x ?? []
          if (missing.length === 0) return null
          const shown = missing.slice(0, 6).join(', ') + (missing.length > 6 ? ', …' : '')
          return (
            <label
              style={styles.checkRow}
              title={`Keep an empty tick for each level the rest of the plot has but this figure does not (${shown}), so the gap reads as missing data. Unticked, the axis holds only this figure's levels and the marks get wider.`}
            >
              <input
                type="checkbox"
                checked={spec?.show_missing_levels !== false}
                onChange={e => setShowMissingLevels(e.target.checked)}
              />
              <span style={styles.checkLabel}>
                Show missing levels ({missing.length}: {shown})
              </span>
            </label>
          )
        })()}
        <label
          style={styles.factorRow}
          title="Auto rotates only when the labels would overlap upright"
        >
          <span style={styles.factorName}>Rotation</span>
          <select
            value={spec?.style?.tick_rotation == null ? 'auto' : String(spec.style.tick_rotation)}
            onChange={e =>
              setStyle({ tick_rotation: e.target.value === 'auto' ? null : Number(e.target.value) })
            }
            style={styles.select}
          >
            <option value="auto">Auto</option>
            <option value="0">0°</option>
            <option value="45">45°</option>
            <option value="90">90°</option>
          </select>
        </label>
        <label
          style={styles.factorRow}
          title="Auto shows every label when they fit; numbered labels (01, SS02…) are thinned when they cannot"
        >
          <span style={styles.factorName}>Show</span>
          <select
            value={spec?.style?.tick_every == null ? 'auto' : String(spec.style.tick_every)}
            onChange={e =>
              setStyle({ tick_every: e.target.value === 'auto' ? null : Number(e.target.value) })
            }
            style={styles.select}
          >
            <option value="auto">Auto</option>
            <option value="1">Every label</option>
            {[2, 3, 4, 5, 10].map(k => (
              <option key={k} value={String(k)}>Every {k}{k === 2 ? 'nd' : k === 3 ? 'rd' : 'th'}</option>
            ))}
          </select>
        </label>
        {/* Checkbox first: the label is long and has to wrap. */}
        <label
          style={styles.checkRow}
          title="Blank the labels of a layer that is also the colour, while the legend lists the same levels in the same colours. The ticks stay; a bracket row whose labels are hidden loses its lines too."
        >
          <input
            type="checkbox"
            checked={spec?.style?.hide_legend_ticks === true}
            onChange={e => setStyle({ hide_legend_ticks: e.target.checked })}
          />
          <span style={styles.checkLabel}>Hide labels the legend repeats</span>
        </label>
        {(() => {
          // The fit's own verdict, from the figure on screen.
          const fit = (figures[0]?.figure?.layout?.meta as
            | { label_fit?: { fits?: boolean; ticks?: string | null } }
            | undefined)?.label_fit
          if (!fit || fit.fits !== false) return null
          return (
            <div style={styles.layoutNote}>
              The x labels still overlap at this size ({fit.ticks}). Widen the
              figure, lower the font, or show fewer labels.
              {fixedTickNote(spec?.style?.text) && ` ${fixedTickNote(spec?.style?.text)}`}
            </div>
          )
        })()}
      </Section>

      <Section
        title={gridMeta.axis_sides?.y === 'bottom' ? 'Y axis (values, along the bottom)' : 'Y axis'}
        hint="Limits come from what is drawn: a layer's averaged lines and their spread, not the records behind them. A ticked key gets its own limits per level; an unticked one shares one scale across its figures or panels. Everything ticked scales each panel to what it draws; nothing ticked puts every plot of the dataset on one scale. A key that becomes the figure after the plot was opened starts unticked."
      >
        {yScopeFactors.length === 0 ? (
          <div style={styles.hint}>
            One plot, so there is nothing to separate — give a factor the
            <em> separate figures</em> or <em>subplot</em> role to scale
            them apart.
          </div>
        ) : (
          yScopeFactors.map(name => (
            <label key={name} style={styles.factorRow}>
              <input
                type="checkbox"
                checked={yScope.includes(name)}
                data-testid="y-scope-key"
                data-key={name}
                onChange={e => toggleYScope(name, e.target.checked)}
              />
              <span style={styles.factorName}>{name}</span>
            </label>
          ))
        )}
        <div style={styles.gridSizeRow}>
          <LimitInput
            label="Min"
            value={spec?.y_axis?.minimum ?? null}
            onChange={v => setYAxis({ minimum: v })}
            temporal={temporalMeta !== null}
            onDate={v => setYAxis({ minimum: v })}
          />
          <LimitInput
            label="Max"
            value={spec?.y_axis?.maximum ?? null}
            onChange={v => setYAxis({ maximum: v })}
            temporal={temporalMeta !== null}
            onDate={v => setYAxis({ maximum: v })}
          />
        </div>
        {/* The rule AND the numbers it produced: "why is this 0.61?" has to
            have an answer the user can read off the panel. */}
        <div style={styles.layoutNote}>
          {yScope.length === 0
            ? 'Same limits everywhere'
            : `Separate limits per ${yScope.join(', ')}`}
          {/* The trap this names: a key that became the figure after the
              plot opened is unticked, so all its figures share one range. */}
          {yScope.length > 0 && yScope.length < yScopeFactors.length
            ? `, one scale across every ${yScopeFactors.filter(f => !yScope.includes(f)).join(', ')} (tick it above to scale each to what it draws)`
            : ''}
          {appliedYLimits
            ? ` — ${formatLimit(appliedYLimits[0], temporalMeta !== null)} to ${formatLimit(appliedYLimits[1], temporalMeta !== null)}`
            : ''}
          {panelOverrideCount > 0
            ? ` (${panelOverrideCount} panel${panelOverrideCount === 1 ? '' : 's'} set in Panels)`
            : ''}
        </div>
      </Section>

      {/* Mark colours per painted level, and the single mark colour.
          A CSV plot has no project: the plot's own colours only. */}
      <Section title="Colours">
        {/* Which key paints the marks is chosen in Figure › Colour by (or
            Structure › Grouping): shown here read-only, so the palette and the
            key it paints read together. */}
        {paintedBy(s.capabilities) && (
          <div style={styles.hint} data-testid="coloured-by">Coloured by {paintedBy(s.capabilities)}</div>
        )}
        <ColorsSection
          colorable={
            (figures[0]?.figure?.layout?.meta as { colorable?: Colorable[] } | undefined)
              ?.colorable ?? []
          }
          colors={spec?.colors}
          markColor={plotMarkColor(spec)}
          onColors={setColors}
          onMarkColor={setMarkColor}
          onProject={writeProjectColor}
          projectEnabled={!csvPath}
        />
      </Section>

      {/* One box per text element (StyleOptions.text). Font empty =
          the target's default reference (textsize.DEFAULT_REFERENCE);
          Auto-size searches the largest one the figure lays out cleanly
          (scistackplot.autosize) and types it into Font. Every placeholder is the size Python
          chose or derived (layout.meta.text_sizes), never computed
          here. A typed size is fixed: auto and the label and legend
          fits never shrink it. */}
      <Section title="Text">
        <div style={styles.textSizesHeader}>
          <SizeInput
            label="Font (pt)"
            value={fontSize}
            placeholder={basePlaceholder(textMeta)}
            resolved={drawnFont}
            onChange={base => setTextSize('base', base)}
            title={baseTitle(textMeta)}
          />
          <button
            type="button"
            style={styles.inlineButton}
            data-testid="autosize-text"
            disabled={autosizing}
            title={
              'Search the largest Font this figure lays out cleanly (one layout per ' +
              'size tried) and type it into Font. Plots are no longer searched on every render.'
            }
            onClick={autosizeText}
          >
            {autosizing ? 'Sizing…' : 'Auto-size'}
          </button>
          <label
            style={styles.factorRow}
            title={
              'Where the figure is going: the band auto sizes within. ' +
              'Print 8–12 pt, Slide 14–28 pt, at the saved size — place the ' +
              'figure at its saved size for the band to hold. Ignored when Font is fixed'
            }
          >
            <select
              value={textTarget(spec?.style?.text)}
              onChange={e => setTextTarget(e.target.value)}
              style={styles.select}
              disabled={fontSize !== null}
            >
              {textTargets(textMeta).map(target => (
                <option key={target} value={target}>
                  {target === 'print' ? 'Print' : target === 'slide' ? 'Slide' : target}
                </option>
              ))}
            </select>
          </label>
          {hasFixedSizes(spec?.style?.text) && (
            <button
              type="button"
              style={styles.inlineButton}
              title="Clear every size below so they all follow Font (or auto) again"
              onClick={resetText}
            >
              Reset
            </button>
          )}
        </div>
        <div
          style={{
            ...styles.textSizesGrid,
            gridTemplateColumns: `repeat(${textSizeColumns(railWidth)}, 1fr)`,
          }}
        >
          {textSizeRows(textMeta, spec?.style?.text).map(row => {
            const value = textSizeOf(spec?.style?.text, row.key)
            return (
              <SizeInput
                key={row.key}
                label={row.label}
                title={rowTitle(row)}
                value={typeof value === 'number' ? value : null}
                placeholder={placeholderFor(row)}
                resolved={row.resolved ?? drawnFont}
                onChange={next => setTextSize(row.key, next)}
              />
            )
          })}
        </div>
        {/* What auto decided (autosize.AutoTextSize): the reference and
            the rule that stopped it one step larger. */}
        {textSummary && (
          <div style={styles.textAutoSummary} title={baseTitle(textMeta)}>
            {textSummary}
          </div>
        )}
        {/* The intended proportions (TextSizes.ratios / floors /
            ceilings), stored as typed and never altered by sizing.
            Placeholders are Python's effective values; Drawn is what
            this layout drew, marked when held at a bound. */}
        <div style={styles.textSizesHeader}>
          <span style={styles.textProportionsTitle}>Proportions</span>
          {hasTextTables(spec?.style?.text) && (
            <button
              type="button"
              style={styles.inlineButton}
              title="Every ratio, floor and ceiling back to the defaults"
              onClick={resetProportions}
            >
              Reset
            </button>
          )}
        </div>
        <div style={styles.textProportionsGrid}>
          <span />
          <span style={styles.textProportionsHead} title="Size over the reference (Font)">Ratio</span>
          <span style={styles.textProportionsHead} title="Auto never draws it smaller (pt)">Floor</span>
          <span style={styles.textProportionsHead} title="Auto never draws it larger (pt)">Ceiling</span>
          <span style={styles.textProportionsHead} title="What this layout drew (pt)">Drawn</span>
          {proportionRows(textMeta, spec?.style?.text).map(row => (
            <Fragment key={row.key}>
              <span style={styles.textSizeLabel}>{row.label}</span>
              {(['ratios', 'floors', 'ceilings'] as const).map(table => {
                const stored = table === 'ratios' ? row.ratio : table === 'floors' ? row.floor : row.ceiling
                const effective =
                  table === 'ratios'
                    ? row.effectiveRatio
                    : table === 'floors'
                      ? row.effectiveFloor
                      : row.effectiveCeiling
                return (
                  <StepperInput
                    key={table}
                    value={stored}
                    fallback={effective}
                    step={table === 'ratios' ? 0.1 : 0.5}
                    min={table === 'ratios' ? 0.1 : 1}
                    allowBlank
                    decimals={2}
                    width={44}
                    placeholder={effective === null ? '—' : formatPt(effective)}
                    title={
                      row.fixed
                        ? `${row.label} has a fixed size: its ratio and bounds are not used`
                        : table !== 'ratios' && fontSize !== null
                          ? 'Font is fixed: bounds apply only to auto'
                          : undefined
                    }
                    onChange={next => setTextTable(table, row.key, next)}
                  />
                )
              })}
              <span
                style={row.clamped ? styles.textProportionsClamped : styles.textProportionsDrawn}
                title={row.clamped ? `Held at its ${row.clamped}: the ratio is kept for a larger canvas` : undefined}
              >
                {drawnLabel(row)}
              </span>
            </Fragment>
          ))}
        </div>
      </Section>

      {/* Both mark weights in one place: a spaghetti's own points + lines
          (Layer.line_weight) and the sample overlay's
          (Layer.sample_weight), on the lead layer. Python says when each applies
          (layout.meta.mark_weights, capabilities.sample_overlay). */}
      {((!bare && markWeights?.lines?.applies) ||
        (capabilities?.sample_overlay?.available &&
          capabilities.sample_overlay.form !== 'rug' &&
          capabilities.sample_overlay.shown.length > 0)) && (
        <Section title="Marks">
          {!bare && markWeights?.lines?.applies && (
            <WeightInput
              label="Line weight"
              value={leadLayer(spec)?.line_weight ?? null}
              title={weightTitle(markWeights.lines, 'lines')}
              onChange={value => setWeight('line_weight', value)}
            />
          )}
          {capabilities?.sample_overlay?.available &&
            capabilities.sample_overlay.form !== 'rug' &&
            capabilities.sample_overlay.shown.length > 0 && (
              <WeightInput
                label="Sample weight"
                value={leadLayer(spec)?.sample_weight ?? null}
                title={weightTitle(markWeights?.sample, 'sample points')}
                onChange={value => setWeight('sample_weight', value)}
              />
            )}
        </Section>
      )}

      {/* Titles and display aliases. A CSV plot has no project, so it gets
          the plot's own aliases without the project buttons. */}
      <Section title="Labels">
        {describe?.plot_instance && <InstanceBar instance={describe.plot_instance} />}
        <LabelsSection
          labelable={
            (figures[0]?.figure?.layout?.meta as { labelable?: Labelable[] } | undefined)
              ?.labelable ?? []
          }
          aliases={spec?.aliases}
          titles={{
            title: (spec?.style?.title as string | null | undefined) ?? null,
            x_label: (spec?.style?.x_label as string | null | undefined) ?? null,
            y_label: (spec?.style?.y_label as string | null | undefined) ?? null,
          }}
          onTitle={setTitleText}
          onAliases={setAliases}
          onProject={writeProjectAlias}
          projectEnabled={!csvPath}
          axisSides={gridMeta.axis_sides}
          instance={describe?.plot_instance}
        />
      </Section>

      <Section
        title="Size"
        hint="Applies to saved images, exported code and the pipeline step. Pick a ratio here and set the width in the toolbar over the figure (journal columns: 3.5 in single, 7.2 in double); the height follows."
      >
        <label style={styles.factorRow}>
          <span style={styles.factorName}>Aspect</span>
          <select
            value={aspect}
            onChange={e => onAspect(e.target.value)}
            style={styles.select}
          >
            {presets.map(preset => (
              <option
                key={preset.name}
                value={preset.name}
                title={preset.ratio == null ? 'The size matches no ratio. Pick a ratio to set the height from the width.' : preset.hint}
                disabled={preset.ratio == null}
              >
                {preset.label}
              </option>
            ))}
          </select>
        </label>
      </Section>

      {/* The project's figure hooks ([[figure_hooks]]): they finish every
          figure; this figure may turn them off (spec.hooks). */}
      <Section title="Figure hooks">
        <FigureHooksSection
          on={spec?.hooks !== false}
          onToggle={on => s.setSpec(prev => (prev ? { ...prev, hooks: on } : prev))}
          onProjectChanged={() => s.setSpec(prev => (prev ? { ...prev } : prev))}
          enabled={!csvPath}
        />
      </Section>
    </MaybeGroup>
  )
}

