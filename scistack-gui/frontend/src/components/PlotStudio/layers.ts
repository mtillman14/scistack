/**
 * The Figure group's spec edits: plot level, Individual / Summary, shade,
 * each layer's panel and the axis lines (layers plan, Stage 9;
 * docs/claude/plot-studio-vs-ggplot2.md).
 *
 * React-free, so `npm test` runs it (`layers.test.ts`). The backend decides
 * everything these fields MEAN (`roles.figure_level_roles`, `mark_plan`,
 * `panel_assignment`, `reference`); this module only edits the fields and
 * reads back what the backend reported. Nothing here decides a role.
 */

import type { PlotSpec, ReferenceLine, VariantSet } from '../../generated/api-types.js'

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
export function setFigureLevel<S extends PlotSpec>(spec: S, level: string | null): S {
  if (level === null) {
    const next = { ...spec }
    delete next.figure_level
    return next
  }
  return { ...spec, figure_level: level, roles: {}, groups: [] }
}

export function setSummary<S extends PlotSpec>(spec: S, summary: boolean): S {
  // The mark follows the mode for a vector: a line per record, or a band.
  const kind = spec.kind === 'line' && summary ? 'band' : spec.kind === 'band' && !summary ? 'line' : spec.kind
  return { ...spec, summary, kind }
}

export function setShade<S extends PlotSpec>(spec: S, shade: 'gradient' | 'mono'): S {
  return { ...spec, shade }
}

/** The layers a plot draws: its variant rows, or the plotted variable alone. */
export function layerNames(spec: PlotSpec): string[] {
  const rows = spec.variant_sets ?? []
  if (rows.length) return rows.map((row, i) => row.name ?? row.variable ?? `Row ${i + 1}`)
  return spec.measures.slice(0, 1)
}

/** Row `index` shares `anchor`'s panel (null: its own). */
export function setLayerPanel<S extends PlotSpec>(spec: S, index: number, anchor: string | null): S {
  const rows: VariantSet[] = (spec.variant_sets ?? []).map((row, i) => {
    if (i !== index) return row
    const next = { ...row }
    if (anchor === null) delete next.panel
    else next.panel = anchor
    return next
  })
  return { ...spec, variant_sets: rows }
}

export function addReference<S extends PlotSpec>(spec: S, variable: string, axis: 'x' | 'y' = 'x'): S {
  const refs = spec.references ?? []
  if (refs.some(r => r.variable === variable)) return spec
  return { ...spec, references: [...refs, { variable, axis }] }
}

export function removeReference<S extends PlotSpec>(spec: S, index: number): S {
  return { ...spec, references: (spec.references ?? []).filter((_, i) => i !== index) }
}

export function setReferenceAxis<S extends PlotSpec>(spec: S, index: number, axis: 'x' | 'y'): S {
  const refs: ReferenceLine[] = (spec.references ?? []).map((r, i) => (i === index ? { ...r, axis } : r))
  return { ...spec, references: refs }
}

/** One line for the collapsed Figure group. Displays the spec only. */
export function figureSummary(spec: PlotSpec | null): string {
  if (!spec?.figure_level) return 'Per-key roles'
  const level = spec.figure_level === WHOLE_DATASET ? 'one figure' : `one figure per ${spec.figure_level}`
  const parts = [level, spec.summary ? 'summary' : 'individual']
  const refs = spec.references?.length ?? 0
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
