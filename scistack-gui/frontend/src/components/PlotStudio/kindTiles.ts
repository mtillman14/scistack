/**
 * The plot-type grid's tiles. Usually one per kind; a TEXT measure has two
 * per bar / heatmap / spaghetti — "Count" and "Proportion" are separate bar
 * graphs (user, 2026-11-01). Which tiles exist, which is selected and what a
 * click applies all come from the backend (`capability.categorical_kind_entries`);
 * this module only reads them, so the panel never re-derives the kind→stat
 * rule (`categorical.mode_for_kind`, CLAUDE.md NOTE 3).
 */

import type { CategoricalStat, PlotKind, PlotSpec, Role } from '../../generated/api-types.js'
import { leadKind, leadLayer, setLayerKind, setLayerSetting } from './layers.js'

export type TileRole = Role

export interface KindTile {
  kind: PlotKind
  /** Distinguishes two tiles of one kind (`"bar:count"`); absent = the kind. */
  id?: string
  available: boolean
  /** The assignment the tile opens with, when the backend re-defaults it. */
  assignment?: {
    roles: Record<string, TileRole>
    groups: string[]
    color: string | null
    /** Under a plot level the suggestion moves the LEVEL (`roles._level_for_kind`). */
    figure_level?: string
  } | null
  /** The `spec.categorical` patch a text measure's tile applies. */
  categorical?: { stat: CategoricalStat } | null
  /** Whether the current spec IS this tile (backend-decided); absent = kind match. */
  selected?: boolean
  /** A user plot type's tile: the function a click selects
   *  (`custom.plot_type_entries`). Absent on a built-in tile. */
  custom?: { function: string } | null
  /** The slots a layer of this kind has (`capability._add_slot_names`). */
  slots?: string[]
}

/** The spec fields a tile click touches (the generated PlotSpec). */
export type TileSpec = Pick<PlotSpec, 'roles' | 'groups' | 'color' | 'layers' | 'figure_level'>

/** The React key and radio identity of a tile. */
export function tileKey(tile: KindTile): string {
  return tile.id ?? tile.kind
}

/** Whether ``tile`` is the selected radio for ``spec`` (its lead layer's kind). */
export function isTileSelected(tile: KindTile, spec: Pick<PlotSpec, 'layers'> | null | undefined): boolean {
  if (!spec) return false
  return tile.selected ?? leadKind(spec) === tile.kind
}

/**
 * ``spec`` after clicking ``tile``: its kind, its categorical stat, and — only
 * when ``useAssignment`` (the capability report describes the spec on screen)
 * — the assignment it brings. A stale suggestion must never overwrite a role
 * the user set since (`PlotStudio.setKind`).
 *
 * The tile's kind goes on ``layer`` (absent: the lead layer), its slots
 * re-keyed onto the tile's (``layers.setLayerKind``). A plot type's tile sets
 * the layer's `custom` to its function, keeping the options when it is the
 * type already shown; a built-in tile clears it, because a built-in kind
 * naming a function is refused (`roles.custom_kind_problem`).
 */
export function applyTile<S extends TileSpec>(spec: S, tile: KindTile, useAssignment: boolean, layer?: string): S {
  const suggested = useAssignment ? tile.assignment ?? null : null
  const target = (layer ? spec.layers?.find(l => l.name === layer) : null) ?? leadLayer(spec)
  if (!target) return spec
  const fn = tile.custom?.function
  const custom = fn ? (target.custom?.function === fn ? target.custom : { function: fn }) : undefined
  let next = setLayerKind(spec, target.name, tile.kind as PlotKind, tile.slots ?? ['value'], custom)
  if (tile.categorical) {
    const stat = tile.categorical.stat
    next = setLayerSetting(next, target.name, 'categorical', { ...(target.categorical ?? {}), stat })
  }
  if (!suggested) return next
  const moved = suggested.figure_level !== undefined ? { figure_level: suggested.figure_level } : {}
  return { ...next, roles: suggested.roles, groups: suggested.groups, color: suggested.color, ...moved }
}
