/**
 * The input ports a Merge node draws (docs/claude/merge-node.md).
 *
 * Ports are SLOTS, `in__m{n}`. A slot id is never reused, so disconnecting a
 * middle port renames no stored edge: the remaining slots simply close up on
 * screen (they are drawn in ascending order). There is always exactly one
 * empty trailing slot, and a fresh node shows two.
 *
 * The backend reads join order the same way: ascending slot number
 * (edge_resolver.merge_constituent_edges).
 */

import { describeColumnSelection } from '../Sidebar/columnSelectionText.js'

export const MERGE_SLOT_PREFIX = 'in__m'
export const MERGE_OUT_HANDLE = 'out__merge'

export function mergeSlotHandle(n: number): string {
  return `${MERGE_SLOT_PREFIX}${n}`
}

/** The slot number of a handle, or null if it is not a Merge slot. */
export function mergeSlotOf(handle: string | null | undefined): number | null {
  if (!handle || !handle.startsWith(MERGE_SLOT_PREFIX)) return null
  const tail = handle.slice(MERGE_SLOT_PREFIX.length)
  return /^\d+$/.test(tail) ? Number(tail) : null
}

export interface MergePort {
  slot: number
  handle: string
  connected: boolean
}

/** Connected slots in order, then empty ones until there are at least two
 * ports and exactly one empty port at the end. */
export function mergePorts(connectedSlots: Iterable<number>): MergePort[] {
  const connected = [...new Set(connectedSlots)].sort((a, b) => a - b)
  const ports: MergePort[] = connected.map(slot => ({ slot, handle: mergeSlotHandle(slot), connected: true }))
  let next = connected.length ? connected[connected.length - 1] + 1 : 0
  do {
    ports.push({ slot: next, handle: mergeSlotHandle(next), connected: false })
    next += 1
  } while (ports.length < 2)
  return ports
}

/** The config key of a slot's column selection (`mergeColumns`): `m{n}`,
 * the backend's `edge_resolver.merge_columns_config` spelling. */
export function mergeSlotKey(slot: number): string {
  return `m${slot}`
}

/** One pin on a Merge port, as the backend stores it (config `mergeInputs`,
 * scidb.model.merge's constituent spec). */
export interface MergeWrapper {
  kind: 'fixed' | 'variant' | 'across_variants' | string
  values?: Record<string, unknown>
}

/** A Merge port's settings (config `mergeInputs["m0"]`): columns ([] = all),
 * excluded columns, pins outermost first, or a constituent the canvas cannot
 * rebuild (its recorded spelling). */
export interface MergePortSettings {
  columns?: string[]
  excl?: string[]
  wrappers?: MergeWrapper[]
  unreproducible?: string
}

const WRAPPER_NAMES: Record<string, string> = {
  fixed: 'Fixed',
  variant: 'Variant',
  across_variants: 'pooled',
}

/** A pin's chip text: `Fixed session=BL`, `Variant method=a`,
 * `pooled across variants`. */
export function describeMergeWrapper(w: MergeWrapper): string {
  if (w.kind === 'across_variants') return 'pooled across variants'
  const name = WRAPPER_NAMES[w.kind] ?? w.kind
  const values = Object.entries(w.values ?? {})
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([k, v]) => `${k}=${String(v)}`)
  return values.length ? `${name} ${values.join(', ')}` : name
}

/** An exclusion's chip text: `all except cadence`. */
export function describeMergeExcl(excl: string[]): string {
  return `all except ${excl.join(', ')}`
}

/** A wired port's label on the node: `1. Gait`, `1. Gait ⟨2 columns⟩`,
 * `1. Gait ⟨"stride"⟩ · Fixed`. Columns spelled by `describeColumnSelection`
 * (the one spelling); pins by kind only (details in the panel). */
export function mergePortLabel(index: number, variable: string, port: MergePortSettings | undefined): string {
  let label = `${index + 1}. ${variable}`
  if (port?.unreproducible) return `${label} ⚠`
  const columns = port?.columns ?? []
  if (columns.length) label += ` ⟨${describeColumnSelection({ columns, iterate: false })}⟩`
  else if (port?.excl?.length) label += ` ⟨${describeMergeExcl(port.excl)}⟩`
  const kinds = (port?.wrappers ?? []).map(w => WRAPPER_NAMES[w.kind] ?? w.kind)
  if (kinds.length) label += ` · ${kinds.join(' · ')}`
  return label
}

/** The port's settings without pin number *index* (the panel's ×). */
export function withoutMergeWrapper(port: MergePortSettings, index: number): MergePortSettings {
  const wrappers = (port.wrappers ?? []).filter((_, i) => i !== index)
  return { ...port, wrappers }
}

/** The whole `mergeInputs` value with one port replaced; plain ports
 * (no columns, excl, pins) are left out, as the backend's
 * edge_resolver.merge_inputs_config writes it. */
export function mergeInputsWith(
  current: Record<string, MergePortSettings>,
  slot: string,
  port: MergePortSettings,
): Record<string, MergePortSettings> {
  const next: Record<string, MergePortSettings> = {}
  for (const [key, value] of Object.entries({ ...current, [slot]: port })) {
    const clean: MergePortSettings = {}
    if (value.unreproducible) clean.unreproducible = value.unreproducible
    if (value.columns?.length) clean.columns = value.columns
    if (value.excl?.length) clean.excl = value.excl
    if (value.wrappers?.length) clean.wrappers = value.wrappers
    if (Object.keys(clean).length) next[key] = clean
  }
  return next
}

/** One clash the backend found (variable_service.merge_columns, from
 * scifor.merge.column_clashes -- the rule the run raises on). */
export interface MergeClash {
  column: string
  slots: string[]
  ports: number[]
}

/** `'cadence' comes from ports 1 and 2: untick it on one, or the run fails.` */
export function mergeClashMessage(clash: MergeClash): string {
  const ports = clash.ports.map(String)
  const listed = ports.length <= 1
    ? ports.join('')
    : `${ports.slice(0, -1).join(', ')} and ${ports[ports.length - 1]}`
  const fix = ports.length > 2 ? 'untick it on all but one' : 'untick it on one'
  return `'${clash.column}' comes from ports ${listed}: ${fix}, or the run fails.`
}
