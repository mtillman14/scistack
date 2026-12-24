/**
 * What a Variable node prints about its variants.
 *
 * The node shows the variant the Variants popup marks CURRENT — the cards
 * scidb marks `is_default` (`_mark_defaults`), sent by the canvas build
 * (`variant_cards_service.canvas_variants`) in the cards' newest-first order.
 * Nothing here decides what is current. The heading and the ★/☆ glyph come
 * from the popup's own helpers, so the node and the popup cannot word the
 * same variant two ways.
 *
 * React-free so `npm test` can run it.
 */

import { cardHeading, statusBadge, type VariantCard } from '../Variants/variantCards.js'

export type NodeVariantCard = Pick<
  VariantCard,
  | 'card_id' | 'ordinal' | 'distinguishing' | 'record_count'
  | 'current_location_count' | 'verdict' | 'is_default' | 'is_pinned'
>

/** `data.variant` on a Variable node. */
export interface NodeVariants {
  variant_count: number
  has_default: boolean
  default_sources: string[]
  pooled_record_count: number
  current: NodeVariantCard[]
}

/** `data.within`: how much of the variable is inside the key values this tab
 *  runs within (`variant_cards_service.attach_scope_counts`). */
export interface NodeWithin {
  text: string
  record_count: number
  /** Variants with data here. `variant.current` holds only those. */
  variant_count: number
}

export interface VariableNodeText {
  /** "★ V3 of 3 · 48 records", "48 records"; null = show "empty". */
  countLine: string | null
  /** The current variant's distinguishing settings ("low hz = 30"), if several variants. */
  heading: string | null
  /** "+2 more current" when a sweep with no pin leaves several current. */
  more: string | null
  tooltip: string
}

function records(n: number): string {
  return `${n} record${n === 1 ? '' : 's'}`
}

const GLYPH: Record<string, string> = { pinned: '★ ', default: '☆ ' }

/** On a tab within some key values, the count is of THIS tab's records; the
 *  variable's own total moves to the tooltip. */
export function variableNodeText(
  totalRecords: number, variant?: NodeVariants, within?: NodeWithin,
): VariableNodeText {
  const text = textAnywhere(totalRecords, variant)
  if (!within || text.countLine === null) return text
  const here = within.record_count > 0 ? `${records(within.record_count)} here` : 'none here'
  const tooltip = `${here}, within ${within.text}. ${text.tooltip}`
  if (within.variant_count > 1) return { ...text, countLine: `${text.countLine} here`, tooltip }
  return { countLine: here, heading: null, more: null, tooltip }
}

function textAnywhere(totalRecords: number, variant?: NodeVariants): VariableNodeText {
  // No variant payload: a server older than it, or its cards failed to build
  // (WARN in scistack.log). Say the pooled number rather than nothing.
  if (!variant) {
    return {
      countLine: totalRecords > 0 ? records(totalRecords) : null,
      heading: null,
      more: null,
      tooltip: totalRecords > 0 ? `${records(totalRecords)} in all variants` : '',
    }
  }
  const all = `${variant.variant_count} variant${variant.variant_count === 1 ? '' : 's'}, ` +
    `${records(variant.pooled_record_count)} in all`
  const [head, ...others] = variant.current
  if (!head) {
    return {
      countLine: variant.pooled_record_count > 0 ? 'no current variant' : null,
      heading: null,
      more: null,
      tooltip: `${all}. None is current: the pinned selection matches no records. ` +
        'Right-click → Variants to see them.',
    }
  }
  if (variant.variant_count <= 1) {
    return { countLine: records(head.record_count), heading: null, more: null, tooltip: `${all}.` }
  }
  const badge = statusBadge(head, variant.has_default)
  const how = badge.code === 'pinned'
    ? ' (pinned)'
    : badge.code === 'default'
      ? ` (via the pin on ${variant.default_sources.join(', ')})`
      : ''
  const alsoCurrent = others.length > 0
    ? ` Also current: ${others.map(c => `V${c.ordinal}`).join(', ')}.`
    : ''
  return {
    countLine: `${GLYPH[badge.code] ?? ''}V${head.ordinal} of ${variant.variant_count} · ${records(head.record_count)}`,
    heading: cardHeading(head),
    more: others.length > 0 ? `+${others.length} more current` : null,
    tooltip: `V${head.ordinal} is current${how}. ${all}.${alsoCurrent} ` +
      'Right-click → Variants to see them.',
  }
}
