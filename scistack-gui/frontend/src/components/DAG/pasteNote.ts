/** What `paste_nodes` returns (scope_service.paste_nodes). */
export interface PasteResult {
  node_id_map: Record<string, string>
  position?: { x: number; y: number }
  reconnected?: { source: string; target: string }[]
  unconnected?: { source: string; target: string }[]
}

/** The message after a paste that left inputs for the user, else null. */
export function pasteNote(pasted: number, unconnected: { source: string }[]): string | null {
  if (unconnected.length === 0) return null
  const names = [...new Set(unconnected.map(u => u.source || 'an unnamed node'))].sort()
  const n = unconnected.length
  return `Pasted ${pasted} node${pasted === 1 ? '' : 's'}. ${n} input${n === 1 ? '' : 's'} ` +
    `still need${n === 1 ? 's' : ''} a connection; they came from: ${names.join(', ')}.`
}
