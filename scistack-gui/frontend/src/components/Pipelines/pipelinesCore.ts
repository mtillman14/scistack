/**
 * The rules of the Pipelines list and the tab strip, with no React and no
 * requests (tested by pipelinesList.test.ts).
 *
 * Every pipeline here is a top-level one. Which of them are open is the
 * backend's answer (`list_hypotheses`, the `open` field, saved with the
 * project); nothing here keeps its own idea of it.
 */

export interface PipelineRow {
  pipeline_id: string
  name: string
  /** Whether it has a tab. A closed one differs in nothing else. */
  open: boolean
  /** Shown as the Description. */
  research_question: string
  /** The key values its steps run within (`{task: ["ROM"]}`); {} for none. */
  key_scope?: Record<string, string[]>
}

/** `list_hypotheses`. */
export interface PipelineListReply {
  hypotheses: PipelineRow[]
  /** Nobody has done anything here yet: the start screen shows. */
  new_project: boolean
  key_scope_choices?: Record<string, string[]>
}

/** The pipelines whose name or description contains *query*, open and closed
 *  apart. */
export function listGroups(rows: PipelineRow[], query: string): { open: PipelineRow[]; closed: PipelineRow[] } {
  const wanted = query.trim().toLowerCase()
  const found = rows.filter(r =>
    r.name.toLowerCase().includes(wanted) || (r.research_question ?? '').toLowerCase().includes(wanted))
  return { open: found.filter(r => r.open), closed: found.filter(r => !r.open) }
}

/**
 * The tab to be on now that the list says *next*; null is the start screen.
 *
 * - The tab the user is on is still open: stay.
 * - It was closed, or is gone (undo): the one after it, else the one before.
 * - Nothing was on screen: a pipeline that has just been opened, else nothing.
 * - *before* is null (the page has just loaded): the first open one, or the
 *   start screen when the project is brand new.
 */
export function tabAfter(before: PipelineRow[] | null, next: PipelineListReply, current: string | null): string | null {
  const open = next.hypotheses.filter(r => r.open).map(r => r.pipeline_id)
  if (current !== null) {
    if (open.includes(current)) return current
    const order = (before ?? []).map(r => r.pipeline_id)
    const at = order.indexOf(current)
    const neighbours = at < 0 ? [] : [...order.slice(at + 1), ...order.slice(0, at).reverse()]
    return neighbours.find(id => open.includes(id)) ?? open[0] ?? null
  }
  if (before === null) return next.new_project ? null : open[0] ?? null
  const had = new Set(before.filter(r => r.open).map(r => r.pipeline_id))
  return open.find(id => !had.has(id)) ?? null
}

/** Whether a pipeline has another name than before: a canvas it is placed on
 *  shows that name, so it must be drawn again. */
export function renamed(before: PipelineRow[] | null, next: PipelineRow[]): boolean {
  const names = new Map((before ?? []).map(r => [r.pipeline_id, r.name]))
  return next.some(r => names.has(r.pipeline_id) && names.get(r.pipeline_id) !== r.name)
}

/** What "+ New" should do: a brand-new project's empty `main` takes the name,
 *  so no stray `main` is left beside it (decision D2). */
export function newPipelineStep(reply: PipelineListReply): { rename: string } | 'create' {
  return reply.new_project && reply.hypotheses.length === 1
    ? { rename: reply.hypotheses[0].pipeline_id }
    : 'create'
}

export interface ImportReply {
  pipeline_id: string
  reused: { pipelines: string[]; constants: string[]; path_inputs: string[]; sweeps: string[] }
  unresolved_labels: string[]
}

/** What to tell the user after an import; '' when there is nothing to say. */
export function importNotes(r: ImportReply): string {
  const parts: string[] = []
  if (r.reused.pipelines.length > 0) {
    parts.push(`Reused ${r.reused.pipelines.length} existing pipeline(s) with identical content (kept the local copy instead of duplicating): ${r.reused.pipelines.join(', ')}`)
  }
  const globals = [...r.reused.constants, ...r.reused.path_inputs, ...r.reused.sweeps]
  if (globals.length > 0) {
    parts.push(`Reused ${globals.length} existing local definition(s) by name (kept as-is): ${globals.join(', ')}`)
  }
  if (r.unresolved_labels.length > 0) {
    parts.push(`${r.unresolved_labels.length} function/variable name(s) not found locally yet: ${r.unresolved_labels.join(', ')}`)
  }
  return parts.join('\n\n')
}
