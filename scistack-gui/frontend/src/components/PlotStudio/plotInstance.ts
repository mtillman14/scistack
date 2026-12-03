/**
 * Plot Studio opened on an INSTANCE of a saved plot's generated function
 * (plan `.claude/plan-plot-canvas-display-text.md`, stage 3; backend
 * `plot_instance_service`).
 *
 * The saved plot owns the shared look; the canvas owns each instance's data,
 * name and text. A text field the node's Parameter edges set is shown
 * read-only here ("Set on the canvas", D9), and a save goes back to the
 * instance it was opened from (F4). Pure: no React, so `npm test` runs it.
 */

/** `describe.plot_instance` (custom_plot_service._seed_instance). */
export interface PlotInstance {
  plot_id: string
  node_id: string
  /** `{param: PathOutput name}` — the instance's figure name(s). */
  names: Record<string, string>
  /** The `CANVAS_TEXT_FIELDS` the node's Parameter edges set. */
  read_only: string[]
  notes: string[]
}

export interface FieldState {
  readOnly: boolean
  /** Shown beside a read-only field; null when the field is editable here. */
  hint: string | null
}

/** Whether Plot Studio may edit `key`, and what to say when it may not. */
export function canvasFieldState(instance: PlotInstance | null | undefined, key: string): FieldState {
  if (!instance || !instance.read_only.includes(key)) return { readOnly: false, hint: null }
  return {
    readOnly: true,
    hint: `Set on the canvas: edit the Parameter wired to this node's "${key}" input.`,
  }
}

/** Extra `plot_saved_save` params: a save from an instance edits ITS saved
 *  plot's shared look and updates THIS node on the canvas. */
export function instanceSaveParams(
  instance: PlotInstance | null | undefined
): { node_id?: string; current_plot_id?: string; add_to_pipeline?: boolean } {
  if (!instance) return {}
  return { node_id: instance.node_id, current_plot_id: instance.plot_id, add_to_pipeline: true }
}

/** "my_thing_2" — the instance's figure name(s), for the rail's header. */
export function instanceLabel(instance: PlotInstance | null | undefined): string | null {
  if (!instance) return null
  const names = Object.values(instance.names ?? {})
  return names.length ? names.join(', ') : null
}
