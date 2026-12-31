/**
 * Per-node failure state for the canvas: the red badge on a function node and
 * the cards the step view shows.
 *
 * The wire shape is scifor's failure record (scifor/failures.py →
 * FailureGroup.to_dict), grouped by the backend
 * (scistack_gui/services/run_failures.py):
 * `run_done.failures = {by_node: {nodeId: [group]}, other: [group]}`.
 * `by_node` names EVERY node the run covered — an empty list means the node
 * ran clean — so `applyRunDone` only ASSIGNS; it never decides which nodes a
 * rerun replaces. See docs/claude/error-surfacing.md.
 */

export interface FailureFrame {
  file: string
  line: number
  function: string
  code: string
  origin: 'user' | 'framework' | 'library'
}

export interface FailureGroup {
  reason: string
  fn_name: string
  exc_type: string
  message: string
  no_data: boolean
  count: number
  combos: string[]
  user_frame: FailureFrame | null
  /** Who can fix it (scifor.failures.classify_blame) and its display text
   *  (worded by scistacklog.journal; never copied here). */
  blame?: string
  probable?: boolean
  blame_label?: string
  /** The kind of error in three words: "User Code Error" (scidb ERROR_LABELS). */
  error_label?: string
  /** A popup the error carries (scifor ActionableError.remedy); its wording
   *  is the exception's, rendered as is by RemedyDialog. */
  remedy?: Remedy | null
  node_id?: string | null
  target?: string
  // received: what the function was handed when it raised (names, types,
  // sizes; scifor.failures.describe_received). '' when not known.
  example?: { stage?: string; frames?: FailureFrame[]; metadata?: Record<string, string>; received?: string }
}

/** One way out in a remedy. `action` names a button the dialog offers; null =
 *  the step only explains. */
export interface RemedyStep {
  title: string
  text: string
  // 'distribute_rows': turn on the node's distribute run option (backend
  // set_distribute) and run it again (RERUN_NODE_EVENT).
  // 'change_schema_keys': open the SchemaKeysDialog (an empty dataset can
  // change its keys; one that holds data can add keys; backend
  // schema_key_proposal, change_schema_keys).
  action?: 'reveal_function' | 'distribute_rows' | 'change_schema_keys' | null
  // The label of the action's button, when the backend wants one.
  button?: string
  // 'distribute_rows': the key the rows are numbered at (distribute="<key>").
  distribute_to?: string
}

/** Asks one FunctionNode to run again, optionally with run options patched
 *  for that run (the node's saved options are changed separately). The node
 *  owns its run; anything else (the RemedyDialog) only asks. */
export const RERUN_NODE_EVENT = 'scistack:rerun-node'

export interface RerunNodeDetail {
  nodeId: string
  runOptions?: Record<string, unknown>
}

export interface Remedy {
  kind: string
  title: string
  explanation: string
  items: { location: string; count: number; differing_columns: string[] }[]
  n_more: number
  steps: RemedyStep[]
  // Duplicate-location remedies: the loaded data's columns (in order), the
  // dataset's current keys, and whether the dataset still holds no data.
  data_columns?: string[]
  schema_keys?: string[]
  dataset_empty?: boolean
}

/** The popup a run asks for: its node ('' = node-less) and failure group. */
export interface RemedyTarget {
  nodeId: string
  group: FailureGroup
}

export interface RunFailuresWire {
  by_node: Record<string, FailureGroup[]>
  other: FailureGroup[]
}

/** The small per-combo form a `combo_skip` progress event carries. */
export interface SkipFailure {
  reason: string
  no_data: boolean
  user_frame: FailureFrame | null
}

export interface NodeFailures {
  /** Final groups from run_done; empty while a run is still live. */
  groups: FailureGroup[]
  /** Failed combos counted live from combo_skip, until run_done replaces it. */
  liveCount: number
  stopped: boolean
}

export type FailureState = Record<string, NodeFailures>

/** Key for groups the run could not attach to a node. */
export const OTHER_KEY = ''

export function readRunFailures(raw: unknown): RunFailuresWire {
  const value = (raw ?? {}) as Partial<RunFailuresWire>
  return {
    by_node: value.by_node && typeof value.by_node === 'object' ? value.by_node : {},
    other: Array.isArray(value.other) ? value.other : [],
  }
}

/** A run of this node started: its old badge goes. */
export function clearNode(state: FailureState, nodeId: string): FailureState {
  if (!(nodeId in state)) return state
  const next = { ...state }
  delete next[nodeId]
  return next
}

/** A combo failed mid-run: bump the live count (no-data is not a failure). */
export function noteSkip(state: FailureState, nodeId: string, failure: SkipFailure | null | undefined): FailureState {
  if (!failure || failure.no_data) return state
  const prev = state[nodeId] ?? { groups: [], liveCount: 0, stopped: false }
  return { ...state, [nodeId]: { ...prev, liveCount: prev.liveCount + 1 } }
}

/** run_done: every covered node is assigned its final groups. */
export function applyRunDone(state: FailureState, failures: RunFailuresWire, stopped: boolean): FailureState {
  const next = { ...state }
  const assign = (key: string, groups: FailureGroup[]) => {
    const failed = groups.filter(g => !g.no_data)
    if (failed.length) next[key] = { groups: failed, liveCount: 0, stopped }
    else delete next[key]
  }
  for (const [nodeId, groups] of Object.entries(failures.by_node)) assign(nodeId, groups)
  assign(OTHER_KEY, failures.other)
  return next
}

/** What the badge shows: final count once known, else the live count. */
export function failedCount(entry: NodeFailures | undefined): number {
  if (!entry) return 0
  if (entry.groups.length) return entry.groups.reduce((n, g) => n + (g.count || 0), 0)
  return entry.liveCount
}

/** The badge: `2 combos failed · User Code Error`. While the run is going the
 *  kind is not known yet, so only the count shows. */
export function failedText(entry: NodeFailures): string {
  const n = failedCount(entry)
  const kinds = [...new Set(entry.groups.map(g => g.error_label).filter(Boolean))]
  return `${n} combo${n === 1 ? '' : 's'} failed${entry.stopped ? ' (stopped)' : ''}`
    + (kinds.length ? ` · ${kinds.join(', ')}` : '')
}

export type FrameSegment =
  | { kind: 'frame'; frame: FailureFrame }
  | { kind: 'collapsed'; frames: FailureFrame[] }

/**
 * User frames are shown; each run of consecutive framework/library frames
 * collapses into one expandable segment.
 */
export function segmentFrames(frames: FailureFrame[]): FrameSegment[] {
  const out: FrameSegment[] = []
  for (const frame of frames) {
    if (frame.origin === 'user') {
      out.push({ kind: 'frame', frame })
      continue
    }
    const last = out[out.length - 1]
    if (last && last.kind === 'collapsed') last.frames.push(frame)
    else out.push({ kind: 'collapsed', frames: [frame] })
  }
  return out
}

/**
 * run_done: the first failure group that carries a remedy, in node order
 * then node-less — the popup NodeFailuresContext opens. null = no popup.
 */
export function firstRemedy(failures: RunFailuresWire): RemedyTarget | null {
  const has = (g: FailureGroup) => Boolean(g.remedy && g.remedy.kind)
  for (const [nodeId, groups] of Object.entries(failures.by_node)) {
    const group = groups.find(has)
    if (group) return { nodeId, group }
  }
  const group = failures.other.find(has)
  return group ? { nodeId: OTHER_KEY, group } : null
}
