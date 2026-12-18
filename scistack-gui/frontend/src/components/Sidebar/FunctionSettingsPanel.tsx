/**
 * FunctionSettingsPanel — shown in the sidebar when a function node is selected.
 *
 * Sections:
 *   1. Variants — read-only Cartesian product of constant node values and multi-type inputs.
 *   2. Filters — where= filters, one row each; several rows mean AND.
 *      Read from the STORED config by every run path (where_service.py).
 *   3. Schema keys — which schema locations the node runs at, chosen in
 *      the same two-pane picker the plotting tab uses.
 *   4. Run Options — dry_run, save, distribute toggles.
 *
 * Schema selection, where filters, and run options are stored on the function
 * node's data so they persist across selection changes and are available to
 * handleRun.
 */

import { useEffect, useState, useCallback } from 'react'
import { useReactFlow } from '@xyflow/react'
import { callBackend } from '../../api'
import { useCommittedInput } from '../../hooks/useCommittedInput'
import { useScope } from '../../context/ScopeContext'
import SchemaLocationPicker from '../PlotStudio/SchemaLocationPicker'
import {
  type LocationSelection,
  asSelection,
  describeSelection,
  isInert,
} from '../PlotStudio/locationSelection'
import { openDataPreview } from '../DataPreview/dataPreview'
import ColumnChecklist from './ColumnChecklist'
import { describeColumnSelection } from './columnSelectionText'
import { colNamesAfterSelectionChange, hasIterateInput, withColName } from './colNameInputs'
import { currentPorts, movePort, newPortName, renamePort } from './outputPorts'
import FigureOutputSection from './FigureOutputSection'
import { defaultOutputName, outputNameProblem, type FigureOutput } from './outputName'
import {
  addColumnToGroup,
  describeOverlaps,
  describePlan,
  groupsFromSelection,
  moveGroup,
  removeColumnFromGroup,
  removeGroup,
  renameGroup,
  sameSelection,
  selectionFromGroups,
  type ColumnGroup,
  type GroupPlan,
} from './columnGroups'
import PanelHeader, { SECTION_ATTR, SectionBadges } from './PanelHeader'
import { badgesFor, functionBadges } from './sidebarBadges'
import { useRunOptionDefaults } from '../../hooks/useRunOptionDefaults'
import { levelBoxes } from './schemaLevelBoxes'
import {
  CHOOSE_A_KEY,
  type DistributeValue,
  distributeChoices,
  distributeFromSelect,
  distributeSelectValue,
} from './distributeTarget'

/** `get_schema_level`: the level a Run of this node would iterate, and why. */
interface ResolvedSchemaLevel {
  state: 'unset' | 'one_call' | 'keys'
  keys: string[]
  rule: string
  schema_keys: string[]
  /** What Plot and Stat Studio call the ticked keys (scistackplot.role_labels). */
  iterate_label?: string
  /** Keys to show a checkbox for, from the schema tree (absent: every key). */
  offered?: string[]
  /** Offered keys whose tick would be incoherent, with the reason (a tooltip). */
  disabled?: Record<string, string>
  /** Keys the Distribute target dropdown offers (scifor.distribute_target_choices). */
  distribute_targets?: string[]
}

interface VariantRow {
  [constantName: string]: string
}

interface HiddenCombo {
  node_id: string
  variant_key: Record<string, string>
}

/**
 * Which schema locations this node runs at: ragged `include` prefixes plus a
 * standing `exclude_levels` rule, the same pair the plotting tab stores.
 *
 * Replaces the old per-key `SchemaFilter`, which could only express a
 * Cartesian product — so "all of subject 01, plus trial 3 of subject 02" was
 * not sayable, and unticking one trial of one subject dropped that trial from
 * every subject. See docs/claude/location-filter-semantics.md.
 */
export type SchemaSelection = LocationSelection

type BooleanRunOption = 'dry_run' | 'save' | 'as_table' | 'skip_computed'

export interface RunOptions {
  dry_run: boolean
  save: boolean
  // false or a schema key name (distribute="trial"); a stored true is from
  // before 2026-12-06 and is refused by the run. See distributeTarget.ts.
  distribute: DistributeValue
  as_table: boolean
  // Not identity: skip combos whose result is already up to date (scidb's
  // default is on: get_run_option_defaults). Off recomputes everything.
  skip_computed: boolean
  // Not identity: stops the run at the first failing combo. Read by the
  // backend's run_failures.on_error_from_config (one reader).
  on_error?: 'continue' | 'stop'
  // Not identity: two result rows at one location become one record whose
  // differing values are lists (scidb.combine). Read by the backend's
  // run_failures.on_duplicate_from_config (one reader).
  on_duplicate?: 'error' | 'combine'
}

export interface WhereFilter {
  variable: string
  // One column of a table variable (`Gait["Side"] == "L"`); absent or
  // empty = the variable's own value.
  column?: string | null
  op: string
  value: string
}

/**
 * One parameter's column pick — `MyVar["col"]` / `MyVar[["a","b"]]` when
 * `iterate` is false, `MyVar.for_columns([...])` when it is true.
 *
 * Empty `columns` with `iterate: false` means "the whole variable" and is
 * stored as no entry at all, so an untouched parameter and one whose columns
 * were all unticked cannot differ (the backend's
 * `domain/column_selection.normalize` drops it too, from the other side).
 *
 * Empty `columns` WITH `iterate` is meaningful and IS stored: it means every
 * data column, one call each, resolved at for_each time.
 */
export interface ColumnSelection {
  columns: string[]
  iterate: boolean
  // for_columns column groups (columnGroups.ts); absent when every column
  // is its own group.
  groups?: ColumnGroup[]
}

export type ColumnSelectionMap = Record<string, ColumnSelection>

/**
 * A saved column selection the node's LAST RUN did not use, per parameter.
 *
 * Decision A of docs/claude/intent-and-fact.md: a script run ignores GUI
 * intent, so the canvas can hold a statement the data does not reflect. The
 * backend (graph_builder.mark_unused_intent) says which, and why:
 *   script_run    — the last run read source only;
 *   changed_since — stated after the last run, not yet run;
 *   never_run     — this function has no recorded run at all.
 * Silence here is the bug class this model exists to kill, so it is shown
 * beside the selection, not hidden in a log.
 */
export interface UnusedIntent {
  stated: ColumnSelection
  recorded: ColumnSelection | null
  origin: string | null
  reason: 'script_run' | 'changed_since' | 'never_run'
}

export type UnusedIntentMap = Record<string, UnusedIntent>

// The one spelling of a selection lives in columnSelectionText.ts (pure, so
// the Merge node's port labels share it); re-exported for existing callers.
export { describeColumnSelection }

interface VariableColumns {
  ok: boolean
  error?: string
  data_columns?: string[]
  schema_keys?: string[]
  note?: string
}

// The comparisons scidb.model.filters.FILTER_OPS accepts.
const OPERATORS = ['==', '!=', '<', '<=', '>', '>='] as const

interface Props {
  id: string
  label: string
  variants: VariantRow[]
  constantNames: string[]
  inputTypeNames: string[]
  schemaSelection: SchemaSelection | null
  schemaLevel: string[] | null    // which schema keys to iterate over; null = all
  whereFilters: WhereFilter[]
  // What the node STORES; unset options are the backend's defaults
  // (useRunOptionDefaults), never a literal here.
  runOptions?: Partial<RunOptions>
  // plot_ / stat_ endpoint: the header says so, and the preview sits under it.
  endpointKind?: 'plot' | 'stat'
  belowHeader?: React.ReactNode
  inputParams: Record<string, string>
  columnSelections: ColumnSelectionMap
  // The node's output types, in the order its handles (and a run) list them;
  // split column groups pair with them by position.
  outputTypes?: string[]
  // Python ports declared on the node (outputPorts); absent = automatic.
  outputPorts?: string[]
  // MATLAB nodes take their outputs from the signature: no Outputs section.
  isMatlab?: boolean
  // Set when the newest run listed the outputs in another order (3a).
  outputOrderNote?: string
  // Parameters that receive the current for_columns column name (deferred
  // ColName()) — the `colname` intent aspect, blob key `colNameInputs`.
  colNameInputs: string[]
  // Parameters that receive an output path (PathOutput) — the `pathoutput`
  // intent aspect, blob key `pathOutputs`: {param: template}.
  pathOutputs?: Record<string, string>
  // Each output path's NAME (the figure's identity), blob key `pathOutputNames`.
  pathOutputNames?: Record<string, string>
  // Each output path's file types, blob key `pathOutputFormats`.
  pathOutputFormats?: Record<string, string[]>
  /** A plot_ node's Output section, resolved by the backend. */
  figureOutput?: FigureOutput
  unusedIntent?: UnusedIntentMap
  /** Stored run options the last saved run did not use; absent = none. */
  unreflectedRunOptions?: Record<string, { stated: unknown; recorded: unknown }>
}

interface SchemaInfo {
  keys: string[]
  values: Record<string, unknown[]>
}

interface VariableInfo {
  variable_name: string
}

interface WhereFilterRowProps {
  nodeId: string
  index: number
  filter: WhereFilter
  variableNames: string[]
  onUpdateCanvas: (index: number, patch: Partial<WhereFilter>) => void
  onUpdate: (index: number, patch: Partial<WhereFilter>) => void
  onRemove: (index: number) => void
  isValidVar: boolean
}

function WhereFilterRow({ nodeId, index, filter, variableNames, onUpdateCanvas, onUpdate, onRemove, isValidVar }: WhereFilterRowProps) {
  const varInput = useCommittedInput({
    initialValue: filter.variable,
    resetKey: `${nodeId}-${index}-var`,
    onLiveChange: val => onUpdateCanvas(index, { variable: val }),
    onSave: val => onUpdate(index, { variable: val }),
  })

  const valInput = useCommittedInput({
    initialValue: filter.value,
    resetKey: `${nodeId}-${index}-val`,
    onLiveChange: val => onUpdateCanvas(index, { value: val }),
    onSave: val => onUpdate(index, { value: val }),
  })

  // A table variable's columns, read live like the Inputs section's picker
  // (variable_service.input_columns). A variable holding one value has one
  // column and gets no picker.
  const [columns, setColumns] = useState<string[]>([])
  useEffect(() => {
    let stale = false
    if (!isValidVar || filter.variable === '') { setColumns([]); return }
    callBackend('get_variable_columns', { variable_type: filter.variable })
      .then(d => { if (!stale) setColumns((d as VariableColumns).data_columns ?? []) })
      .catch(() => { if (!stale) setColumns([]) })
    return () => { stale = true }
  }, [filter.variable, isValidVar])
  const column = filter.column ?? ''
  const showColumn = columns.length > 1 || column !== ''

  return (
    <div style={filterRowStyle}>
      <input
        list="where-filter-variables"
        style={{
          ...filterVarInputStyle,
          ...(filter.variable !== '' && !isValidVar ? { borderColor: '#dc2626' } : {}),
        }}
        placeholder="Variable"
        {...varInput}
      />
      {showColumn && (
        <select
          style={filterColumnSelectStyle}
          value={column}
          title="Which column of the table to compare"
          onChange={e => onUpdate(index, { column: e.target.value || null })}
        >
          <option value="">column&</option>
          {column !== '' && !columns.includes(column) && (
            <option value={column}>{column}</option>
          )}
          {columns.map(c => (
            <option key={c} value={c}>{c}</option>
          ))}
        </select>
      )}
      <select
        style={filterOpSelectStyle}
        value={filter.op}
        onChange={e => onUpdate(index, { op: e.target.value })}
      >
        {OPERATORS.map(op => (
          <option key={op} value={op}>{op}</option>
        ))}
      </select>
      <input
        style={filterValueInputStyle}
        placeholder="value"
        {...valInput}
      />
      <button
        style={filterRemoveBtnStyle}
        onClick={() => onRemove(index)}
        title="Remove filter"
      >&times;</button>
    </div>
  )
}

/**
 * The output path one parameter receives — `PathOutput(template)` in code.
 * `{key}` placeholders fill per call; a relative path goes under the
 * project's output folder (Paths popup). Committed on Enter or blur; blank
 * clears it. Shown on any row that already has one (backend:
 * domain/pathoutput_inputs.py); a plot_ node's is in its Output section.
 */
function OutputPathField({ param, template, onCommit, name, onCommitName }: {
  param: string
  template: string
  onCommit: (param: string, template: string) => void
  /** The output's NAME (its identity); editable once a template is stated. */
  name?: string
  onCommitName?: (param: string, name: string) => void
}) {
  const [draft, setDraft] = useState(template)
  useEffect(() => { setDraft(template) }, [template])
  const [nameDraft, setNameDraft] = useState(name ?? '')
  useEffect(() => { setNameDraft(name ?? '') }, [name])
  const nameProblem = outputNameProblem(nameDraft)
  const commit = () => {
    if (draft.trim() !== template) onCommit(param, draft)
  }
  const commitName = () => {
    if (!onCommitName || nameProblem || nameDraft === name) return
    onCommitName(param, nameDraft)
  }
  return (
    <>
    {onCommitName && (
      <div style={{ display: 'flex', alignItems: 'center', gap: 6, margin: '2px 0 2px 0' }}>
        <span style={{ fontSize: 11, color: '#888', whiteSpace: 'nowrap' }}>name</span>
        <input
          type="text"
          value={nameDraft}
          title={nameProblem ?? 'Which figure this is. Renaming makes a new figure; the old one stays in history.'}
          onChange={e => setNameDraft(e.target.value)}
          onBlur={commitName}
          onKeyDown={e => {
            if (e.key === 'Enter') (e.target as HTMLInputElement).blur()
            if (e.key === 'Escape') setNameDraft(name ?? '')
          }}
          style={{
            flex: 1, minWidth: 0, background: '#0e0e20', color: '#ccc',
            border: `1px solid ${nameProblem ? '#a55' : '#3a3a5a'}`, borderRadius: 4,
            padding: '2px 6px', fontSize: 11, fontFamily: 'monospace',
          }}
        />
      </div>
    )}
    <div style={{ display: 'flex', alignItems: 'center', gap: 6, margin: '2px 0 6px 0' }}>
      <span style={{ fontSize: 11, color: '#888', whiteSpace: 'nowrap' }}>output path</span>
      <input
        type="text"
        value={draft}
        placeholder="plots/{subject}.png"
        title={
          'The file path this argument receives on each call. {key} placeholders '
          + '(e.g. {subject}) are filled per call; a relative path is written under the '
          + "project's output folder (set in Paths). Blank: not an output path."
        }
        onChange={e => setDraft(e.target.value)}
        onBlur={commit}
        onKeyDown={e => {
          if (e.key === 'Enter') (e.target as HTMLInputElement).blur()
          if (e.key === 'Escape') setDraft(template)
        }}
        style={{
          flex: 1,
          minWidth: 0,
          background: '#0e0e20',
          color: '#ccc',
          border: '1px solid #3a3a5a',
          borderRadius: 4,
          padding: '2px 6px',
          fontSize: 11,
          fontFamily: 'monospace',
        }}
      />
    </div>
    </>
  )
}

interface ColumnSelectRowProps {
  param: string
  variableType: string
  columns: VariableColumns | undefined
  selection: ColumnSelection | undefined
  onChange: (param: string, next: ColumnSelection | null) => void
  // ColName offered on this (unbound) row: some other input iterates.
  colNameAvailable: boolean
  isColName: boolean
  onColNameChange: (param: string, on: boolean) => void
  // The node's output types, in the order a run pairs split groups with them.
  outputNames: string[]
}

/**
 * One row of the Inputs section: which columns of `variableType` this
 * parameter receives.
 *
 * The column list is whatever the backend read live from `_variables.dtype`
 * (`variable_service.input_columns`) — never a list this component guessed.
 * A scalar/array-stored variable reports its single class-named column plus
 * the note saying why, which is why an "empty" picker still shows one row
 * instead of looking broken.
 */
function ColumnSelectRow({ param, variableType, columns, selection, onChange, colNameAvailable, isColName, onColNameChange, outputNames }: ColumnSelectRowProps) {
  const [open, setOpen] = useState(false)
  const available = columns?.data_columns ?? []
  const loaded = columns !== undefined
  const resolvable = loaded && columns.ok && available.length > 0
  const picked = selection?.columns ?? []
  const iterate = selection?.iterate ?? false
  // No variable type means the graph has no record of a variable feeding this
  // parameter — it is unwired, or it is fed by a PathInput/Parameter, which
  // the aggregate partitions out of `input_params` and the fill-in pass adds
  // back as an empty string. Either way there is no table to pick columns
  // from, so the row says so rather than spinning on a fetch it can't make.
  const unbound = !variableType

  // Emit through one funnel so the "empty + not iterating = no entry" rule
  // lives in exactly one place on this side, matching the backend's.
  const emit = useCallback((cols: string[], it: boolean) => {
    onChange(param, cols.length === 0 && !it ? null : { columns: cols, iterate: it })
  }, [param, onChange])

  // ---- Column groups (for_columns). The draft is edited here; it is SAVED
  // only when the backend's plan (scifor's rule) says it can run, so a
  // half-built group (no columns yet) is never stored.
  const [grouping, setGrouping] = useState(Boolean(selection?.groups?.length))
  const [draft, setDraft] = useState<ColumnGroup[]>(() => groupsFromSelection(selection))
  const [plan, setPlan] = useState<GroupPlan | null>(null)
  const outputsKey = outputNames.join('\u0001')
  const candidate = iterate
    ? (grouping ? selectionFromGroups(draft, outputNames.length) : selection)
    : undefined
  const candidateKey = JSON.stringify(candidate ?? null)
  useEffect(() => {
    if (!candidate) {
      setPlan(null)
      return
    }
    let cancelled = false
    callBackend('plan_column_groups', { selection: candidate, output_names: outputNames })
      .then(raw => {
        const res = raw as GroupPlan
        if (cancelled) return
        setPlan(res)
        const stored = (res.selection ?? candidate) as ColumnSelection
        if (grouping && res.ok && !sameSelection(stored, selection)) {
          console.info('[FunctionSettings] column groups saved for', param, stored)
          onChange(param, stored)
        }
      })
      .catch(err => console.error('[FunctionSettings] plan_column_groups failed:', err))
    return () => { cancelled = true }
    // candidateKey/outputsKey stand for candidate/outputNames' content.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [candidateKey, outputsKey])

  const startGrouping = useCallback(() => {
    setDraft(groupsFromSelection(selection))
    setGrouping(true)
  }, [selection])
  const stopGrouping = useCallback(() => {
    setGrouping(false)
    // Back to a plain list: every grouped column, one call each.
    emit(selectionFromGroups(draft, outputNames.length).columns, true)
  }, [draft, outputNames.length, emit])

  return (
    <div style={styles.inputRow}>
      <div style={styles.inputRowHead}>
        <span style={styles.inputParamName} title={`${param}: ${variableType || 'not wired'}`}>
          {param}
        </span>
        <span style={styles.inputTypeName}>{variableType || '—'}</span>
        {unbound && (colNameAvailable || isColName) ? (
          // No variable feeds this row, and another input runs once per
          // column: it may instead receive that column's NAME, as
          // `ColName()` does in code. Still shown when the iterate input has
          // gone (isColName without colNameAvailable) so a stale choice can
          // be set back — the backend ignores it with a WARN meanwhile.
          <select
            style={{ ...styles.columnPickBtn, ...(isColName ? styles.colNameSelected : {}) }}
            value={isColName ? 'colname' : 'na'}
            onChange={e => onColNameChange(param, e.target.value === 'colname')}
            title={
              colNameAvailable
                ? 'ColName: on each per-column call this parameter receives the '
                  + 'name of the column being processed, as a string.'
                : 'No input runs once per column any more, so ColName has '
                  + 'nothing to resolve to and is ignored. Set this back to n/a.'
            }
          >
            <option value="na">n/a</option>
            <option value="colname">ColName</option>
          </select>
        ) : (
        <button
          type="button"
          style={{ ...styles.columnPickBtn, ...(unbound ? styles.columnPickBtnInert : {}) }}
          disabled={unbound}
          onClick={() => setOpen(o => !o)}
          title={
            unbound
              ? 'No variable feeds this parameter, so there are no columns to '
                + 'pick. Only a variable-fed parameter can have a column selection.'
              : resolvable
                ? 'Choose which columns of this variable the function receives'
                : loaded
                  ? (columns?.error ?? 'No columns could be read for this variable.')
                  : 'Reading columns…'
          }
        >
          {unbound ? 'n/a' : describeColumnSelection(selection)}
          {unbound ? '' : ` ${open ? '▴' : '▾'}`}
        </button>
        )}
        {!unbound && variableType && (
          <button
            type="button"
            style={styles.columnPickBtn}
            onClick={() => openDataPreview({ variable: variableType, columns: picked, param })}
            title="Each column's types and sample values, and the first rows, as this input receives them"
          >
            Preview
          </button>
        )}
      </div>

      {open && !unbound && (
        <div style={styles.columnPanel}>
          {!loaded && <div style={styles.empty}>Reading columns…</div>}
          {loaded && !columns.ok && (
            <div style={styles.empty}>{columns.error ?? 'No columns available.'}</div>
          )}
          {resolvable && (
            <>
              <ColumnChecklist
                available={available}
                picked={picked}
                onChange={next => emit(next, iterate)}
                hideList={grouping}
              />
              {iterate && grouping && (
                <GroupEditor
                  groups={draft}
                  available={available}
                  outputNames={outputNames}
                  onChange={setDraft}
                />
              )}
              <label
                style={styles.optionLabel}
                title={
                  'Run the function once per column and reassemble the results '
                  + 'into ONE output variable whose data, per schema combo, is a '
                  + 'one-row table with the same column names as the source. '
                  + 'With no columns ticked this iterates every data column.'
                }
              >
                <input
                  type="checkbox"
                  checked={iterate}
                  onChange={() => emit(picked, !iterate)}
                  style={styles.checkbox}
                />
                <span style={styles.optionText}>Run once per column</span>
                <span style={styles.optionHint}>for_columns</span>
              </label>
              {iterate && (
                <label
                  style={styles.optionLabel}
                  title={
                    'Pass several columns to the function together (e.g. a score '
                    + 'with its date), one call per group. With one output each '
                    + 'group becomes a named column of it; with several outputs '
                    + 'each group saves to the output in the same position.'
                  }
                >
                  <input
                    type="checkbox"
                    checked={grouping}
                    onChange={() => (grouping ? stopGrouping() : startGrouping())}
                    style={styles.checkbox}
                  />
                  <span style={styles.optionText}>Group columns</span>
                </label>
              )}
              {iterate && plan && (
                <div style={plan.ok ? styles.columnNote : styles.groupError}>
                  {describePlan(plan, outputNames)}
                </div>
              )}
              {iterate && describeOverlaps(plan) && (
                <div style={styles.groupWarn}>{describeOverlaps(plan)}</div>
              )}
              {columns.note && <div style={styles.columnNote}>{columns.note}</div>}
            </>
          )}
        </div>
      )}
    </div>
  )
}

interface GroupEditorProps {
  groups: ColumnGroup[]
  available: string[]
  outputNames: string[]
  onChange: (next: ColumnGroup[]) => void
}

/**
 * One row per column group. With several outputs each row shows the output
 * it saves to (pairing is by position, so ↑↓ reorder it); with one output
 * the row's name field names its column. Validity is not decided here: the
 * row's parent shows the backend's plan and saves only a valid draft.
 */
function GroupEditor({ groups, available, outputNames, onChange }: GroupEditorProps) {
  const split = outputNames.length > 1
  return (
    <div style={styles.groupList}>
      {groups.map((g, i) => (
        <div key={i} style={styles.groupRow}>
          <span style={styles.groupLabel}>Group {i + 1}</span>
          {g.columns.map(col => (
            <span key={col} style={styles.groupChip}>
              {col}
              <button
                type="button"
                style={styles.groupChipRemove}
                title={`Remove ${col} from this group`}
                onClick={() => onChange(removeColumnFromGroup(groups, i, col))}
              >×</button>
            </span>
          ))}
          <select
            style={styles.groupAdd}
            value=""
            onChange={e => e.target.value && onChange(addColumnToGroup(groups, i, e.target.value))}
            title="Add a column to this group"
          >
            <option value="">+ column</option>
            {available.filter(c => !g.columns.includes(c)).map(c => (
              <option key={c} value={c}>{c}</option>
            ))}
          </select>
          {split ? (
            <span style={styles.groupTarget} title="Saved as this output (paired by position)">
              → {outputNames[i] ?? '(no output)'}
            </span>
          ) : (
            <input
              style={styles.groupName}
              value={g.name ?? g.columns[0] ?? ''}
              placeholder="column name"
              title="The name of this group's column in the output"
              onChange={e => onChange(renameGroup(groups, i, e.target.value))}
            />
          )}
          <button type="button" style={styles.columnActionBtn} disabled={i === 0}
            title="Move up" onClick={() => onChange(moveGroup(groups, i, -1))}>↑</button>
          <button type="button" style={styles.columnActionBtn} disabled={i === groups.length - 1}
            title="Move down" onClick={() => onChange(moveGroup(groups, i, 1))}>↓</button>
          <button type="button" style={styles.columnActionBtn}
            title="Remove this group" onClick={() => onChange(removeGroup(groups, i))}>✕</button>
        </div>
      ))}
      <button
        type="button"
        style={styles.columnActionBtn}
        onClick={() => onChange([...groups, { columns: [] }])}
      >+ Add group</button>
    </div>
  )
}

/**
 * A Python function node's output ports (.claude/plan-python-output-ports.md):
 * one row per port, in return order. Inputs come from the signature; a
 * Python function declares no outputs, so they are named here. Every edit
 * saves the whole list (`set_output_ports`), seeded from the ports shown;
 * a rename re-points the port's edges server-side, so its connection stays.
 */
function OutputPortsSection({ nodeId, ports, note }: { nodeId: string; ports: string[]; note?: string }) {
  const [names, setNames] = useState(ports)
  const [error, setError] = useState<string | null>(null)
  const portsKey = ports.join('\u0001')
  useEffect(() => {
    setNames(ports)
    // portsKey stands for the ports' content.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [portsKey])
  const save = useCallback((next: string[], renames: Record<string, string> = {}) => {
    setError(null)
    console.info('[FunctionSettings] set_output_ports', nodeId, next, renames)
    callBackend('set_output_ports', { node_id: nodeId, ports: next, renames })
      .catch(err => {
        setNames(ports)
        setError(String((err as Error)?.message ?? err))
      })
  }, [nodeId, ports])
  return (
    <section style={styles.section}>
      <div style={styles.sectionTitle}>Outputs</div>
      <div style={styles.hint}>
        Each port is one value the function returns, in order. Connect each
        port to the variable it saves to.
      </div>
      {names.map((name, i) => (
        <div key={i} style={styles.groupRow}>
          <input
            style={styles.groupName}
            value={name}
            title="The name of this return value"
            onChange={e => setNames(names.map((n, k) => (k === i ? e.target.value : n)))}
            onBlur={e => {
              const r = renamePort(ports, i, e.target.value)
              if (Object.keys(r.renames).length > 0) save(r.ports, r.renames)
              else setNames(ports)
            }}
            onKeyDown={e => { if (e.key === 'Enter') (e.target as HTMLInputElement).blur() }}
          />
          <button type="button" style={styles.columnActionBtn} disabled={i === 0}
            title="Move up" onClick={() => save(movePort(ports, i, -1))}>↑</button>
          <button type="button" style={styles.columnActionBtn} disabled={i === ports.length - 1}
            title="Move down" onClick={() => save(movePort(ports, i, 1))}>↓</button>
          <button type="button" style={styles.columnActionBtn} disabled={ports.length === 1}
            title="Remove this output" onClick={() => save(ports.filter((_, k) => k !== i))}>✕</button>
        </div>
      ))}
      <button type="button" style={styles.columnActionBtn}
        onClick={() => save([...ports, newPortName(ports)])}>+ output</button>
      {note && <div style={styles.groupWarn}>{note}</div>}
      {error && <div style={styles.groupError}>{error}</div>}
    </section>
  )
}

/**
 * "Stated here, not used by the last run." One line under a parameter whose
 * saved selection is not what the data reflects — the two facts and the
 * reason, never a silent chip. Wording per reason:
 *   script_run    — the last run came from a script, which reads source
 *                   only (decision A); the selection applies to GUI runs.
 *   changed_since — the selection was changed after the last run.
 *   never_run     — nothing has run yet.
 */
function UnusedIntentNote({ param, note }: { param: string; note: UnusedIntent }) {
  const stated = describeColumnSelection(note.stated)
  const recorded = note.recorded ? describeColumnSelection(note.recorded) : 'the whole variable'
  let text: string
  if (note.reason === 'script_run') {
    text = `Not used by the last run: it ran from a script, which reads source only, and bound ${recorded}. This selection (${stated}) applies when ${param} is run from here.`
  } else if (note.reason === 'changed_since') {
    text = `Changed since the last run, which bound ${recorded}. Run again to apply ${stated}.`
  } else {
    text = `Not run yet — ${stated} will apply on the first run from here.`
  }
  return (
    <div
      style={unusedIntentStyle}
      title={`stated: ${JSON.stringify(note.stated)} · last run (${note.origin ?? 'none'}) recorded: ${JSON.stringify(note.recorded)}`}
    >
      <span style={unusedIntentBadgeStyle}>not reflected</span> {text}
    </div>
  )
}

/** A run option's value in words: false / [] is "off", true is "on". */
function describeRunOption(value: unknown): string {
  if (value === false || value == null || (Array.isArray(value) && value.length === 0)) return 'off'
  if (value === true) return 'on'
  return Array.isArray(value) ? value.join(', ') : String(value)
}

const unusedIntentStyle: React.CSSProperties = {
  fontSize: 10,
  color: '#92400e',
  background: '#fffbeb',
  border: '1px solid #fcd34d',
  borderRadius: 3,
  padding: '3px 6px',
  margin: '2px 0 6px 0',
  lineHeight: 1.35,
}

const unusedIntentBadgeStyle: React.CSSProperties = {
  fontWeight: 600,
  textTransform: 'uppercase',
  letterSpacing: 0.3,
  marginRight: 4,
}

export default function FunctionSettingsPanel({ id, label, variants, constantNames, inputTypeNames, schemaSelection, schemaLevel, whereFilters, runOptions: storedRunOptions, endpointKind, belowHeader, inputParams, columnSelections, colNameInputs, pathOutputs = {}, figureOutput, pathOutputNames = {}, pathOutputFormats = {}, unusedIntent, unreflectedRunOptions, outputTypes = [], outputPorts, isMatlab = false, outputOrderNote }: Props) {
  const { setNodes } = useReactFlow()
  const { markNodeDirty, clearNodeDirty } = useScope()
  const [schema, setSchema] = useState<SchemaInfo | null>(null)
  const [variableNames, setVariableNames] = useState<string[]>([])
  // Stored options over the served defaults. Only read once `defaults` has
  // arrived: the Run Options section waits for it rather than guessing.
  const defaults = useRunOptionDefaults()
  const runOptions = { ...(defaults ?? {}), ...(storedRunOptions ?? {}) } as RunOptions
  // Where the function is declared, for the header (get_function_source is
  // the one owner: it unwraps library wrappers and knows MATLAB).
  const [fnSource, setFnSource] = useState<{ file: string; line: number | null } | null>(null)
  useEffect(() => {
    let cancelled = false
    setFnSource(null)
    callBackend('get_function_source', { name: label })
      .then(d => {
        const r = d as { ok: boolean; file?: string; line?: number }
        if (!cancelled && r.ok && r.file) setFnSource({ file: r.file, line: r.line ?? null })
      })
      .catch(err => console.error('[FunctionSettings] get_function_source:', err))
    return () => { cancelled = true }
  }, [label])
  const [hiddenCombos, setHiddenCombos] = useState<HiddenCombo[]>([])
  const [showHidden, setShowHidden] = useState(false)
  const [pickerOpen, setPickerOpen] = useState(false)
  const [columnsByType, setColumnsByType] = useState<Record<string, VariableColumns>>({})
  // The level a Run of this node would iterate — asked of the backend, which
  // resolves it with the SAME code a Run uses (execution_service.
  // default_schema_level), so this panel cannot show a level the run then
  // ignores. null until loaded.
  const [resolvedLevel, setResolvedLevel] = useState<ResolvedSchemaLevel | null>(null)
  const schemaLevelKey = schemaLevel === null ? 'unset' : JSON.stringify(schemaLevel)
  useEffect(() => {
    let cancelled = false
    callBackend('get_schema_level', { function_name: label, node_id: id, stated: schemaLevel })
      .then(d => { if (!cancelled) setResolvedLevel(d as ResolvedSchemaLevel) })
      .catch(err => console.error('[FunctionSettings] get_schema_level:', err))
    return () => { cancelled = true }
    // schemaLevelKey stands in for schemaLevel (a fresh array each render).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [id, label, schemaLevelKey])

  useEffect(() => {
    callBackend('get_schema')
      .then(d => setSchema(d as SchemaInfo))
      .catch(console.error)
    callBackend('get_variables_list')
      .then(d => {
        const vars = d as VariableInfo[]
        setVariableNames(vars.map(v => v.variable_name).sort())
      })
      .catch(console.error)
  }, [])

  // The distinct variable types this node's parameters are bound to. Joined
  // into a string so the effect below re-runs when the SET changes, not on
  // every render (a fresh array literal is a new identity every time).
  const boundTypes = Object.values(inputParams).filter(Boolean)
  const boundTypesKey = Array.from(new Set(boundTypes)).sort().join(' ')

  // Columns are read live, once per distinct variable type, when the panel
  // opens on a node — mirroring the glue panel. No scaffolding and no cache
  // across nodes: re-saving a variable with a different shape changes this
  // answer, and a stale list would silently offer columns that no longer
  // exist (the run then fails at load with scifor's KeyError).
  useEffect(() => {
    const types = boundTypesKey ? boundTypesKey.split(' ') : []
    if (types.length === 0) {
      setColumnsByType({})
      return
    }
    let cancelled = false
    Promise.all(types.map(t =>
      callBackend('get_variable_columns', { variable_type: t })
        .then(d => [t, d as VariableColumns] as const)
        .catch(err => [t, { ok: false, error: String(err) }] as const)
    )).then(entries => {
      if (!cancelled) setColumnsByType(Object.fromEntries(entries))
    })
    return () => { cancelled = true }
  }, [boundTypesKey])

  const refetchHidden = useCallback(() => {
    callBackend('list_hidden_combos', { function_name: label })
      .then(d => setHiddenCombos((d as { combos: HiddenCombo[] }).combos))
      .catch(console.error)
  }, [label])

  useEffect(() => {
    refetchHidden()
  }, [refetchHidden])

  // Only the constant axes matter for hide/restore matching — a hidden
  // combo is scoped to constant values, never to multi-type input axes
  // (see plan-combo-hiding.md's v1 scope cut).
  const rowConstants = useCallback(
    (row: VariantRow) => Object.fromEntries(constantNames.map(n => [n, row[n]])),
    [constantNames]
  )
  const matchingHidden = useCallback(
    (row: VariantRow) => {
      const rc = rowConstants(row)
      return hiddenCombos.find(h =>
        constantNames.every(n => String(h.variant_key[n]) === String(rc[n]))
      )
    },
    [hiddenCombos, constantNames, rowConstants]
  )

  const hideRow = useCallback((row: VariantRow) => {
    callBackend('hide_combo', { function_name: label, node_id: id, variant_key: rowConstants(row) })
      .then(refetchHidden)
      .catch(console.error)
  }, [label, id, rowConstants, refetchHidden])

  const unhideCombo = useCallback((nodeId: string) => {
    callBackend('unhide_combo', { node_id: nodeId })
      .then(refetchHidden)
      .catch(console.error)
  }, [refetchHidden])

  // Helper to update function node data and persist config to backend.
  // The edit is a draft from now until a canvas refresh started after the
  // save shows it (nodeDrafts.ts): a refresh already in flight must not
  // undo it, or ▶ Run sends the old value (Best Player J1, 2026-12-08).
  const updateNodeData = useCallback((patch: Record<string, unknown>) => {
    const version = markNodeDirty(id, patch)
    setNodes(nds => {
      const updated = nds.map(node =>
        node.id === id
          ? { ...node, data: { ...node.data, ...patch } }
          : node
      )
      // Persist config to backend.
      const node = updated.find(n => n.id === id)
      if (node) {
        const config: Record<string, unknown> = {}
        const d = node.data as Record<string, unknown>
        // The three location keys are ONE statement, always written together
        // (intent_store.set_schema_location). Omitting a null one used to make
        // "Use automatic" a no-op: the old stated level survived the save.
        config.schemaSelection = d.schemaSelection ?? null
        config.schemaLevel = d.schemaLevel ?? null
        config.whereFilters = d.whereFilters ?? []
        if (d.runOptions) config.runOptions = d.runOptions
        if (d.columnSelections) config.columnSelections = d.columnSelections
        if (d.colNameInputs) config.colNameInputs = d.colNameInputs
        if (d.pathOutputs) config.pathOutputs = d.pathOutputs
        if (d.pathOutputNames) config.pathOutputNames = d.pathOutputNames
        if (d.pathOutputFormats) config.pathOutputFormats = d.pathOutputFormats
        callBackend('put_node_config', { node_id: id, config })
          .then(() => clearNodeDirty(id, version))
          .catch(err => {
            // Failed: the next refresh shows what the server kept.
            console.error('[FunctionSettings] save error:', err)
            clearNodeDirty(id, version)
          })
      }
      return updated
    })
  }, [id, setNodes, markNodeDirty, clearNodeDirty])

  // Canvas-only variant — updates node data without saving to backend.
  // Used by useCommittedInput's onLiveChange for text fields. Marks the
  // node dirty so an unrelated dag_updated refetch (e.g. another node's
  // put_layout from dragging a new node onto the canvas) can't revert this
  // not-yet-saved draft -- see ScopeContext's markNodeDirty doc.
  const updateNodeDataCanvas = useCallback((patch: Record<string, unknown>) => {
    setNodes(nds => nds.map(node =>
      node.id === id ? { ...node, data: { ...node.data, ...patch } } : node
    ))
    markNodeDirty(id, patch)
  }, [id, setNodes, markNodeDirty])

  // The picker writes the whole pair at once; an inert selection is stored as
  // null so an untouched node and a "select all" click cannot differ.
  const setSchemaSelection = useCallback((next: LocationSelection) => {
    updateNodeData({ schemaSelection: isInert(next) ? null : next })
  }, [updateNodeData])

  // Toggle a schema key in the iteration level.
  const toggleSchemaLevel = useCallback((key: string) => {
    if (!schema) return
    const allKeys = schema.keys
    // Starting from what a Run would do NOW, so the first click edits the
    // automatic level rather than an "every key" nobody chose.
    const current = schemaLevel ?? resolvedLevel?.keys ?? allKeys
    const isSelected = current.includes(key)

    let updated: string[]
    if (isSelected) {
      updated = current.filter(k => k !== key)
    } else {
      // Maintain the original order from schema.keys.
      updated = allKeys.filter(k => current.includes(k) || k === key)
    }

    // Stored as stated, even when it equals every key: null now means
    // "automatic", not "all" (plan-schema-level-default Stage 5).
    updateNodeData({ schemaLevel: updated })
  }, [schema, schemaLevel, resolvedLevel, updateNodeData])

  const clearStatedLevel = useCallback(() => {
    updateNodeData({ schemaLevel: null })
  }, [updateNodeData])

  // Set (or clear) one parameter's column selection. Saved exactly like
  // runOptions — updateNodeData + put_node_config. Unlike run options there
  // is deliberately NO second, live-canvas route: the backend reads only the
  // stored config, so the two cannot disagree (the disagreement
  // docs/claude/gui-run-options-flow.md warns about).
  const setColumnSelection = useCallback((param: string, next: ColumnSelection | null) => {
    const updated: ColumnSelectionMap = { ...columnSelections }
    if (next === null) delete updated[param]
    else updated[param] = next
    // Unticking the last "Run once per column" leaves every ColName
    // parameter with nothing to resolve against: clear them in the SAME
    // save, so no statement survives that the next run would only ignore.
    const colNames = colNamesAfterSelectionChange(colNameInputs, updated)
    if (colNames !== null) {
      console.info('[FunctionSettings] no input iterates any more; clearing ColName on', colNameInputs)
      updateNodeData({ columnSelections: updated, colNameInputs: colNames })
      return
    }
    updateNodeData({ columnSelections: updated })
  }, [columnSelections, colNameInputs, updateNodeData])

  // Set (or clear) one parameter's ColName choice. Same save route as the
  // column selections; the backend stores one statement per name.
  const setColName = useCallback((param: string, on: boolean) => {
    updateNodeData({ colNameInputs: withColName(colNameInputs, param, on) })
  }, [colNameInputs, updateNodeData])
  const colNameAvailable = hasIterateInput(columnSelections)

  // Set (or clear, with a blank) one parameter's output path. Same save route;
  // the backend stores one statement per parameter (intent_store
  // .set_pathoutput_inputs) and binds PathOutput(template) on every run.
  const setPathOutput = useCallback((param: string, template: string) => {
    const next = { ...pathOutputs }
    if (template.trim()) next[param] = template.trim()
    else delete next[param]
    console.info('[FunctionSettings] output path for', param, '->', next[param] ?? '(cleared)')
    updateNodeData({ pathOutputs: next })
  }, [pathOutputs, updateNodeData])

  // Rename one output (plan D8): a new name is a new figure; old records stay.
  const setPathOutputName = useCallback((param: string, name: string) => {
    const next = { ...pathOutputNames, [param]: name.trim() }
    console.info('[FunctionSettings] output name for', param, '->', next[param])
    updateNodeData({ pathOutputNames: next })
  }, [pathOutputNames, updateNodeData])

  // Toggle a run option.
  const toggleRunOption = useCallback((opt: BooleanRunOption) => {
    const updated = { ...runOptions, [opt]: !runOptions[opt] }
    updateNodeData({ runOptions: updated })
  }, [runOptions, updateNodeData])

  // The Distribute select: '' is off, else the key name (distributeTarget.ts).
  const setDistributeTarget = useCallback((choice: string) => {
    const distribute = distributeFromSelect(choice)
    console.debug(`[FunctionSettings] distribute target -> ${JSON.stringify(distribute)}`)
    updateNodeData({ runOptions: { ...runOptions, distribute } })
  }, [runOptions, updateNodeData])

  const setStopOnError = useCallback((stop: boolean) => {
    updateNodeData({ runOptions: { ...runOptions, on_error: stop ? 'stop' : 'continue' } })
  }, [runOptions, updateNodeData])

  const setCombineDuplicates = useCallback((combine: boolean) => {
    updateNodeData({ runOptions: { ...runOptions, on_duplicate: combine ? 'combine' : 'error' } })
  }, [runOptions, updateNodeData])

  // --- Where filter management ---
  const addWhereFilter = useCallback(() => {
    const newFilter: WhereFilter = { variable: '', op: '==', value: '' }
    updateNodeData({ whereFilters: [...whereFilters, newFilter] })
  }, [whereFilters, updateNodeData])

  const removeWhereFilter = useCallback((index: number) => {
    const updated = whereFilters.filter((_, i) => i !== index)
    updateNodeData({ whereFilters: updated })
  }, [whereFilters, updateNodeData])

  const updateWhereFilter = useCallback((index: number, patch: Partial<WhereFilter>) => {
    const updated = whereFilters.map((f, i) => i === index ? { ...f, ...patch } : f)
    updateNodeData({ whereFilters: updated })
  }, [whereFilters, updateNodeData])

  const updateWhereFilterCanvas = useCallback((index: number, patch: Partial<WhereFilter>) => {
    const updated = whereFilters.map((f, i) => i === index ? { ...f, ...patch } : f)
    updateNodeDataCanvas({ whereFilters: updated })
  }, [whereFilters, updateNodeDataCanvas])

  // All variant column names (constants + multi-type inputs)
  const allVariantNames = [...constantNames, ...inputTypeNames]
  // Hiding a specific combo only supports constant-value axes (see
  // plan-combo-hiding.md) \u2014 a row whose uniqueness comes from an
  // input-type choice has no computable call_id to hide by yet.
  const hideDisabledReason = inputTypeNames.length > 0
    ? 'Hiding one combo isn\u2019t supported for multi-type input rows yet'
    : undefined
  const visibleVariants = showHidden ? variants : variants.filter(row => !matchingHidden(row))

  // One list for both places a badge shows (header summary + section chips).
  const badges = functionBadges({
    runOptions: storedRunOptions,
    defaults,
    hiddenComboCount: hiddenCombos.length,
    whereFilterCount: whereFilters.length,
    schemaSelection,
    columnSelections,
  })

  return (
    <div style={styles.root}>
      <PanelHeader
        kind={endpointKind ?? 'function'}
        name={label}
        source={fnSource}
        badges={badges}
      />
      {belowHeader}

      {/* ---- Variants ---- */}
      <section style={styles.section} {...{ [SECTION_ATTR]: "variants" }}>
        <div style={styles.sectionTitle}>Variants<SectionBadges badges={badgesFor(badges, "variants")} /></div>

        {variants.length === 0 && (
          <div style={styles.empty}>
            {allVariantNames.length === 0
              ? 'No variant axes (no constants or multi-type inputs).'
              : 'No values defined on variant axes.'}
          </div>
        )}

        {variants.length > 0 && (
          <table style={styles.table}>
            <thead>
              <tr>
                {allVariantNames.map(name => (
                  <th key={name} style={{
                    ...styles.th,
                    ...(inputTypeNames.includes(name) ? { color: '#6bb5f0' } : {}),
                  }}>{name}</th>
                ))}
                <th style={styles.th} />
              </tr>
            </thead>
            <tbody>
              {visibleVariants.map((row, i) => {
                const hidden = matchingHidden(row)
                return (
                  <tr key={i} style={styles.variantRow}>
                    {allVariantNames.map(name => (
                      <td key={name} style={styles.td}>
                        <span style={{
                          ...styles.pill,
                          ...(inputTypeNames.includes(name) ? { color: '#6bb5f0', background: '#1a2a3a' } : {}),
                          ...(hidden ? { opacity: 0.5 } : {}),
                        }}>{row[name] ?? '\u2014'}</span>
                      </td>
                    ))}
                    <td style={styles.td}>
                      {hidden ? (
                        <button
                          style={styles.hideBtn}
                          onClick={() => unhideCombo(hidden.node_id)}
                          title="Restore this combo"
                        >restore</button>
                      ) : (
                        <button
                          style={{
                            ...styles.hideBtn,
                            ...(hideDisabledReason ? { opacity: 0.4, cursor: 'default', textDecoration: 'none' } : {}),
                          }}
                          disabled={!!hideDisabledReason}
                          onClick={() => hideRow(row)}
                          title={hideDisabledReason ?? 'Hide this combo (never deletes data \u2014 excludes it from runs and can be restored)'}
                        >hide</button>
                      )}
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        )}

        {hiddenCombos.length > 0 && (
          <button style={styles.showHiddenToggle} onClick={() => setShowHidden(s => !s)}>
            {showHidden ? 'hide restored rows' : `${hiddenCombos.length} hidden \u2014 show`}
          </button>
        )}
      </section>

      {/* ---- Inputs (column selection) ---- */}
      <section style={styles.section} {...{ [SECTION_ATTR]: "inputs" }}>
        <div style={styles.sectionTitle}>Inputs<SectionBadges badges={badgesFor(badges, "inputs")} /></div>

        {Object.keys(inputParams).length === 0 ? (
          <div style={styles.empty}>
            No variable inputs wired. Connect a variable to a parameter&rsquo;s
            handle to choose its columns.
          </div>
        ) : (
          <>
            <div style={styles.hint}>
              Which columns of each wired variable this function receives.
              Nothing ticked means the whole variable.
            </div>
            {Object.entries(inputParams).map(([param, type]) => (
              <div key={param}>
                <ColumnSelectRow
                  param={param}
                  variableType={type}
                  columns={type ? columnsByType[type] : undefined}
                  selection={columnSelections[param]}
                  onChange={setColumnSelection}
                  colNameAvailable={colNameAvailable}
                  isColName={colNameInputs.includes(param)}
                  onColNameChange={setColName}
                  outputNames={outputTypes}
                />
                {!figureOutput && pathOutputs[param] !== undefined && (
                  <OutputPathField
                    param={param}
                    template={pathOutputs[param] ?? ''}
                    onCommit={setPathOutput}
                    name={pathOutputNames[param] ?? defaultOutputName(label)}
                    onCommitName={pathOutputs[param] !== undefined ? setPathOutputName : undefined}
                  />
                )}
                {unusedIntent?.[param] && (
                  <UnusedIntentNote param={param} note={unusedIntent[param]} />
                )}
              </div>
            ))}
          </>
        )}
      </section>

      {/* ---- Output (a plot_ node's figure) ---- */}
      {figureOutput && (
        <FigureOutputSection
          output={figureOutput}
          template={pathOutputs[figureOutput.key]}
          name={pathOutputNames[figureOutput.key]}
          formats={pathOutputFormats[figureOutput.key]}
          isMatlab={isMatlab}
          onChange={updateNodeData}
          styles={styles}
        />
      )}

      {/* ---- Outputs (Python only: MATLAB outputs come from the signature) ---- */}
      {!isMatlab && (
        <OutputPortsSection
          nodeId={id}
          ports={currentPorts(outputPorts, outputTypes)}
          note={outputOrderNote}
        />
      )}

      {/* ---- Data Filters (where=) ---- */}
      <section style={styles.section} {...{ [SECTION_ATTR]: "filters" }}>
        <div style={styles.sectionTitle}>Filters<SectionBadges badges={badgesFor(badges, "filters")} /></div>

        {whereFilters.length === 0 && (
          <div style={styles.empty}>No data filters. All records will be used.</div>
        )}

        {whereFilters.map((f, idx) => {
          const isValidVar = f.variable === '' || variableNames.includes(f.variable)
          return (
            <WhereFilterRow
              key={idx}
              nodeId={id}
              index={idx}
              filter={f}
              variableNames={variableNames}
              onUpdateCanvas={updateWhereFilterCanvas}
              onUpdate={updateWhereFilter}
              onRemove={removeWhereFilter}
              isValidVar={isValidVar}
            />
          )
        })}
        {/* Shared datalist for variable name autocomplete */}
        <datalist id="where-filter-variables">
          {variableNames.map(v => (
            <option key={v} value={v} />
          ))}
        </datalist>

        <button style={styles.addFilterBtn} onClick={addWhereFilter}>
          + Add Filter
        </button>

        {whereFilters.length > 1 && (
          <div style={styles.filterHint}>
            A record must pass every filter (where=[...] means AND).
          </div>
        )}
      </section>

      {/* ---- Schema Selection ---- */}
      <section style={styles.section} {...{ [SECTION_ATTR]: "schema" }}>
        <div style={styles.sectionTitle}>Schema keys<SectionBadges badges={badgesFor(badges, "schema")} /></div>
        <div style={styles.hint}>
          Which schema locations this node runs at. Omit a level everywhere
          (by key), or pick locations one by one. Everything runs until you
          say otherwise.
        </div>
        <button
          style={styles.locationBtn}
          onClick={() => setPickerOpen(true)}
          type="button"
        >
          {describeSelection(asSelection(schemaSelection))}
        </button>
      </section>

      {/* ---- Schema Level ---- */}
      <section style={styles.section}>
        <div style={styles.sectionTitle}>Schema Level</div>

        {!schema && <div style={styles.empty}>Loading schema...</div>}

        {schema && schema.keys.length === 0 && (
          <div style={styles.empty}>No schema keys configured.</div>
        )}

        {schema && schema.keys.length > 0 && (
          <>
            <div style={styles.schemaLevelHint}>
              {schemaLevel === null
                ? `Automatic — ${resolvedLevel?.rule ?? 'resolving…'}`
                : 'Set on this node'}
              {resolvedLevel?.state === 'one_call' && ' · one call over the whole dataset'}
            </div>
            {resolvedLevel?.iterate_label && (
              <div style={styles.hint}>
                Ticked: {resolvedLevel.iterate_label} (one run per level). Unticked keys reach the function together.
              </div>
            )}
            <div style={styles.checkboxGrid}>
              {levelBoxes(schema.keys, resolvedLevel, schemaLevel ?? resolvedLevel?.keys ?? []).map(box => {
                const key = box.key
                const automatic = schemaLevel === null
                const checked = automatic
                  ? (resolvedLevel?.keys ?? []).includes(key)
                  : schemaLevel.includes(key)
                return (
                  <label
                    key={key}
                    title={box.reason}
                    style={{ ...styles.checkboxLabel, ...(automatic ? styles.automaticLevel : {}), ...(box.disabled ? { opacity: 0.5 } : {}) }}
                  >
                    <input
                      type="checkbox"
                      checked={checked}
                      disabled={box.disabled}
                      onChange={() => toggleSchemaLevel(key)}
                      style={styles.checkbox}
                    />
                    <span style={styles.checkboxText}>{key}</span>
                  </label>
                )
              })}
            </div>
            {schemaLevel !== null && (
              <button type="button" style={styles.addFilterBtn} onClick={clearStatedLevel}>
                Use automatic
              </button>
            )}
          </>
        )}
      </section>

      {/* ---- Run Options ---- */}
      <section style={styles.section} {...{ [SECTION_ATTR]: "run_options" }}>
        <div style={styles.sectionTitle}>Run Options<SectionBadges badges={badgesFor(badges, "run_options")} /></div>

        {Object.entries(unreflectedRunOptions ?? {}).map(([option, d]) => (
          <div
            key={option}
            style={unusedIntentStyle}
            title={`stated: ${JSON.stringify(d.stated)} · last saved run recorded: ${JSON.stringify(d.recorded)}`}
          >
            <span style={unusedIntentBadgeStyle}>not reflected</span>{' '}
            {`${option}: the last saved run used ${describeRunOption(d.recorded)}, not ${describeRunOption(d.stated)}. Run again to apply it.`}
          </div>
        ))}
        {!defaults && <div style={styles.empty}>Loading run options…</div>}
        {defaults && (<>

        <label style={styles.optionLabel}>
          <input
            type="checkbox"
            checked={runOptions.dry_run}
            onChange={() => toggleRunOption('dry_run')}
            style={styles.checkbox}
          />
          <span style={styles.optionText}>Dry run</span>
          <span style={styles.optionHint}>Preview without executing</span>
        </label>

        <label style={styles.optionLabel}>
          <input
            type="checkbox"
            checked={runOptions.save}
            onChange={() => toggleRunOption('save')}
            style={styles.checkbox}
          />
          <span style={styles.optionText}>Save results</span>
          <span style={styles.optionHint}>Persist outputs to DB</span>
        </label>

        <label style={styles.optionLabel} title="On: a Run computes only the locations that are missing or out of date. Off: every location is recomputed. Turn off after editing a file this function reads: a changed file is not detected.">
          <input
            type="checkbox"
            checked={runOptions.skip_computed}
            onChange={() => toggleRunOption('skip_computed')}
            style={styles.checkbox}
          />
          <span style={styles.optionText}>Skip up-to-date results</span>
          <span style={styles.optionHint}>Off: recompute every location</span>
        </label>

        <label style={styles.optionLabel} title="Split each output into pieces, numbered 1, 2, ... and saved at this key. Off: each call saves one record.">
          <span style={styles.optionText}>Distribute</span>
          <select
            value={distributeSelectValue(runOptions.distribute)}
            onChange={e => setDistributeTarget(e.target.value)}
          >
            <option value="">off</option>
            {runOptions.distribute === true && (
              <option value={CHOOSE_A_KEY} disabled>choose a key</option>
            )}
            {distributeChoices(runOptions.distribute, resolvedLevel?.distribute_targets).map(k => (
              <option key={k} value={k}>{k}</option>
            ))}
          </select>
          <span style={styles.optionHint}>Save each piece at this key</span>
        </label>

        <label style={styles.optionLabel}>
          <input
            type="checkbox"
            checked={runOptions.as_table}
            onChange={() => toggleRunOption('as_table')}
            style={styles.checkbox}
          />
          <span style={styles.optionText}>As table</span>
          <span style={styles.optionHint}>Keep schema columns in DataFrames</span>
        </label>

        <label style={styles.optionLabel}>
          <input
            type="checkbox"
            checked={runOptions.on_error === 'stop'}
            onChange={e => setStopOnError(e.target.checked)}
            style={styles.checkbox}
          />
          <span style={styles.optionText}>Stop at first error</span>
          <span style={styles.optionHint}>
            Raise the first failing combo's error instead of skipping it (combos already done are saved)
          </span>
        </label>

        <label style={styles.optionLabel}>
          <input
            type="checkbox"
            checked={runOptions.on_duplicate === 'combine'}
            onChange={e => setCombineDuplicates(e.target.checked)}
            style={styles.checkbox}
          />
          <span style={styles.optionText}>Combine duplicate rows</span>
          <span style={styles.optionHint}>
            Rows at the same location become one record; a column whose rows differ holds a list of every row's value
          </span>
        </label>

        {/* `for_columns` is an execution MODE, exactly like its two siblings
            above — "call the function once per column and reassemble" — but
            it is SET per input, on the Inputs section, because it names which
            input iterates. Stating it here is what makes it visible where a
            user looks for modes; it stayed invisible for as long as it lived
            only inside a column list, which is how it got silently dropped
            (docs/claude/intent-and-fact.md, plan Stage 4). Read-only on
            purpose: one place to change it, one place to see it. */}
        {Object.entries(columnSelections).some(([, sel]) => sel?.iterate) && (
          <div style={styles.optionLabel}>
            <span style={{ ...styles.checkbox, visibility: 'hidden' }} />
            <span style={styles.optionText}>
              {Object.values(columnSelections).some(sel => sel?.groups?.length)
                ? 'Run once per group'
                : 'Run once per column'}
            </span>
            <span style={styles.optionHint}>
              {Object.entries(columnSelections)
                .filter(([, sel]) => sel?.iterate)
                .map(([param]) => param)
                .join(', ')}
              {' — set on the Inputs section'}
            </span>
          </div>
        )}
        </>)}
      </section>

      {/* The same picker the plotting tab opens. `nodeId` switches its tree to
          the INNER JOIN of this node's input variables — the locations it can
          actually run — and `onPick` is omitted because "plot this location
          alone" means nothing here. */}
      {pickerOpen && (
        <SchemaLocationPicker
          variable={label}
          nodeId={id}
          value={asSelection(schemaSelection)}
          onChange={setSchemaSelection}
          onClose={() => setPickerOpen(false)}
        />
      )}
    </div>
  )
}

// These are module-level so WhereFilterRow (defined above) can reference them.
const filterRowStyle: React.CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  gap: 3,
  marginBottom: 4,
}
const filterVarInputStyle: React.CSSProperties = {
  flex: '3 1 0',
  minWidth: 0,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#b2ded9',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 4px',
}
const filterColumnSelectStyle: React.CSSProperties = {
  flex: '2 1 0',
  minWidth: 0,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#ccc',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 2px',
}
const filterOpSelectStyle: React.CSSProperties = {
  flex: '0 0 auto',
  width: 42,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#ccc',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 2px',
  textAlign: 'center',
}
const filterValueInputStyle: React.CSSProperties = {
  flex: '4 1 0',
  minWidth: 0,
  background: '#1e1e3a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
  color: '#b2ded9',
  fontSize: 11,
  fontFamily: 'monospace',
  padding: '2px 4px',
}
const filterRemoveBtnStyle: React.CSSProperties = {
  background: 'none',
  border: 'none',
  color: '#dc2626',
  fontSize: 14,
  cursor: 'pointer',
  padding: '0 2px',
  lineHeight: 1,
}

const styles: Record<string, React.CSSProperties> = {
  root: {
    padding: '12px',
    color: '#ccc',
    fontSize: 12,
  },
  fnName: {
    fontFamily: 'monospace',
    fontWeight: 700,
    fontSize: 13,
    color: '#a89cf0',
    marginBottom: 12,
    wordBreak: 'break-all',
  },
  section: {
    marginBottom: 16,
  },
  sectionTitle: {
    fontSize: 10,
    fontWeight: 700,
    color: '#666',
    textTransform: 'uppercase',
    letterSpacing: 0.8,
    marginBottom: 6,
  },
  empty: {
    color: '#555',
    fontStyle: 'italic',
    fontSize: 11,
  },
  table: {
    width: '100%',
    borderCollapse: 'collapse',
  },
  th: {
    textAlign: 'left',
    fontSize: 10,
    color: '#888',
    fontWeight: 600,
    padding: '2px 4px 4px 0',
    borderBottom: '1px solid #2a2a4a',
    fontFamily: 'monospace',
  },
  variantRow: {
    borderBottom: '1px solid #1e1e3a',
  },
  td: {
    padding: '4px 4px 4px 0',
    verticalAlign: 'middle',
  },
  pill: {
    display: 'inline-block',
    background: '#1e1e3a',
    borderRadius: 3,
    padding: '1px 5px',
    fontFamily: 'monospace',
    fontSize: 11,
    color: '#b2ded9',
  },
  hideBtn: {
    background: 'none',
    border: 'none',
    color: '#7b68ee',
    fontSize: 10,
    cursor: 'pointer',
    padding: '1px 4px',
    textDecoration: 'underline',
  },
  showHiddenToggle: {
    background: 'none',
    border: 'none',
    color: '#666',
    fontSize: 10,
    fontStyle: 'italic',
    cursor: 'pointer',
    padding: '4px 0 0 0',
  },
  addFilterBtn: {
    background: 'none',
    border: '1px dashed #444',
    borderRadius: 3,
    color: '#7b68ee',
    fontSize: 11,
    cursor: 'pointer',
    padding: '3px 8px',
    marginTop: 4,
    width: '100%',
  },
  filterHint: {
    fontSize: 10,
    color: '#555',
    fontStyle: 'italic',
    marginTop: 4,
  },
  // Schema selection styles
  hint: {
    fontSize: 10,
    color: '#777',
    marginBottom: 6,
    lineHeight: 1.4,
  },
  locationBtn: {
    width: '100%',
    background: '#1a1a2e',
    border: '1px solid #3a3a5a',
    borderRadius: 3,
    color: '#ccc',
    fontSize: 11,
    padding: '4px 8px',
    cursor: 'pointer',
    textAlign: 'left',
  },
  checkboxGrid: {
    display: 'flex',
    flexWrap: 'wrap',
    gap: 4,
  },
  checkboxLabel: {
    display: 'flex',
    alignItems: 'center',
    gap: 3,
    background: '#1e1e3a',
    borderRadius: 3,
    padding: '2px 6px',
    cursor: 'pointer',
  },
  checkbox: {
    margin: 0,
    accentColor: '#7b68ee',
  },
  checkboxText: {
    fontFamily: 'monospace',
    fontSize: 11,
    color: '#b2ded9',
  },
  schemaLevelHint: {
    fontSize: 10,
    color: '#555',
    fontStyle: 'italic',
    marginBottom: 4,
  },
  // Automatic level: shown, clickable, but visibly not a choice anyone made.
  automaticLevel: {
    opacity: 0.6,
  },
  // Run options styles
  optionLabel: {
    display: 'flex',
    alignItems: 'center',
    gap: 6,
    marginBottom: 6,
    cursor: 'pointer',
  },
  optionText: {
    fontSize: 11,
    color: '#ccc',
    fontWeight: 600,
  },
  optionHint: {
    fontSize: 10,
    color: '#555',
    fontStyle: 'italic',
  },
  // Inputs / column selection
  inputRow: {
    marginBottom: 6,
  },
  inputRowHead: {
    display: 'flex',
    alignItems: 'center',
    gap: 6,
  },
  inputParamName: {
    flex: '0 0 auto',
    fontFamily: 'monospace',
    fontSize: 11,
    color: '#ccc',
    maxWidth: 90,
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
  },
  inputTypeName: {
    flex: '0 0 auto',
    fontFamily: 'monospace',
    fontSize: 10,
    color: '#6bb5f0',
    maxWidth: 80,
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
  },
  columnPickBtn: {
    flex: '1 1 0',
    minWidth: 0,
    background: '#1a1a2e',
    border: '1px solid #3a3a5a',
    borderRadius: 3,
    color: '#ccc',
    fontSize: 11,
    padding: '2px 6px',
    cursor: 'pointer',
    textAlign: 'left',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
  },
  columnPickBtnInert: {
    opacity: 0.45,
    cursor: 'default',
    color: '#777',
  },
  // A row set to ColName: the same blue the canvas uses for an input's type.
  colNameSelected: {
    color: '#6bb5f0',
    borderColor: '#6bb5f0',
  },
  columnPanel: {
    margin: '4px 0 0 8px',
    padding: '6px 8px',
    background: '#16162a',
    border: '1px solid #2a2a4a',
    borderRadius: 3,
  },
  columnActionBtn: {
    background: 'none',
    border: 'none',
    color: '#6bb5f0',
    fontSize: 10,
    padding: 0,
    cursor: 'pointer',
    textDecoration: 'underline',
  },
  columnNote: {
    fontSize: 10,
    color: '#777',
    fontStyle: 'italic',
    lineHeight: 1.4,
    marginTop: 4,
  },
  groupError: {
    fontSize: 10,
    color: '#f87171',
    lineHeight: 1.4,
    marginTop: 4,
  },
  groupWarn: {
    fontSize: 10,
    color: '#fbbf24',
    lineHeight: 1.4,
    marginTop: 2,
  },
  groupList: {
    display: 'flex',
    flexDirection: 'column',
    gap: 4,
    marginBottom: 6,
  },
  groupRow: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: 4,
  },
  groupLabel: {
    fontSize: 10,
    color: '#777',
    minWidth: 48,
  },
  groupChip: {
    fontSize: 10,
    color: '#ccc',
    background: '#22223a',
    border: '1px solid #2a2a4a',
    borderRadius: 3,
    padding: '0 4px',
  },
  groupChipRemove: {
    background: 'none',
    border: 'none',
    color: '#777',
    fontSize: 10,
    padding: '0 0 0 3px',
    cursor: 'pointer',
  },
  groupAdd: {
    fontSize: 10,
    background: '#16162a',
    color: '#6bb5f0',
    border: '1px solid #2a2a4a',
    borderRadius: 3,
  },
  groupTarget: {
    fontSize: 10,
    color: '#6bb5f0',
  },
  groupName: {
    fontSize: 10,
    width: 80,
    background: '#16162a',
    color: '#ccc',
    border: '1px solid #2a2a4a',
    borderRadius: 3,
  },
}
