/**
 * The Derived keys window: the ONE place a derived key is made, edited and
 * deleted (.claude/plan-derived-keys-window.md). Opened from the header's
 * ⋯ menu and from Plot Studio's "Derived keys" button; both mount this
 * component.
 *
 * A derived key is a key the data does not store. Four kinds, one tab each:
 *
 *  - From column names: `Muscle` read off LHAM, RHAM (a table's columns);
 *  - where=: a formula (`MuscleSide == side`) and a name per outcome;
 *  - Categorical variables: a recorded variable used as a key (`Gender`);
 *  - Typed by hand: a key's levels mapped by hand (`Cohort` from subject).
 *
 * Each tab lists its keys on the left; the selected one is edited on the
 * right. Every edit is saved at once and the project is the only owner:
 * every rule (names, the formula grammar, what a definition means) is
 * Python's (`scidb.store.derived_keys`), and a refusal is shown as sent.
 * After a save `DERIVED_KEYS_CHANGED_EVENT` is fired, which an open Plot
 * Studio resolves its figure again on.
 */

import { useCallback, useEffect, useMemo, useState, type CSSProperties } from 'react'
import { callBackend } from '../api'
import type { DerivedKeyUpdate } from '../generated/api-types'
import GroupingDagPopup, { type GroupingCandidate } from './PlotStudio/GroupingDagPopup'
import VariablePickPopup from './PlotStudio/VariablePickPopup'
import { DEFAULT_PLOT_THEME, plotThemeVars, type PlotThemeMode } from './PlotStudio/plotTheme'
import { DEFAULT_OUTCOME_NAMES, freshKeyName, keyText, type KeyKind, type ProjectKey } from './PlotStudio/projectKeys'
import { DERIVED_KEYS_CHANGED_EVENT } from './PlotStudio/useProjectDerivedKeys'

interface ColumnSet { variables: string[]; columns: string[] }
interface Reply {
  keys: ProjectKey[]
  schema_keys: string[]
  /** Each schema key's values in the dataset. */
  levels: Record<string, string[]>
  /** The table-valued variables, grouped by the columns they share. */
  column_sets: ColumnSet[]
  /** The keys a where formula may use; `kind` is `schema` for a schema key. */
  formula_keys: { name: string; kind: KeyKind | 'schema' }[]
}

const TABS: { kind: KeyKind; label: string; hint: string }[] = [
  { kind: 'columns', label: 'From column names', hint: 'A key read off the column names of a table (LHAM, RHAM → Muscle = HAM). It applies to every variable that has those columns.' },
  { kind: 'where', label: 'where=', hint: 'A key with two levels: the rows where a formula holds, and the rows where it does not (MuscleSide == side → Ipsi / Contra). A plot can split by it, or keep only one of the two.' },
  { kind: 'variable', label: 'Categorical variables', hint: 'A recorded variable with a few values, used as a key (Gender: M / F). Picked on the pipeline graph.' },
  { kind: 'typed', label: 'Typed by hand', hint: 'A key typed in for each level of a schema key (subject s01, s02 → Cohort = young). For a grouping no variable records.' },
]

const PALETTE_GROUPS: { kind: KeyKind | 'schema'; label: string }[] = [
  { kind: 'schema', label: 'Schema keys' },
  { kind: 'columns', label: 'From column names' },
  { kind: 'variable', label: 'Categorical variables' },
  { kind: 'typed', label: 'Typed by hand' },
]

/** The selection of a key that is not stored yet. */
const NEW = '\u0000new'

type Save = (body: DerivedKeyUpdate) => Promise<boolean>

export default function DerivedKeysDialog({ onClose, theme = DEFAULT_PLOT_THEME }: { onClose: () => void; theme?: PlotThemeMode }) {
  const [reply, setReply] = useState<Reply | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [tab, setTab] = useState<KeyKind>('columns')
  // The selected key of each tab: a name, NEW, or undefined (the first key).
  const [selection, setSelection] = useState<Partial<Record<KeyKind, string>>>({})
  const [picking, setPicking] = useState(false)
  // Counts refusals: the detail is mounted again, so a refused edit does not stay on screen.
  const [rev, setRev] = useState(0)

  const load = useCallback(
    () => callBackend('get_derived_keys', {}).then(r => setReply(r as Reply)).catch(err => setError((err as Error).message)),
    [],
  )
  useEffect(() => { void load() }, [load])

  const all = reply?.keys ?? []
  const keys = useMemo(() => all.filter(key => key.kind === tab), [all, tab])
  const taken = useMemo(() => [...(reply?.schema_keys ?? []), ...all.map(key => key.name)], [reply, all])
  const selected = selection[tab] === NEW ? null : keys.find(key => key.name === selection[tab]) ?? keys[0] ?? null
  const adding = selection[tab] === NEW || (keys.length === 0 && tab !== 'variable')

  /** Store one key. True when it was stored; a refusal is shown as sent
   *  and what is stored is read again (a refused edit must not stay on screen). */
  const save: Save = async body => {
    try {
      const next = (await callBackend('set_derived_key', body)) as Reply
      setReply(next)
      setError(null)
      // A variable key with no name is named after its column (the store's rule).
      const name = (body.name ?? '').trim() || (body.kind === 'variable' ? (body.column || body.variable || '') : '')
      setSelection(prev => ({ ...prev, [body.kind as KeyKind]: name }))
      console.info('[derived keys] saved', body.kind, name, body.rename_from ? `(was ${body.rename_from})` : '')
      window.dispatchEvent(new CustomEvent(DERIVED_KEYS_CHANGED_EVENT))
      return true
    } catch (err) {
      console.warn('[derived keys] refused', body.kind, body.name, (err as Error).message)
      setError((err as Error).message)
      // An edit of a stored key is shown as stored again; a NEW key keeps
      // what was typed, so the refusal can be put right.
      if (body.rename_from || all.some(key => key.name === (body.name ?? '').trim())) setRev(n => n + 1)
      void load()
      return false
    }
  }

  const remove = async (name: string) => {
    try {
      const next = (await callBackend('delete_derived_key', { name })) as Reply
      setReply(next)
      setError(null)
      setSelection(prev => ({ ...prev, [tab]: undefined }))
      console.info('[derived keys] deleted', name)
      window.dispatchEvent(new CustomEvent(DERIVED_KEYS_CHANGED_EVENT))
    } catch (err) {
      console.warn('[derived keys] delete refused', name, (err as Error).message)
      setError((err as Error).message)
    }
  }

  const info = TABS.find(t => t.kind === tab)!
  const detail = { taken, save }
  const detailKey = `${tab}:${selected?.name ?? NEW}:${rev}`
  return (
    <div style={{ ...plotThemeVars(theme), ...styles.overlay }} onClick={onClose}>
      <div style={styles.dialog} onClick={e => e.stopPropagation()} data-testid="derived-keys-dialog" role="dialog" aria-label="Derived keys">
        <div style={styles.head}>
          <span style={styles.title}>Derived keys</span>
          <button type="button" style={styles.close} aria-label="Close" data-testid="derived-keys-close" onClick={onClose}>✕</button>
        </div>
        <div style={styles.tabs} role="tablist">
          {TABS.map(t => (
            <button
              key={t.kind}
              type="button"
              role="tab"
              aria-selected={tab === t.kind}
              data-testid="derived-keys-tab"
              data-kind={t.kind}
              style={{ ...styles.tab, ...(tab === t.kind ? styles.tabOn : null) }}
              onClick={() => { setTab(t.kind); setError(null) }}
            >
              {t.label}{reply ? ` (${all.filter(key => key.kind === t.kind).length})` : ''}
            </button>
          ))}
        </div>
        <div style={styles.hint}>{info.hint}</div>
        {error && <div style={styles.error} data-testid="derived-keys-error" role="alert">{error}</div>}
        {!reply && !error && <div style={styles.hint}>Loading…</div>}
        {reply && (
          <div style={styles.body}>
            <div style={styles.list} data-testid="derived-keys-list" data-kind={tab}>
              {keys.map(key => (
                <button
                  key={key.name}
                  type="button"
                  data-testid="derived-keys-item"
                  data-key={key.name}
                  aria-current={selected?.name === key.name}
                  style={{ ...styles.item, ...(selected?.name === key.name ? styles.itemOn : null) }}
                  onClick={() => { setSelection(prev => ({ ...prev, [tab]: key.name })); setError(null) }}
                >
                  <span style={styles.itemName}>{key.name}</span>
                  <span style={styles.itemText}>{keyText(key)}</span>
                </button>
              ))}
              <button
                type="button"
                data-testid="derived-keys-new"
                style={styles.add}
                onClick={() => {
                  setError(null)
                  // A variable key is picked, not typed: straight to the graph.
                  if (tab === 'variable') setPicking(true)
                  else setSelection(prev => ({ ...prev, [tab]: NEW }))
                }}
              >
                + New key
              </button>
            </div>
            <div style={styles.detail} data-testid="derived-keys-detail" data-key={selected?.name ?? ''}>
              {tab === 'variable' ? (
                selected
                  ? <VariableDetail key={detailKey} entry={selected} save={save} onRepick={() => setPicking(true)} onDelete={() => remove(selected.name)} />
                  : <div style={styles.hint}>No variable is used as a key yet. “+ New key” opens the pipeline graph: pick a variable, and a column when it is a table.</div>
              ) : !selected && !adding ? null : tab === 'where' ? (
                <WhereDetail key={detailKey} {...detail} entry={selected} reply={reply} onPickVariable={() => setPicking(true)} onDelete={selected ? () => remove(selected.name) : undefined} />
              ) : (
                <MappingDetail key={detailKey} {...detail} kind={tab} entry={selected} reply={reply} onDelete={selected ? () => remove(selected.name) : undefined} />
              )}
            </div>
          </div>
        )}
        <div style={styles.foot}>Every edit is saved to the project at once. A plot uses a key once it is moved out of “Not used” on its key board.</div>
      </div>
      {picking && <VariableKeyPicker stored={all.filter(key => key.kind === 'variable')} onClose={() => setPicking(false)} save={save} />}
    </div>
  )
}

// --- shared pieces ------------------------------------------------------------------

function NameRow({ entry, draft, setDraft, onCommit, onDelete }: {
  entry: ProjectKey | null
  draft: string
  setDraft: (name: string) => void
  onCommit: () => void
  onDelete?: () => void
}) {
  return (
    <div style={styles.nameRow}>
      <label style={styles.field}>
        Name
        <input
          data-testid="derived-key-name"
          value={draft}
          style={styles.input}
          onChange={e => setDraft(e.target.value)}
          onBlur={onCommit}
          onKeyDown={e => { if (e.key === 'Enter') (e.target as HTMLInputElement).blur() }}
        />
      </label>
      {onDelete && (
        <button type="button" style={styles.danger} data-testid="derived-key-delete" title={`Delete ${entry?.name} from the project`} onClick={onDelete}>
          Delete key
        </button>
      )}
    </div>
  )
}

// --- From column names, and Typed by hand: a table of level -> derived level --------

function MappingDetail({ kind, entry, reply, taken, save, onDelete }: {
  kind: 'columns' | 'typed'
  entry: ProjectKey | null
  reply: Reply
  taken: string[]
  save: Save
  onDelete?: () => void
}) {
  const stored = (entry?.levels ?? {}) as Record<string, string>
  const [name, setName] = useState(entry?.name ?? freshKeyName(taken))
  const [levels, setLevels] = useState<Record<string, string>>(stored)
  // What the rows are read from: a variable's columns, or a schema key's levels.
  const firstSet = () => reply.column_sets.find(set => set.columns.some(c => c in stored)) ?? null
  const [variable, setVariable] = useState<string | null>(kind === 'columns' ? firstSet()?.variables[0] ?? null : null)
  const [source, setSource] = useState<string | null>(kind === 'typed' ? entry?.source ?? null : null)
  const [picking, setPicking] = useState(false)

  const set = variable ? reply.column_sets.find(s => s.variables.includes(variable)) ?? null : null
  const offered = kind === 'columns' ? set?.columns ?? [] : source ? reply.levels[source] ?? [] : []
  // A level the definition names and the data no longer has stays listed, so it can be cleared.
  const rows = [...offered, ...Object.keys(levels).filter(level => !offered.includes(level))]

  const store = (nextName: string, nextLevels: Record<string, string>, nextSource = source) =>
    save({
      kind, name: nextName, levels: nextLevels, source: kind === 'typed' ? nextSource : null,
      rename_from: entry && entry.name !== nextName.trim() ? entry.name : null,
    })

  /** A new key starts with every level as its own derived level (HIP, KNEE,
   *  ANKLE already ARE the levels), stored at once so it is in the list. */
  const start = (from: string[], nextSource: string | null) => {
    const identity = Object.fromEntries(from.map(level => [level, level]))
    setLevels(identity)
    if (from.length > 0) void store(name, identity, nextSource)
  }

  const eligible = useMemo(
    () => Object.fromEntries(reply.column_sets.flatMap(s => s.variables.map(v => [v, `${s.columns.length} columns: click to use`]))),
    [reply],
  )

  return (
    <>
      <NameRow
        entry={entry}
        draft={name}
        setDraft={setName}
        onDelete={onDelete}
        onCommit={() => { if (entry && name.trim() && name.trim() !== entry.name) void store(name, levels) }}
      />
      {kind === 'columns' ? (
        <div style={styles.field}>
          Column names of
          <div style={styles.inline}>
            <span style={styles.value} data-testid="derived-key-variable">{variable ?? 'no variable chosen'}</span>
            <button type="button" style={styles.button} data-testid="derived-key-pick-variable" onClick={() => setPicking(true)}>Pick on the graph…</button>
          </div>
          {set && set.variables.length > 1 && (
            <span style={styles.note}>Also applies to {set.variables.filter(v => v !== variable).join(', ')} (the same column names).</span>
          )}
          {reply.column_sets.length === 0 && <span style={styles.note}>No variable of this project is a table of several columns.</span>}
        </div>
      ) : (
        <label style={styles.field}>
          Levels of
          <select
            data-testid="derived-key-source"
            value={source ?? ''}
            style={styles.input}
            disabled={Boolean(entry)}
            title={entry ? 'A key is read from one schema key; make a new key to read another.' : undefined}
            onChange={e => {
              const next = e.target.value || null
              setSource(next)
              if (next) start(reply.levels[next] ?? [], next)
            }}
          >
            <option value="">Choose a schema key…</option>
            {reply.schema_keys.map(key => <option key={key} value={key}>{key}</option>)}
          </select>
        </label>
      )}
      {rows.length > 0 && (
        <table style={styles.table} data-testid="derived-key-levels">
          <thead>
            <tr>
              <th style={styles.th}>{kind === 'columns' ? 'Column' : source}</th>
              <th style={styles.th} />
              <th style={styles.th}>Level of {name.trim() || 'this key'}</th>
            </tr>
          </thead>
          <tbody>
            {rows.map(level => (
              <tr key={level}>
                <td style={styles.level}>{level}</td>
                <td style={styles.arrow}>→</td>
                <td>
                  <input
                    data-testid="derived-key-level"
                    data-level={level}
                    aria-label={`${name}: level for ${level}`}
                    value={levels[level] ?? ''}
                    style={styles.cell}
                    onChange={e => setLevels(prev => ({ ...prev, [level]: e.target.value }))}
                    onBlur={() => {
                      // An empty cell leaves that column or level out of the key.
                      const next = Object.fromEntries(Object.entries(levels).map(([k, v]) => [k, v.trim()]).filter(([, v]) => v))
                      if (JSON.stringify(next) !== JSON.stringify(stored) && Object.keys(next).length > 0) void store(name, next)
                    }}
                    onKeyDown={e => { if (e.key === 'Enter') (e.target as HTMLInputElement).blur() }}
                  />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {rows.length > 0 && <div style={styles.note}>Leave a level empty to leave that {kind === 'columns' ? 'column' : 'level'} out of every plot that uses this key.</div>}
      {picking && (
        <VariablePickPopup
          title="The column names of which variable?"
          subtitle="Click a variable that is a table of several columns. The key is read off the names, so it applies to every variable with the same columns."
          eligible={eligible}
          refusal="not a table of several columns"
          onCancel={() => setPicking(false)}
          onPick={picked => {
            setPicking(false)
            setVariable(picked)
            if (!entry) start(reply.column_sets.find(s => s.variables.includes(picked))?.columns ?? [], null)
          }}
        />
      )}
    </>
  )
}

// --- where= --------------------------------------------------------------------------

function WhereDetail({ entry, reply, taken, save, onDelete, onPickVariable }: {
  entry: ProjectKey | null
  reply: Reply
  taken: string[]
  save: Save
  onDelete?: () => void
  /** Opens the pipeline graph to make a recorded variable a key (the
   *  Categorical variables tab's picker), so a formula can name it. */
  onPickVariable: () => void
}) {
  const [name, setName] = useState(entry?.name ?? freshKeyName(taken))
  const [formula, setFormula] = useState(entry?.formula ?? '')
  const [yes, setYes] = useState(entry ? entry.levels?.true ?? '' : DEFAULT_OUTCOME_NAMES.true)
  const [no, setNo] = useState(entry ? entry.levels?.false ?? '' : DEFAULT_OUTCOME_NAMES.false)

  const changed = !entry
    || name.trim() !== entry.name || formula.trim() !== entry.formula
    || yes.trim() !== (entry.levels?.true ?? '') || no.trim() !== (entry.levels?.false ?? '')
  const commit = (text = formula) => {
    if (!text.trim() || !name.trim() || !changed) return
    void save({
      kind: 'where', name, formula: text, true: yes, false: no,
      rename_from: entry && entry.name !== name.trim() ? entry.name : null,
    })
  }
  const onEnter = (e: React.KeyboardEvent<HTMLInputElement>) => { if (e.key === 'Enter') (e.target as HTMLInputElement).blur() }
  const usable = reply.formula_keys.filter(key => key.name !== entry?.name)

  return (
    <>
      <NameRow entry={entry} draft={name} setDraft={setName} onDelete={onDelete} onCommit={() => commit()} />
      <label style={styles.field}>
        Formula
        <input
          data-testid="derived-key-formula"
          value={formula}
          placeholder={'MuscleSide == side      or      side != "L"'}
          style={{ ...styles.input, ...styles.mono }}
          onChange={e => setFormula(e.target.value)}
          onBlur={() => commit()}
          onKeyDown={onEnter}
        />
        <span style={styles.note}>
          One comparison: a key, then == or !=, then another key or a text in quotes.
          A formula names keys, not variables: to compare with a recorded variable’s values (SegmentedXSENS.side),
          make the variable a key first with “+ A variable’s values…” below, then click it.
        </span>
      </label>
      <div style={styles.field}>
        Keys you can use (click to add to the formula)
        {PALETTE_GROUPS.map(group => {
          const names = usable.filter(key => key.kind === group.kind).map(key => key.name)
          if (names.length === 0) return null
          return (
            <div key={group.kind} style={styles.paletteRow}>
              <span style={styles.paletteLabel}>{group.label}</span>
              {names.map(key => (
                <button
                  key={key}
                  type="button"
                  data-testid="derived-key-palette"
                  data-key={key}
                  style={styles.chip}
                  // Kept from taking the focus, so the formula's blur does
                  // not save a half-written formula on the way here.
                  onMouseDown={e => e.preventDefault()}
                  onClick={() => setFormula(text => `${text}${text && !text.endsWith(' ') ? ' ' : ''}${key}`)}
                >
                  {key}
                </button>
              ))}
            </div>
          )
        })}
        <div style={styles.paletteRow}>
          <span style={styles.paletteLabel} />
          <button
            type="button"
            data-testid="derived-key-add-variable"
            style={styles.add}
            title="Pick a recorded variable (and a column, when it is a table) on the pipeline graph. It becomes a key under Categorical variables, where it can be renamed, and is listed here to click into the formula."
            onMouseDown={e => e.preventDefault()}
            onClick={onPickVariable}
          >
            + A variable’s values…
          </button>
        </div>
      </div>
      <div style={styles.inline}>
        <label style={styles.field}>
          Rows where it is true are called
          <input data-testid="derived-key-true" value={yes} style={styles.input} onChange={e => setYes(e.target.value)} onBlur={() => commit()} onKeyDown={onEnter} />
        </label>
        <label style={styles.field}>
          Rows where it is false are called
          <input data-testid="derived-key-false" value={no} style={styles.input} onChange={e => setNo(e.target.value)} onBlur={() => commit()} onKeyDown={onEnter} />
        </label>
      </div>
      <div style={styles.note}>
        This only defines the key. Which rows a plot keeps (all, or only one of the two) is chosen on the plot’s key board,
        under “Only where”. An outcome with no name is left out of every plot that uses the key.
      </div>
    </>
  )
}

// --- Categorical variables -----------------------------------------------------------

function VariableDetail({ entry, save, onRepick, onDelete }: { entry: ProjectKey; save: Save; onRepick: () => void; onDelete: () => void }) {
  const held = entry.variable
  const variant = Object.entries(held?.variant ?? {})
  const [name, setName] = useState(entry.name)
  /** The same variable under a new name; where formulas that use it follow (the store's rename). */
  const rename = () => {
    if (!held || !name.trim() || name.trim() === entry.name) return
    void save({ kind: 'variable', name, variable: held.variable, column: held.column, variant: held.variant, rename_from: entry.name })
  }
  const [failed, setFailed] = useState('')
  /** The variant the graph picker opens on. Picking the variable again there
   *  cannot repair a stored key whose variable has one variant: that pick is
   *  empty, which the picker's `onApply` reads as "not picked again". */
  const useCurrent = async () => {
    if (!held) return
    setFailed('')
    try {
      const graph = await callBackend('plot_variant_graph', { variable: held.variable }) as { default_selection?: Record<string, unknown> }
      const current = graph.default_selection ?? {}
      console.info(`[derived keys] ${entry.name}: variant ${JSON.stringify(held.variant)} -> ${JSON.stringify(current)}`)
      await save({ kind: 'variable', name: entry.name, variable: held.variable, column: held.column, variant: current })
    } catch (err) {
      setFailed((err as Error).message)
    }
  }
  return (
    <>
      <NameRow entry={entry} draft={name} setDraft={setName} onCommit={rename} onDelete={onDelete} />
      {entry.problem && (
        <div style={styles.error} role="alert" data-testid="derived-key-problem">
          This key cannot be used: {entry.problem}. Runs that filter by it stop with an error.
        </div>
      )}
      <div style={styles.note}>
        Named after its column unless you rename it (side → cycle_side). The name is what plots and where= formulas call it;
        formulas that use it follow a rename. A plot that already uses it must pick it again from “Not used”.
      </div>
      <div style={styles.field}>
        Variable
        <div style={styles.inline}>
          <span style={styles.value} data-testid="derived-key-variable">{held?.variable}</span>
          {held?.column && <><span style={styles.note}>column</span><span style={styles.value}>{held.column}</span></>}
          <button type="button" style={styles.button} data-testid="derived-key-pick-variable" onClick={onRepick}>Pick on the graph…</button>
        </div>
      </div>
      <div style={styles.field}>
        Variant
        <span style={styles.note} data-testid="derived-key-variant">
          {variant.length === 0 ? 'Every variant of the variable.' : variant.map(([column, value]) => `${column.replace(/^Code:/, '')}: ${Array.isArray(value) ? value.join(', ') : String(value)}`).join(' · ')}
        </span>
        {variant.length > 0 && (
          <div>
            <button type="button" style={styles.button} data-testid="derived-key-use-current" onClick={() => void useCurrent()}
              title="Read this key from the variant the variable has now">Use the current variant</button>
            {failed && <div style={styles.error} role="alert">{failed}</div>}
          </div>
        )}
      </div>
      <div style={styles.note}>
        A plot can use this key when the variable is recorded at or above the plotted data’s level (a per-subject Gender for per-trial data),
        or when it is a column of the plotted variable itself.
      </div>
    </>
  )
}

/** The pipeline graph, to choose the variable (and column, and variant) of a
 *  variable key: the same picker Plot Studio grouped by a variable with,
 *  asked for the whole project (no plotted variable, so no level rule). */
function VariableKeyPicker({ stored, save, onClose }: { stored: ProjectKey[]; save: Save; onClose: () => void }) {
  const [offers, setOffers] = useState<{ offered: GroupingCandidate[]; rejected: Record<string, string> } | null>(null)
  const [error, setError] = useState<string | null>(null)
  useEffect(() => {
    callBackend('plot_grouping_graph', { variable: '' })
      .then(report => {
        const got = report as { offered: GroupingCandidate[]; rejected: Record<string, string> }
        console.info('[derived keys] variables that can be a key', got.offered.map(o => `${o.label}:${o.kind}`))
        setOffers(got)
      })
      .catch(err => setError((err as Error).message))
  }, [])
  const sourceParams = useMemo(() => ({}), [])
  if (error) return <div style={styles.pickerNote} onClick={e => { e.stopPropagation(); onClose() }} role="alert">Could not list the variables: {error}</div>
  if (!offers) return null
  return (
    <div onClick={e => e.stopPropagation()}>
      <GroupingDagPopup
        measure=""
        candidates={offers.offered}
        refusals={offers.rejected}
        selected={stored.map(key => ({ variable: key.variable?.variable ?? '', column: key.variable?.column ?? null }))}
        sourceParams={sourceParams}
        onCancel={onClose}
        onApply={async groups => {
          onClose()
          // The ones already stored were opened ticked with no variant: only
          // a pick made (or re-made) in this visit carries one and is stored.
          const isStored = (g: { variable: string; column: string | null }) =>
            stored.some(key => key.variable?.variable === g.variable && (key.variable?.column ?? null) === g.column)
          for (const group of groups) {
            if (isStored(group) && Object.keys(group.variant ?? {}).length === 0) continue
            // A stored key picked again keeps its name (it may have been renamed).
            const name = stored.find(key => key.variable?.variable === group.variable && (key.variable?.column ?? null) === group.column)?.name
            const ok = await save({ kind: 'variable', name, variable: group.variable, column: group.column, variant: group.variant })
            if (!ok) break
          }
        }}
      />
    </div>
  )
}

const styles: Record<string, CSSProperties> = {
  overlay: { position: 'fixed', inset: 0, background: 'rgba(0, 0, 0, 0.75)', display: 'flex', alignItems: 'center', justifyContent: 'center', zIndex: 10000 },
  dialog: {
    background: 'var(--ps-bg, #1a1a2e)', color: 'var(--ps-text-body, #eee)', border: '1px solid var(--ps-border, #2a2a4a)', borderRadius: 6,
    width: 'min(880px, 94vw)', height: 'min(620px, 88vh)', display: 'flex', flexDirection: 'column', padding: '16px 20px',
    boxShadow: '0 10px 40px rgba(0, 0, 0, 0.6)', fontSize: 12,
  },
  head: { display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 },
  title: { fontSize: 16, fontWeight: 700 },
  close: { background: 'none', border: 'none', color: 'var(--ps-text-secondary, #c4c4dc)', cursor: 'pointer', fontSize: 14 },
  tabs: { display: 'flex', gap: 2, borderBottom: '1px solid var(--ps-border, #2a2a4a)', marginBottom: 8 },
  tab: {
    background: 'none', border: 'none', borderBottom: '2px solid transparent', color: 'var(--ps-text-secondary, #c4c4dc)',
    padding: '6px 12px', cursor: 'pointer', fontSize: 12,
  },
  tabOn: { borderBottomColor: 'var(--ps-accent-text, #9db8ff)', color: 'var(--ps-text-body, #fff)', fontWeight: 600 },
  hint: { fontSize: 11, color: 'var(--ps-text-secondary, #c4c4dc)', marginBottom: 8, lineHeight: 1.4 },
  error: { color: 'var(--ps-warn, #ff9aa8)', fontSize: 12, marginBottom: 8 },
  body: { display: 'flex', flex: 1, minHeight: 0, borderTop: '1px solid var(--ps-border, #2a2a4a)' },
  list: { width: 220, flexShrink: 0, borderRight: '1px solid var(--ps-border, #2a2a4a)', padding: '8px 8px 8px 0', overflowY: 'auto', display: 'flex', flexDirection: 'column', gap: 3 },
  item: {
    display: 'flex', flexDirection: 'column', gap: 1, textAlign: 'left', background: 'none', border: '1px solid transparent',
    borderRadius: 4, padding: '6px 8px', color: 'inherit', cursor: 'pointer',
  },
  itemOn: { background: 'var(--ps-accent-bg-strong, #2b2b55)', borderColor: 'var(--ps-accent-border, #5a6fc0)' },
  itemName: { fontWeight: 600, fontSize: 12 },
  itemText: { fontSize: 10, color: 'var(--ps-text-secondary, #c4c4dc)', fontFamily: 'monospace', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' },
  add: {
    marginTop: 6, background: 'none', border: '1px dashed var(--ps-accent-border, #4a4a7a)', color: 'var(--ps-accent-text, #9db8ff)',
    borderRadius: 4, padding: '6px 8px', textAlign: 'left', cursor: 'pointer', fontSize: 12,
  },
  detail: { flex: 1, minWidth: 0, padding: '10px 0 10px 16px', overflowY: 'auto', display: 'flex', flexDirection: 'column', gap: 12 },
  nameRow: { display: 'flex', gap: 12, alignItems: 'flex-end' },
  field: { display: 'flex', flexDirection: 'column', gap: 4, flex: 1, fontSize: 11, color: 'var(--ps-text-secondary, #c4c4dc)' },
  inline: { display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' },
  input: {
    background: 'var(--ps-control, #12122a)', color: 'var(--ps-text-body, #eee)', border: '1px solid var(--ps-border, #3a3a5e)',
    borderRadius: 4, padding: '6px 8px', fontSize: 12,
  },
  mono: { fontFamily: 'monospace', fontSize: 13 },
  value: {
    background: 'var(--ps-control, #12122a)', color: 'var(--ps-text-body, #eee)', border: '1px solid var(--ps-border, #3a3a5e)',
    borderRadius: 4, padding: '6px 8px', fontSize: 12, fontFamily: 'monospace',
  },
  button: {
    background: 'var(--ps-control, #24244a)', color: 'var(--ps-text-body, #eee)', border: '1px solid var(--ps-border, #3a3a5e)',
    borderRadius: 4, padding: '6px 10px', fontSize: 12, cursor: 'pointer',
  },
  danger: { background: 'none', color: 'var(--ps-warn, #ff9aa8)', border: '1px solid var(--ps-warn, #7a3b46)', borderRadius: 4, padding: '6px 10px', fontSize: 12, cursor: 'pointer', whiteSpace: 'nowrap' },
  note: { fontSize: 11, color: 'var(--ps-text-secondary, #c4c4dc)', lineHeight: 1.4 },
  table: { borderCollapse: 'collapse', alignSelf: 'flex-start' },
  th: { textAlign: 'left', fontWeight: 'normal', fontSize: 11, color: 'var(--ps-text-secondary, #c4c4dc)', padding: '0 8px 4px 0' },
  level: { fontFamily: 'monospace', fontSize: 12, padding: '2px 8px 2px 0', color: 'var(--ps-text-body, #eee)' },
  arrow: { color: 'var(--ps-text-secondary, #c4c4dc)', padding: '0 8px 0 0' },
  cell: {
    width: 140, background: 'var(--ps-control, #12122a)', color: 'var(--ps-text-body, #eee)', border: '1px solid var(--ps-border, #3a3a5e)',
    borderRadius: 3, padding: '3px 6px', fontSize: 12,
  },
  paletteRow: { display: 'flex', gap: 6, alignItems: 'center', flexWrap: 'wrap' },
  paletteLabel: { width: 150, fontSize: 11, color: 'var(--ps-text-secondary, #c4c4dc)' },
  chip: {
    background: 'var(--ps-control, #24244a)', color: 'var(--ps-text-body, #eee)', border: '1px solid var(--ps-border, #3a3a5e)',
    borderRadius: 10, padding: '2px 9px', fontSize: 11, fontFamily: 'monospace', cursor: 'pointer',
  },
  foot: { borderTop: '1px solid var(--ps-border, #2a2a4a)', paddingTop: 8, marginTop: 4, fontSize: 11, color: 'var(--ps-text-secondary, #c4c4dc)' },
  pickerNote: { position: 'fixed', bottom: 24, left: '50%', transform: 'translateX(-50%)', background: 'var(--ps-bg, #1a1a2e)', color: 'var(--ps-warn, #ff9aa8)', padding: '8px 12px', borderRadius: 4, zIndex: 10001 },
}
