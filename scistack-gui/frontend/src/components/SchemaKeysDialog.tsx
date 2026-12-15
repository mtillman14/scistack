/**
 * SchemaKeysDialog — change the schema keys (GitHub issue #10). Opened by
 * RemedyDialog's "Change the schema keys…" button (with the failed node,
 * which is run again afterwards) and by the header's "Schema keys…" button
 * (no node: the proposal is the current keys, and nothing runs).
 *
 * After a change it shows what happened: the keys before and after, where a
 * renamed key's references were renamed (config, entities file, canvas,
 * saved plots and stats; scidb.project.key_rename), and what still names an
 * old key and must be fixed by hand.
 *
 * Two modes, decided by the backend's `dataset_empty`: an EMPTY dataset takes
 * the editor below (any key list, renames included); a dataset that HOLDS DATA
 * edits its declaration as text (commas within a branch, semicolons between
 * branches), prefilled with the current tree: keys can be added anywhere,
 * moved and given new parents. A key records name keeps its name and is never
 * deleted; scidb refuses that and the dialog shows why
 * (scidb.store.schema_keys_change; 2026-12-06, plan-structure-from-data.md).
 *
 * Left: the dataset's current keys (read-only). Right: an editable list seeded
 * by the backend's proposal (the PathInput's placeholder keys, then the loaded
 * data's columns). Rules (what a valid key is, what "empty" means, the change
 * itself) live in scidb; this only edits a list and sends it.
 * See docs/claude/changing-schema-keys.md.
 */

import { useEffect, useState } from 'react'
import { callBackend } from '../api'
import {
  applyBody, conflictLine, moveKey, parseKeys, pickRows,
  type PickRow, type SuggestionReply,
} from './keyOrderSuggestion'
import { RERUN_NODE_EVENT } from './DAG/runFailures'
import type { RerunNodeDetail } from './DAG/runFailures'
import { dialog, dialogTitle, overlay } from './modalStyles'
import { declarationOf, describeBranches, formatSchemaText, parseSchemaText } from './schemaText'
import { referenceLines, type ChangeResult } from './schemaKeysResult'
import { parseValues } from './keyScope'
import SchemaCanvas from './SchemaCanvas'

interface Proposal {
  existing: string[]
  proposed: { key: string; source: 'path_input' | 'data_column' }[]
  dataset_empty: boolean
  /** The tree as one list per branch. */
  existing_branches?: string[][]
  /** Which branches hold data (a used key cannot be renamed, moved or deleted). */
  usage?: { branch: string[]; used: boolean; records: number }[]
}

interface Row {
  id: number
  key: string
  source: 'path_input' | 'data_column' | 'existing' | 'added'
  /** The existing key this row came from; a different `key` is a rename. */
  origin: string | null
}

const SOURCE_LABEL: Record<Row['source'], string> = {
  path_input: 'from the PathInput',
  data_column: 'data column',
  existing: 'existing key',
  added: 'added',
}

/** Fired on window after the keys change, so whatever shows them (the
 * header's `schema: [...]`, the Inventory and Coverage popups' keys) asks
 * the backend again instead of keeping the keys it fetched at startup. */
export const SCHEMA_KEYS_CHANGED_EVENT = 'scistack:schema-keys-changed'

export default function SchemaKeysDialog({ nodeId = null, fnName = '', dataColumns = [], onClose, onApplied }: {
  /** The failed node (remedy popup), or null (header button: nothing reruns). */
  nodeId?: string | null
  fnName?: string
  dataColumns?: string[]
  onClose: () => void
  /** The keys were changed (and, with a node, it was asked to run again). */
  onApplied: () => void
}) {
  const [existing, setExisting] = useState<string[]>([])
  const [rows, setRows] = useState<Row[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const [hasData, setHasData] = useState(false)
  const [branches, setBranches] = useState<string[][]>([])
  const [usage, setUsage] = useState<NonNullable<Proposal['usage']>>([])
  // A dataset that holds data: its whole declaration, edited as text.
  const [treeText, setTreeText] = useState('')
  const [done, setDone] = useState<ChangeResult | null>(null)

  useEffect(() => {
    let cancelled = false
    callBackend('schema_key_proposal', { node_id: nodeId, data_columns: dataColumns })
      .then(raw => {
        if (cancelled) return
        const p = raw as Proposal
        setExisting(p.existing)
        setRows(p.proposed.map((item, i) => ({
          id: i,
          key: item.key,
          source: item.source,
          origin: p.existing.includes(item.key) ? item.key : null,
        })))
        setHasData(!p.dataset_empty)
        setBranches(p.existing_branches ?? [p.existing])
        setTreeText(formatSchemaText(p.existing_branches ?? [p.existing]))
        setUsage(p.usage ?? [])
        // eslint-disable-next-line no-console
        console.debug(`[schema-keys] proposal node=${nodeId} existing=${p.existing} proposed=${p.proposed.map(x => x.key)}`)
      })
      .catch(err => { if (!cancelled) setError(`Could not load the proposal: ${String(err)}`) })
      .finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [nodeId, dataColumns.join('\u0001')])

  const update = (id: number, patch: Partial<Row>) =>
    setRows(rs => rs.map(r => (r.id === id ? { ...r, ...patch } : r)))
  const remove = (id: number) => setRows(rs => rs.filter(r => r.id !== id))
  const move = (index: number, by: -1 | 1) => setRows(rs => {
    const j = index + by
    if (j < 0 || j >= rs.length) return rs
    const next = rs.slice()
    ;[next[index], next[j]] = [next[j], next[index]]
    return next
  })
  const add = () =>
    setRows(rs => [...rs, { id: Math.max(-1, ...rs.map(r => r.id)) + 1, key: '', source: 'added', origin: null }])

  const renames: Record<string, string> = {}
  for (const r of rows) if (r.origin && r.key.trim() && r.key.trim() !== r.origin) renames[r.origin] = r.key.trim()
  const keys = rows.map(r => r.key.trim())
  // A dataset with data: the edited declaration, sent as is (scidb refuses a
  // renamed or deleted key that records name).
  const editedBranches = parseSchemaText(treeText)
  const treeChanged = formatSchemaText(editedBranches) !== formatSchemaText(branches)
  const sent: string[] | string[][] = hasData
    ? declarationOf(editedBranches)
    : keys
  const kept = new Set(rows.map(r => r.origin).filter((o): o is string => !!o))
  const dropped = existing.filter(k => !kept.has(k))

  const apply = async () => {
    setBusy(true)
    setError(null)
    // eslint-disable-next-line no-console
    console.debug(`[schema-keys] apply node=${nodeId} keys=${JSON.stringify(sent)} renames=${JSON.stringify(hasData ? {} : renames)}`)
    try {
      const r = await callBackend('change_schema_keys', { keys: sent, renames: hasData ? {} : renames }) as
        ChangeResult | { ok: false; error?: string }
      if (!r.ok) {
        setError(r.error ?? 'The schema keys could not be changed.')
        return
      }
      // eslint-disable-next-line no-console
      console.debug(`[schema-keys] changed ${r.old_keys} -> ${r.new_keys} references=${JSON.stringify(r.references)} leftovers=${r.leftovers?.length ?? 0}`)
      window.dispatchEvent(new CustomEvent(SCHEMA_KEYS_CHANGED_EVENT, { detail: { keys: r.new_keys } }))
      if (nodeId) {
        const detail: RerunNodeDetail = { nodeId }
        window.dispatchEvent(new CustomEvent(RERUN_NODE_EVENT, { detail }))
      }
      setDone(r)
    } catch (err) {
      setError(`Could not change the schema keys: ${String(err)}`)
    } finally {
      setBusy(false)
    }
  }

  if (done) {
    return (
      <div style={overlay} onClick={onApplied}>
        <div style={{ ...dialog, ...styles.panel }} onClick={e => e.stopPropagation()}>
          <div style={dialogTitle}>Schema keys changed</div>
          <div style={styles.mono}>{done.old_keys.join(', ')} → {done.new_keys.join(', ')}</div>
          {referenceLines(done).length > 0 && (
            <>
              <div style={{ ...styles.heading, marginTop: 10 }}>Renamed everywhere it was named</div>
              {referenceLines(done).map(line => <div key={line} style={styles.note}>{line}</div>)}
            </>
          )}
          {(done.leftovers?.length ?? 0) > 0 && (
            <>
              <div style={{ ...styles.heading, marginTop: 10 }}>Still to check by hand</div>
              {done.leftovers!.map(line => <div key={line} style={styles.leftover}>{line}</div>)}
            </>
          )}
          {nodeId && <div style={styles.note}>{fnName} is running again with the new keys.</div>}
          <div style={styles.footer}>
            <button type="button" style={styles.button} onClick={onApplied}>Done</button>
          </div>
        </div>
      </div>
    )
  }

  return (
    <div style={overlay} onClick={onClose}>
      <div style={{ ...dialog, ...styles.panel }} onClick={e => e.stopPropagation()}>
        <div style={dialogTitle}>Change the schema keys</div>
        {nodeId ? (
          <>
            <div style={styles.text}>
              {fnName} loaded a table with more than one row per location. Choose the keys that tell
              its rows apart. Order matters: coarse to fine (for example subject, then visit).
            </div>
            <div style={styles.note}>
              Measure columns are listed too. Delete every column that is not a key.
            </div>
          </>
        ) : (
          <div style={styles.text}>
            Add, remove, rename or reorder the keys that locate every record. Order matters:
            coarse to fine (for example subject, session, trial). A renamed key is renamed
            everywhere the project names it: the config, PathInputs, node settings, saved plots
            and stats.
          </div>
        )}
        {loading && <div style={styles.text}>Loading…</div>}
        {!loading && hasData && (
          <div>
            <div style={styles.text}>
              This dataset already holds data. Keys can be added anywhere, moved, and given a
              new parent: a record is located by the keys it names, and the order and branches
              only pick defaults. A key that records name keeps its name and cannot be deleted.
            </div>
            <div style={styles.heading}>Current keys</div>
            {usage.length > 0
              ? usage.map(u => (
                  <div key={u.branch.join('>')} style={styles.mono}>
                    {u.branch.join(' → ')} · {u.used ? `in use (${u.records} record(s))` : 'unused'}
                  </div>
                ))
              : branches.map(b => <div key={b.join('>')} style={styles.mono}>{b.join(' → ')}</div>)}
            <div style={{ ...styles.heading, marginTop: 10 }}>Keys</div>
            <input
              style={{ ...styles.input, width: '100%', boxSizing: 'border-box' }}
              value={treeText}
              placeholder="subject, session, task, speed, trial, cycle   (semicolons separate branches)"
              onChange={e => setTreeText(e.target.value)}
            />
            {treeChanged && editedBranches.length > 0 && (
              <div style={styles.note}>{describeBranches(editedBranches)}</div>
            )}
          </div>
        )}
        {!loading && !hasData && (
          <div style={styles.columns}>
            <div style={styles.left}>
              <div style={styles.heading}>Current keys</div>
              {existing.map(k => <div key={k} style={styles.mono}>{k}</div>)}
            </div>
            <div style={styles.right}>
              <div style={styles.heading}>New keys</div>
              {rows.map((r, i) => (
                <div key={r.id} style={styles.row}>
                  <input
                    style={styles.input}
                    value={r.key}
                    placeholder="key name"
                    onChange={e => update(r.id, { key: e.target.value })}
                  />
                  <span style={styles.tag}>{SOURCE_LABEL[r.origin ? 'existing' : r.source]}</span>
                  <button type="button" style={styles.small} onClick={() => move(i, -1)} disabled={i === 0} title="Move up">↑</button>
                  <button type="button" style={styles.small} onClick={() => move(i, 1)} disabled={i === rows.length - 1} title="Move down">↓</button>
                  <button type="button" style={styles.small} onClick={() => remove(r.id)} title="Delete this key">✕</button>
                </div>
              ))}
              <button type="button" style={styles.button} onClick={add}>Add key</button>
            </div>
          </div>
        )}
        {dropped.length > 0 && (
          <div style={styles.note}>Removed: {dropped.join(', ')}</div>
        )}
        {!loading && (
          <NameConflicts
            proposed={(hasData ? treeText : keys.join(' ')).match(/[A-Za-z_][A-Za-z0-9_]*/g) ?? []}
            refetchOn={error}
            onRenamed={() => setError(null)}
          />
        )}
        {!nodeId && !loading && <KeyRoles />}
        {!nodeId && !loading && <KeyOrders />}
        {error && <div style={styles.error}>{error}</div>}
        <div style={styles.footer}>
          <button type="button" style={styles.button} onClick={onClose} disabled={busy}>Cancel</button>
          <button
            type="button"
            style={styles.button}
            onClick={apply}
            disabled={busy || loading || (hasData ? !treeChanged || editedBranches.length === 0 : keys.length === 0 || keys.some(k => !k))}
          >
            {'Change keys' + (nodeId ? ' and run again' : '')}
          </button>
        </div>
      </div>
    </div>
  )
}

type KeyRole = 'crossed' | 'planning' | 'ragged'
const ROLE_ORDER: KeyRole[] = ['crossed', 'planning', 'ragged']
const ROLE_LABEL: Record<KeyRole, string> = { crossed: 'Crossed', planning: 'Planning', ragged: 'Ragged' }

/**
 * Key roles (docs/claude/planning-keys.md): how each schema key takes part
 * in the EXPECTED locations (the data view's present/expected, a step's
 * verdict). Crossed (default), planning (each combination of these keys has
 * its own expected values: a subject, a task, a study arm) or ragged (only
 * the values found under each condition: trial counts). Runs, plots and
 * Stat Studio never read it. scidb owns the setting (`scidb.store.key_roles`)
 * and every word of the meanings; a change saves at once.
 */
function KeyRoles() {
  const [keys, setKeys] = useState<string[]>([])
  const [roles, setRoles] = useState<Record<string, KeyRole>>({})
  const [meanings, setMeanings] = useState<Record<string, string>>({})
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    callBackend('data_view', { part: 'roles' })
      .then(r => {
        const d = r as { roles: Record<string, KeyRole>; meanings: Record<string, string>; schema_keys: string[] }
        setKeys(d.schema_keys)
        setRoles(d.roles)
        setMeanings(d.meanings)
      })
      .catch(err => setError((err as Error).message))
  }, [])

  const change = async (key: string, role: KeyRole) => {
    const next = { ...roles, [key]: role }
    const planning = keys.filter(k => next[k] === 'planning')
    const ragged = keys.filter(k => next[k] === 'ragged')
    try {
      const r = await callBackend('set_key_roles', { planning, ragged }) as { roles: Record<string, KeyRole> }
      setRoles(r.roles)
      setError(null)
      console.info('[SchemaKeys] key roles now', r.roles)
    } catch (err) {
      setError((err as Error).message)
    }
  }

  if (keys.length === 0) return null
  return (
    <div style={{ marginTop: 10 }}>
      <div style={styles.heading}>Key roles (expected data)</div>
      <div style={styles.note}>
        How each key decides which data is expected. Only the expected counts read this; runs,
        plots and statistics do not.
      </div>
      {ROLE_ORDER.map(role => (
        <div key={role} style={styles.note}><b>{ROLE_LABEL[role]}</b>: {meanings[role] ?? ''}</div>
      ))}
      {keys.map(k => (
        <label key={k} style={{ ...styles.mono, display: 'inline-flex', gap: 4, marginRight: 12 }}>
          {k}
          <select
            value={roles[k] ?? 'crossed'}
            onChange={e => void change(k, e.target.value as KeyRole)}
            title={meanings[roles[k] ?? 'crossed']}
          >
            {ROLE_ORDER.map(role => <option key={role} value={role}>{ROLE_LABEL[role]}</option>)}
          </select>
        </label>
      ))}
      {error && <div style={styles.error}>{error}</div>}
    </div>
  )
}

interface DerivedConflict { name: string; schema_key: string; proposed: boolean }

/**
 * "Rename the derived key…": the derived keys named like a schema key, each
 * with a new name to give it. Which names conflict, and whether a new name
 * is free, are scidb's (`scidb.store.key_names`); this lists and asks.
 * Read when the dialog opens and again after each refused change, with the
 * keys being typed, so the refusal's fix is one click away.
 */
function NameConflicts({ proposed, refetchOn, onRenamed }: {
  proposed: string[]
  refetchOn: unknown
  onRenamed: () => void
}) {
  const [conflicts, setConflicts] = useState<DerivedConflict[]>([])
  const [drafts, setDrafts] = useState<Record<string, string>>({})
  const [error, setError] = useState<string | null>(null)
  const take = (r: unknown) => setConflicts((r as { derived: DerivedConflict[] }).derived)

  useEffect(() => {
    callBackend('get_name_conflicts', { proposed }).then(take).catch(err => console.warn('[SchemaKeys] name conflicts not read', err))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [refetchOn])

  const rename = async (name: string) => {
    const newName = (drafts[name] ?? '').trim()
    try {
      take(await callBackend('rename_derived_key', { name, new_name: newName, proposed }))
      console.info('[SchemaKeys] derived key renamed', name, '->', newName)
      setError(null)
      onRenamed()
    } catch (err) {
      setError((err as Error).message)
    }
  }

  if (conflicts.length === 0) return null
  return (
    <div style={{ marginTop: 10 }} data-testid="name-conflicts">
      <div style={styles.heading}>Derived keys named like a schema key</div>
      <div style={styles.note}>
        A name means one thing. Rename the derived key: its definition stays, and a plot that
        uses it shows the old name on its key board to be picked again.
      </div>
      {conflicts.map(c => (
        <div key={c.name} style={styles.row}>
          <span style={{ ...styles.mono, minWidth: 120 }}>{c.name}</span>
          <span style={styles.tag}>{c.proposed ? `would clash with the new key ${c.schema_key}` : `clashes with the key ${c.schema_key}`}</span>
          <input
            style={styles.input}
            value={drafts[c.name] ?? ''}
            placeholder={`new name, e.g. ${c.name.toLowerCase()}_group`}
            onChange={e => setDrafts(d => ({ ...d, [c.name]: e.target.value }))}
            onKeyDown={e => { if (e.key === 'Enter' && (drafts[c.name] ?? '').trim()) void rename(c.name) }}
          />
          <button type="button" style={styles.small} disabled={!(drafts[c.name] ?? '').trim()} onClick={() => void rename(c.name)}>
            Rename the derived key
          </button>
        </div>
      ))}
      {error && <div style={styles.error}>{error}</div>}
    </div>
  )
}

interface KeyOrderEntry { name: string; scope: Record<string, string | string[]> | null; keys: string[] }
/** A scope entry's values as the dialog shows and edits them: `6MWT, 10MWT`. */
const scopeValuesText = (v: string | string[]) => (Array.isArray(v) ? v.join(', ') : v)

/**
 * Stored key orders (scidb.store.key_orders; .claude/plan-order-free-keys.md
 * stage D). Display only: the order rows nest in. The default is the key
 * list above. A per-group order (scoped by a planning key's value) is how that
 * group shows in the data view; an unscoped one is a named preset. An order
 * may list some keys; the rest follow in the default order. Every rule (known
 * keys, no repeats, the default stays) is scidb's: refusals are shown as sent.
 */
function KeyOrders() {
  const [orders, setOrders] = useState<KeyOrderEntry[]>([])
  const [planning, setPlanning] = useState<string[]>([])
  const [name, setName] = useState('')
  const [keysText, setKeysText] = useState('')
  const [scopeKey, setScopeKey] = useState('')
  const [scopeValue, setScopeValue] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [suggesting, setSuggesting] = useState(false)
  const [drawing, setDrawing] = useState(false)

  const take = (r: unknown) => {
    const d = r as { orders: KeyOrderEntry[]; planning_keys: string[] }
    setOrders(d.orders)
    setPlanning(d.planning_keys)
  }
  const reload = () => callBackend('get_key_orders', {}).then(take).catch(err => setError((err as Error).message))
  useEffect(() => { void reload() }, [])

  const save = async () => {
    const keys = keysText.split(',').map(k => k.trim()).filter(Boolean)
    // Several values (`6MWT, 10MWT`) make one order for all of them.
    const values = parseValues(scopeValue)
    const scope = scopeKey && values.length > 0 ? { [scopeKey]: values.length === 1 ? values[0] : values } : null
    try {
      take(await callBackend('set_key_order', { name: name.trim(), keys, scope }))
      console.info('[SchemaKeys] key order saved', name, keys, scope)
      setName(''); setKeysText(''); setScopeValue('')
      setError(null)
    } catch (err) {
      setError((err as Error).message)
    }
  }
  const remove = async (orderName: string) => {
    try {
      take(await callBackend('delete_key_order', { name: orderName }))
      setError(null)
    } catch (err) {
      setError((err as Error).message)
    }
  }
  const edit = (o: KeyOrderEntry) => {
    setName(o.name)
    setKeysText(o.keys.join(', '))
    const [k, v] = Object.entries(o.scope ?? {})[0] ?? ['', '']
    setScopeKey(k); setScopeValue(scopeValuesText(v))
  }

  // Any schema key can scope an order (scidb's rule); planning keys, the
  // usual choice, are listed first.
  const allKeys = orders.find(o => o.name === 'default')?.keys ?? []
  const scopeKeys = [...planning, ...allKeys.filter(k => !planning.includes(k))]

  return (
    <div style={{ marginTop: 10 }}>
      <div style={{ ...styles.heading, display: 'flex', justifyContent: 'space-between' }}>
        <span>Key orders (display)</span>
        <span style={{ display: 'flex', gap: 6 }}>
          <button type="button" style={styles.small} onClick={() => setDrawing(d => !d)} title="Draw which keys each group uses, as a graph">
            {drawing ? 'Close canvas' : 'Draw the chains'}
          </button>
          <button type="button" style={styles.small} onClick={() => setSuggesting(s => !s)}>
            {suggesting ? 'Close suggestion' : 'Suggest from PathInputs'}
          </button>
        </span>
      </div>
      {drawing && <SchemaCanvas orders={orders} onSaved={() => void reload()} />}
      {suggesting && (
        <SuggestPanel
          currentKeys={orders.find(o => o.name === 'default')?.keys ?? []}
          onApplied={() => { setSuggesting(false); void reload() }}
        />
      )}
      <div style={styles.note}>
        The order rows nest in. A per-group order applies to one planning group in the data
        view, and lists the keys that group uses: a tab scoped to that group (Within: task = ROM)
        offers those keys as levels. Nothing a record means or a step&apos;s identity depends on it.
      </div>
      {orders.map(o => (
        <div key={o.name} style={styles.row}>
          <span style={{ ...styles.mono, minWidth: 120 }}>{o.name}</span>
          <span style={styles.tag}>
            {o.name === 'default' ? 'the key list' : o.scope ? Object.entries(o.scope).map(([k, v]) => `${k} = ${scopeValuesText(v)}`).join('; ') : 'preset'}
          </span>
          <span style={{ ...styles.mono, flex: 1 }}>{o.keys.join(' / ')}</span>
          {o.name !== 'default' && (
            <>
              <button type="button" style={styles.small} onClick={() => edit(o)} title="Edit this order">✎</button>
              <button type="button" style={styles.small} onClick={() => void remove(o.name)} title="Delete this order">✕</button>
            </>
          )}
        </div>
      ))}
      <div style={styles.row}>
        <input style={{ ...styles.input, flex: '0 0 110px' }} value={name} placeholder="name" onChange={e => setName(e.target.value)} />
        <input style={styles.input} value={keysText} placeholder="task, speed (the rest follow)" onChange={e => setKeysText(e.target.value)} />
        <select value={scopeKey} onChange={e => setScopeKey(e.target.value)} title="The order is for these values of this key (usually a planning key, such as task)">
          <option value="">any group (preset)</option>
          {scopeKeys.map(k => <option key={k} value={k}>{k} =</option>)}
        </select>
        {scopeKey && (
          <input style={{ ...styles.input, flex: '0 0 130px' }} value={scopeValue} placeholder="value, or several" title="One value, or several separated by commas (6MWT, 10MWT): one order for all of them" onChange={e => setScopeValue(e.target.value)} />
        )}
        <button type="button" style={styles.small} onClick={() => void save()} disabled={!name.trim() || !keysText.trim()}>Save</button>
      </div>
      {error && <div style={styles.error}>{error}</div>}
    </div>
  )
}

/**
 * "Suggest from PathInputs" (.claude/plan-suggest-key-order.md): scidb's
 * suggested default and per-planning-group orders, each editable (text or
 * ↑/↓) before "Apply selected". The rows' logic is keyOrderSuggestion.ts;
 * every rule is scidb's, and a refusal is shown as sent.
 */
function SuggestPanel({ currentKeys, onApplied }: { currentKeys: string[]; onApplied: () => void }) {
  const [rows, setRows] = useState<PickRow[] | null>(null)
  const [declaredOnly, setDeclaredOnly] = useState<string[]>([])
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  useEffect(() => {
    callBackend('suggest_key_orders', {})
      .then(r => {
        const reply = r as SuggestionReply
        setRows(pickRows(reply, currentKeys))
        setDeclaredOnly(reply.declared_only)
        console.info('[SchemaKeys] key order suggestion', reply)
      })
      .catch(err => setError((err as Error).message))
  }, [currentKeys.join('|')])

  const change = (id: string, patch: Partial<PickRow>) =>
    setRows(rs => rs && rs.map(r => (r.id === id ? { ...r, ...patch } : r)))

  const apply = async () => {
    if (!rows) return
    setBusy(true)
    try {
      const r = await callBackend('apply_key_order_suggestion', applyBody(rows)) as
        { ok: true; groups: string[]; default: string[] | null } | { ok: false; error: string }
      if (!r.ok) { setError(r.error); return }
      console.info('[SchemaKeys] applied key order suggestion', r)
      if (r.default) window.dispatchEvent(new CustomEvent(SCHEMA_KEYS_CHANGED_EVENT, { detail: { keys: r.default } }))
      setError(null)
      onApplied()
    } catch (err) {
      setError((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  if (error && !rows) return <div style={styles.error}>{error}</div>
  if (!rows) return <div style={styles.note}>Reading PathInput templates…</div>
  return (
    <div style={{ border: '1px solid #444', borderRadius: 4, padding: 6, margin: '6px 0' }}>
      {rows.map(r => {
        const s = r.suggestion
        return (
          <div key={r.id} style={{ marginBottom: 8 }}>
            <label style={styles.row}>
              <input type="checkbox" checked={r.ticked} onChange={e => change(r.id, { ticked: e.target.checked })} />
              <b style={styles.mono}>{r.id === 'default' ? 'Default order' : r.id}</b>
              {r.note && <span style={styles.tag}>{r.note}</span>}
            </label>
            {r.current && <div style={styles.note}>now: {r.current.join(' / ')}</div>}
            <div style={styles.row}>
              <input
                style={styles.input}
                value={r.keys.join(', ')}
                onChange={e => change(r.id, { keys: parseKeys(e.target.value) })}
                title="Edit the order before applying; scidb checks it"
              />
            </div>
            <div style={styles.row}>
              {r.keys.map((k, i) => (
                <span key={k} style={{ ...styles.mono, display: 'inline-flex', gap: 2 }}>
                  {k}
                  <button type="button" style={styles.small} disabled={i === 0} onClick={() => change(r.id, { keys: moveKey(r.keys, i, -1) })}>↑</button>
                  <button type="button" style={styles.small} disabled={i === r.keys.length - 1} onClick={() => change(r.id, { keys: moveKey(r.keys, i, 1) })}>↓</button>
                </span>
              ))}
            </div>
            {s.sources.length > 0 && <div style={styles.note}>from: {s.sources.join(', ')}</div>}
            {s.top.length > 0 && <div style={styles.note}>first (constant across these files): {s.top.join(', ')}</div>}
            {s.unnamed.length > 0 && <div style={styles.note}>last (named by no template): {s.unnamed.join(', ')}</div>}
            {Object.entries(s.unknown_placeholders).map(([label, names]) => (
              <div key={label} style={styles.note}>{label}: not schema keys: {names.join(', ')}</div>
            ))}
            {s.conflicts.map(c => <div key={`${c.a}|${c.b}|${c.kind}`} style={styles.leftover}>{conflictLine(c)}</div>)}
          </div>
        )
      })}
      {declaredOnly.length > 0 && (
        <div style={styles.note}>Not run yet, so in the default only: {declaredOnly.join(', ')}</div>
      )}
      {error && <div style={styles.error}>{error}</div>}
      <button type="button" style={styles.button} disabled={busy || !rows.some(r => r.ticked)} onClick={() => void apply()}>
        Apply selected
      </button>
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  panel: { width: 'min(720px, 94vw)', borderTop: '3px solid #f59e0b' },
  text: { fontSize: 13, lineHeight: 1.45, margin: '4px 0 8px' },
  note: { fontSize: 11, color: '#aaa', margin: '4px 0' },
  error: { fontSize: 12, color: '#f87171', margin: '8px 0', userSelect: 'text' },
  leftover: { fontSize: 12, color: '#fbbf24', margin: '2px 0', userSelect: 'text' },
  columns: { display: 'flex', gap: 16, margin: '8px 0' },
  left: { flex: '0 0 160px' },
  right: { flex: 1 },
  heading: { fontSize: 12, fontWeight: 700, color: '#aaa', marginBottom: 6 },
  mono: { fontFamily: 'monospace', fontSize: 12, padding: '2px 0' },
  row: { display: 'flex', alignItems: 'center', gap: 6, marginBottom: 4 },
  input: {
    flex: 1, background: '#12122a', color: '#eee', border: '1px solid #444',
    borderRadius: 4, padding: '3px 6px', fontFamily: 'monospace', fontSize: 12,
  },
  tag: { fontSize: 10, color: '#aaa', minWidth: 90 },
  small: {
    background: '#2a2a4a', color: '#eee', border: '1px solid #444',
    borderRadius: 4, padding: '1px 6px', cursor: 'pointer',
  },
  footer: { display: 'flex', justifyContent: 'flex-end', gap: 8, marginTop: 10 },
  button: {
    background: '#2a2a4a', color: '#eee', border: '1px solid #444',
    borderRadius: 4, padding: '4px 12px', cursor: 'pointer',
  },
}
