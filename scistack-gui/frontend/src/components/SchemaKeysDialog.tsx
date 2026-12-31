/**
 * SchemaKeysDialog — change the schema keys (GitHub issue #10).
 *
 * Opened by the header's "Schema keys…" button, it IS the schema canvas
 * (SchemaCanvas.tsx; .claude/plan-schema-canvas-first.md): the keys drawn as
 * a graph, added, renamed, removed and connected there, with one save. This
 * file only reads what the canvas draws and shows what a key change did.
 *
 * Opened by RemedyDialog's "Change the schema keys…" button (with the failed
 * node, which is run again afterwards), it is the list editor described
 * below: a different job (which of a loaded table's columns are keys).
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
import { RERUN_NODE_EVENT } from './DAG/runFailures'
import type { RerunNodeDetail } from './DAG/runFailures'
import { dialog, dialogTitle, overlay } from './modalStyles'
import { declarationOf, describeBranches, formatSchemaText, parseSchemaText } from './schemaText'
import { referenceLines, type ChangeResult } from './schemaKeysResult'
import SchemaCanvas, { type DrawingSaved, type KeyRole, type RaggedChoice } from './SchemaCanvas'
import type { RoleExampleData } from './RoleExample'
import type { StoredOrder } from './keyChainGraph'

interface Proposal {
  existing: string[]
  proposed: { key: string; source: 'path_input' | 'data_column' }[]
  dataset_empty: boolean
  /** The tree as one list per branch. */
  existing_branches?: string[][]
  /** Keys a record or run names (they keep their name and cannot be deleted). */
  used_keys?: string[]
  /** Which branches hold data (a used key cannot be renamed or deleted). */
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

interface DialogProps {
  /** The failed node (remedy popup), or null (header button: nothing reruns). */
  nodeId?: string | null
  fnName?: string
  dataColumns?: string[]
  onClose: () => void
  /** The keys were changed (and, with a node, it was asked to run again). */
  onApplied: () => void
}

export default function SchemaKeysDialog(props: DialogProps) {
  return props.nodeId ? <RemedyKeysDialog {...props} /> : <DrawingDialog onClose={props.onClose} onApplied={props.onApplied} />
}

/** What a key change did: before and after, what was renamed with it, and
 * what still names an old key. */
function ChangedPage({ done, note, onDone }: { done: ChangeResult; note?: string; onDone: () => void }) {
  return (
    <div style={overlay} onClick={onDone}>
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
        {note && <div style={styles.note}>{note}</div>}
        <div style={styles.footer}>
          <button type="button" style={styles.button} onClick={onDone}>Done</button>
        </div>
      </div>
    </div>
  )
}

/**
 * The header's dialog: the schema canvas, and nothing else to learn. Reads
 * what the canvas draws (the stored orders, the declared branches, which
 * keys records name, the roles) and reads it again after every save.
 */
function DrawingDialog({ onClose, onApplied }: { onClose: () => void; onApplied: () => void }) {
  const [drawn, setDrawn] = useState<{
    orders: StoredOrder[]
    branches: string[][]
    laneKey: string | null
    usedKeys: string[]
    roles: Record<string, KeyRole>
    meanings: Record<string, string>
    raggedShared: boolean
    raggedChoices: RaggedChoice[]
    example: RoleExampleData
  } | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [done, setDone] = useState<ChangeResult | null>(null)
  const [wrote, setWrote] = useState(false)

  const load = async () => {
    try {
      const [p, o, r] = await Promise.all([
        callBackend('schema_key_proposal', { node_id: null, data_columns: [] }),
        callBackend('get_key_orders', {}),
        callBackend('data_view', { part: 'roles' }),
      ]) as [Proposal, { orders: StoredOrder[]; lane_key: string | null }, { roles: Record<string, KeyRole>; meanings: Record<string, string>; ragged_shared: boolean; ragged_choices: RaggedChoice[]; example: RoleExampleData }]
      // eslint-disable-next-line no-console
      console.debug(`[schema-keys] canvas read: keys=${p.existing} used=${p.used_keys ?? []} orders=${o.orders.length} roles=${JSON.stringify(r.roles)}`)
      setDrawn({
        orders: o.orders,
        branches: p.existing_branches ?? [p.existing],
        laneKey: o.lane_key,
        usedKeys: p.used_keys ?? [],
        roles: r.roles,
        meanings: r.meanings,
        raggedShared: r.ragged_shared,
        raggedChoices: r.ragged_choices,
        example: r.example,
      })
    } catch (err) {
      setError(`Could not read the schema keys: ${String(err)}`)
    }
  }
  useEffect(() => { void load() }, []) // eslint-disable-line react-hooks/exhaustive-deps

  const onSaved = (saved: DrawingSaved) => {
    setWrote(true)
    setError(saved.error)
    if (saved.change) {
      window.dispatchEvent(new CustomEvent(SCHEMA_KEYS_CHANGED_EVENT, { detail: { keys: saved.change.new_keys } }))
    }
    // A refusal after the keys changed stays on the canvas, redrawn, with the reason.
    if (saved.change && !saved.error) setDone(saved.change)
    else void load()
  }
  const close = wrote ? onApplied : onClose

  if (done) return <ChangedPage done={done} onDone={onApplied} />
  return (
    <div style={overlay} onClick={close}>
      <div style={{ ...dialog, ...styles.panel, ...styles.wide }} onClick={e => e.stopPropagation()}>
        <div style={dialogTitle}>Schema keys</div>
        {!drawn && !error && <div style={styles.text}>Loading…</div>}
        {drawn && <NameConflicts proposed={[]} refetchOn={error} onRenamed={() => setError(null)} />}
        {drawn && <SchemaCanvas {...drawn} onSaved={onSaved} />}
        {error && <div style={styles.error}>{error}</div>}
        <div style={styles.footer}>
          <button type="button" style={styles.button} onClick={close}>Close</button>
        </div>
      </div>
    </div>
  )
}

function RemedyKeysDialog({ nodeId = null, fnName = '', dataColumns = [], onClose, onApplied }: DialogProps) {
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
    return <ChangedPage done={done} note={nodeId ? `${fnName} is running again with the new keys.` : undefined} onDone={onApplied} />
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

const styles: Record<string, React.CSSProperties> = {
  panel: { width: 'min(720px, 94vw)', borderTop: '3px solid #f59e0b' },
  wide: { width: 'min(1100px, 96vw)', maxWidth: '96vw', maxHeight: '94vh', overflowY: 'auto' },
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
