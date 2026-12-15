/**
 * The tab header's "Within: task = ROM" chip and its editor.
 *
 * A tab can state the schema key values its steps run within. scidb owns the
 * rule and the store (`scidb.store.key_scope`); this writes the statement
 * through `update_hypothesis` and shows what is stored. Wording and draft
 * rows: `keyScope.ts`.
 */
import { useEffect, useState } from 'react'
import { callBackend } from '../api'
import { chipLabel, newValues, rowsOf, sameScope, scopeOfRows, type KeyScope, type ScopeRow } from './keyScope'

interface Props {
  pipelineId: string
  scope: KeyScope
  /** `{key: [values the database holds]}`; every schema key is a key of it. */
  choices: Record<string, string[]>
  /** Called after a save: the tab strip and the canvas read again. */
  onSaved: () => void
}

export default function KeyScopeChip({ pipelineId, scope, choices, onSaved }: Props) {
  const [open, setOpen] = useState(false)
  const [rows, setRows] = useState<ScopeRow[]>(() => rowsOf(scope))
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)

  // Re-seed when another tab is shown or the stored scope changes.
  const stored = JSON.stringify(scope)
  useEffect(() => { setRows(rowsOf(scope)); setError('') }, [pipelineId, stored]) // eslint-disable-line react-hooks/exhaustive-deps

  const keys = Object.keys(choices)
  const draft = scopeOfRows(rows)
  const fresh = newValues(draft, choices)
  const changed = !sameScope(draft, scope)

  const setRow = (i: number, patch: Partial<ScopeRow>) =>
    setRows(rs => rs.map((r, j) => (j === i ? { ...r, ...patch } : r)))

  const save = (next: KeyScope) => {
    setSaving(true)
    callBackend('update_hypothesis', { pipeline_id: pipelineId, key_scope: next })
      .then(() => { setError(''); setOpen(false); onSaved() })
      .catch(err => setError((err as Error).message))
      .finally(() => setSaving(false))
  }

  const scoped = Object.keys(scope).length > 0
  return (
    <span style={styles.wrap}>
      <button
        type="button"
        style={{ ...styles.chip, ...(scoped ? styles.chipOn : {}) }}
        title={scoped
          ? 'Every step run from this tab reads and writes only here. Click to change.'
          : 'This tab is not limited to any key value. Click to limit it (for example task = ROM).'}
        onClick={() => setOpen(o => !o)}
        data-testid="key-scope-chip"
      >
        {chipLabel(scope)}
      </button>
      {open && (
        <div style={styles.panel} data-testid="key-scope-editor">
          <div style={styles.help}>
            Steps run from this tab read and write only at these key values.
            A value the database does not hold yet is created by the first save.
          </div>
          {rows.map((row, i) => (
            <div key={i} style={styles.row}>
              <select
                style={styles.select}
                value={row.key}
                onChange={e => setRow(i, { key: e.target.value })}
                aria-label="Schema key"
              >
                <option value="">key…</option>
                {keys.map(k => <option key={k} value={k}>{k}</option>)}
              </select>
              <span style={styles.eq}>=</span>
              <input
                style={styles.input}
                value={row.text}
                placeholder="value, or several separated by commas"
                list={`key-scope-values-${i}`}
                onChange={e => setRow(i, { text: e.target.value })}
                onKeyDown={e => { if (e.key === 'Enter' && changed) save(draft) }}
                aria-label="Values"
              />
              <datalist id={`key-scope-values-${i}`}>
                {(choices[row.key] ?? []).map(v => <option key={v} value={v} />)}
              </datalist>
              <button
                type="button"
                style={styles.linkBtn}
                title="Remove this key from the scope"
                onClick={() => setRows(rs => (rs.length > 1 ? rs.filter((_, j) => j !== i) : [{ key: '', text: '' }]))}
              >
                ✕
              </button>
            </div>
          ))}
          {fresh.length > 0 && (
            <div style={styles.fresh} data-testid="key-scope-new">
              New (not in the database yet): {fresh.join('; ')}. Check the spelling: values are case-sensitive.
            </div>
          )}
          {error && <div style={styles.error}>{error}</div>}
          <div style={styles.actions}>
            <button type="button" style={styles.linkBtn} onClick={() => setRows(rs => [...rs, { key: '', text: '' }])}>
              + key
            </button>
            <span style={{ flex: 1 }} />
            {scoped && (
              <button type="button" style={styles.btn} disabled={saving} onClick={() => save({})}>
                Remove scope
              </button>
            )}
            <button type="button" style={styles.btn} onClick={() => { setRows(rowsOf(scope)); setOpen(false) }}>
              Cancel
            </button>
            <button type="button" style={styles.btnPrimary} disabled={saving || !changed} onClick={() => save(draft)}>
              Save
            </button>
          </div>
        </div>
      )}
    </span>
  )
}

const styles: Record<string, React.CSSProperties> = {
  wrap: { position: 'relative', flexShrink: 0 },
  chip: {
    background: 'transparent',
    border: '1px solid #3a3a5a',
    borderRadius: 10,
    color: '#888',
    fontSize: 11,
    padding: '2px 9px',
    cursor: 'pointer',
    whiteSpace: 'nowrap',
    fontFamily: 'inherit',
  },
  chipOn: { borderColor: '#5b7fd6', color: '#b9c9f5', background: '#1b2340' },
  panel: {
    position: 'absolute',
    top: '100%',
    right: 0,
    marginTop: 4,
    zIndex: 50,
    width: 420,
    background: '#16162e',
    border: '1px solid #3a3a5a',
    borderRadius: 4,
    padding: 10,
    boxShadow: '0 6px 18px rgba(0,0,0,0.5)',
  },
  help: { fontSize: 11, color: '#999', marginBottom: 8, lineHeight: 1.4 },
  row: { display: 'flex', alignItems: 'center', gap: 6, marginBottom: 6 },
  select: { background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '3px 4px', width: 120 },
  eq: { color: '#888', fontSize: 12 },
  input: { flex: 1, minWidth: 0, background: '#101024', color: '#ddd', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '3px 6px' },
  fresh: { fontSize: 11, color: '#e0b050', margin: '4px 0 6px' },
  error: { fontSize: 11, color: '#e07070', margin: '4px 0 6px' },
  actions: { display: 'flex', alignItems: 'center', gap: 6, marginTop: 4 },
  linkBtn: { background: 'transparent', border: 'none', color: '#8aa0e0', fontSize: 11, cursor: 'pointer', padding: '2px 4px', fontFamily: 'inherit' },
  btn: { background: '#22223f', border: '1px solid #3a3a5a', borderRadius: 3, color: '#ccc', fontSize: 11, padding: '3px 9px', cursor: 'pointer', fontFamily: 'inherit' },
  btnPrimary: { background: '#2f4a9a', border: '1px solid #4a66bb', borderRadius: 3, color: '#fff', fontSize: 11, padding: '3px 9px', cursor: 'pointer', fontFamily: 'inherit' },
}
