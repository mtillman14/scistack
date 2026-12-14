/**
 * "Derived keys…" in the header's ⋯ menu: the project's derived keys
 * (`scidb.store.derived_keys`). A derived key is a key the data does not
 * store: its levels are read off a table's column names (LHAM, RHAM ->
 * Muscle = HAM) or off another key's levels (s01, s02 -> Cohort = young).
 * Defined once here, every plot and every statistical test of the project
 * has it; a plot may change one for itself (Plot Studio, the layer's
 * "Derived keys").
 *
 * Every rule (names, what a definition means) is Python's; a refusal is
 * shown as sent. Each edit is saved at once.
 */

import { useEffect, useState, type CSSProperties } from 'react'
import { callBackend } from '../api'
import { dialog, dialogTitle, overlay } from './modalStyles'
import { DerivedKeysGrid, type KeyChange } from './PlotStudio/DerivedKeysGrid'
import { keysFrom, type DerivedKeys, type ProjectComparison } from './PlotStudio/derivedKeys'
import { DERIVED_KEYS_CHANGED_EVENT } from './PlotStudio/useProjectDerivedKeys'


interface StoredKey { name: string; source: string | null; levels: Record<string, string> }
interface ColumnSet { variables: string[]; columns: string[] }
interface Reply {
  keys: StoredKey[]
  schema_keys: string[]
  /** Each schema key's values in the dataset. */
  levels: Record<string, string[]>
  /** The table-valued variables, grouped by the columns they share. */
  column_sets: ColumnSet[]
  /** The project's named comparisons (comparison keys; a library). */
  comparisons?: ProjectComparison[]
}

const asMap = (keys: StoredKey[]): DerivedKeys =>
  Object.fromEntries(keys.map(k => [k.name, { source: k.source, levels: k.levels }]))

export default function DerivedKeysDialog({ onClose }: { onClose: () => void }) {
  const [reply, setReply] = useState<Reply | null>(null)
  const [error, setError] = useState<string | null>(null)
  // Schema keys opened for a first key (one with keys already is always shown).
  const [opened, setOpened] = useState<string[]>([])

  const take = (r: unknown) => { setReply(r as Reply); setError(null) }
  useEffect(() => {
    callBackend('get_derived_keys', {}).then(take).catch(err => setError((err as Error).message))
  }, [])

  const keys = reply ? asMap(reply.keys) : {}

  /** Save what one grid edit changed: the keys of `next` that differ from
   *  what is stored, and the key a rename or removal took away. */
  const save = async (next: DerivedKeys, change?: KeyChange) => {
    try {
      let latest: unknown = null
      for (const [name, key] of Object.entries(next)) {
        if (JSON.stringify(keys[name]) === JSON.stringify(key)) continue
        if (Object.keys(key.levels ?? {}).length === 0) {
          // A key with no level left means nothing: removing its last level removes it.
          latest = await callBackend('delete_derived_key', { name })
          continue
        }
        latest = await callBackend('set_derived_key', { name, source: key.source ?? null, levels: key.levels ?? {} })
      }
      if (change && !(change.from in next)) latest = await callBackend('delete_derived_key', { name: change.from })
      if (latest) take(latest)
      console.info('[derived keys] saved', Object.keys(next), change ?? '')
      window.dispatchEvent(new CustomEvent(DERIVED_KEYS_CHANGED_EVENT))
    } catch (err) {
      setError((err as Error).message)
      // Show what is stored again (a refused rename must not stay on screen).
      callBackend('get_derived_keys', {}).then(r => setReply(r as Reply)).catch(() => undefined)
    }
  }

  const schemaSources = (reply?.schema_keys ?? []).filter(k => keysFrom(keys, k).length > 0 || opened.includes(k))
  const unopened = (reply?.schema_keys ?? []).filter(k => !schemaSources.includes(k))
  // A key read from the levels of something that is not a schema key (a
  // variable a plot groups by): listed so it can be renamed or removed.
  const otherSources = [...new Set(reply?.keys.map(k => k.source).filter((s): s is string => s !== null && !(reply?.schema_keys ?? []).includes(s)) ?? [])]
  const grid = { taken: [...(reply?.schema_keys ?? []), ...(reply?.comparisons ?? []).map(c => c.name)], onChange: save, cellStyle: styles.cell, linkStyle: styles.link, log: '[derived keys]' }

  return (
    <div style={overlay} onClick={onClose}>
      <div style={{ ...dialog, minWidth: 520 }} onClick={e => e.stopPropagation()} data-testid="derived-keys-dialog">
        <div style={dialogTitle}>Derived keys</div>
        <div style={styles.hint}>
          A key the data does not store, read off column names or another key's levels. Defined here once,
          every plot and statistical test can use it like a schema key: one figure per it, Group by, Colour by.
          Leave a cell empty to leave that column or level out.
        </div>

        {error && <div style={styles.error} data-testid="derived-keys-error">{error}</div>}
        {!reply && !error && <div style={styles.hint}>Loading…</div>}
        {reply && (
          <>
            <div style={styles.section}>From column names</div>
            {reply.column_sets.length === 0 && (
              <div style={styles.hint}>No variable of this project is a table of several columns.</div>
            )}
            {reply.column_sets.map(set => (
              <div key={set.variables.join('\u0000')} style={styles.block} data-testid="derived-keys-columns" data-variables={set.variables.join(',')}>
                <div style={styles.source}>{set.variables.join(', ')}</div>
                <DerivedKeysGrid {...grid} keys={keys} source={null} levels={set.columns} />
              </div>
            ))}
            <div style={styles.section}>From a key's levels</div>
            {[...schemaSources, ...otherSources].map(source => (
              <div key={source} style={styles.block} data-testid="derived-keys-source" data-source={source}>
                <div style={styles.source}>{source}</div>
                <DerivedKeysGrid
                  {...grid}
                  keys={keys}
                  source={source}
                  levels={reply.levels[source] ?? Object.keys(Object.assign({}, ...keysFrom(keys, source).map(n => keys[n].levels ?? {})))}
                />
              </div>
            ))}
            <div style={styles.section}>Named comparisons (where=)</div>
            <div style={styles.hint} data-testid="derived-keys-comparison-hint">
              A key with two levels, read off whether two keys are the same on a row (a muscle's side and the gait
              cycle's side: Ipsi / Contra). Made in a plot, where its two keys can be picked: Plot Studio, Figure tab,
              Filters, “+ Named comparison…”, then “Save to project”. Any plot or statistical test then lists it under
              “From the project”.
            </div>
            {(reply.comparisons ?? []).map(stored => (
              <div key={stored.name} style={{ ...styles.block, display: 'flex', gap: 8, alignItems: 'center' }} data-testid="derived-keys-comparison" data-key={stored.name}>
                <span style={{ flex: 1 }}>
                  <b>{stored.name}</b>: {stored.source} = {stored.join ? `${stored.join.variable}${stored.join.column ? `.${stored.join.column}` : ''}` : stored.compare_with}
                  {' '}({[stored.levels.equal, stored.levels.differ].filter(Boolean).join(' / ')})
                </span>
                <button
                  type="button"
                  style={styles.link}
                  data-testid="derived-keys-comparison-remove"
                  title={`Remove ${stored.name} from the project. Plots that already use it keep their own copy.`}
                  aria-label={`Remove the comparison ${stored.name}`}
                  onClick={() => {
                    console.info('[derived keys] comparison removed', stored.name)
                    callBackend('delete_derived_key', { name: stored.name })
                      .then(r => { take(r); window.dispatchEvent(new CustomEvent(DERIVED_KEYS_CHANGED_EVENT)) })
                      .catch(err => setError((err as Error).message))
                  }}
                >
                  ✕
                </button>
              </div>
            ))}
            {unopened.length > 0 && (
              <select
                data-testid="derived-keys-open-source"
                value=""
                style={styles.select}
                title="Derive a key from the levels of a schema key (a cohort from subjects, a phase from sessions)"
                onChange={e => e.target.value && setOpened(o => [...o, e.target.value])}
              >
                <option value="">+ Derive a key from…</option>
                {unopened.map(k => <option key={k} value={k}>{k}</option>)}
              </select>
            )}
          </>
        )}
        <div style={{ textAlign: 'right', marginTop: 14 }}>
          <button type="button" style={styles.button} onClick={onClose} data-testid="derived-keys-close">Close</button>
        </div>
      </div>
    </div>
  )
}

const styles: Record<string, CSSProperties> = {
  hint: { fontSize: 12, color: '#aaa', marginBottom: 8, lineHeight: 1.4 },
  error: { fontSize: 12, color: '#ff8a8a', marginBottom: 8 },
  section: { fontSize: 13, fontWeight: 700, margin: '12px 0 4px' },
  block: { margin: '0 0 10px 8px', maxHeight: 260, overflow: 'auto' },
  source: { fontSize: 12, color: '#9ad', marginBottom: 2 },
  cell: { width: 84, background: '#12121f', color: '#eee', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '1px 4px' },
  link: { background: 'none', border: 'none', color: '#8ab4f8', cursor: 'pointer', fontSize: 12, padding: '2px 4px' },
  select: { background: '#12121f', color: '#eee', border: '1px solid #3a3a5a', borderRadius: 3, fontSize: 12, padding: '2px 4px', marginLeft: 8 },
  button: { padding: '4px 14px', background: '#2a2a4a', color: '#ddd', border: '1px solid #444', borderRadius: 4, cursor: 'pointer', fontSize: 12 },
}
