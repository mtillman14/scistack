/**
 * PortSettingsPanel — a selected submodule INPUT node's settings: its default
 * (docs/claude/defaults-and-port-defaults.md, "How a default gets set").
 *
 * A default is the value the port feeds while no placement connects anything
 * to it. It belongs to the submodule, so every placement shares it, and a
 * connection always wins over it. Only a person sets it, here: a run never
 * does. The panel shows what the port feeds right now and offers values to
 * promote ("Use as default"): values connected now, values used before (from
 * provenance, so runs from before an extract count) and the function's own
 * default. Every fact comes from the backend (`get_port_default_info`); the
 * one writer is `set_port_default`. Output nodes have no panel.
 */

import { useCallback, useEffect, useState } from 'react'
import { callBackend } from '../../api'
import { useScope } from '../../context/ScopeContext'
import {
  SUGGESTION_SOURCES,
  defaultEditText,
  feedingText,
  formatDefault,
  parseDefaultText,
  type PortFeeding,
} from '../DAG/portDefaults'
import PanelHeader from './PanelHeader'

interface Suggestion {
  value: unknown
  source: 'connected' | 'history' | 'signature'
  arguments: string[]
  invocations: number | null
}

interface PortInfo {
  name: string
  has_default: boolean
  default: unknown
  feeding: PortFeeding
  arguments: { node_id: string; function: string; argument: string }[]
  suggestions: Suggestion[]
  illegal_reason: string | null
}

interface Props {
  id: string
  label: string
  /** Canvas data, so the panel re-reads when the stored default changes. */
  portDefault?: { value: unknown }
  defaultInUse?: boolean
}

export default function PortSettingsPanel({ id, label, portDefault, defaultInUse }: Props) {
  const { bumpGraph } = useScope()
  const [info, setInfo] = useState<PortInfo | null>(null)
  const [draft, setDraft] = useState('')
  const [error, setError] = useState('')
  const dataKey = JSON.stringify([portDefault ?? null, defaultInUse ?? null])

  const refresh = useCallback(() => {
    callBackend('get_port_default_info', { node_id: id })
      .then(raw => {
        const res = raw as PortInfo
        setInfo(res)
        setDraft(res.has_default ? defaultEditText(res.default) : '')
        console.debug('[PortSettings] info', id, res.feeding, `${res.suggestions.length} suggestion(s)`)
      })
      .catch(err => setError((err as Error).message))
  }, [id])

  useEffect(() => { refresh() }, [refresh, dataKey])

  const write = (body: { value?: unknown; clear?: boolean }, why: string) => {
    setError('')
    console.debug('[PortSettings] set default', id, why, body)
    callBackend('set_port_default', { node_id: id, ...body })
      .then(() => {
        refresh()
        bumpGraph()
      })
      .catch(err => setError((err as Error).message))
  }

  const saveDraft = () => {
    const parsed = parseDefaultText(draft)
    if (parsed === undefined) {
      if (info?.has_default) write({ clear: true }, 'emptied the editor')
      return
    }
    if (info?.has_default && JSON.stringify(parsed.value) === JSON.stringify(info.default)) return
    write({ value: parsed.value }, 'typed')
  }

  const groups = (['connected', 'history', 'signature'] as const)
    .map(source => ({ source, rows: (info?.suggestions ?? []).filter(s => s.source === source) }))
    .filter(g => g.rows.length)
  const isCurrent = (value: unknown) =>
    !!info?.has_default && JSON.stringify(value) === JSON.stringify(info.default)

  return (
    <div>
      <PanelHeader kind="port" name={label} />
      <div style={styles.section}>
        <label style={styles.fieldLabel} htmlFor={`port-default-${id}`}>Default</label>
        <div style={styles.row}>
          <input
            id={`port-default-${id}`}
            style={styles.input}
            value={draft}
            placeholder="(no default)"
            disabled={!!info?.illegal_reason}
            onChange={e => setDraft(e.target.value)}
            onBlur={saveDraft}
            onKeyDown={e => {
              if (e.key === 'Enter') saveDraft()
              if (e.key === 'Escape') setDraft(info?.has_default ? defaultEditText(info.default) : '')
            }}
          />
          {info?.has_default && (
            <button type="button" style={styles.btn} onClick={() => write({ clear: true }, 'clear')}>
              Clear
            </button>
          )}
        </div>
        <div style={styles.help}>
          Used while nothing is connected to this port on any placement. Every placement shares it.
          Type a number, text, a list like [1, 2] or a table like {'{"fs": 2000}'}.
        </div>
        {info?.illegal_reason && (
          <div style={styles.warn}>No default possible: {info.illegal_reason}.</div>
        )}
        {error && <div style={styles.warn}>{error}</div>}
      </div>
      {info && (
        <div style={styles.section}>
          <div style={styles.fieldLabel}>Now feeding</div>
          <div style={styles.text}>{feedingText(info.feeding)}</div>
          {info.arguments.length > 0 && (
            <div style={styles.help}>
              Feeds {info.arguments.map(a => `${a.function}.${a.argument}`).join(', ')}
            </div>
          )}
        </div>
      )}
      {groups.length > 0 && !info?.illegal_reason && (
        <div style={styles.section}>
          <div style={styles.fieldLabel}>Suggested values</div>
          {groups.map(g => (
            <div key={g.source} style={styles.group}>
              <div style={styles.groupHead}>{SUGGESTION_SOURCES[g.source]}</div>
              {g.rows.map(s => (
                <div key={`${g.source}:${JSON.stringify(s.value)}`} style={styles.row}>
                  <span style={styles.value} title={JSON.stringify(s.value)}>{formatDefault(s.value)}</span>
                  {info && info.arguments.length > 1 && (
                    <span style={styles.meta}>{s.arguments.join(', ')}</span>
                  )}
                  {s.invocations != null && (
                    <span style={styles.meta}>{s.invocations} call(s)</span>
                  )}
                  {isCurrent(s.value) ? (
                    <span style={styles.meta}>current default</span>
                  ) : (
                    <button
                      type="button"
                      style={styles.btn}
                      onClick={() => write({ value: s.value }, `use ${g.source} suggestion`)}
                    >
                      Use as default
                    </button>
                  )}
                </div>
              ))}
            </div>
          ))}
        </div>
      )}
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  section: { padding: '8px 12px', borderBottom: '1px solid #333' },
  fieldLabel: { display: 'block', fontSize: 12, fontWeight: 600, marginBottom: 4 },
  row: { display: 'flex', alignItems: 'center', gap: 6, marginTop: 4 },
  input: { flex: '1 1 0', minWidth: 0, fontSize: 12, padding: '3px 4px', fontFamily: 'monospace' },
  btn: {
    background: '#1a1a2e',
    border: '1px solid #3a3a5a',
    borderRadius: 3,
    color: '#ccc',
    fontSize: 11,
    padding: '2px 6px',
    cursor: 'pointer',
    flex: '0 0 auto',
  },
  text: { fontSize: 12 },
  help: { fontSize: 11, color: '#9ca3af', marginTop: 4 },
  warn: { fontSize: 11, color: '#fbbf24', marginTop: 4 },
  group: { marginTop: 6 },
  groupHead: { fontSize: 11, color: '#9ca3af' },
  value: { fontSize: 12, fontFamily: 'monospace', flex: '1 1 0', minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis' },
  meta: { fontSize: 10, color: '#9ca3af', flex: '0 0 auto' },
}
