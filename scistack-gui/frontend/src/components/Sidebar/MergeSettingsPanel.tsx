/**
 * MergeSettingsPanel — a selected Merge node's settings
 * (docs/claude/merge-node.md).
 *
 * The name is the Merge's identity (set when the node is placed). The join
 * method `how` is stored on the node (config `mergeHow`) and is what the
 * next run from the canvas uses. The choices come from the node data, which
 * the backend fills from scifor.merge.MERGE_HOWS (the one list).
 *
 * Each port may pick which columns of its variable it contributes (config
 * `mergeInputs`, keyed by slot id), exactly like code's
 * `Merge(Gait["stride"], Force, ...)`. Pins and exclusions written in code
 * (`Fixed`, `Variant`, `AcrossVariants`, excluded columns) are carried and
 * shown as chips; they can be removed here but are set in code. Which
 * columns each port delivers, and which clash, is the backend's answer
 * (`get_merge_columns`, from scifor.merge.column_clashes — the rule the run
 * raises on).
 */

import { useCallback, useEffect, useState } from 'react'
import { callBackend } from '../../api'
import { useScope } from '../../context/ScopeContext'
import { openDataPreview } from '../DataPreview/dataPreview'
import {
  describeMergeExcl,
  describeMergeWrapper,
  mergeClashMessage,
  mergeInputsWith,
  withoutMergeWrapper,
  type MergeClash,
  type MergePortSettings,
  type MergeWrapper,
} from '../DAG/mergePorts'
import ColumnChecklist from './ColumnChecklist'
import { describeColumnSelection } from './columnSelectionText'
import PanelHeader from './PanelHeader'

/** What each join does with a location present on one side only. */
const HOW_HELP: Record<string, string> = {
  exact: 'Every location on both sides, or an error (nothing dropped).',
  inner: 'Only locations on all sides; one-sided rows are dropped.',
  outer: 'Every location; missing values are NaN.',
  left: 'Every location of the first input; gaps NaN, extra rows dropped.',
  right: 'Every location of the last input; gaps NaN, extra rows dropped.',
}

/** One wired port, as variable_service.merge_columns reports it. */
interface MergeSlot {
  slot: string
  port: number
  variable: string
  available: string[]
  selected: string[]
  excl: string[]
  wrappers: MergeWrapper[]
  unreproducible?: string | null
  delivered: string[]
}

interface MergeColumnsResult {
  ok: boolean
  error?: string
  slots?: MergeSlot[]
  clashes?: MergeClash[]
}

interface Props {
  id: string
  label: string
  how: string
  hows: string[]
  constituents: string[]
  recordedHow?: string
  conflict: boolean
  /** Stored per-slot settings (node data `inputs`), to refetch on change. */
  inputs?: Record<string, MergePortSettings>
}

export default function MergeSettingsPanel({ id, label, how, hows, constituents, recordedHow, conflict, inputs }: Props) {
  const { bumpGraph } = useScope()
  const [value, setValue] = useState(how)
  const [error, setError] = useState('')
  const [ports, setPorts] = useState<MergeColumnsResult | null>(null)
  const [open, setOpen] = useState<string | null>(null)
  const choices = hows.length ? hows : Object.keys(HOW_HELP)
  const inputsKey = JSON.stringify(inputs ?? {})

  const refresh = useCallback(() => {
    callBackend('get_merge_columns', { node_id: id })
      .then(raw => {
        const res = raw as MergeColumnsResult
        setPorts(res)
        if (res.clashes?.length) console.info('[MergeSettings] clashes', id, res.clashes)
      })
      .catch(err => setPorts({ ok: false, error: (err as Error).message }))
  }, [id])

  // Re-read when the stored selections change (another client, adoption).
  useEffect(() => { refresh() }, [refresh, inputsKey])

  const save = (next: string) => {
    setValue(next)
    setError('')
    callBackend('put_node_config', { node_id: id, config: { mergeHow: next } })
      .then(() => bumpGraph())
      .catch(err => {
        setValue(how)
        setError((err as Error).message)
      })
  }

  /** Every wired port's current settings, as stored. */
  const currentInputs = (): Record<string, MergePortSettings> => {
    const out: Record<string, MergePortSettings> = {}
    for (const s of ports?.slots ?? []) {
      out[s.slot] = {
        columns: s.selected,
        excl: s.excl,
        wrappers: s.wrappers,
        ...(s.unreproducible ? { unreproducible: s.unreproducible } : {}),
      }
    }
    return out
  }

  const savePort = (slot: string, port: MergePortSettings) => {
    const next = mergeInputsWith(currentInputs(), slot, port)
    setError('')
    console.info('[MergeSettings] mergeInputs', id, next)
    callBackend('put_node_config', { node_id: id, config: { mergeInputs: next } })
      .then(() => {
        refresh()
        bumpGraph()
      })
      .catch(err => setError((err as Error).message))
  }

  const portOf = (s: MergeSlot): MergePortSettings => ({
    columns: s.selected,
    excl: s.excl,
    wrappers: s.wrappers,
  })

  const slots = ports?.slots ?? []

  return (
    <div>
      <PanelHeader kind="merge" name={label} />
      <div style={styles.section}>
        <label style={styles.fieldLabel} htmlFor={`merge-how-${id}`}>Join (how)</label>
        <select id={`merge-how-${id}`} style={styles.select} value={value} onChange={e => save(e.target.value)}>
          {choices.map(h => (
            <option key={h} value={h}>{h}</option>
          ))}
        </select>
        <div style={styles.help}>{HOW_HELP[value] ?? ''}</div>
        {value !== 'exact' && (
          <div style={styles.help}>Dropped and NaN-padded rows are logged as warnings in the run log.</div>
        )}
        {recordedHow && recordedHow !== value && (
          <div style={styles.warn}>History ran how={recordedHow}; the next run uses how={value} (a new variant).</div>
        )}
        {conflict && (
          <div style={styles.warn}>History recorded this name with two different definitions.</div>
        )}
        {error && <div style={styles.warn}>{error}</div>}
      </div>
      <div style={styles.section}>
        <div style={styles.fieldLabel}>Inputs (join order)</div>
        <div style={styles.help}>
          Wire variables into the node&apos;s ports, top to bottom. The joined table goes to the
          function argument its output is wired to. Untick columns a port should not bring.
        </div>
        {slots.length > 0 ? (
          <div>
            {slots.map(s => (
              <div key={s.slot} style={styles.portRow}>
                <div style={styles.portHead}>
                  <span style={styles.portName}>{s.port}. {s.variable}</span>
                  <button
                    type="button"
                    style={styles.pickBtn}
                    onClick={() => setOpen(o => (o === s.slot ? null : s.slot))}
                    title="Choose which columns of this variable the Merge brings"
                  >
                    {s.selected.length ? describeColumnSelection({ columns: s.selected, iterate: false }) : '(whole variable)'}
                    {` ${open === s.slot ? '▴' : '▾'}`}
                  </button>
                  <button
                    type="button"
                    style={styles.pickBtn}
                    onClick={() => openDataPreview({ variable: s.variable, columns: s.selected })}
                    title="Each column's types and sample values, and the first rows, as this port delivers them"
                  >
                    Preview
                  </button>
                </div>
                {s.unreproducible && (
                  <div style={styles.warn}>
                    Written in code as {s.unreproducible}, which the canvas cannot rebuild:
                    run this step from code, or rewire the port.
                  </div>
                )}
                {(s.wrappers.length > 0 || s.excl.length > 0) && (
                  <div style={styles.chips}>
                    {s.wrappers.map((w, i) => (
                      <span key={`w${i}`} style={styles.chip} title="Set in code; × removes it (a new variant)">
                        {describeMergeWrapper(w)}
                        <button
                          type="button"
                          style={styles.chipX}
                          onClick={() => savePort(s.slot, withoutMergeWrapper(portOf(s), i))}
                          aria-label={`Remove ${describeMergeWrapper(w)}`}
                        >×</button>
                      </span>
                    ))}
                    {s.excl.length > 0 && (
                      <span style={styles.chip} title="Set in code; × removes it (a new variant)">
                        {describeMergeExcl(s.excl)}
                        <button
                          type="button"
                          style={styles.chipX}
                          onClick={() => savePort(s.slot, { ...portOf(s), excl: [] })}
                          aria-label="Remove the excluded columns"
                        >×</button>
                      </span>
                    )}
                  </div>
                )}
                {open === s.slot && !s.unreproducible && (
                  <div style={styles.columnPanel}>
                    {s.available.length > 0 ? (
                      <ColumnChecklist
                        available={s.available}
                        picked={s.selected}
                        onChange={next => savePort(s.slot, { ...portOf(s), columns: next })}
                      />
                    ) : (
                      <div style={styles.help}>No columns could be read for this variable.</div>
                    )}
                  </div>
                )}
              </div>
            ))}
          </div>
        ) : constituents.length > 0 && (
          <ol style={styles.list}>
            {constituents.map((c, i) => <li key={`${c}-${i}`}>{c}</li>)}
          </ol>
        )}
        {(ports?.clashes ?? []).map(c => (
          <div key={c.column} style={styles.warn}>{mergeClashMessage(c)}</div>
        ))}
        {ports && !ports.ok && ports.error && <div style={styles.warn}>{ports.error}</div>}
      </div>
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  section: { padding: '8px 12px', borderBottom: '1px solid #333' },
  fieldLabel: { display: 'block', fontSize: 12, fontWeight: 600, marginBottom: 4 },
  select: { width: '100%', fontSize: 12, padding: '3px 4px' },
  help: { fontSize: 11, color: '#9ca3af', marginTop: 4 },
  warn: { fontSize: 11, color: '#fbbf24', marginTop: 4 },
  list: { fontSize: 12, margin: '4px 0 0 18px', padding: 0 },
  portRow: { marginTop: 6 },
  portHead: { display: 'flex', alignItems: 'center', gap: 6 },
  portName: { fontSize: 12, fontFamily: 'monospace', flex: '0 0 auto' },
  pickBtn: {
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
  chips: { display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 4 },
  chip: {
    display: 'inline-flex',
    alignItems: 'center',
    gap: 4,
    fontSize: 10,
    fontFamily: 'monospace',
    background: '#1e2a3a',
    border: '1px solid #334155',
    borderRadius: 3,
    padding: '1px 4px',
    color: '#cbd5e1',
  },
  chipX: {
    background: 'none',
    border: 'none',
    color: '#94a3b8',
    cursor: 'pointer',
    padding: 0,
    fontSize: 11,
    lineHeight: 1,
  },
  columnPanel: {
    margin: '4px 0 0 8px',
    padding: '6px 8px',
    background: '#16162a',
    border: '1px solid #2a2a4a',
    borderRadius: 3,
  },
}
