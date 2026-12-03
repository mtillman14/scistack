/**
 * Shown when Plot Studio was opened on an INSTANCE of a saved plot's function:
 * which figure this is (its name) and **Duplicate**, which places a copy of the
 * node with the same inputs and the next free name (plot_instance_service).
 */

import { useState } from 'react'

import { callBackend } from '../../api'
import { instanceLabel, type PlotInstance } from './plotInstance'

export default function InstanceBar({ instance }: { instance: PlotInstance }) {
  const [message, setMessage] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const duplicate = () => {
    setBusy(true)
    callBackend('plot_duplicate_instance', { node_id: instance.node_id })
      .then(raw => {
        const reply = raw as { names?: Record<string, string> }
        const names = Object.values(reply.names ?? {})
        setMessage(`Placed a copy on the canvas${names.length ? ` as ${names.join(', ')}` : ''}.`)
      })
      .catch(err => setMessage(`Could not duplicate: ${(err as Error).message}`))
      .finally(() => setBusy(false))
  }
  return (
    <div style={styles.bar}>
      <span style={styles.label} title={instance.node_id}>
        Instance <b>{instanceLabel(instance) ?? instance.node_id}</b>: the look is shared by
        every instance; its data, name and canvas-set text are its own.
      </span>
      <button type="button" style={styles.button} disabled={busy} onClick={duplicate}>
        Duplicate
      </button>
      {message && <div style={styles.message}>{message}</div>}
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  bar: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 6, margin: '4px 0 8px' },
  label: { flex: 1, fontSize: 10, color: 'var(--ps-text-secondary)' },
  button: {
    padding: '2px 8px', background: 'var(--ps-control)', color: 'var(--ps-text-body)',
    border: '1px solid var(--ps-border-strong)', borderRadius: 4, cursor: 'pointer', fontSize: 10,
  },
  message: { flexBasis: '100%', fontSize: 10, color: 'var(--ps-text-faint)' },
}
