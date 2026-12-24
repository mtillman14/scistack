/**
 * "Where files will be saved": the files this PathInput finds on disk and the
 * location (schema key values) each is saved at on this tab. Asked for with a
 * button, because a network folder can take long to walk. One sit-to-stand
 * file was once saved as 15 trials and nothing showed it beforehand
 * (2026-12-24).
 */

import { useEffect, useState } from 'react'
import { callBackend } from '../../api'
import { locationsSummary, type SaveLocations } from './pathInputLocationsText'

interface Props {
  name: string
  pipelineId: string
  /** Changes when the declaration does: the list shown is then out of date. */
  version: string
}

export default function PathInputLocations({ name, pipelineId, version }: Props) {
  const [result, setResult] = useState<SaveLocations | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  useEffect(() => { setResult(null); setError('') }, [name, pipelineId, version])

  const find = () => {
    setBusy(true)
    setError('')
    callBackend('path_input_locations', { name, pipeline_id: pipelineId })
      .then(res => setResult(res as SaveLocations))
      .catch(err => setError((err as Error).message))
      .finally(() => setBusy(false))
  }

  return (
    <section style={styles.section} data-testid="path-input-locations">
      <button type="button" style={styles.button} onClick={find} disabled={busy}>
        {busy ? 'Looking for files…' : 'Show where files will be saved'}
      </button>
      {error && <div style={styles.error}>{error}</div>}
      {result && (
        <>
          {locationsSummary(result).map(line => <div key={line} style={styles.line}>{line}</div>)}
          {result.rows.length > 0 && (
            <div style={styles.scroll}>
              <table style={styles.table}>
                <thead><tr>{result.keys.map(k => <th key={k} style={styles.cell}>{k}</th>)}</tr></thead>
                <tbody>
                  {result.rows.map(row => (
                    <tr key={row.join('|')}>{row.map((v, i) => <td key={i} style={styles.cell}>{v}</td>)}</tr>
                  ))}
                </tbody>
              </table>
              {result.total > result.rows.length && (
                <div style={styles.line}>… and {result.total - result.rows.length} more</div>
              )}
            </div>
          )}
        </>
      )}
    </section>
  )
}

const styles: Record<string, React.CSSProperties> = {
  section: { marginBottom: 16 },
  button: { fontSize: 12, padding: '4px 8px', cursor: 'pointer' },
  line: { fontSize: 12, marginTop: 4 },
  error: { fontSize: 12, marginTop: 4, color: '#dc2626' },
  scroll: { maxHeight: 180, overflow: 'auto', marginTop: 4 },
  table: { fontSize: 12, borderCollapse: 'collapse' },
  cell: { textAlign: 'left', padding: '2px 8px 2px 0' },
}
