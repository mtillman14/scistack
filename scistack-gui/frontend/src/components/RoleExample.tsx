/**
 * One small dataset as each key role reads it, beside that role in the Schema
 * Keys dialog: which empty places count as missing, and which are not expected.
 * The data and the answer are scidb's (`key_roles.EXAMPLE`, tested against the
 * rule itself); this only draws them.
 */

export interface RoleExampleData {
  keys: string[]
  trials: string[]
  places: { at: string[]; saved: string[] }[]
  roles: Record<string, { key: string | null; caption: string; missing: string[][] }>
}

type CellKind = 'saved' | 'missing' | 'none'
const CELL: Record<CellKind, { glyph: string; title: string; style: React.CSSProperties }> = {
  saved: { glyph: '✓', title: 'saved', style: { background: '#1f5a3a', color: '#b7f0cf' } },
  missing: { glyph: '✕', title: 'missing', style: { background: '#6b2430', color: '#ffc9cf' } },
  none: { glyph: '', title: 'not expected', style: { border: '1px dashed #4a4a6a' } },
}

export default function RoleExample({ example, role }: { example: RoleExampleData; role: string }) {
  const drawn = example.roles[role]
  if (!drawn) return null
  const missing = new Set(drawn.missing.map(m => m.join('/')))
  const kind = (at: string[], saved: string[], trial: string): CellKind =>
    saved.includes(trial) ? 'saved' : missing.has([...at, trial].join('/')) ? 'missing' : 'none'
  return (
    <figure style={styles.figure} data-testid={`role-example-${role}`}>
      <table style={styles.table}>
        <thead>
          <tr>
            <th />
            {example.trials.map(t => <th key={t} style={styles.head}>{t}</th>)}
          </tr>
        </thead>
        <tbody>
          {example.places.map(p => (
            <tr key={p.at.join('/')}>
              <th style={styles.head}>{p.at.join(' ')}</th>
              {example.trials.map(t => {
                const k = kind(p.at, p.saved, t)
                return <td key={t} data-cell={k} title={`${[...p.at, `trial ${t}`].join(', ')}: ${CELL[k].title}`} style={{ ...styles.cell, ...CELL[k].style }}>{CELL[k].glyph}</td>
              })}
            </tr>
          ))}
        </tbody>
      </table>
      <figcaption style={styles.caption}>{drawn.caption}</figcaption>
    </figure>
  )
}

export function RoleExampleLegend() {
  return (
    <span style={styles.legend}>
      {(Object.keys(CELL) as CellKind[]).map(k => (
        <span key={k} style={styles.legendItem}>
          <span style={{ ...styles.cell, ...CELL[k].style, display: 'inline-block' }}>{CELL[k].glyph}</span> {CELL[k].title}
        </span>
      ))}
    </span>
  )
}

const styles: Record<string, React.CSSProperties> = {
  figure: { margin: 0 },
  table: { borderCollapse: 'separate', borderSpacing: 2 },
  head: { fontSize: 10, fontWeight: 400, color: '#999', textAlign: 'right', padding: '0 3px', whiteSpace: 'nowrap' },
  cell: { width: 18, height: 14, boxSizing: 'border-box', borderRadius: 2, fontSize: 10, lineHeight: '14px', textAlign: 'center', padding: 0 },
  caption: { fontSize: 10, color: '#999', marginTop: 2 },
  legend: { display: 'inline-flex', gap: 10, fontSize: 10, color: '#999' },
  legendItem: { display: 'inline-flex', alignItems: 'center', gap: 4 },
}
