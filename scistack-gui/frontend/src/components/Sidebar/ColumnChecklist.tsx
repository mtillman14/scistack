/**
 * ColumnChecklist — tick which columns of a variable an input receives.
 *
 * Shared by the function node's Inputs picker (FunctionSettingsPanel's
 * ColumnSelectRow) and each port of a Merge node (MergeSettingsPanel). The
 * column list is always the backend's live read (variable_service.
 * input_columns), never one this component guessed. `onChange` receives the
 * new selection in `available` order; `[]` means the whole variable.
 */

export function toggleColumn(available: string[], picked: string[], col: string): string[] {
  return picked.includes(col)
    ? picked.filter(c => c !== col)
    : available.filter(c => picked.includes(c) || c === col)  // keep source order
}

interface Props {
  available: string[]
  picked: string[]
  onChange: (next: string[]) => void
  /** Hide the checkbox list (the Inputs picker's group editor replaces it). */
  hideList?: boolean
}

export default function ColumnChecklist({ available, picked, onChange, hideList = false }: Props) {
  return (
    <>
      <div style={styles.actions}>
        <button type="button" style={styles.actionBtn} onClick={() => onChange([...available])}>
          Select all
        </button>
        <button type="button" style={styles.actionBtn} onClick={() => onChange([])}>
          Deselect all
        </button>
      </div>
      {!hideList && (
        <div style={styles.list}>
          {available.map(col => (
            <label key={col} style={styles.label}>
              <input
                type="checkbox"
                checked={picked.includes(col)}
                onChange={() => onChange(toggleColumn(available, picked, col))}
                style={styles.checkbox}
              />
              <span style={styles.text}>{col}</span>
            </label>
          ))}
        </div>
      )}
    </>
  )
}

const styles: Record<string, React.CSSProperties> = {
  actions: { display: 'flex', gap: 8, marginBottom: 4 },
  actionBtn: {
    background: 'none',
    border: 'none',
    color: '#6bb5f0',
    fontSize: 10,
    padding: 0,
    cursor: 'pointer',
    textDecoration: 'underline',
  },
  list: { maxHeight: 160, overflowY: 'auto', marginBottom: 6 },
  label: {
    display: 'flex',
    alignItems: 'center',
    gap: 3,
    background: '#1e1e3a',
    borderRadius: 3,
    padding: '2px 6px',
    cursor: 'pointer',
  },
  checkbox: { margin: 0, accentColor: '#7b68ee' },
  text: { fontFamily: 'monospace', fontSize: 11, color: '#b2ded9' },
}
