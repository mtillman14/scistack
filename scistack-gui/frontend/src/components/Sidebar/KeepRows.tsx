/**
 * "Keep only [key] = [value]" under one input of a function node: the
 * derived-key filter of that input (scidb.Keep). Other fields arrive as NaN
 * at the same size; records with nothing left are not passed.
 *
 * The keys are the project's (`useProjectDerivedKeys`). A key read from a
 * variable has its values in the data, so its value is typed; a run refuses a
 * value the key never has and lists the real ones.
 */
import type { ProjectKey } from '../PlotStudio/projectKeys'
import { keyText } from '../PlotStudio/projectKeys'
import { useCommittedInput } from '../../hooks/useCommittedInput'
import { askText } from '../dialogs'
import { setKept } from './keepFilter'

interface Props {
  param: string
  keep: Record<string, string> | undefined
  projectKeys: ProjectKey[]
  onChange: (next: Record<string, string>) => void
}

const HELP = 'Pass only the data with this derived-key value. Other columns keep '
  + 'their name and size and are filled with NaN; records with nothing left are not passed.'

function TypedValue({ value, onCommit, label }: { value: string; onCommit: (v: string) => void; label: string }) {
  const { valueRef: _ref, ...input } = useCommittedInput({
    initialValue: value,
    resetKey: value,
    onSave: v => { if (v.trim() && v.trim() !== value) onCommit(v.trim()) },
  })
  return <input {...input} aria-label={label} placeholder="value" style={styles.value} />
}

export default function KeepRows({ param, keep, projectKeys, onChange }: Props) {
  const kept = Object.entries(keep ?? {})
  const unused = projectKeys.filter(k => keep?.[k.name] === undefined)
  if (kept.length === 0 && projectKeys.length === 0) return null
  const save = (key: string, value: string | null) => {
    const next = setKept(keep, key, value)
    console.info('[FunctionSettings] derived-key filter of', param, next)
    onChange(next)
  }
  return (
    <div style={styles.rows}>
      {kept.map(([name, value]) => {
        const key = projectKeys.find(k => k.name === name)
        const values = key?.values ?? null
        return (
          <div key={name} style={styles.row} title={key ? `${keyText(key)}\n${HELP}` : undefined}>
            <span>Keep only</span>
            <span style={styles.key}>{name}</span>
            <span>=</span>
            {values ? (
              <select aria-label={`${param}: ${name}`} style={styles.value} value={value}
                onChange={e => save(name, e.target.value)}>
                {!values.includes(value) && <option value={value}>{value} (not a value of {name})</option>}
                {values.map(v => <option key={v} value={v}>{v}</option>)}
              </select>
            ) : (
              <TypedValue label={`${param}: ${name}`} value={value} onCommit={v => save(name, v)} />
            )}
            <button type="button" style={styles.remove} aria-label={`Remove ${name}`}
              title="Remove this filter" onClick={() => save(name, null)}>×</button>
            {!key && <span style={styles.missing}>no such derived key</span>}
          </div>
        )
      })}
      {unused.length > 0 && (
        <AddKey param={param} keys={unused} onAdd={(name, value) => save(name, value)} />
      )}
    </div>
  )
}

/** "+ Add": a key and its value are chosen together, so a half-made filter is
 *  never stored. */
function AddKey({ param, keys, onAdd }: { param: string; keys: ProjectKey[]; onAdd: (name: string, value: string) => void }) {
  const pick = async (raw: string) => {
    if (!raw) return
    const [name, value] = JSON.parse(raw) as [string, string | null]
    const chosen = value ?? (await askText(`Keep only the data where ${name} is:`))?.trim()
    if (chosen) onAdd(name, chosen)
  }
  return (
    <select aria-label={`${param}: add a derived-key filter`} title={HELP} style={styles.add} value=""
      onChange={e => void pick(e.target.value)}>
      <option value="">+ Keep only…</option>
      {keys.map(k => (
        <optgroup key={k.name} label={k.name}>
          {(k.values ?? [null]).map(v => (
            <option key={String(v)} value={JSON.stringify([k.name, v])}>
              {v === null ? `${k.name} = …` : `${k.name} = ${v}`}
            </option>
          ))}
        </optgroup>
      ))}
    </select>
  )
}

const control: React.CSSProperties = {
  fontSize: 10,
  background: '#16162a',
  border: '1px solid #2a2a4a',
  borderRadius: 3,
}
const styles: Record<string, React.CSSProperties> = {
  rows: { display: 'flex', flexDirection: 'column', gap: 3, margin: '2px 0 4px 8px' },
  row: { display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: 4, fontSize: 10, color: '#999' },
  key: { fontFamily: 'monospace', color: '#b2ded9' },
  value: { ...control, color: '#ccc', maxWidth: 140 },
  add: { ...control, color: '#6bb5f0', alignSelf: 'flex-start', maxWidth: 160 },
  remove: { background: 'none', border: 'none', color: '#777', fontSize: 12, padding: 0, cursor: 'pointer' },
  missing: { color: '#f59e0b' },
}
