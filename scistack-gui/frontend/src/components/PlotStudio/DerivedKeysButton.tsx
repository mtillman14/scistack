/**
 * Plot Studio's two small doors to the project's derived keys
 * (.claude/plan-derived-keys-window.md):
 *
 *  - `DerivedKeysButton`: opens the Derived keys window, the SAME component
 *    as the header's ⋯ menu. An edit there fires
 *    `DERIVED_KEYS_CHANGED_EVENT`, which the studio resolves its figure
 *    again on (`useStudioCore`).
 *  - `DerivedKeysInUse`: a tick per project key, for a rail with no key
 *    board (Stat Studio's design rail). The key board's "Not used" row says
 *    the same thing where there is one; both write `spec.uses`.
 */
import { useState } from 'react'
import { createPortal } from 'react-dom'
import DerivedKeysDialog from '../DerivedKeysDialog'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { keyText } from './projectKeys'

export function DerivedKeysButton({ s }: { s: PlotStudioState }) {
  const [open, setOpen] = useState(false)
  if (s.csvPath) return null
  return (
    <>
      <button
        type="button"
        style={styles.linkButton}
        data-testid="board-derived-keys"
        title="Make, edit or delete the project's derived keys: from column names, where=, categorical variables, typed by hand"
        onClick={e => { e.stopPropagation(); console.info('[Plot Studio] derived keys window opened'); setOpen(true) }}
      >
        Derived keys…
      </button>
      {/* On the body: the rail scrolls and may clip or offset a fixed child. */}
      {open && createPortal(<DerivedKeysDialog theme={s.theme} onClose={() => setOpen(false)} />, document.body)}
    </>
  )
}

export function DerivedKeysInUse({ s }: { s: PlotStudioState }) {
  const { spec, dispatchSpec } = s
  if (!spec || s.csvPath) return null
  const uses = spec.uses ?? []
  const keys = s.projectDerivedKeys.keys
  return (
    <div data-testid="derived-keys-in-use" data-uses={uses.join(',')}>
      {keys.length === 0 && <div style={styles.hint}>The project has no derived key yet.</div>}
      {keys.map(key => (
        <label key={key.name} style={styles.factorRow} title={keyText(key)}>
          <input
            type="checkbox"
            data-testid="derived-key-in-use"
            data-key={key.name}
            checked={uses.includes(key.name)}
            onChange={e => {
              console.info('[Plot Studio] derived key', e.target.checked ? 'used' : 'not used', key.name)
              dispatchSpec(e.target.checked ? { type: 'useDerivedKey', name: key.name, project: keys } : { type: 'dropDerivedKey', name: key.name })
            }}
          />
          <span style={styles.factorName}>{key.name}</span>
        </label>
      ))}
      <DerivedKeysButton s={s} />
    </div>
  )
}
