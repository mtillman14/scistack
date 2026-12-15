/**
 * The project's derived keys, for a Plot Studio (or Stat Studio) panel: read
 * once, and again whenever the Derived keys window saves
 * (`DERIVED_KEYS_CHANGED_EVENT`). `version` counts the reads, so a panel can
 * resolve its figure again when the project's keys move.
 *
 * The project is the only owner of a definition; a plot names the keys it
 * uses (`spec.uses`, `projectKeys.ts`).
 *
 * A plot from a CSV file has no project: `enabled` false reads nothing.
 */
import { useEffect, useState } from 'react'
import { callBackend } from '../../api'
import type { ProjectKey } from './projectKeys'

/** Fired after the project's derived keys change, so open panels re-read them. */
export const DERIVED_KEYS_CHANGED_EVENT = 'scistack:derived-keys-changed'

export interface ProjectDerivedKeys {
  /** Every key of the project, each with its `kind`. */
  keys: ProjectKey[]
  version: number
}

const NONE: ProjectDerivedKeys = { keys: [], version: 0 }

export function useProjectDerivedKeys(enabled: boolean): ProjectDerivedKeys {
  const [state, setState] = useState<ProjectDerivedKeys>(NONE)
  useEffect(() => {
    if (!enabled) return
    let live = true
    const read = () => {
      callBackend('get_derived_keys', {})
        .then(reply => {
          if (!live) return
          const { keys } = reply as { keys: ProjectKey[] }
          console.info('[Plot Studio] project derived keys', keys.map(k => `${k.name}:${k.kind}`))
          setState(prev => ({ keys, version: prev.version + 1 }))
        })
        .catch(err => console.warn('[Plot Studio] project derived keys not read', err))
    }
    read()
    window.addEventListener(DERIVED_KEYS_CHANGED_EVENT, read)
    return () => { live = false; window.removeEventListener(DERIVED_KEYS_CHANGED_EVENT, read) }
  }, [enabled])
  return state
}
