/**
 * The project's derived keys, for a Plot Studio (or Stat Studio) panel: read
 * once, and again whenever the "Derived keys" dialog saves
 * (`DERIVED_KEYS_CHANGED_EVENT`). `version` counts the reads, so a panel can
 * resolve its figure again when the project's keys move.
 *
 * A plot from a CSV file has no project: `enabled` false reads nothing.
 */
import { useEffect, useState } from 'react'
import { callBackend } from '../../api'
import type { DerivedKeys, ProjectComparison } from './derivedKeys'

/** Fired after the project's derived keys change, so open panels re-read them. */
export const DERIVED_KEYS_CHANGED_EVENT = 'scistack:derived-keys-changed'

interface Stored { name: string; source: string | null; levels: Record<string, string> }

export interface ProjectDerivedKeys {
  keys: DerivedKeys
  /** The project's named comparisons (comparison keys): a library a plot
   *  takes a copy from; never in effect by themselves (`model.derived.merged`). */
  comparisons: ProjectComparison[]
  /** Each schema key's values in the dataset (the rows of a key read from it). */
  levels: Record<string, string[]>
  version: number
}

const NONE: ProjectDerivedKeys = { keys: {}, comparisons: [], levels: {}, version: 0 }

export function useProjectDerivedKeys(enabled: boolean): ProjectDerivedKeys {
  const [state, setState] = useState<ProjectDerivedKeys>(NONE)
  useEffect(() => {
    if (!enabled) return
    let live = true
    const read = () => {
      callBackend('get_derived_keys', {})
        .then(reply => {
          if (!live) return
          const { keys, levels, comparisons } = reply as { keys: Stored[]; levels: Record<string, string[]>; comparisons?: ProjectComparison[] }
          const next = Object.fromEntries(keys.map(k => [k.name, { source: k.source, levels: k.levels }]))
          console.info('[Plot Studio] project derived keys', Object.keys(next), 'comparisons', (comparisons ?? []).map(c => c.name))
          setState(prev => ({ keys: next, comparisons: comparisons ?? [], levels: levels ?? {}, version: prev.version + 1 }))
        })
        .catch(err => console.warn('[Plot Studio] project derived keys not read', err))
    }
    read()
    window.addEventListener(DERIVED_KEYS_CHANGED_EVENT, read)
    return () => { live = false; window.removeEventListener(DERIVED_KEYS_CHANGED_EVENT, read) }
  }, [enabled])
  return state
}
