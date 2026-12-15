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
 *
 * Two signals, because the window may be in ANOTHER webview: the window
 * event reaches a studio in the same webview at once; the backend's push
 * (`derived_keys_changed`, `api/schema.py`) reaches every panel, a Plot
 * Studio tab included (docs/claude/gui-notification-routing.md). Before the
 * push (2026-12-15) a key made in the pipeline's window never appeared in an
 * open Plot Studio tab. A read that finds the same keys changes nothing, so
 * hearing both costs one request and no resolve.
 */
import { useCallback, useEffect, useRef, useState } from 'react'
import { callBackend } from '../../api'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import { keysRead, type ProjectKey } from './projectKeys'

/** Fired after the project's derived keys change, so open panels re-read them. */
export const DERIVED_KEYS_CHANGED_EVENT = 'scistack:derived-keys-changed'
/** The backend's push after a set or a delete (`schema.DERIVED_KEYS_CHANGED`). */
export const DERIVED_KEYS_CHANGED_PUSH = 'derived_keys_changed'


export interface ProjectDerivedKeys {
  /** Every key of the project, each with its `kind`. */
  keys: ProjectKey[]
  version: number
}

const NONE: ProjectDerivedKeys = { keys: [], version: 0 }

export function useProjectDerivedKeys(enabled: boolean): ProjectDerivedKeys {
  const [state, setState] = useState<ProjectDerivedKeys>(NONE)
  const live = useRef(true)
  useEffect(() => { live.current = true; return () => { live.current = false } }, [])
  const read = useCallback((why: string) => {
    if (!enabled) return
    callBackend('get_derived_keys', {})
      .then(reply => {
        if (!live.current) return
        const { keys } = reply as { keys: ProjectKey[] }
        console.info('[Plot Studio] project derived keys', `(${why})`, keys.map(k => `${k.name}:${k.kind}`))
        setState(prev => keysRead(prev, keys))
      })
      .catch(err => console.warn('[Plot Studio] project derived keys not read', err))
  }, [enabled])
  useEffect(() => {
    if (!enabled) return
    read('opened')
    const onEvent = () => read('window event')
    window.addEventListener(DERIVED_KEYS_CHANGED_EVENT, onEvent)
    return () => window.removeEventListener(DERIVED_KEYS_CHANGED_EVENT, onEvent)
  }, [enabled, read])
  useBackendMessage(useCallback(msg => {
    if ((msg.type ?? msg.method) === DERIVED_KEYS_CHANGED_PUSH) read('backend push')
  }, [read]))
  return state
}
