/**
 * The list of pipelines, read again whenever the server says it changed
 * (`pipelines_changed`; `dag_updated` for undo and other processes' writes).
 * Used by ScopeContext for the canvas page and by each Pipelines list.
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import { callBackend } from '../../api'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import type { PipelineListReply } from './pipelinesCore'

export function usePipelineList(onLoaded?: (reply: PipelineListReply) => void) {
  const [reply, setReply] = useState<PipelineListReply | null>(null)
  const [error, setError] = useState<string | null>(null)
  const asked = useRef(0)
  const shown = useRef(0)
  const loaded = useRef(onLoaded)
  loaded.current = onLoaded

  const reload = useCallback(async (): Promise<PipelineListReply> => {
    const mine = ++asked.current
    try {
      const next = await callBackend('list_hypotheses') as PipelineListReply
      // An older read that ends later must not put an old list back.
      if (mine > shown.current) {
        shown.current = mine
        setError(null)
        loaded.current?.(next)
        setReply(next)
      }
      return next
    } catch (err) {
      if (mine > shown.current) setError((err as Error).message)
      throw err
    }
  }, [])
  const refresh = useCallback(() => {
    reload().catch(err => console.warn('[pipelines] could not read the list', err))
  }, [reload])

  useEffect(refresh, [refresh])
  useBackendMessage(useCallback(msg => {
    const kind = msg.type ?? msg.method
    if (kind === 'pipelines_changed' || kind === 'dag_updated' || kind === 'db_changed') refresh()
  }, [refresh]))

  return { reply, error, reload }
}
