/**
 * One question to `data_view`, asked again when something changed: what
 * "How it stands now" reads, for a step and for a submodule. Mount it once per
 * step (its parent keys it).
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import { callBackend } from '../../api'
import { useBackendMessage } from '../../hooks/useBackendMessage'
import type { DataViewReply } from '../DataView/dataView'
import type { DataViewQuery } from '../../generated/api-types'
import { LatestOnly } from '../DAG/latestOnly'

/** *question* is what the answer depends on: a change asks again. *body* is
 *  the request as it is when sent. */
export function useStepReply<R extends DataViewReply>(name: string, question: string, body: DataViewQuery) {
  const [reply, setReply] = useState<R | null>(null)
  const [error, setError] = useState('')
  const current = useRef(question)
  current.current = question
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  const ask = async (trigger: string, coalesced: number) => {
    if (!mounted.current) return
    const t0 = performance.now()
    const left = () => {
      if (mounted.current && current.current === question) return false
      console.info(`[StepView] reply for ${name} dropped after ${Math.round(performance.now() - t0)} ms: the view moved on`)
      return true
    }
    try {
      const r = await callBackend('data_view', body) as R
      if (left()) return
      setReply(r)
      setError('')
      console.info(`[StepView] ${name}: ${r.columns.length} column(s), ${r.locations.length} location(s) in ${Math.round(performance.now() - t0)} ms (${trigger}${coalesced ? `, stood in for ${coalesced} more` : ''})`)
    } catch (err) {
      if (!left()) setError((err as Error).message)
    }
  }
  const askRef = useRef(ask)
  askRef.current = ask
  const gate = useRef<LatestOnly | null>(null)
  if (gate.current === null) gate.current = new LatestOnly((t, n) => askRef.current(t, n))
  const load = useCallback((trigger = 'change here') => gate.current!.request(trigger), [])
  useEffect(() => { load('step') }, [load, question])
  useBackendMessage(useCallback((msg) => {
    const kind = (msg.type ?? msg.method) as string | undefined
    if (kind === 'dag_updated' || kind === 'run_done') load(kind)
  }, [load]))
  return { reply, error, load }
}
