// What a variable's rows can be labelled by: other recorded variables, and
// the columns of wide tables (its own, or another variable's). One loader
// for every control that offers them: a layer's Colour by (`ColourByRow`)
// and the Filters section's key comparisons (`KeyComparisons`).
//
// The backend decides the offers (`plot_grouping_graph`: variables, and
// whether one is a wide table; `plot_grouping_columns`: a wide table's
// columns; `plot_grouping_default_variant`: the variant another variable's
// labels come from, the latest unless chosen). The variable's OWN table is
// listed at once; another wide variable when it is opened.
import { useEffect, useState } from 'react'
import { callBackend } from '../../api'
import type { FactorVariable } from '../../generated/api-types'
import type { GroupingCandidate, GroupingOffer } from './GroupingDagPopup'

interface Report<T> { offered: T[]; rejected: Record<string, string> }

export interface GroupingOffers {
  candidates: GroupingCandidate[]
  /** Columns per wide variable that has been listed. */
  columns: Record<string, GroupingOffer[]>
  error: string
  setError: (message: string) => void
  /** List a wide variable's columns (a second round trip). */
  fetchColumns: (groupVariable: string) => Promise<GroupingOffer[]>
  /** The grouping for a picked variable (and column): a column of the
   *  variable's own table as it is, another variable at its default variant. */
  groupingFor: (name: string, column: string | null) => Promise<FactorVariable>
}

export function useGroupingOffers(
  variable: string | null | undefined,
  sourceParams: Record<string, unknown>,
  log: string,
): GroupingOffers {
  const [candidates, setCandidates] = useState<GroupingCandidate[]>([])
  const [columns, setColumns] = useState<Record<string, GroupingOffer[]>>({})
  const [error, setError] = useState('')

  const fetchColumns = (groupVariable: string) =>
    (callBackend('plot_grouping_columns', {
      variable: variable ?? '', group_variable: groupVariable, ...sourceParams,
    }) as Promise<Report<GroupingOffer>>).then(report => {
      console.info(`[Plot Studio] ${log} columns`, groupVariable, report.offered.map(o => o.label), report.rejected)
      setColumns(prev => ({ ...prev, [groupVariable]: report.offered }))
      return report.offered
    })

  useEffect(() => {
    let cancelled = false
    setCandidates([])
    setColumns({})
    setError('')
    if (!variable) return
    ;(callBackend('plot_grouping_graph', { variable, ...sourceParams }) as Promise<Report<GroupingCandidate>>)
      .then(report => {
        if (cancelled) return
        console.info(`[Plot Studio] ${log} offers`, variable, report.offered.map(o => `${o.label}:${o.kind}`))
        setCandidates(report.offered)
        const own = report.offered.find(c => c.own && c.kind === 'columns')
        if (own) return fetchColumns(own.variable)
      })
      .catch(err => { if (!cancelled) setError((err as Error).message) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [variable, sourceParams])

  const groupingFor = async (name: string, column: string | null): Promise<FactorVariable> => {
    const own = candidates.find(c => c.own)
    if (own && name === own.variable) return { variable: name, column }
    const reply = (await callBackend('plot_grouping_default_variant', {
      group_variable: name, ...sourceParams,
    })) as { selection?: Record<string, unknown> }
    return { variable: name, column, variant: reply.selection ?? {} }
  }

  return { candidates, columns, error, setError, fetchColumns, groupingFor }
}
