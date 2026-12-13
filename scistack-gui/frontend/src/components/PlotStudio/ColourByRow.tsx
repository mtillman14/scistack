// The "Colour by" row of an axis-line layer (plan-axis-line-columns-events-
// colour, stage 3): paint each line by a level of something recorded WITH
// it, instead of the colour of the trace it sits on.
//
// The offers are the Group by picker's, asked for the LINE's variable
// (`plot_grouping_graph`: variables, and whether one is a wide table;
// `plot_grouping_columns`: a wide table's columns, asked for the line's own
// table at once and for another variable when it is chosen). Schema keys are
// the dataset's. Nothing here decides what can colour what: a choice the
// variable cannot carry is drawn uncoloured with the reason on the layer's
// row (`reduce.layers._attach_axis_lines`).
import { useEffect, useState } from 'react'
import { callBackend } from '../../api'
import type { FactorVariable } from '../../generated/api-types'
import { styles } from './plotStudioStyles'
import type { GroupingCandidate, GroupingOffer } from './GroupingDagPopup'
import { colourByLabel, colourByValue, type ColourBy } from './colourBy'

interface Report<T> { offered: T[]; rejected: Record<string, string> }

interface Props {
  layer: string
  /** The line's variable. */
  variable: string
  value: ColourBy
  schemaKeys: string[]
  /** The derived keys in effect (the project's and the plot's own):
   *  offered like schema keys, by name. */
  derivedKeys?: string[]
  sourceParams: Record<string, unknown>
  onChange: (choice: string | FactorVariable | null) => void
  /** What choosing nothing means for this layer: an axis line takes the
   *  colour of the trace it sits on; a drawn layer the figure's. */
  noneLabel?: string
  hint?: string
}

export function ColourByRow({ layer, variable, value, schemaKeys, derivedKeys = [], sourceParams, onChange, noneLabel, hint }: Props) {
  const [candidates, setCandidates] = useState<GroupingCandidate[]>([])
  // Columns per wide variable, fetched for the line's own table at once and
  // for another variable when it is opened.
  const [columns, setColumns] = useState<Record<string, GroupingOffer[]>>({})
  const [error, setError] = useState('')

  const fetchColumns = (groupVariable: string) =>
    (callBackend('plot_grouping_columns', {
      variable, group_variable: groupVariable, ...sourceParams,
    }) as Promise<Report<GroupingOffer>>).then(report => {
      console.info('[Plot Studio] colour_by columns', groupVariable, report.offered.map(o => o.label), report.rejected)
      setColumns(prev => ({ ...prev, [groupVariable]: report.offered }))
      return report.offered
    })

  useEffect(() => {
    let cancelled = false
    setCandidates([])
    setColumns({})
    setError('')
    ;(callBackend('plot_grouping_graph', { variable, ...sourceParams }) as Promise<Report<GroupingCandidate>>)
      .then(report => {
        if (cancelled) return
        console.info('[Plot Studio] colour_by offers', layer, variable, report.offered.map(o => `${o.label}:${o.kind}`))
        setCandidates(report.offered)
        const own = report.offered.find(c => c.own && c.kind === 'columns')
        if (own) return fetchColumns(own.variable)
      })
      .catch(err => { if (!cancelled) setError((err as Error).message) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [layer, variable, sourceParams])

  const own = candidates.find(c => c.own)
  const others = candidates.filter(c => !c.own)
  const current = colourByValue(value)

  const choose = async (raw: string) => {
    if (raw === '') return onChange(null)
    if (raw.startsWith('key:')) return onChange(raw.slice(4))
    if (raw.startsWith('open:')) {
      // A wide table: list its columns, then the user picks one.
      await fetchColumns(raw.slice(5)).catch(err => setError((err as Error).message))
      return
    }
    const [name, column] = raw.slice(4).split('\u0000')
    if (own && name === own.variable) return onChange({ variable: name, column: column || null })
    // Another variable: its labels come from ONE variant, the latest unless
    // chosen (the rule the Group by picker opens on).
    try {
      const reply = (await callBackend('plot_grouping_default_variant', {
        group_variable: name, ...sourceParams,
      })) as { selection?: Record<string, unknown> }
      onChange({ variable: name, column: column || null, variant: reply.selection ?? {} })
    } catch (err) {
      setError((err as Error).message)
    }
  }

  const option = (choice: FactorVariable, levels?: number) => (
    <option key={colourByValue(choice)} value={colourByValue(choice)}>
      {colourByLabel(choice)}{levels ? ` (${levels})` : ''}
    </option>
  )
  // A stored choice is always listed, even before (or without) its offer.
  const listed = new Set<string>([
    '',
    ...schemaKeys.map(k => `key:${k}`),
    ...derivedKeys.map(k => `key:${k}`),
    ...candidates.filter(c => c.kind !== 'columns').map(c => colourByValue({ variable: c.variable, column: null })),
    ...Object.values(columns).flat().map(o => colourByValue({ variable: o.variable, column: o.column })),
  ])

  return (
    <>
      <label style={styles.factorRow}>
        <span style={styles.factorName}>Colour by</span>
        <select
          data-testid="layer-colour-by"
          value={current}
          onChange={e => {
            console.info('[Plot Studio] layer_colour_by', layer, current || '(trace)', '->', e.target.value || '(trace)')
            void choose(e.target.value)
          }}
          style={styles.wideSelect}
          title={hint ?? 'What paints each line: the trace it sits on, or a level of something recorded with the line itself'}
        >
          <option value="">{noneLabel ?? 'The trace it sits on'}</option>
          {!listed.has(current) && value && <option value={current}>{colourByLabel(value)}</option>}
          {schemaKeys.length > 0 && (
            <optgroup label="Schema keys">
              {schemaKeys.map(k => <option key={k} value={`key:${k}`}>{k}</option>)}
            </optgroup>
          )}
          {derivedKeys.length > 0 && (
            <optgroup label="Keys from column names">
              {derivedKeys.map(k => <option key={k} value={`key:${k}`}>{k}</option>)}
            </optgroup>
          )}
          {own && (columns[own.variable]?.length ?? 0) > 0 && (
            <optgroup label={`Columns of ${own.variable}`}>
              {columns[own.variable].map(o => option({ variable: o.variable, column: o.column }, o.level_count))}
            </optgroup>
          )}
          {others.length > 0 && (
            <optgroup label="Other variables">
              {others.flatMap(c =>
                c.kind !== 'columns'
                  ? [option({ variable: c.variable, column: null }, c.offer?.level_count)]
                  : columns[c.variable]
                    ? columns[c.variable].map(o => option({ variable: o.variable, column: o.column }, o.level_count))
                    : [<option key={`open:${c.variable}`} value={`open:${c.variable}`}>{c.label}: list its {c.column_count} column(s)…</option>]
              )}
            </optgroup>
          )}
        </select>
      </label>
      {error && <div style={styles.customWarn} data-testid="layer-colour-by-error">{error}</div>}
    </>
  )
}
