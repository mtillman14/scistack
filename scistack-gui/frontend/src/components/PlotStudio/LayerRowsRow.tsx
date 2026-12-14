/**
 * "Rows" (Layer settings): which rows of a NAMED comparison THIS layer
 * draws: all of them, or one outcome only (only Ipsi). One select per
 * comparison key of the plot; nothing is drawn when the plot has none.
 *
 * Stored as the layer's own filter (`Layer.where`, read by
 * `scistackplot.model.compiled._stacked_filters`); the figure's filter on
 * the same key is Figure > Filters and applies to every layer. The edit is
 * `derivedKeys.withLayerKeptOutcome`.
 */
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { DIFFER, EQUAL, comparisonKeyNames, keptOutcome, layerKeptOutcome, type DerivedKeys, type Outcome } from './derivedKeys'

export function LayerRowsRow({ s, layer }: { s: PlotStudioState; layer: string }) {
  const { spec, dispatchSpec } = s
  const own = (spec?.derived_keys ?? {}) as DerivedKeys
  const names = comparisonKeyNames(own)
  if (!spec || names.length === 0) return null
  return (
    <div data-testid="layer-rows" data-layer={layer}>
      {names.map(name => {
        const key = own[name]
        const figure = keptOutcome(spec, name)
        return (
          <label key={name} style={styles.factorRow}>
            <span style={styles.factorName}>Rows</span>
            <select
              data-testid="layer-rows-keep"
              data-key={name}
              aria-label={`Which rows of ${name} this layer draws`}
              value={layerKeptOutcome(spec, layer, name) ?? ''}
              style={styles.wideSelect}
              title={`Draw this layer on every row, or only where ${name} is one of its two outcomes. The other layers are not filtered.${figure ? ` The figure already keeps only ${key.levels?.[figure]} (Figure tab, Filters).` : ''}`}
              onChange={e => {
                const outcome = (e.target.value || null) as Outcome | null
                console.info('[Plot Studio] layer rows', layer, name, outcome ?? 'all')
                dispatchSpec({ type: 'keepLayerComparisonOutcome', layer, name, outcome })
              }}
            >
              <option value="">{name}: all</option>
              {([EQUAL, DIFFER] as Outcome[]).filter(outcome => key.levels?.[outcome]).map(outcome => (
                <option key={outcome} value={outcome}>{name}: only {key.levels?.[outcome]}</option>
              ))}
            </select>
          </label>
        )
      })}
    </div>
  )
}
