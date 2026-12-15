/**
 * "Rows" (the key board's layer half): which rows of a where key THIS layer
 * draws: all of them, or one outcome only (only Ipsi). One select per where
 * key the plot uses; nothing is drawn when it uses none.
 *
 * Stored as the layer's own filter (`Layer.where`, read by
 * `scistackplot.model.compiled._stacked_filters`); the figure's filter on
 * the same key is the board's "Only where" and applies to every layer. The
 * edit is `projectKeys.withLayerKeptOutcome`; the key is defined in the
 * Derived keys window.
 */
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { keptOutcome, layerKeptOutcome, namedOutcomes, whereKeysInUse, type Outcome } from './projectKeys'

export function LayerRowsRow({ s, layer }: { s: PlotStudioState; layer: string }) {
  const { spec, dispatchSpec } = s
  // The where keys the plot uses that this plot's data has (the board lists them).
  const onBoard = s.capabilities?.board?.keys ?? {}
  const keys = whereKeysInUse(s.projectDerivedKeys.keys, spec?.uses).filter(key => key.name in onBoard)
  if (!spec || keys.length === 0) return null
  return (
    <div data-testid="layer-rows" data-layer={layer}>
      {keys.map(key => {
        const name = key.name
        const figure = keptOutcome(spec, key)
        return (
          <label key={name} style={styles.factorRow}>
            <span style={styles.factorName}>Rows</span>
            <select
              data-testid="layer-rows-keep"
              data-key={name}
              aria-label={`Which rows of ${name} this layer draws`}
              value={layerKeptOutcome(spec, layer, key) ?? ''}
              style={styles.wideSelect}
              title={`Draw this layer on every row, or only where ${name} is one of its two outcomes. The other layers are not filtered.${figure ? ` The figure already keeps only ${key.levels?.[figure]} (“Only where”, above).` : ''}`}
              onChange={e => {
                const outcome = (e.target.value || null) as Outcome | null
                console.info('[Plot Studio] layer rows', layer, name, outcome ?? 'all')
                dispatchSpec({ type: 'keepLayerWhereOutcome', layer, key, outcome })
              }}
            >
              <option value="">{name}: all</option>
              {namedOutcomes(key).map(outcome => (
                <option key={outcome} value={outcome}>{name}: only {key.levels?.[outcome]}</option>
              ))}
            </select>
          </label>
        )
      })}
    </div>
  )
}
