// The "One line per" row of a layer (`Layer.group_by`; called "Group by"
// until 2026-12-13, and named by the backend, `GroupByInfo.label`): the
// keys that split this layer's records into marks. Records sharing a
// mark are averaged; a mark holding one record is drawn as is. Averaging is
// not a setting: it is what a key left out of here does.
//
// Everything shown is the backend's (`capabilities.layers[].group_by`,
// `scistackplot.model.levels.group_by_report`): which keys are offered,
// which are chosen, why one is refused, and the sentence. This row only
// toggles a key and writes the resulting set.
import { styles } from './plotStudioStyles'
import { everyGroupByKey, noGroupByKey, toggledGroupBy } from './groupBy'
import type { GroupByInfo } from './plotStudioTypes'

interface Props {
  layer: string
  info: GroupByInfo
  levelName: (level: string) => string
  onChange: (keys: string[]) => void
  /** Opens the figure's Key order, which nests these keys for every layer. */
  onKeyOrder?: () => void
}

export function GroupByRow({ layer, info, levelName, onChange, onKeyOrder }: Props) {
  const write = (keys: string[], how: string) => {
    console.info('[Plot Studio] group_by', layer, info.keys, '->', keys, `(${how})`)
    onChange(keys)
  }
  const all = everyGroupByKey(info)
  // "Every record" is refused when choosing the last key would be.
  const everyRefused = info.offers.find(o => !o.chosen && !o.available)
  return (
    <div data-testid="layer-group-by" data-keys={info.keys.join(',')} data-stored={info.stored ? '1' : '0'}>
      <div style={styles.factorRow}>
        <span style={{ ...styles.factorName, whiteSpace: 'nowrap' }} data-testid="group-by-label">{info.label}</span>
        <span style={{ display: 'flex', flexWrap: 'wrap', gap: 4, flex: 1 }}>
          {info.offers.map(offer => (
            <button
              key={offer.key}
              type="button"
              data-testid="group-by-key"
              data-key={offer.key}
              data-chosen={offer.chosen ? '1' : '0'}
              data-reason={offer.reason ?? undefined}
              aria-pressed={offer.chosen}
              disabled={!offer.available}
              title={
                offer.reason
                ?? (offer.chosen
                  ? `Split by ${levelName(offer.key)}. Click to average over it instead.`
                  : `Averaged over ${levelName(offer.key)}. Click to draw one mark per ${levelName(offer.key)}.`)
              }
              onClick={() => write(toggledGroupBy(info, offer.key), `toggle ${offer.key}`)}
              style={{
                ...styles.chip,
                // A key left out must look left out: a bare <button> is
                // drawn brighter than a ticked chip and read as the choice.
                ...(offer.chosen ? styles.chipOn : styles.chipUnused),
                ...(offer.available ? {} : { opacity: 0.5, cursor: 'not-allowed' }),
              }}
            >
              {offer.chosen ? '✓ ' : ''}{levelName(offer.key)}
            </button>
          ))}
        </span>
      </div>
      <div style={{ ...styles.factorRow, justifyContent: 'flex-end', gap: 6 }}>
        <button
          type="button"
          data-testid="group-by-every-record"
          disabled={info.every_record || Boolean(everyRefused)}
          title={everyRefused?.reason ?? 'Split by every key: each record is drawn, nothing is averaged'}
          onClick={() => write(all, 'every record')}
          style={styles.linkButton}
        >
          Every record
        </button>
        <button
          type="button"
          data-testid="group-by-one-per-figure"
          disabled={info.keys.length === 0}
          title="Split by nothing inside a figure: one mark per figure, the mean of its records"
          onClick={() => write(noGroupByKey(info), 'one per figure')}
          style={styles.linkButton}
        >
          One per figure
        </button>
      </div>
      <div style={styles.hint} data-testid="layer-averages">{info.marks_text}</div>
      {(info.panel_keys ?? []).length > 0 && (
        <div style={styles.hint} data-testid="layer-panel-keys" data-keys={(info.panel_keys ?? []).join(',')}>
          In each {(info.panel_keys ?? []).map(levelName).join(' × ')} panel: a panel key always splits the lines, so it is chosen in the Figure tab, Panels.
        </div>
      )}
      {onKeyOrder && info.keys.length > 1 && (
        <div style={{ ...styles.factorRow, justifyContent: 'flex-end' }}>
          <button
            type="button"
            data-testid="group-by-key-order"
            title="Which key is outside which (the legend, the panels) is one order for the whole figure, shared by every layer: Figure tab, Key order"
            onClick={onKeyOrder}
            style={styles.linkButton}
          >
            Nested as {info.keys.map(levelName).join(' › ')}: change in Figure…
          </button>
        </div>
      )}
      {info.unpainted && (
        <button
          type="button"
          data-testid="group-by-tick-colour"
          data-key={info.unpainted}
          title={`Split the marks by ${levelName(info.unpainted)} too, so each one has a single ${levelName(info.unpainted)} to be coloured by`}
          onClick={() => write(toggledGroupBy(info, info.unpainted as string), `tick colour key ${info.unpainted}`)}
          style={styles.linkButton}
        >
          Tick {levelName(info.unpainted)} too
        </button>
      )}
    </div>
  )
}
