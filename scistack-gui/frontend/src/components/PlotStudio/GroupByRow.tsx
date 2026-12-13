// The "Group by" row of a layer (plan-layer-group-by-and-colour-by, 4d-5):
// the keys that split this layer's records into marks. Records sharing a
// mark are averaged; a mark holding one record is drawn as is. Averaging is
// not a setting: it is what a key left out of here does.
//
// Everything shown is the backend's (`capabilities.layers[].group_by`,
// `scistackplot.model.levels.group_by_report`): which keys are offered,
// which are chosen, why one is refused, and the sentence. This row only
// toggles a key and writes the resulting set.
import { styles } from './plotStudioStyles'
import { everyGroupByKey, toggledGroupBy } from './groupBy'
import type { GroupByInfo } from './plotStudioTypes'

interface Props {
  layer: string
  info: GroupByInfo
  levelName: (level: string) => string
  onChange: (keys: string[]) => void
}

export function GroupByRow({ layer, info, levelName, onChange }: Props) {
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
        <span style={styles.factorName}>Group by</span>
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
                  ? `Split by ${offer.key}. Click to average over it instead.`
                  : `Averaged over ${offer.key}. Click to draw one mark per ${offer.key}.`)
              }
              onClick={() => write(toggledGroupBy(info, offer.key), `toggle ${offer.key}`)}
              style={{
                ...styles.chip,
                ...(offer.chosen ? styles.chipOn : {}),
                ...(offer.available ? {} : { opacity: 0.5, cursor: 'not-allowed' }),
              }}
            >
              {levelName(offer.key)}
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
          onClick={() => write([...info.figure_keys], 'one per figure')}
          style={styles.linkButton}
        >
          One per figure
        </button>
      </div>
      <div style={styles.hint} data-testid="layer-averages">{info.marks_text}</div>
      {info.unpainted && (
        <button
          type="button"
          data-testid="group-by-tick-colour"
          data-key={info.unpainted}
          title={`Split the marks by ${info.unpainted} too, so each one has a single ${info.unpainted} to be coloured by`}
          onClick={() => write(toggledGroupBy(info, info.unpainted as string), `tick colour key ${info.unpainted}`)}
          style={styles.linkButton}
        >
          Group by {levelName(info.unpainted)} too
        </button>
      )}
    </div>
  )
}
