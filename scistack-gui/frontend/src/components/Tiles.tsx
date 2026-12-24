/**
 * A fixed grid of outcome tiles that is also a filter: The Diff (what a run
 * did), and the states of the Now table and the Data popup. Each tile has its
 * own place, whether or not anything is in it: dull at 0, coloured otherwise,
 * loud for problems and calm for the rest.
 *
 * A filled tile is on, a dashed one is off. A row shows when something in it is
 * on (dataView.filterRows). The words, glyphs
 * and counts come from scidb; the colours live here and in STATE_COLOR.
 */

export interface TileSpec {
  id: string
  label: string
  glyph: string
  /** null = the run did not record it. */
  count: number | null
  color: string
  meaning: string
  group?: string
}

interface Props {
  tiles: TileSpec[]
  on: ReadonlySet<string>
  onChange: (on: Set<string>) => void
  /** On a dark box. */
  dark?: boolean
  testid: string
  /** What the console line calls these rows. */
  who: string
}

export default function Tiles({ tiles, on, onChange, dark = false, testid, who }: Props) {
  const groups = [...new Set(tiles.map(t => t.group ?? ''))]
  const anyOn = tiles.some(t => on.has(t.id))
  const change = (next: Set<string>) => {
    console.info(`[${who}] tiles on: ${tiles.filter(t => next.has(t.id)).map(t => t.label).join(', ') || 'none'}`)
    onChange(next)
  }
  const toggle = (id: string) => {
    const next = new Set(on)
    if (!next.delete(id)) next.add(id)
    change(next)
  }
  return (
    <div style={styles.wrap} data-testid={testid}>
      <div style={styles.groups}>
        {groups.map(group => (
          <div key={group} style={styles.group}>
            {group && <span style={{ ...styles.groupName, color: dark ? '#9aa0ff' : '#64748b' }}>{group}</span>}
            {tiles.filter(t => (t.group ?? '') === group).map(t => {
              const shown = on.has(t.id)
              return (
                <button
                  key={t.id}
                  type="button"
                  style={{ ...styles.tile, ...look(t, shown, dark) }}
                  onClick={() => toggle(t.id)}
                  aria-pressed={shown}
                  data-tile={t.id}
                  data-count={t.count ?? ''}
                  title={[
                    t.meaning,
                    t.count === null ? 'This run is from before SciStack recorded this.' : '',
                    shown ? 'On. Click to switch it off.' : 'Off. Click to switch it on.',
                  ].filter(Boolean).join('\n')}
                >
                  <span style={styles.count}>{t.glyph} {t.count === null ? '?' : t.count.toLocaleString()}</span>
                  <span>{t.label}</span>
                </button>
              )
            })}
          </div>
        ))}
      </div>
      <button
        type="button"
        style={{ ...styles.all, color: dark ? '#8ab4ff' : '#0e7490' }}
        data-testid={`${testid}-all`}
        onClick={() => change(new Set(anyOn ? [] : tiles.map(t => t.id)))}
        title={anyOn ? 'Hide every row, then click the tiles you want to see' : 'Show every row'}
      >{anyOn ? 'Hide all' : 'Show all'}</button>
    </div>
  )
}

function look(t: TileSpec, shown: boolean, dark: boolean): React.CSSProperties {
  const border = `1px ${shown ? 'solid' : 'dashed'}`
  if (!t.count) {
    const grey = dark ? '#4a4a6a' : '#cbd5e1'
    return {
      border: `${border} ${grey}`, color: dark ? '#77778f' : '#94a3b8',
      background: shown ? (dark ? '#22223a' : '#f8fafc') : 'transparent',
    }
  }
  return shown
    ? { border: `${border} ${t.color}`, background: t.color, color: '#fff' }
    : { border: `${border} ${t.color}`, background: 'transparent', color: dark ? '#ccc' : '#475569' }
}

const styles: Record<string, React.CSSProperties> = {
  wrap: { display: 'flex', alignItems: 'flex-start', gap: 10, flex: 1 },
  groups: { display: 'flex', flexDirection: 'column', gap: 4, flex: 1, minWidth: 0 },
  group: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 4 },
  groupName: { width: 80, fontSize: 11, fontWeight: 600, flexShrink: 0 },
  tile: {
    display: 'flex', alignItems: 'baseline', gap: 6, minWidth: 112, padding: '2px 8px',
    borderRadius: 4, fontSize: 11, cursor: 'pointer', textAlign: 'left',
  },
  count: { fontWeight: 700, fontSize: 13, whiteSpace: 'nowrap' },
  all: { border: 'none', background: 'none', textDecoration: 'underline', cursor: 'pointer', fontSize: 12, whiteSpace: 'nowrap', padding: '3px 0' },
}
