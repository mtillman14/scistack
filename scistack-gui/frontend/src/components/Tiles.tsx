/**
 * A fixed grid of outcome tiles that is also a filter: The Diff (what a run
 * did), and the states of the Now table and the Data popup. Each tile has its
 * own place, whether or not anything is in it: dull at 0, coloured otherwise,
 * loud for problems and calm for the rest.
 *
 * A tile may be made of parts, each a switch; its title switches them all.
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
  /** Its parts, which are then what is switched, not the tile. */
  parts?: { id: string; label: string; count: number }[]
}

/** What a tile switches: its parts, or itself. */
export const idsOf = (t: TileSpec): string[] => (t.parts?.length ? t.parts.map(p => p.id) : [t.id])

interface Props {
  tiles: TileSpec[]
  on: ReadonlySet<string>
  onChange: (on: Set<string>) => void
  /** On a dark box. */
  dark?: boolean
  testid: string
  /** What the console line calls these rows. */
  who: string
  /** One more button: show only these ids. */
  only?: { label: string; title: string; ids: string[] }
}

export default function Tiles({ tiles, on, onChange, dark = false, testid, who, only }: Props) {
  const all = tiles.flatMap(idsOf)
  const anyOn = all.some(id => on.has(id))
  const change = (next: Set<string>) => {
    console.info(`[${who}] tiles on: ${all.filter(id => next.has(id)).join(', ') || 'none'}`)
    onChange(next)
  }
  /** All of them off when any is on, else all on. */
  const toggle = (ids: string[]) => {
    const next = new Set(on)
    const off = ids.some(id => on.has(id))
    for (const id of ids) { if (off) next.delete(id); else next.add(id) }
    change(next)
  }
  const hint = (shown: boolean) => (shown ? 'On. Click to switch it off.' : 'Off. Click to switch it on.')
  return (
    <div style={styles.wrap} data-testid={testid}>
      <div style={styles.tiles}>
        {tiles.map(t => {
          const shown = idsOf(t).some(id => on.has(id))
          return (
            <div key={t.id} style={{ ...styles.tile, ...look(t, shown, dark) }}>
              <button
                type="button"
                style={styles.title}
                onClick={() => toggle(idsOf(t))}
                aria-pressed={shown}
                data-tile={t.id}
                data-count={t.count ?? ''}
                title={[
                  t.meaning,
                  t.count === null ? 'This run is from before SciStack recorded this.' : '',
                  hint(shown),
                ].filter(Boolean).join('\n')}
              >
                <span style={styles.count}>{t.glyph} {t.count === null ? '?' : t.count.toLocaleString()}</span>
                <span>{t.label}</span>
              </button>
              {t.parts?.map(p => {
                const partOn = on.has(p.id)
                return (
                  <button
                    key={p.id}
                    type="button"
                    style={{ ...styles.part, ...(partOn ? {} : styles.partOff), opacity: p.count ? 1 : 0.65 }}
                    onClick={() => toggle([p.id])}
                    aria-pressed={partOn}
                    data-part={p.id}
                    data-count={p.count}
                    title={hint(partOn)}
                  ><b>{p.count.toLocaleString()}</b> {p.label}</button>
                )
              })}
            </div>
          )
        })}
      </div>
      {only && (
        <button
          type="button"
          style={{ ...styles.all, color: dark ? '#8ab4ff' : '#0e7490' }}
          data-testid={`${testid}-only`}
          onClick={() => change(new Set(only.ids))}
          title={only.title}
        >{only.label}</button>
      )}
      <button
        type="button"
        style={{ ...styles.all, color: dark ? '#8ab4ff' : '#0e7490' }}
        data-testid={`${testid}-all`}
        onClick={() => change(new Set(anyOn ? [] : all))}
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
  tiles: { display: 'flex', flexWrap: 'wrap', alignItems: 'flex-start', gap: 4, flex: 1, minWidth: 0 },
  tile: { minWidth: 112, borderRadius: 4, fontSize: 11, display: 'flex', flexDirection: 'column' },
  title: {
    display: 'flex', alignItems: 'baseline', gap: 6, padding: '2px 8px', cursor: 'pointer', textAlign: 'left',
    border: 'none', background: 'none', color: 'inherit', font: 'inherit',
  },
  part: {
    padding: '1px 8px 1px 12px', cursor: 'pointer', textAlign: 'left', border: 'none', background: 'none',
    color: 'inherit', font: 'inherit', whiteSpace: 'nowrap',
  },
  partOff: { textDecoration: 'line-through' },
  count: { fontWeight: 700, fontSize: 13, whiteSpace: 'nowrap' },
  all: { border: 'none', background: 'none', textDecoration: 'underline', cursor: 'pointer', fontSize: 12, whiteSpace: 'nowrap', padding: '3px 0' },
}
