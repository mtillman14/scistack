/**
 * The grid a derived key is typed in: one column per key read from ONE
 * source (a table's column names, or another key's levels), one row per
 * source level, the derived level typed in each cell.
 *
 * It edits a plain `{name: {source, levels}}` map and reports the next map,
 * so the project's dialog (`DerivedKeysDialog`) and a plot's own overrides
 * (`LayerSettings`) share it. What a definition MEANS is Python's
 * (`scistackplot.reduce.derived_keys`).
 */
import type { CSSProperties, ReactNode } from 'react'
import { addKey, freshKeyName, keysFrom, removeKey, renameKey, setLevel, type DerivedKeys } from './derivedKeys'

/** What changed besides the map: a key renamed or removed, so a plot that
 *  names it can follow. */
export interface KeyChange {
  from: string
  to: string | null
}

interface Props {
  /** Every key in effect; the grid shows the ones read from `source`. */
  keys: DerivedKeys
  /** null: column names. */
  source: string | null
  /** The rows: the variable's columns, or the source key's levels. */
  levels: string[]
  /** Names that are taken besides the keys' own (schema keys). */
  taken?: string[]
  onChange: (next: DerivedKeys, change?: KeyChange) => void
  /** A row of cells under the names (a plot's "only where ="). */
  headerRow?: { label: string; title: string; cell: (key: string) => ReactNode }
  /** What × does to a key, when it is not plain removal (a plot's reset). */
  removeTitle?: (key: string) => string | undefined
  /** A mark beside a key's name (a plot: "project", "changed here"). */
  badge?: (key: string) => ReactNode
  cellStyle?: CSSProperties
  linkStyle?: CSSProperties
  log?: string
}

const CELL: CSSProperties = { width: 64, minWidth: 0 }

export function DerivedKeysGrid({ keys, source, levels, taken = [], onChange, headerRow, badge, removeTitle, cellStyle, linkStyle, log = '[derived keys]' }: Props) {
  const names = keysFrom(keys, source)
  const cell = { ...CELL, ...cellStyle }
  const what = source === null ? 'column' : `${source}`
  return (
    <div data-testid="derived-keys-grid" data-source={source ?? ''} data-keys={names.join(',')}>
      {names.length > 0 && (
        <table style={{ borderCollapse: 'collapse' }}>
          <thead>
            <tr>
              <th />
              {names.map(name => (
                <th key={name} style={{ fontWeight: 'normal', whiteSpace: 'nowrap' }}>
                  <input
                    key={name}
                    data-testid="derived-key-name"
                    data-key={name}
                    defaultValue={name}
                    style={cell}
                    title="The key's name"
                    onBlur={e => {
                      const to = e.target.value.trim()
                      if (to === name) return
                      const next = renameKey(keys, name, to)
                      if (next === keys || taken.includes(to)) {
                        // Refused (empty, or a name that is taken): show the old name again.
                        console.info(log, 'rename refused', name, '->', to)
                        e.target.value = name
                        return
                      }
                      console.info(log, 'rename', name, '->', to)
                      onChange(next, { from: name, to })
                    }}
                    onKeyDown={e => e.key === 'Enter' && (e.target as HTMLInputElement).blur()}
                  />
                  <button
                    type="button"
                    style={linkStyle}
                    data-testid="derived-key-remove"
                    data-key={name}
                    title={removeTitle?.(name) ?? `Remove ${name}`}
                    onClick={() => {
                      console.info(log, 'remove', name)
                      onChange(removeKey(keys, name), { from: name, to: null })
                    }}
                  >
                    ×
                  </button>
                  {badge?.(name)}
                </th>
              ))}
            </tr>
            {headerRow && (
              <tr>
                <th style={{ fontWeight: 'normal', textAlign: 'left', paddingRight: 6 }} title={headerRow.title}>
                  {headerRow.label}
                </th>
                {names.map(name => <th key={name} style={{ fontWeight: 'normal' }}>{headerRow.cell(name)}</th>)}
              </tr>
            )}
          </thead>
          <tbody>
            {levels.map(level => (
              <tr key={level}>
                <td style={{ paddingRight: 6 }}>{level}</td>
                {names.map(name => {
                  const now = keys[name]?.levels?.[level] ?? ''
                  return (
                    <td key={name}>
                      <input
                        key={`${name}:${now}`}
                        data-testid="derived-key-level"
                        data-key={name}
                        data-level={level}
                        defaultValue={now}
                        placeholder="left out"
                        style={cell}
                        title={`${level}'s ${name}. Empty: this ${what} has no ${name} and is left out`}
                        onBlur={e => {
                          if (e.target.value.trim() === now) return
                          console.info(log, 'level', name, level, '->', e.target.value)
                          onChange(setLevel(keys, name, level, e.target.value))
                        }}
                        onKeyDown={e => e.key === 'Enter' && (e.target as HTMLInputElement).blur()}
                      />
                    </td>
                  )
                })}
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <button
        type="button"
        style={linkStyle}
        data-testid="derived-key-add"
        data-source={source ?? ''}
        title={`Add a key. It starts with every ${what === 'column' ? 'column' : 'level'} as its own level; type the levels over them`}
        onClick={() => {
          const name = freshKeyName(keys, taken)
          console.info(log, 'add', name, 'from', source ?? 'column names')
          onChange(addKey(keys, name, source, levels))
        }}
      >
        + add a key
      </button>
    </div>
  )
}
