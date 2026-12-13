/**
 * "Keys from column names": for a table-valued variable, the keys read from
 * its columns' names (`PlotSpec.column_keys`). One column per key, one row
 * per column of the variable, a level typed in each cell. A key defined
 * here is a key everywhere else in the rail: One figure per, Group by,
 * Colour by, the Grouping order.
 */
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { columnKeysOf, freshKeyName } from './columnKeys'

export function ColumnKeysEditor({ s, variable, columns }: { s: PlotStudioState; variable: string; columns: string[] }) {
  const { dispatchSpec } = s
  const spec = s.spec ?? {}
  const keys = columnKeysOf(spec, variable)
  const mapping = spec.column_keys?.[variable] ?? {}
  const cell = { ...styles.wideSelect, width: 64, minWidth: 0 }
  return (
    <details style={{ margin: '2px 0 6px' }} data-testid="layer-column-keys" data-variable={variable} data-keys={keys.join(',')}>
      <summary
        style={styles.hint}
        title="Read a key from this variable's column names: give each column a level (LHIP and RHIP are both HIP of Joint; L and R of Side). The key can then be used like any other: one figure per it, Group by, Colour by. Another variable shares it by defining a key of the same name."
      >
        Keys from column names: {keys.length > 0 ? keys.join(', ') : 'none'}
      </summary>
      <div style={{ maxHeight: 220, overflow: 'auto', padding: '2px 0 2px 8px' }}>
        {keys.length > 0 && (
          <table style={{ borderCollapse: 'collapse' }}>
            <thead>
              <tr>
                <th />
                {keys.map(key => (
                  <th key={key} style={{ fontWeight: 'normal', whiteSpace: 'nowrap' }}>
                    <input
                      key={key}
                      data-testid="column-key-name"
                      data-key={key}
                      defaultValue={key}
                      style={cell}
                      title="The key's name"
                      onBlur={e => {
                        if (e.target.value.trim() === key) return
                        console.info('[Plot Studio] column_key_rename', variable, key, '->', e.target.value)
                        dispatchSpec({ type: 'renameColumnKey', variable, from: key, to: e.target.value })
                      }}
                      onKeyDown={e => e.key === 'Enter' && (e.target as HTMLInputElement).blur()}
                    />
                    <button
                      type="button"
                      style={styles.linkButton}
                      data-testid="column-key-remove"
                      data-key={key}
                      title={`Remove ${key}`}
                      onClick={() => dispatchSpec({ type: 'removeColumnKey', variable, key })}
                    >
                      ×
                    </button>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {columns.map(column => (
                <tr key={column}>
                  <td style={{ paddingRight: 6 }}>{column}</td>
                  {keys.map(key => (
                    <td key={key}>
                      <input
                        key={`${key}:${mapping[key]?.[column] ?? ''}`}
                        data-testid="column-key-level"
                        data-key={key}
                        data-column={column}
                        defaultValue={mapping[key]?.[column] ?? ''}
                        placeholder="left out"
                        style={cell}
                        title={`${column}'s ${key}. Empty: the column is left out of the plot`}
                        onBlur={e => {
                          if (e.target.value.trim() === (mapping[key]?.[column] ?? '')) return
                          console.info('[Plot Studio] column_key_level', variable, key, column, '->', e.target.value)
                          dispatchSpec({ type: 'setColumnKeyLevel', variable, key, column, level: e.target.value })
                        }}
                        onKeyDown={e => e.key === 'Enter' && (e.target as HTMLInputElement).blur()}
                      />
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        )}
        <button
          type="button"
          style={styles.linkButton}
          data-testid="column-key-add"
          title="Add a key. It starts with every column as its own level; type the levels over them"
          onClick={() => {
            const name = freshKeyName(spec)
            console.info('[Plot Studio] column_key_add', variable, name)
            dispatchSpec({ type: 'addColumnKey', variable, name, columns })
          }}
        >
          + add a key
        </button>
      </div>
    </details>
  )
}
