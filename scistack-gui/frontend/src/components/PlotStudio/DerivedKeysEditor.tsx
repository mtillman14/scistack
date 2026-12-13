/**
 * A plot's derived keys, in a layer's settings: the keys IN EFFECT for this
 * plot (the project's, with the plot's own changes), in the same grid the
 * project's dialog uses (`DerivedKeysGrid`).
 *
 * - "From column names": one row per column of the layer's variable.
 * - "From <key>": one row per level of another key of the plot.
 *
 * An edit here is the PLOT's (`PlotSpec.derived_keys`): the project's
 * definition is left alone, and × on a changed key hands it back to the
 * project. What the plot stores after an edit is `derivedKeys.ownAfter`,
 * the one rule. The project's own are edited in the header's ⋯ menu.
 *
 * Under each key's name: "only where = <another key>" (`key_matches`). With
 * MuscleSide (L, R) read from LHAM, RHAM … and the gait cycle's own `side`,
 * "only where = side" keeps each muscle on its own leg's cycles.
 */
import { useState } from 'react'
import type { PlotStudioState } from './usePlotStudio'
import { styles } from './plotStudioStyles'
import { DerivedKeysGrid, type KeyChange } from './DerivedKeysGrid'
import { effectiveKeys, keyMatchOf, keysFrom, matchChoices, originOf, ownAfter, switchedOff, type DerivedKeys } from './derivedKeys'

export function DerivedKeysEditor({ s, variable, columns }: { s: PlotStudioState; variable: string; columns: string[] }) {
  const { dispatchSpec } = s
  const spec = s.spec ?? {}
  const project = s.projectDerivedKeys.keys
  const own = (spec.derived_keys ?? {}) as DerivedKeys
  const keys = effectiveKeys(project, own)
  const [opened, setOpened] = useState<string[]>([])
  const cell = { ...styles.wideSelect, width: 64, minWidth: 0 }

  // Every key of the plot (the backend's factors; not a variant, not a
  // struct's field names), and the ones a key can be read FROM: not derived.
  const factors = s.capabilities?.factors ?? []
  const plotKeys = factors.filter(f => !f.is_variant && !f.is_field).map(f => f.name)
  const sources = plotKeys.filter(name => !(name in keys))
  const shown = [...new Set([
    ...sources.filter(name => keysFrom(keys, name).length > 0 || opened.includes(name)),
    // A key read from something this plot does not have (another plot's
    // grouping variable): still listed, so it can be switched off.
    ...Object.values(keys).map(k => k.source).filter((x): x is string => !!x && plotKeys.includes(x)),
  ])]
  const unopened = sources.filter(name => !shown.includes(name))
  /** The rows of a source: its values in the dataset when it is a schema
   *  key (a level a key leaves out is not in the plot's own factors any
   *  more, and must stay typeable), else the plot's, plus every level a
   *  key already names. */
  const levelsOf = (source: string): string[] => [...new Set([
    ...(s.projectDerivedKeys.levels[source] ?? factors.find(f => f.name === source)?.levels ?? []).map(String),
    ...keysFrom(keys, source).flatMap(name => Object.keys(keys[name].levels ?? {})),
  ])]

  const change = (next: DerivedKeys, edit?: KeyChange) => {
    // × on a key this plot changed: back to the project's (nothing in the
    // plot loses the key, so nothing follows a removal).
    const reset = edit && edit.to === null && originOf(project, own, edit.from) === 'override' ? edit.from : undefined
    const nextOwn = ownAfter(project, reset ? keys : next, reset)
    console.info('[Plot Studio] derived_keys', Object.keys(nextOwn), reset ? `reset ${reset}` : edit ?? '')
    dispatchSpec({
      type: 'setOwnDerivedKeys',
      keys: nextOwn,
      ...(edit && !reset ? { renamedFrom: edit.from, renamedTo: edit.to } : {}),
    })
  }

  const badge = (name: string) => {
    const origin = originOf(project, own, name)
    if (origin === 'plot') return null
    const off = switchedOff(keys[name])
    const [text, title] = origin === 'project'
      ? ['project', `${name} is the project's (⋯ menu, Derived keys). An edit here changes it for this plot only`]
      : off
        ? ['off here', `The project defines ${name}; this plot does not use it. × brings it back`]
        : ['changed here', `This plot's own ${name}, in place of the project's. × goes back to the project's`]
    return <span style={styles.hint} data-testid="derived-key-origin" data-key={name} data-origin={off && origin === 'override' ? 'off' : origin} title={title}> {text}</span>
  }

  const headerRow = {
    label: 'only where =',
    title: "Keep a row only where this key equals another key of the plot",
    cell: (key: string) => {
      const match = keyMatchOf(spec, key)
      const choices = matchChoices(keys, key, plotKeys)
      return (
        <select
          data-testid="derived-key-match"
          data-key={key}
          value={match ?? ''}
          style={cell}
          title={
            match
              ? `Only the rows where ${key} is the same as ${match} are plotted`
              : `Plot a row only where ${key} equals another key (a muscle's side and the gait cycle's side, say)`
          }
          onChange={e => {
            console.info('[Plot Studio] key_match', key, '=', e.target.value || '(any)')
            dispatchSpec({ type: 'setKeyMatch', key, other: e.target.value || null })
          }}
        >
          <option value="">(any)</option>
          {match && !choices.includes(match) && <option value={match}>{match} (not in this plot)</option>}
          {choices.map(name => <option key={name} value={name}>{name}</option>)}
        </select>
      )
    },
  }
  const grid = {
    keys, taken: plotKeys.filter(name => !(name in keys)), onChange: change, headerRow, badge,
    removeTitle: (name: string) => {
      const origin = originOf(project, own, name)
      return origin === 'override' ? `Go back to the project's ${name}` : origin === 'project' ? `Do not use ${name} in this plot` : undefined
    },
    cellStyle: cell, linkStyle: styles.linkButton, log: '[Plot Studio] derived key',
  }
  const inEffect = Object.keys(keys).filter(name => !switchedOff(keys[name]))

  return (
    <details style={{ margin: '2px 0 6px' }} data-testid="layer-derived-keys" data-variable={variable} data-keys={inEffect.join(',')}>
      <summary
        style={styles.hint}
        title="Keys the data does not store, read off this variable's column names (LHIP and RHIP are both HIP of Joint; L and R of Side) or off another key's levels (a cohort from subjects). A key can then be used like any other: one figure per it, Group by, Colour by. The project's are defined in the ⋯ menu; an edit here is this plot's own."
      >
        Derived keys: {inEffect.length > 0 ? inEffect.join(', ') : 'none'}
      </summary>
      <div style={{ maxHeight: 260, overflow: 'auto', padding: '2px 0 2px 8px' }}>
        {columns.length > 0 && (
          <div data-testid="layer-derived-keys-columns">
            <div style={styles.hint}>From column names</div>
            <DerivedKeysGrid {...grid} source={null} levels={columns} />
          </div>
        )}
        {shown.map(source => (
          <div key={source} data-testid="layer-derived-keys-source" data-source={source}>
            <div style={styles.hint}>From {source}</div>
            <DerivedKeysGrid {...grid} source={source} levels={levelsOf(source)} />
          </div>
        ))}
        {unopened.length > 0 && (
          <select
            data-testid="layer-derived-keys-open-source"
            value=""
            style={styles.wideSelect}
            title="Derive a key from the levels of another key (a cohort from subjects, a phase from sessions)"
            onChange={e => e.target.value && setOpened(o => [...o, e.target.value])}
          >
            <option value="">+ Derive a key from…</option>
            {unopened.map(name => <option key={name} value={name}>{name}</option>)}
          </select>
        )}
      </div>
    </details>
  )
}
