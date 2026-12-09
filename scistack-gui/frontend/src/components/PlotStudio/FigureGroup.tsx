// The rail's Figure group (layers plan, Stage 9; docs/claude/plot-studio-vs-ggplot2.md):
// "One figure per …", what happens inside each figure (colour, Individual /
// Summary, shade), each layer's panel and the axis lines. Every edit is a
// `plotSpecReducer` action (layers.ts); every sentence about what the figure
// DOES (mark text, refusals) is the backend's, shown verbatim (NOTE 3).
import type { PlotStudioState } from './usePlotStudio'
import { Group, Section } from '../Studio/RailGroup'
import { styles } from './plotStudioStyles'
import { figureLevelOptions, figureSummary, layerNames, WHOLE_DATASET } from './layers'

const NOT_SET = '__not_set__'

export function FigureGroup({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, schemaKeys, describe, openGroups, toggleGroup, dispatchSpec } = s
  if (!spec) return null
  const keyNames = schemaKeys.map(f => f.name)
  const level = spec.figure_level ?? null
  const inside = level === null ? [] : level === WHOLE_DATASET ? keyNames : keyNames.slice(keyNames.indexOf(level) + 1)
  const vector = (capabilities?.raw_shape ?? capabilities?.shape) === '1d'
  const layers = layerNames(spec)
  const rows = spec.variant_sets ?? []
  const marks = capabilities?.marks ?? []
  const panels = capabilities?.panels
  const references = spec.references ?? []
  const refReports = capabilities?.references ?? []
  const plotted = new Set([...spec.measures, ...rows.map(r => r.variable).filter(Boolean)])
  const offered = (describe?.catalog?.measures ?? [])
    .filter(m => m.shape === 'scalar' && !plotted.has(m.name) && !references.some(r => r.variable === m.name))
    .map(m => m.name)

  return (
    <Group title="Figure" open={openGroups.figure} onToggle={() => toggleGroup('figure')} summary={figureSummary(spec)}>
      <Section
        title="One figure per…"
        hint="Every key at or above this level gets its own figure; the keys below it are drawn inside each figure. Not set keeps choosing each key's role yourself."
      >
        <label style={styles.factorRow}>
          <span style={styles.factorName}>Figure</span>
          <select
            value={level ?? NOT_SET}
            onChange={e => {
              const value = e.target.value === NOT_SET ? null : e.target.value
              console.info('[Plot Studio] figure_level', level, '->', value)
              dispatchSpec({ type: 'setFigureLevel', level: value })
            }}
            style={styles.select}
          >
            {figureLevelOptions(keyNames).map(o => (
              <option key={o.value ?? NOT_SET} value={o.value ?? NOT_SET}>
                {o.label}
              </option>
            ))}
          </select>
        </label>
      </Section>

      {level !== null && (
        <Section
          title="Inside each figure"
          hint="Colour is your choice. Individual draws every record; Summary averages the deepest key into a mean and its spread."
        >
          <label style={styles.factorRow}>
            <span style={styles.factorName}>Colour by</span>
            <select
              value={spec.color ?? ''}
              onChange={e => dispatchSpec({ type: 'setColor', factor: e.target.value || null })}
              style={styles.select}
            >
              <option value="">Nothing</option>
              {inside.map(key => (
                <option key={key} value={key}>
                  {key}
                </option>
              ))}
            </select>
          </label>
          <label style={styles.factorRow}>
            <span style={styles.factorName}>Draw</span>
            <select
              value={spec.summary ? 'summary' : 'individual'}
              onChange={e => dispatchSpec({ type: 'setSummary', summary: e.target.value === 'summary' })}
              style={styles.select}
            >
              <option value="individual">Individual</option>
              <option value="summary">Summary (mean ± spread)</option>
            </select>
          </label>
          {vector && !spec.summary && (
            <label style={styles.factorRow}>
              <span style={styles.factorName}>Shade</span>
              <select
                value={spec.shade ?? 'mono'}
                onChange={e => dispatchSpec({ type: 'setShade', shade: e.target.value as 'gradient' | 'mono' })}
                style={styles.select}
              >
                <option value="mono">One colour</option>
                <option value="gradient">Light → dark</option>
              </select>
            </label>
          )}
          {marks.map(mark => (
            <div key={mark.variable} style={styles.hint}>
              {layers.length > 1 ? `${mark.variable}: ` : ''}
              {mark.text}
            </div>
          ))}
        </Section>
      )}

      {level !== null && rows.length > 1 && (
        <Section title="Panels" hint="Each layer draws in its own panel unless it shares another's. A share that cannot work (different units) is refused, with the reason.">
          {rows.map((row, index) => {
            const name = layers[index]
            const reason = panels?.conflicts?.[name]
            return (
              <div key={`${name}-${index}`}>
                <label style={styles.factorRow}>
                  <span style={styles.factorName}>{name}</span>
                  <select
                    value={row.panel ?? ''}
                    onChange={e => dispatchSpec({ type: 'setLayerPanel', index, anchor: e.target.value || null })}
                    style={styles.select}
                  >
                    <option value="">Own panel</option>
                    {layers
                      .filter(other => other !== name)
                      .map(other => (
                        <option key={other} value={other}>
                          With {other}
                        </option>
                      ))}
                  </select>
                </label>
                {reason && <div style={{ ...styles.hint, color: 'var(--ps-error)' }}>{reason}</div>}
              </div>
            )
          })}
        </Section>
      )}

      <Section
        title="Axis lines"
        hint="A one-number variable drawn as lines across the axis: a trial's peak time on its own trace, in its colour. Several values in one trace draw a mean and its spread."
      >
        {references.map((ref, index) => {
          const problem = refReports.find(r => r.variable === ref.variable)?.problem
          return (
            <div key={ref.variable}>
              <label style={styles.factorRow}>
                <span style={styles.factorName}>{ref.variable}</span>
                <select
                  value={ref.axis ?? 'x'}
                  onChange={e => dispatchSpec({ type: 'setReferenceAxis', index, axis: e.target.value as 'x' | 'y' })}
                  style={styles.select}
                >
                  <option value="x">Vertical (x = value)</option>
                  <option value="y">Horizontal (y = value)</option>
                </select>
                <button type="button" style={styles.linkButton} onClick={() => dispatchSpec({ type: 'removeReference', index })}>
                  ✕
                </button>
              </label>
              {problem && <div style={{ ...styles.hint, color: 'var(--ps-error)' }}>{problem}</div>}
            </div>
          )
        })}
        {offered.length > 0 && (
          <select
            value=""
            onChange={e => e.target.value && dispatchSpec({ type: 'addReference', variable: e.target.value })}
            style={styles.select}
          >
            <option value="">+ Add axis line…</option>
            {offered.map(name => (
              <option key={name} value={name}>
                {name}
              </option>
            ))}
          </select>
        )}
      </Section>
    </Group>
  )
}

/** `layout.meta.caption`: one `{key, value}` per idea, in the user's words. */
export interface CaptionItem {
  key: string
  value: string
}

/** The line above the preview saying what each key is doing. Displays the
 *  backend's caption verbatim; nothing when there is none (no plot level). */
export function RoleCaption({ caption }: { caption?: CaptionItem[] }) {
  if (!caption?.length) return null
  return (
    <div style={{ ...styles.hint, fontStyle: 'normal', padding: '4px 12px', margin: 0 }}>
      {caption.map((item, index) => (
        <span key={item.key}>
          {index > 0 ? ' · ' : ''}
          <span style={{ color: 'var(--ps-text-faint)' }}>{item.key}:</span> {item.value}
        </span>
      ))}
    </div>
  )
}
