// The rail's Figure group (layers plan, Stage 9; docs/claude/plot-studio-vs-ggplot2.md):
// "One figure per …", what happens inside each figure (colour, Individual /
// Summary and shade are each layer's own since Stage 8, on its row), and the
// axis lines' direction. Every edit is a
// `plotSpecReducer` action (layers.ts); every sentence about what the figure
// DOES (mark text, refusals) is the backend's, shown verbatim (NOTE 3).
import type { PlotStudioState } from './usePlotStudio'
import { Group, Section } from '../Studio/RailGroup'
import { styles } from './plotStudioStyles'
import type { Colorable } from './colorEdit'
import { automaticColourLabel, axisLines, figureLevelOptions, figureSummary, insideKeys, layerColourNote, layerNames, shelvesOf, SHELF_LABELS, SHELF_ROLE, type Shelf } from './layers'

const NOT_SET = '__not_set__'

export function FigureGroup({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, schemaKeys, openGroups, toggleGroup, dispatchSpec, figures } = s
  if (!spec) return null
  const keyNames = schemaKeys.map(f => f.name)
  const level = spec.figure_level ?? null
  const inside = insideKeys(keyNames, level)
  const layers = layerNames(spec)
  const marks = capabilities?.marks ?? []
  // What paints the marks, as the backend reports it (the Colours section's source).
  const colorable = (figures[0]?.figure?.layout?.meta as { colorable?: Colorable[] } | undefined)?.colorable ?? []
  const colourNote = layerColourNote(spec.color, layers.length)
  // Axis lines are layers of kind `axis_line` (layers.ts).
  const references = axisLines(spec)
  const refReports = capabilities?.references ?? []

  return (
    <Group title="Figure" open={openGroups.figure} onToggle={() => toggleGroup('figure')} summary={figureSummary(spec)}>
      <Section
        title="One figure per…"
        hint="Every key at or above this level gets its own figure; the keys below it are drawn inside each figure. Not set keeps choosing each key's role yourself."
      >
        <label style={styles.factorRow}>
          <span style={styles.factorName}>Figure</span>
          <select
            data-testid="figure-level-select"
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
          hint="Colour is your choice. Individual / Summary, panel and colour are each layer's own, on its row in Data → Layers."
        >
          <label style={styles.factorRow}>
            <span style={styles.factorName}>Colour by</span>
            <select
              value={spec.color ?? ''}
              onChange={e => dispatchSpec({ type: 'setColor', factor: e.target.value || null })}
              style={styles.select}
            >
              <option value="">{automaticColourLabel(spec.color, colorable)}</option>
              {inside.map(key => (
                <option key={key} value={key}>
                  {key}
                </option>
              ))}
            </select>
          </label>
          {colourNote && <div style={styles.hint}>{colourNote}</div>}
          {marks.map(mark => (
            <div key={mark.variable} style={styles.hint}>
              {layers.length > 1 ? `${mark.variable}: ` : ''}
              {mark.text}
            </div>
          ))}
        </Section>
      )}

      <Section
        title="Axis lines"
        hint="Lines across the axis, added from Data → Layers (+ Add layer → Event / axis lines). A one-number variable draws one line per trace (a mean and its spread when averaged); a list of numbers draws one line per event."
      >
        {references.map(ref => {
          const variable = ref.slots?.value?.variable ?? ref.name
          const problem = refReports.find(r => r.variable === variable)?.problem
          return (
            <div key={ref.name}>
              <label style={styles.factorRow}>
                <span style={styles.factorName}>{variable}</span>
                <select
                  value={ref.axis ?? 'x'}
                  onChange={e => dispatchSpec({ type: 'setAxisLineAxis', layer: ref.name, axis: e.target.value as 'x' | 'y' })}
                  style={styles.select}
                >
                  <option value="x">Vertical (x = value)</option>
                  <option value="y">Horizontal (y = value)</option>
                </select>
                <button type="button" style={styles.linkButton} onClick={() => dispatchSpec({ type: 'removeLayer', name: ref.name })}>
                  ✕
                </button>
              </label>
              {problem && <div style={{ ...styles.hint, color: 'var(--ps-error)' }}>{problem}</div>}
            </div>
          )
        })}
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
    <div data-testid="role-caption" style={{ ...styles.hint, fontStyle: 'normal', padding: '4px 12px', margin: 0 }}>
      {caption.map((item, index) => (
        <span key={item.key}>
          {index > 0 ? ' · ' : ''}
          <span style={{ color: 'var(--ps-text-faint)' }}>{item.key}:</span> {item.value}
        </span>
      ))}
    </div>
  )
}

/** Structure as shelves (Stage 10): with a plot level on a categorical plot,
 *  each key inside the figure sits on x, Panels or Average over — as the
 *  backend placed it (`mark_plan`). Moving a key writes its role through
 *  `setRole`, and an explicit role wins over the plot level's. The sample a
 *  spread is drawn over is the backend's (`collapse.sample`). */
export function ShelvesSection({ s }: { s: PlotStudioState }) {
  const { spec, capabilities, schemaKeys, setRole } = s
  const inside = insideKeys(schemaKeys.map(f => f.name), spec?.figure_level)
  const placed = shelvesOf(inside, capabilities?.marks?.[0])
  const sample = capabilities?.collapse?.sample
  return (
    <Section
      title="Shelves"
      hint="Inside each figure, every key is on x, in panels, or averaged over. Move a key to another shelf to change what the figure compares."
    >
      {(Object.keys(SHELF_LABELS) as Shelf[]).map(shelf => (
        <div key={shelf}>
          <div style={styles.factorName}>
            {SHELF_LABELS[shelf]}
            {shelf === 'x' && spec?.color ? ` (● ${spec.color})` : ''}
          </div>
          {placed[shelf].length === 0 && <div style={styles.hint}>—</div>}
          {placed[shelf].map(key => (
            <label key={key} style={styles.factorRow}>
              <span style={styles.factorName}>
                {key}
                {shelf === 'average' && key === sample ? ' (the sample)' : ''}
              </span>
              <select
                value={shelf}
                onChange={e => {
                  const to = e.target.value as Shelf
                  console.info('[Plot Studio] shelf', key, shelf, '->', to)
                  setRole(key, SHELF_ROLE[to])
                }}
                style={styles.select}
              >
                {(Object.keys(SHELF_LABELS) as Shelf[]).map(option => (
                  <option key={option} value={option}>
                    {SHELF_LABELS[option]}
                  </option>
                ))}
              </select>
            </label>
          ))}
        </div>
      ))}
    </Section>
  )
}
