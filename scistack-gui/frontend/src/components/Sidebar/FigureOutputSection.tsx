/**
 * The Output section of a `plot_` node: what its figure is called, where a run
 * saves it and as which file types. The function only returns the figure. Both have defaults
 * (`scidb.model.figure_identity`), so an untouched section still saves.
 */

import { useEffect, useState } from 'react'
import { SECTION_ATTR } from './PanelHeader'
import { openPaths } from '../openPaths'
import {
  FIGURE_FORMATS, figureOutputPatch, outputNameProblem, shownFormats, toggleFormat, type FigureOutput,
} from './outputName'

export default function FigureOutputSection({ output, template, name, formats = [], isMatlab, onChange, styles }: {
  output: FigureOutput
  /** The stored path and name; undefined when the node follows the defaults. */
  template: string | undefined
  name: string | undefined
  /** The chosen file types; empty = the path's own extension. */
  formats?: string[]
  isMatlab: boolean
  onChange: (patch: ReturnType<typeof figureOutputPatch>) => void
  styles: Record<string, React.CSSProperties>
}) {
  const shownPath = template === output.default_template ? '' : template ?? ''
  const shownName = name ?? output.default_name
  const [path, setPath] = useState(shownPath)
  const [called, setCalled] = useState(shownName)
  useEffect(() => { setPath(shownPath) }, [shownPath])
  useEffect(() => { setCalled(shownName) }, [shownName])
  const problem = outputNameProblem(called)

  const commit = () => {
    if (problem || (path.trim() === shownPath && called === shownName)) return
    const patch = figureOutputPatch(output, path, called, formats)
    console.info('[FunctionSettings] figure output ->', patch)
    onChange(patch)
  }
  const shownTypes = shownFormats(formats, template ?? output.default_template)
  const setFormat = (format: string, on: boolean) => {
    const next = toggleFormat(formats, template ?? output.default_template, format, on)
    const patch = figureOutputPatch(output, shownPath, shownName, next)
    console.info('[FunctionSettings] figure file types ->', next.length ? next : '(the path\'s own)')
    onChange(patch)
  }
  const keys = (reset: () => void) => (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'Enter') e.currentTarget.blur()
    if (e.key === 'Escape') reset()
  }

  return (
    <section style={styles.section} data-testid="figure-output" {...{ [SECTION_ATTR]: 'output' }}>
      <div style={styles.sectionTitle}>Output</div>
      <div style={styles.hint}>
        Return the figure from the function. Run saves it under <code>{output.folder}</code>
        {' '}(change the folder in Paths).
      </div>
      <label style={row}>
        <span style={caption}>name</span>
        <input
          type="text"
          value={called}
          data-testid="figure-output-name"
          title={problem ?? 'Which figure this is. Renaming makes a new figure; the old one stays in history.'}
          onChange={e => setCalled(e.target.value)}
          onBlur={commit}
          onKeyDown={keys(() => setCalled(shownName))}
          style={{ ...field, borderColor: problem ? '#a55' : '#3a3a5a' }}
        />
      </label>
      <label style={row}>
        <span style={caption}>file</span>
        <input
          type="text"
          value={path}
          placeholder={output.default_template}
          data-testid="figure-output-path"
          title={
            '{name} is the name above. {auto} is the variables, constants and schema keys of each '
            + 'figure, so no two share a file. A schema key such as {subject} works too. '
            + 'Blank: the default.'
          }
          onChange={e => setPath(e.target.value)}
          onBlur={commit}
          onKeyDown={keys(() => setPath(shownPath))}
          style={field}
        />
      </label>
      <div style={row} data-testid="figure-output-formats">
        <span style={caption}>types</span>
        {FIGURE_FORMATS.map(format => {
          const on = shownTypes.includes(format)
          return (
            <label key={format} style={check} title={FORMAT_HINT[format]}>
              <input
                type="checkbox"
                checked={on}
                // One type is always written.
                disabled={on && shownTypes.length === 1}
                onChange={e => setFormat(format, e.target.checked)}
              />
              {format.toUpperCase()}
            </label>
          )
        })}
      </div>
      <div style={styles.hint}>
        One file per type, side by side. {shownTypes.filter(f => !(FIGURE_FORMATS as readonly string[]).includes(f))
          .map(f => `Saved as .${f}, from the file path. `)}
        Adding a type redraws the figures on the next run.
      </div>
      {!isMatlab && (
        <button type="button" style={link} onClick={() => openPaths('hooks')}>
          Plot hooks for all plots…
        </button>
      )}
      {output.param === null && (
        <div style={styles.hint}>
          An argument has nothing connected, so this cannot run yet. If that argument takes the
          path, type one here.
        </div>
      )}
    </section>
  )
}

const FORMAT_HINT: Record<(typeof FIGURE_FORMATS)[number], string> = {
  png: 'An image, for slides and previews.',
  svg: 'Vector, editable in Illustrator or Inkscape.',
  eps: 'Vector, for journals. EPS has no transparency: see-through colors are saved solid.',
}
const check: React.CSSProperties = { display: 'flex', alignItems: 'center', gap: 3, fontSize: 11, color: '#ccc' }
const link: React.CSSProperties = {
  background: 'none', border: 'none', padding: 0, cursor: 'pointer', fontSize: 11,
  color: '#7b68ee', textDecoration: 'underline',
}
const row: React.CSSProperties = { display: 'flex', alignItems: 'center', gap: 6, margin: '2px 0 4px 0' }
const caption: React.CSSProperties = { fontSize: 11, color: '#888', width: 34 }
const field: React.CSSProperties = {
  flex: 1, minWidth: 0, background: '#0e0e20', color: '#ccc', border: '1px solid #3a3a5a',
  borderRadius: 4, padding: '2px 6px', fontSize: 11, fontFamily: 'monospace',
}
