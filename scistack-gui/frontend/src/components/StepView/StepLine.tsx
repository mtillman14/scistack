/** One step on one line: its mark, its name, how it went or stands, and more
 *  on the right. The run summary's lines and a submodule's step list. */

import type { ReactNode } from 'react'
import { styles as report } from '../RunReport/runReportStyles'

export const TONE_COLOR = { ok: '#6be16b', warn: '#f0c040', bad: '#ff9a9a', neutral: '#ccc' } as const

interface Props {
  testid: string
  /** The line's state, for tests and styling hooks. */
  state: string
  glyph: string
  color: string
  name: string
  text: string
  right?: ReactNode
  title: string
  onClick: () => void
}

export default function StepLine({ testid, state, glyph, color, name, text, right, title, onClick }: Props) {
  return (
    <button type="button" style={line} data-testid={testid} data-verdict={state} data-name={name} onClick={onClick} title={title}>
      <span style={{ color }}>{glyph}</span>
      <span style={report.fnName}>{name}</span>
      <span>{text}</span>
      {right && <span style={{ ...report.dim, marginLeft: 'auto', whiteSpace: 'nowrap' }}>{right}</span>}
    </button>
  )
}

const line: React.CSSProperties = {
  display: 'flex', gap: 10, alignItems: 'baseline', textAlign: 'left', background: 'transparent', width: '100%',
  border: 'none', borderBottom: '1px solid #2a2a4a', color: '#ddd', padding: '5px 4px', cursor: 'pointer', fontSize: 12,
}
