/** The look of the step view's "The Diff" and run summary (dark, like the canvas). */

import type { CSSProperties } from 'react'
import { styles as shared } from '../Expectation/expectationStyles'

export const styles: Record<string, CSSProperties> = {
  ...shared,
  autoOpen: { color: '#aaa', fontSize: 11, cursor: 'pointer' },
  runLine: { display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: 8, marginTop: 8 },
  failedLine: { color: '#ff9a9a', margin: '2px 0', wordBreak: 'break-word' },
  fold: { marginTop: 6 },
  foldTitle: { color: '#8ab4ff', cursor: 'pointer', fontSize: 12 },
  fnName: { fontFamily: 'monospace', fontSize: 14, fontWeight: 700 },
  select: {
    background: '#15152a',
    border: '1px solid #3a3a5a',
    borderRadius: 3,
    color: '#ddd',
    padding: '2px 4px',
    fontSize: 11,
  },
  dim: { color: '#888', fontSize: 11 },
  // The status banner: the run verdict at a glance (its colours are
  // LastRun's TONE_STYLE), the legend on hover.
  banner: { margin: '6px 0', padding: '4px 10px', borderRadius: 6 },
  bannerHead: { display: 'flex', alignItems: 'center', gap: 10, cursor: 'help' },
  bannerGlyph: { fontSize: 18, lineHeight: 1, fontWeight: 700 },
  bannerLabel: { fontSize: 14, fontWeight: 700 },
  bannerInfo: { fontSize: 12, opacity: 0.7 },
  diffTitle: { fontWeight: 700, fontSize: 13, color: '#9aa0ff' },
  // Inputs, outputs and settings: one aligned line per item.
  details: { borderCollapse: 'collapse', marginTop: 4, fontSize: 12 },
  cell: { padding: '3px 14px 3px 0', verticalAlign: 'top', borderBottom: '1px solid #2a2a4a' },
  mono: { fontFamily: 'monospace', wordBreak: 'break-word' },
  variantId: { fontFamily: 'monospace', fontSize: 12, color: '#c4b5fd' },
  section: { marginTop: 12 },
  sectionTitle: {
    color: '#9aa0ff',
    fontSize: 11,
    fontWeight: 700,
    textTransform: 'uppercase',
    letterSpacing: 0.5,
    marginBottom: 4,
    borderBottom: '1px solid #2a2a4a',
    paddingBottom: 2,
  },
  // pre-line: the zero-combinations item is a headline and one bullet per line.
  attnProblem: { color: '#f0c040', margin: '2px 0', wordBreak: 'break-word', whiteSpace: 'pre-line' },
  attnNote: { color: '#bbb', margin: '2px 0', wordBreak: 'break-word' },
  variant: { color: '#aaa', fontSize: 11, fontFamily: 'monospace', wordBreak: 'break-word' },
  varLink: {
    background: 'transparent',
    border: 'none',
    color: '#8ab4ff',
    padding: 0,
    fontFamily: 'monospace',
    fontSize: 12,
    cursor: 'pointer',
    textDecoration: 'underline',
  },
  linkBtn: {
    background: 'transparent',
    border: 'none',
    color: '#8ab4ff',
    padding: '0 6px',
    fontSize: 11,
    cursor: 'pointer',
    textDecoration: 'underline',
  },
  code: {
    background: '#12121f',
    border: '1px solid #2a2a4a',
    borderRadius: 4,
    padding: 8,
    margin: '4px 0',
    maxHeight: 260,
    overflow: 'auto',
    fontSize: 11,
    whiteSpace: 'pre',
  },
}
