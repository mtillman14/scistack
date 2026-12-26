/** The bar of a function node and of a submodule: one unit per location, in
 *  four colours (`coverageParts`). Nothing to count, no bar. */

import { coverageParts, type CoverageTone, type StepVerdict } from './stepVerdict'

const COLORS: Record<CoverageTone, string> = {
  ok: '#16a34a', outdated: '#eab308', failed: '#dc2626', absent: '#cbd5e1',
}

export default function CoverageBar({ of }: { of: Pick<StepVerdict, 'state_counts' | 'coverage_text'> | null | undefined }) {
  const parts = coverageParts(of)
  if (parts.length === 0) return null
  return (
    <div style={bar} data-testid="coverage-bar" title={`${of?.coverage_text ?? ''}\nRight-click → Step view… to see where.`}>
      {parts.map(p => (
        <div key={p.tone} data-tone={p.tone} data-count={p.count} style={{ flex: p.count, minWidth: 2, background: COLORS[p.tone] }} />
      ))}
    </div>
  )
}

const bar: React.CSSProperties = { display: 'flex', height: 4, borderRadius: 2, overflow: 'hidden', margin: '3px 0 1px', gap: 1 }
