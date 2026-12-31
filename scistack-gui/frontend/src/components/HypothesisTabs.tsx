/**
 * The tab strip: one tab per OPEN pipeline, its name and × (Close). Everything
 * else that can be done to a pipeline is in the Pipelines list
 * (Pipelines/PipelinesList.tsx), and closed pipelines are there too.
 *
 * The file and the backend still say "hypothesis": docs/claude/decisions.md
 * D-2026-12-31-1.
 *
 * A tab reads as current whenever the breadcrumb's ROOT is that pipeline, so
 * it stays highlighted while the user is inside one of its submodules.
 *
 * Left of the tabs: Back and Forward (context/navHistory.ts).
 *
 * Under the tabs: the current pipeline's Description, always in sight, and
 * the key values its steps run within.
 */

import { useEffect, useState } from 'react'
import { useScope } from '../context/ScopeContext'
import KeyScopeChip from './KeyScopeChip'
import { describePipeline, setPipelineOpen } from './Pipelines/pipelineActions'

export default function HypothesisTabs() {
  const { breadcrumb, pipelines, jumpToRoot, bumpGraph, goBack, goForward, backTo, forwardTo } = useScope()
  const [error, setError] = useState('')
  const open = (pipelines?.hypotheses ?? []).filter(h => h.open)
  const root = breadcrumb[0]?.pipeline_id ?? null
  const current = open.find(h => h.pipeline_id === root) ?? null

  const [draft, setDraft] = useState('')
  useEffect(() => {
    setDraft(current?.research_question ?? '')
    // Only when the tab changes: the list is read again after every change,
    // which must not overwrite what is being typed.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [current?.pipeline_id])

  const act = (what: Promise<void>) => {
    what.then(() => setError('')).catch(err => setError((err as Error).message))
  }
  const saveDescription = () => {
    if (current && draft !== current.research_question) act(describePipeline(current.pipeline_id, draft))
  }

  if (open.length === 0) return error ? <div style={styles.errorText}>{error}</div> : null
  return (
    <div>
      <div style={styles.root}>
        <button type="button" style={{ ...styles.navBtn, ...(backTo ? null : styles.navOff) }} disabled={!backTo} onClick={goBack}
          data-testid="nav-back" aria-label="Back" title={backTo ? `Back to ${backTo} (Alt+Left)` : 'Back: nowhere yet'}>◂</button>
        <button type="button" style={{ ...styles.navBtn, ...(forwardTo ? null : styles.navOff) }} disabled={!forwardTo} onClick={goForward}
          data-testid="nav-forward" aria-label="Forward" title={forwardTo ? `Forward to ${forwardTo} (Alt+Right)` : 'Forward: nowhere yet'}>▸</button>
        {open.map(h => (
          <div
            key={h.pipeline_id}
            data-testid="pipeline-tab"
            data-label={h.name}
            aria-current={h.pipeline_id === root ? 'page' : undefined}
            style={h.pipeline_id === root ? styles.tabActive : styles.tab}
            title={h.research_question || h.name}
          >
            <span onClick={() => jumpToRoot(h.pipeline_id, h.name)} style={styles.tabLabel}>
              {h.name}
            </span>
            <button
              type="button"
              style={styles.rowBtn}
              title={`Close ${h.name}. Nothing is deleted: it stays in the Pipelines list`}
              aria-label={`Close ${h.name}`}
              onClick={() => act(setPipelineOpen(h.pipeline_id, false, 'strip'))}
            >
              ×
            </button>
          </div>
        ))}
        {error && <span style={styles.errorText}>{error}</span>}
      </div>
      {current && (
        <div style={styles.descriptionRow}>
          <span style={styles.descriptionLabel}>Description</span>
          <input
            style={styles.descriptionInput}
            value={draft}
            aria-label="Description"
            placeholder="What is this pipeline for? (optional)"
            onChange={e => setDraft(e.target.value)}
            onBlur={saveDescription}
            onKeyDown={e => {
              if (e.key === 'Enter') (e.target as HTMLInputElement).blur()
            }}
          />
          <KeyScopeChip
            pipelineId={current.pipeline_id}
            scope={current.key_scope ?? {}}
            choices={pipelines?.key_scope_choices ?? {}}
            onSaved={bumpGraph}
          />
        </div>
      )}
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  descriptionRow: {
    display: 'flex',
    alignItems: 'center',
    gap: 8,
    padding: '5px 12px',
    background: '#101024',
    borderBottom: '1px solid #2a2a4a',
    flexShrink: 0,
  },
  descriptionLabel: {
    fontSize: 10,
    fontWeight: 700,
    color: '#666',
    textTransform: 'uppercase',
    letterSpacing: 0.6,
    whiteSpace: 'nowrap',
    flexShrink: 0,
  },
  descriptionInput: {
    flex: 1,
    minWidth: 0,
    background: 'transparent',
    border: '1px solid transparent',
    borderRadius: 3,
    color: '#ddd',
    fontSize: 12,
    fontFamily: 'inherit',
    padding: '3px 6px',
    outline: 'none',
  },
  root: {
    display: 'flex',
    alignItems: 'center',
    gap: 2,
    padding: '0 12px',
    background: '#15152e',
    borderBottom: '1px solid #2a2a4a',
    flexShrink: 0,
    overflowX: 'auto',
  },
  navBtn: {
    flexShrink: 0,
    background: 'transparent',
    border: 'none',
    color: '#c4b5fd',
    fontSize: 15,
    lineHeight: 1,
    cursor: 'pointer',
    padding: '6px 7px',
  },
  navOff: {
    color: '#444',
    cursor: 'default',
  },
  tab: {
    display: 'flex',
    alignItems: 'center',
    padding: '0 4px 0 14px',
    borderBottom: '2px solid transparent',
    color: '#888',
    fontSize: 13,
    fontWeight: 500,
    whiteSpace: 'nowrap',
  },
  tabActive: {
    display: 'flex',
    alignItems: 'center',
    padding: '0 4px 0 14px',
    borderBottom: '2px solid #7b68ee',
    color: '#fff',
    fontSize: 13,
    fontWeight: 600,
    whiteSpace: 'nowrap',
  },
  tabLabel: {
    padding: '8px 6px 8px 0',
    cursor: 'pointer',
  },
  errorText: {
    fontSize: 11,
    color: '#f87171',
    marginLeft: 8,
  },
  rowBtn: {
    flexShrink: 0,
    background: 'transparent',
    border: 'none',
    color: '#888',
    fontSize: 12,
    lineHeight: 1,
    cursor: 'pointer',
    padding: '4px 2px',
  },
}
