/**
 * ScopeContext — which pipeline scope the canvas is showing.
 *
 * Composition is a DAG (one pipeline can be used by many parents), so the
 * breadcrumb is the navigation PATH taken — a list of crumbs — not a unique
 * address (decision G3). The first crumb is the open hypothesis: 'main' or
 * any other, all equally top-level.
 *
 * PipelineDAG re-fetches whenever currentScope or graphVersion changes;
 * scope mutations (create/delete pipeline, place/remove a use, binding
 * edits) call bumpGraph() to trigger a refetch.
 *
 * markNodeDirty/clearNodeDirty/getDirtyPatch guard against that refetch:
 * ANY node's put_layout broadcasts a 'dag_updated' websocket message to
 * every client, which triggers the exact same refetch path as bumpGraph()
 * -- including the client that's mid-edit. Sidebar panels that preview
 * edits live (e.g. FunctionSettingsPanel's where-filter fields, updated on
 * every keystroke but only persisted on blur/Enter) call markNodeDirty()
 * alongside their live canvas update; PipelineDAG's fetch-merge re-applies
 * the pending patch on top of the freshly fetched node so an unrelated
 * refetch -- like the one triggered by dragging a brand new node onto the
 * canvas -- can't silently revert an unsaved draft back to the last-saved
 * value. Kept until a refetch that STARTED after the save landed
 * (nodeDrafts.ts owns that rule): a refetch already in flight when the save
 * landed still carries the old value.
 */

import { createContext, useContext, useState, useCallback, useEffect, useRef } from 'react'
import { callBackend, pageUndo, setAskingTab } from '../api'
import { survivingBreadcrumb } from './survivingBreadcrumb'
import { descendInto, jumpPath } from './descendInto'
import { NodeDrafts } from './nodeDrafts'

export interface BindingSpec {
  key_map?: Record<string, string>
  params?: Record<string, unknown>
  iterate?: Record<string, unknown>
}

export interface Crumb {
  use_id: string | null      // the use edge entered through (null for root/direct jumps)
  pipeline_id: string
  name: string
  binding: BindingSpec | null
}

export const ROOT_CRUMB: Crumb = {
  use_id: null,
  pipeline_id: 'main',
  name: 'main',
  binding: null,
}

/** Compact one-line binding summary: `session→subject, low_hz=30`. */
export function bindingSummary(binding: BindingSpec | null | undefined): string {
  if (!binding) return ''
  const parts: string[] = []
  for (const [k, v] of Object.entries(binding.key_map ?? {})) parts.push(`${k}→${v}`)
  for (const [k, v] of Object.entries(binding.params ?? {})) {
    // A step value that follows a project Parameter (E5) names it.
    const ref = v && typeof v === 'object' && 'parameter' in (v as object)
      ? (v as { parameter: string }).parameter : null
    parts.push(ref ? `${k}=⟨${ref}⟩` : `${k}=${JSON.stringify(v)}`)
  }
  for (const [k, v] of Object.entries(binding.iterate ?? {})) parts.push(`${k}=${JSON.stringify(v)}`)
  return parts.join(', ')
}

interface ScopeContextValue {
  currentScope: string
  breadcrumb: Crumb[]
  descend: (crumb: Crumb) => void
  ascendTo: (index: number) => void
  jumpTo: (pipeline_id: string, name: string) => void
  jumpToRoot: (pipeline_id: string, name: string) => void
  renameInPath: (pipeline_id: string, name: string) => void
  graphVersion: number
  bumpGraph: () => void
  /** An edit to *nodeId*'s data (nodeDrafts.ts); returns its version. */
  markNodeDirty: (nodeId: string, patch: Record<string, unknown>) => number
  /** That version's save landed (or failed). */
  clearNodeDirty: (nodeId: string, version: number) => void
  /** The edit to lay over a snapshot started at *refreshStartedAt*. */
  getDirtyPatch: (nodeId: string, refreshStartedAt: number) => Record<string, unknown> | undefined
}

const ScopeContext = createContext<ScopeContextValue | null>(null)

export function ScopeProvider({ children }: { children: React.ReactNode }) {
  const [breadcrumb, setBreadcrumb] = useState<Crumb[]>([ROOT_CRUMB])
  const [graphVersion, setGraphVersion] = useState(0)

  // The path as of the last step, not the last render: two clicks in one tick
  // must see each other. Read outside the state updater so the report below
  // goes out once, since StrictMode runs updaters twice.
  const pathRef = useRef(breadcrumb)
  pathRef.current = breadcrumb
  // In render, not an effect: children's effects fetch before this one's would run.
  setAskingTab(breadcrumb[0].pipeline_id)

  const descend = useCallback((crumb: Crumb) => {
    const before = pathRef.current
    const after = descendInto(before, crumb)
    pathRef.current = after
    setBreadcrumb(after)
    callBackend('report_scope_navigation', {
      pipeline_id: crumb.pipeline_id,
      before: before.map(c => c.pipeline_id),
      after: after.map(c => c.pipeline_id),
    }).catch(() => {})
  }, [])

  const ascendTo = useCallback((index: number) => {
    setBreadcrumb(prev => prev.slice(0, index + 1))
  }, [])

  // Open a pipeline by name (sidebar list, "where it is used" link): a
  // submodule opens under the hypothesis the user is in, a hypothesis as its
  // own root (descendInto.ts's jumpPath). Which one the target is, the
  // backend says (list_hypotheses); nothing here assumes 'main' is the root.
  const jumpTo = useCallback((pipeline_id: string, name: string) => {
    const go = (isHypothesis: boolean) => {
      const before = pathRef.current
      const after = jumpPath(before, { use_id: null, pipeline_id, name, binding: null }, isHypothesis)
      pathRef.current = after
      setBreadcrumb(after)
      console.info('[scope] jump', {
        to: pipeline_id,
        is_hypothesis: isHypothesis,
        from: before.map(c => c.pipeline_id),
        path: after.map(c => c.pipeline_id),
      })
    }
    callBackend('list_hypotheses')
      .then(res => {
        const { hypotheses } = res as { hypotheses: { pipeline_id: string }[] }
        go(hypotheses.some(h => h.pipeline_id === pipeline_id))
      })
      .catch(err => {
        console.warn('[scope] jump: could not list hypotheses; opening as a submodule', err)
        go(false)
      })
  }, [])

  // Hypothesis navigation: hypotheses are true top-level siblings (see
  // pipeline_store.py's module docstring — 'main' is just the default one),
  // not scopes nested under 'main'. The caller (the tab strip) already knows
  // the target is a hypothesis, so this needs no lookup: the target IS its
  // own root.
  const jumpToRoot = useCallback((pipeline_id: string, name: string) => {
    setBreadcrumb([{ use_id: null, pipeline_id, name, binding: null }])
  }, [])

  // Keep crumb labels fresh after a pipeline rename.
  const renameInPath = useCallback((pipeline_id: string, name: string) => {
    setBreadcrumb(prev => prev.map(c =>
      c.pipeline_id === pipeline_id ? { ...c, name } : c
    ))
  }, [])

  const bumpGraph = useCallback(() => setGraphVersion(v => v + 1), [])

  // Undo or redo can remove the pipeline on screen (extract to a submodule,
  // open it, undo). Leave it for the nearest parent still there.
  useEffect(() => {
    pageUndo.onServerApplied = (entry, direction) => {
      callBackend('list_pipelines')
        .then(res => {
          const { pipelines } = res as { pipelines: { pipeline_id: string }[] }
          const known = new Set(pipelines.map(p => p.pipeline_id))
          setBreadcrumb(prev => {
            const next = survivingBreadcrumb(prev, known, ROOT_CRUMB)
            if (next !== prev) {
              console.info('[scope] left a pipeline that no longer exists', {
                direction,
                label: entry.label,
                from: prev.map(c => c.pipeline_id),
                to: next.map(c => c.pipeline_id),
              })
            }
            return next
          })
        })
        .catch(err => console.warn('[scope] could not re-check the open pipeline', err))
    }
    return () => { pageUndo.onServerApplied = null }
  }, [])

  // A ref, not state: patches land here on every keystroke and must not
  // trigger a re-render of the whole scope tree.
  const draftsRef = useRef(new NodeDrafts())

  const markNodeDirty = useCallback(
    (nodeId: string, patch: Record<string, unknown>) => draftsRef.current.mark(nodeId, patch),
    []
  )

  const clearNodeDirty = useCallback((nodeId: string, version: number) => {
    draftsRef.current.saved(nodeId, version, performance.now())
  }, [])

  const getDirtyPatch = useCallback(
    (nodeId: string, refreshStartedAt: number) => draftsRef.current.patchFor(nodeId, refreshStartedAt),
    []
  )

  const currentScope = breadcrumb[breadcrumb.length - 1].pipeline_id

  return (
    <ScopeContext.Provider value={{
      currentScope, breadcrumb, descend, ascendTo, jumpTo, jumpToRoot, renameInPath,
      graphVersion, bumpGraph, markNodeDirty, clearNodeDirty, getDirtyPatch,
    }}>
      {children}
    </ScopeContext.Provider>
  )
}

export function useScope() {
  const ctx = useContext(ScopeContext)
  if (!ctx) throw new Error('useScope must be used within ScopeProvider')
  return ctx
}
