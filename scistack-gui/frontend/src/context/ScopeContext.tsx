/**
 * ScopeContext — which pipeline scope the canvas is showing.
 *
 * Composition is a DAG (one pipeline can be used by many parents), so the
 * breadcrumb is the navigation PATH taken — a list of crumbs — not a unique
 * address (decision G3). The first crumb is the tab: 'main' or any other
 * top-level pipeline, all equal. An EMPTY path is the start screen: every
 * pipeline is closed, or the project is brand new. Which tab to be on when the
 * list changes is pipelinesCore.ts's tabAfter; this file only applies it.
 *
 * Every move goes through `visit`, which remembers the place left for Back and
 * Forward (navHistory.ts). `go` is for changes that are not the user moving: a
 * closed tab, a rename, an undo. Where the canvas should end up (a node, or the
 * view as it was left) travels as `arrival`; PipelineDAG applies it once drawn.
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
import { callBackend, isVSCodeMode, pageUndo, setAskingTab } from '../api'
import { survivingBreadcrumb } from './survivingBreadcrumb'
import { showMessage } from '../components/dialogs'
import { descendInto, jumpPath } from './descendInto'
import { EMPTY_HISTORY, leave, placeName, samePath, step, stillThere, type NavHistory, type Place } from './navHistory'
import { NodeDrafts } from './nodeDrafts'
import { useBackendMessage } from '../hooks/useBackendMessage'
import { setPipelineOpen } from '../components/Pipelines/pipelineActions'
import { renamed, tabAfter, type PipelineListReply, type PipelineRow } from '../components/Pipelines/pipelinesCore'
import { SHOW_PIPELINE_EVENT, type ShowPipelineRequest } from '../components/Pipelines/showPipeline'
import { usePipelineList } from '../components/Pipelines/usePipelineList'
import { forgetRootGraph } from '../sidePanel/rootGraphStore'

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

/** Where the canvas should end up once *scope* is drawn: on *node*, or with the
 *  view as it was left. */
export interface Arrival {
  scope: string
  node: string | null
  viewport: Place['viewport']
}

const rootCrumb = (p: { pipeline_id: string; name: string }): Crumb =>
  ({ use_id: null, pipeline_id: p.pipeline_id, name: p.name, binding: null })

interface ScopeContextValue {
  /** The canvas on screen; '' on the start screen, where nothing that reads it
   *  is mounted (App.tsx). */
  currentScope: string
  /** Every top-level pipeline, or null until the first list has arrived. */
  pipelines: PipelineListReply | null
  /** Why the list could not be read. */
  pipelinesError: string | null
  breadcrumb: Crumb[]
  descend: (crumb: Crumb) => void
  ascendTo: (index: number) => void
  /** Open a pipeline by name; a closed one gets its tab back. */
  jumpTo: (pipeline_id: string, name: string, source?: string) => void
  jumpToRoot: (pipeline_id: string, name: string) => void
  /** Go to the canvas at the end of *path* and select *node* there; a closed
   *  tab is opened. */
  openPath: (path: Crumb[], node: string, source: string) => void
  goBack: () => void
  goForward: () => void
  /** Where they lead, for their titles; '' when there is nowhere to go. */
  backTo: string
  forwardTo: string
  arrival: Arrival | null
  arrived: () => void
  /** PipelineDAG answers what is in view and selected, as a place is left. */
  viewOf: React.MutableRefObject<(() => Pick<Place, 'viewport' | 'node'>) | null>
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
  const [breadcrumb, setBreadcrumb] = useState<Crumb[]>([])
  const [graphVersion, setGraphVersion] = useState(0)

  // The path as of the last step, not the last render: two clicks in one tick
  // must see each other. Read outside the state updater so the report below
  // goes out once, since StrictMode runs updaters twice.
  const pathRef = useRef(breadcrumb)
  pathRef.current = breadcrumb
  // In render, not an effect: children's effects fetch before this one's would run.
  setAskingTab(breadcrumb[0]?.pipeline_id ?? null)
  const go = useCallback((after: Crumb[]) => {
    pathRef.current = after
    setBreadcrumb(after)
  }, [])
  const bumpGraph = useCallback(() => setGraphVersion(v => v + 1), [])

  const [history, setHistoryState] = useState<NavHistory<Crumb>>(EMPTY_HISTORY)
  const historyRef = useRef(history)
  const setHistory = useCallback((h: NavHistory<Crumb>) => {
    historyRef.current = h
    setHistoryState(h)
  }, [])
  const [arrival, setArrival] = useState<Arrival | null>(null)
  const arrived = useCallback(() => setArrival(null), [])
  const viewOf = useRef<(() => Pick<Place, 'viewport' | 'node'>) | null>(null)
  const here = useCallback((): Place<Crumb> => ({
    path: pathRef.current, ...(viewOf.current?.() ?? { viewport: null, node: null }),
  }), [])
  const visit = useCallback((after: Crumb[], node: string | null = null) => {
    if (node === null && samePath(pathRef.current, after)) return
    setHistory(leave(historyRef.current, here()))
    setArrival(node === null ? null : { scope: after[after.length - 1].pipeline_id, node, viewport: null })
    go(after)
  }, [go, here, setHistory])

  // The list of pipelines decides which tab is on screen: on load, and when
  // one was closed, reopened or removed here, in the left panel or by undo.
  const listed = useRef<PipelineRow[] | null>(null)
  const onList = useCallback((reply: PipelineListReply) => {
    const before = listed.current
    listed.current = reply.hypotheses
    const current = pathRef.current[0]?.pipeline_id ?? null
    const next = tabAfter(before, reply, current)
    const row = reply.hypotheses.find(h => h.pipeline_id === next)
    if (next !== current || before === null) {
      const n = reply.hypotheses.filter(h => h.open).length
      console.info(row
        ? `[scope] ${before === null ? 'first canvas' : 'canvas'}: ${row.name} (${n} open)`
        : `[scope] nothing open: start screen${reply.new_project ? ' (new project)' : ''}`)
    }
    if (next !== current) go(row ? [rootCrumb(row)] : [])
    if (renamed(before, reply.hypotheses)) {
      if (row && pathRef.current[0].name !== row.name) go([{ ...pathRef.current[0], name: row.name }, ...pathRef.current.slice(1)])
      bumpGraph()
    }
  }, [go, bumpGraph])
  const { reply: pipelines, error: pipelinesError, reload } = usePipelineList(onList)

  // Nothing on screen: the left panel must not keep describing the last canvas.
  const empty = pipelines !== null && breadcrumb.length === 0
  useEffect(() => {
    if (!empty) return
    if (isVSCodeMode) callBackend('forget_canvas_graph').catch(() => {})
    else forgetRootGraph()
  }, [empty])

  const descend = useCallback((crumb: Crumb) => {
    const before = pathRef.current
    const after = descendInto(before, crumb)
    visit(after)
    callBackend('report_scope_navigation', {
      pipeline_id: crumb.pipeline_id,
      before: before.map(c => c.pipeline_id),
      after: after.map(c => c.pipeline_id),
    }).catch(() => {})
  }, [visit])

  const ascendTo = useCallback((index: number) => visit(pathRef.current.slice(0, index + 1)), [visit])

  // A top-level pipeline's row, its tab opened if it was closed; undefined for
  // a submodule. Read BEFORE moving, so a pipeline made a moment ago is in the
  // list and onList leaves the user there.
  const openTabOf = useCallback(async (pipeline_id: string, source: string) => {
    const find = async () => (await reload()).hypotheses.find(h => h.pipeline_id === pipeline_id)
    const row = await find()
    if (!row || row.open) return row
    await setPipelineOpen(pipeline_id, true, source)
    return find()
  }, [reload])

  // Open a pipeline by name (sidebar list, Pipelines list, "where it is used"
  // link): a submodule opens under the tab the user is in, a top-level one as
  // its own root (descendInto.ts's jumpPath), and a closed one gets its tab
  // back. Which it is, the backend says.
  const jumpTo = useCallback((pipeline_id: string, name: string, source = 'link') => {
    const open = async () => {
      const row = await openTabOf(pipeline_id, source)
      const before = pathRef.current
      const after = row
        ? [rootCrumb(row)]
        : jumpPath(before, { use_id: null, pipeline_id, name, binding: null }, false)
      visit(after)
      console.info('[scope] jump', {
        to: pipeline_id,
        source,
        is_hypothesis: row !== undefined,
        from: before.map(c => c.pipeline_id),
        path: after.map(c => c.pipeline_id),
      })
    }
    open().catch(err => {
      console.warn(`[scope] could not open ${pipeline_id}`, err)
      void showMessage(`Could not open '${name}': ${(err as Error).message}`)
    })
  }, [openTabOf, visit])

  const openPath = useCallback((path: Crumb[], node: string, source: string) => {
    openTabOf(path[0].pipeline_id, source).then(() => {
      console.info(`[scope] ${source}: to ${node} on ${path.map(c => c.name).join(' > ')}`)
      visit(path, node)
    }).catch(err => {
      console.warn(`[scope] could not open ${path[0].pipeline_id}`, err)
      void showMessage(`Could not open '${path[0].name}': ${(err as Error).message}`)
    })
  }, [openTabOf, visit])

  // Only to a place that is still there: a tab since closed, or a submodule
  // since removed, is skipped.
  const move = useCallback((direction: 'back' | 'forward') => {
    if (historyRef.current[direction].length === 0) return
    Promise.all([callBackend('list_pipelines'), reload()]).then(([all, listed]) => {
      const { pipelines, uses } = all as {
        pipelines: { pipeline_id: string; name: string }[]
        uses: { use_id: string; parent_pipeline_id: string; child_pipeline_id: string }[]
      }
      const names = new Map(pipelines.map(p => [p.pipeline_id, p.name]))
      const open = new Set(listed.hypotheses.filter(h => h.open).map(h => h.pipeline_id))
      const before = historyRef.current[direction].length
      const { place, history: after } = step(historyRef.current, direction, here(), p =>
        stillThere(p.path, open, new Set(names.keys()), uses))
      setHistory(after)
      const skipped = before - after[direction].length - (place ? 1 : 0)
      console.info(`[scope] ${direction}: ${place ? placeName(place) : 'nowhere left to go'}${skipped ? ` (${skipped} no longer there)` : ''}`)
      if (!place) return
      const path = place.path.map(c => ({ ...c, name: names.get(c.pipeline_id) ?? c.name }))
      setArrival({ scope: path[path.length - 1].pipeline_id, node: place.node, viewport: place.viewport })
      go(path)
    }).catch(err => console.warn(`[scope] could not go ${direction}`, err))
  }, [reload, here, go, setHistory])
  const goBack = useCallback(() => move('back'), [move])
  const goForward = useCallback(() => move('forward'), [move])

  // Alt+Left / Alt+Right, as in a browser, where they would otherwise leave the
  // page. In a text box they move the cursor (Mac).
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (!e.altKey || e.ctrlKey || e.metaKey || e.shiftKey || (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight')) return
      const at = e.target as HTMLElement | null
      if (at?.closest?.('input, textarea, select, [contenteditable="true"]')) return
      e.preventDefault()
      move(e.key === 'ArrowLeft' ? 'back' : 'forward')
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [move])

  // The Pipelines list: in this page, or in VS Code's left panel by way of the
  // extension.
  const show = useCallback((req: ShowPipelineRequest) => jumpTo(req.pipeline_id, req.name, req.source), [jumpTo])
  useEffect(() => {
    const onShow = (e: Event) => show((e as CustomEvent<ShowPipelineRequest>).detail)
    window.addEventListener(SHOW_PIPELINE_EVENT, onShow)
    return () => window.removeEventListener(SHOW_PIPELINE_EVENT, onShow)
  }, [show])
  useBackendMessage(useCallback(msg => {
    if (msg.method === 'show_pipeline') show(msg.params as unknown as ShowPipelineRequest)
  }, [show]))

  // The tab strip: an open top-level pipeline, so no lookup is needed.
  const jumpToRoot = useCallback((pipeline_id: string, name: string) => {
    visit([rootCrumb({ pipeline_id, name })])
  }, [visit])

  // Keep crumb labels fresh after a pipeline rename.
  const renameInPath = useCallback((pipeline_id: string, name: string) => {
    go(pathRef.current.map(c => (c.pipeline_id === pipeline_id ? { ...c, name } : c)))
  }, [go])

  // Undo or redo can remove the pipeline on screen (extract to a submodule,
  // open it, undo). Leave it for the nearest parent still there.
  useEffect(() => {
    pageUndo.onServerApplied = (entry, direction) => {
      reload().catch(err => console.warn('[scope] could not re-read the pipelines', err))
      callBackend('list_pipelines')
        .then(res => {
          const { pipelines } = res as { pipelines: { pipeline_id: string }[] }
          const known = new Set(pipelines.map(p => p.pipeline_id))
          const prev = pathRef.current
          const next = survivingBreadcrumb(prev, known)
          if (next === prev) return
          console.info('[scope] left a pipeline that no longer exists', {
            direction,
            label: entry.label,
            from: prev.map(c => c.pipeline_id),
            to: next.map(c => c.pipeline_id),
          })
          go(next)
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

  const currentScope = breadcrumb[breadcrumb.length - 1]?.pipeline_id ?? ''

  return (
    <ScopeContext.Provider value={{
      currentScope, pipelines, pipelinesError, breadcrumb, descend, ascendTo, jumpTo, jumpToRoot, renameInPath,
      openPath, goBack, goForward, arrival, arrived, viewOf,
      backTo: placeName(history.back[history.back.length - 1]), forwardTo: placeName(history.forward[history.forward.length - 1]),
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
