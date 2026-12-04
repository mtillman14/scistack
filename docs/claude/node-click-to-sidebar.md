# Node click → right-sidebar settings panel

*Written 2026-12-04, after a bug where clicking a Merge node opened nothing.
If the code disagrees, **the code wins**: fix this doc.*

## The path a click takes

1. **`PipelineDAG.tsx` `onNodeClick`** asks `opensSidebarPanel(node.type)`.
   - Yes: `setSelectedNode(node)` (in `context/SelectedNodeContext.tsx`) and
     clear the left panel's `sidebarSelectedItem`.
   - No: `setSelectedNode(null)`, plus a `console.debug` line tagged
     `[sidebar]` naming the node kind. If a click "does nothing", look for
     that line in the webview devtools console first.
2. **`Sidebar.tsx`** reads `selectedNode` from that context.
   - `hasNodeSelection = opensSidebarPanel(selectedNode?.type)`. When it is
     false, the palette (`EditTab`) shows.
   - One render branch per kind, each behind a type guard
     (`isMergeNode` → `MergeSettingsPanel`, and so on).
3. A `useEffect` in `PipelineDAG` keeps `selectedNode` in step with canvas
   refreshes: it swaps in the fresh node object, or clears the selection when
   the node is gone. A separate concern, the selection *highlight*, survives
   refreshes through `nodeSelection.carrySelection`.
4. Clicking the pane, or the panel header's close button
   (`PanelHeader.tsx`), clears the selection.

## Who owns what

| Concept | Owner | Consumers |
|---|---|---|
| Which node kinds have a sidebar panel | `DAG/nodeSelection.ts` `SIDEBAR_NODE_TYPES` / `opensSidebarPanel` | `PipelineDAG.onNodeClick`, `Sidebar.hasNodeSelection` |
| The selected node | `context/SelectedNodeContext.tsx` | `Sidebar`, `PipelineDAG`, `PanelHeader` |
| Which panel renders for a kind | `Sidebar.tsx` type guards + render branches | — |

Port nodes (`inputPortNode`, `outputPortNode`) have no panel on purpose.

## Adding a node kind with a panel

1. Write the panel and add a type guard (`node?.type === 'xNode'`) and render
   branch in `Sidebar.tsx`.
2. Add `'xNode'` to `SIDEBAR_NODE_TYPES`.

If you skip step 2, `nodeSelection.test.ts` fails: it reads the type guards
out of `Sidebar.tsx` and requires them to equal `SIDEBAR_NODE_TYPES`.

## History

Before 2026-12-04, `onNodeClick` and `Sidebar.hasNodeSelection` each kept
their own hand-written list. The Merge node commit (`64d82e7c`) added the
panel and its render branch but updated neither list, so a click on a Merge
node cleared the selection and the panel never showed.
