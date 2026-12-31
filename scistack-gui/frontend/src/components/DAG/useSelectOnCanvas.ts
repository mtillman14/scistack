/**
 * Select one node of the open canvas from somewhere other than a click on it
 * (the step view's arrows, "Show origin", Back): selected, its settings in the
 * right panel, and in the middle unless the view is already set.
 */

import { useCallback } from 'react'
import { useReactFlow, type Node } from '@xyflow/react'
import { useSelectedNode } from '../../context/SelectedNodeContext'
import { useSidebarSelection } from '../../context/SidebarSelectionContext'

/** The canvas node of *ref*, a node id with or without the canvas it is placed on. */
export const isNode = (n: Node, ref: string) => n.id === ref || n.id.startsWith(`${ref}::`)

export function useSelectOnCanvas(): (target: Node, centre?: boolean) => void {
  const { fitView, setNodes } = useReactFlow()
  const { setSelectedNode } = useSelectedNode()
  const { setSelectedItem } = useSidebarSelection()
  return useCallback((target: Node, centre = true) => {
    setNodes(prev => prev.map(n => (Boolean(n.selected) === (n.id === target.id) ? n : { ...n, selected: n.id === target.id })))
    setSelectedNode(target)
    setSelectedItem(null)
    if (centre) void fitView({ nodes: [{ id: target.id }], duration: 250, maxZoom: 1 })
  }, [setNodes, setSelectedNode, setSelectedItem, fitView])
}
