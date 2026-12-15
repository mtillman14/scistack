/**
 * VariablePickPopup: choose ONE variable on the pipeline graph.
 *
 * The Derived keys window's "From column names" tab asks "the column names
 * of which variable?". It is the first step of `GroupingDagPopup` (click a
 * Variable node; one that cannot be chosen says why) and nothing else: no
 * columns, no variant, because a column-name key belongs to the NAMES and
 * applies to every variable that has them.
 *
 * Built on the shared shell (`DagPicker.tsx`); read-only, like every picker.
 */
import { useMemo } from 'react'
import { Handle, Position } from '@xyflow/react'

import { INERT_VARIANT_SELECTION } from '../../context/VariantSelectionContext'
import { PickerDialog, pickerStyles as styles, usePipelineCanvas } from './DagPicker'
import { variantNodeTypes } from './GroupingDagPopup'

function PickableVariableNode({ data }: { data: { label?: string; hint?: string; refusal?: string; onPick?: () => void } }) {
  const ready = Boolean(data.onPick)
  return (
    <div
      data-testid="variable-pick-node"
      data-variable={data.label ?? ''}
      data-ready={ready ? '1' : '0'}
      style={{ ...styles.pickNode, ...(ready ? styles.pickNodeReady : styles.pickNodeRefused) }}
      onClick={data.onPick}
      title={ready ? `Use ${data.label}` : data.refusal}
    >
      <Handle type="target" position={Position.Left} />
      <div style={styles.pickNodeLabel}>{data.label ?? 'variable'}</div>
      <div style={styles.pickNodeHint}>{ready ? data.hint : data.refusal}</div>
      <Handle type="source" position={Position.Right} />
    </div>
  )
}

const nodeTypes = { ...variantNodeTypes, variableNode: PickableVariableNode }

interface Props {
  title: string
  subtitle: string
  /** The variables that can be chosen, each with the line under its name. */
  eligible: Record<string, string>
  /** What a variable that cannot be chosen says. */
  refusal: string
  onPick: (variable: string) => void
  onCancel: () => void
}

export default function VariablePickPopup({ title, subtitle, eligible, refusal, onPick, onCancel }: Props) {
  const { nodes, edges, loading, error, path, ascendTo, roots, openRoot } = usePipelineCanvas()
  const decorated = useMemo(
    () => nodes.map(node => {
      if (node.type !== 'variableNode') return node
      const label = (node.data as { label?: string }).label ?? ''
      const hint = eligible[label]
      return {
        ...node,
        data: {
          ...node.data,
          hint,
          refusal,
          onPick: hint === undefined ? undefined : () => {
            console.info('[derived keys] variable picked on the graph', label)
            onPick(label)
          },
        },
      }
    }),
    [nodes, eligible, refusal, onPick],
  )
  return (
    <PickerDialog
      title={title}
      subtitle={subtitle}
      nodes={decorated}
      edges={edges}
      nodeTypes={nodeTypes}
      loading={loading}
      error={error}
      // Nothing to select on the canvas, but the provider must be there or
      // the function nodes mount their pipeline bodies (see PickerDialog).
      selection={INERT_VARIANT_SELECTION}
      path={path}
      onAscend={ascendTo}
      roots={roots}
      onRoot={openRoot}
      footer={null}
      onCancel={onCancel}
    />
  )
}
