/**
 * Sidebar — right-panel, no tab bar. Shows the Edit palette by default;
 * as soon as a node with a panel (nodeSelection.SIDEBAR_NODE_TYPES) is
 * selected, the palette is replaced by that node's settings panel, and
 * reverts automatically on deselect. There's nothing left to click to
 * switch views — Hypothesis (statement + Research Question) and the old
 * Runs/Project tabs have all moved out (Research Question lives in
 * HypothesisTabs above the canvas; Runs is RunsDock docked on the canvas;
 * Project is the header's Paths popup) — so a manual tab bar had nothing
 * left to arbitrate between.
 *
 * When a function node is selected, the settings panel shows a read-only
 * list of all pipeline variants — the Cartesian product of every constant
 * node's values on the canvas.
 */

import { useMemo } from 'react'
import { useStore } from '@xyflow/react'
import EditTab from './EditTab'
import FunctionSettingsPanel from './FunctionSettingsPanel'
import FunctionCodeSection from './FunctionCodeSection'
import GlueSettingsPanel from './GlueSettingsPanel'
import type { SchemaSelection, RunOptions, WhereFilter, ColumnSelectionMap, UnusedIntentMap } from './FunctionSettingsPanel'
import ParameterSettingsPanel from './ParameterSettingsPanel'
import VariableSettingsPanel from './VariableSettingsPanel'
import PathInputSettingsPanel from './PathInputSettingsPanel'
import MergeSettingsPanel from './MergeSettingsPanel'
import PortSettingsPanel from './PortSettingsPanel'
import type { MergeNodeData } from '../DAG/MergeNode'
import PipelineSettingsPanel from './PipelineSettingsPanel'
import EndpointPanel from './EndpointPanel'
import type { PipelineNodeData } from '../DAG/PipelineNode'
import type { PathInputNodeData } from '../DAG/PathInputNode'
import { useSelectedNode } from '../../context/SelectedNodeContext'
import { opensSidebarPanel } from '../DAG/nodeSelection'
import type { Node } from '@xyflow/react'
import type { FigureOutput } from './outputName'
import type { ParameterValue } from '../DAG/ParameterNode'

interface FnNodeData {
  label: string
  endpoint_kind?: 'plot' | 'stat'
  schemaSelection?: SchemaSelection | null
  schemaLevel?: string[] | null
  whereFilters?: WhereFilter[]
  runOptions?: RunOptions
  // param_name -> wired variable type. Also the Inputs section's row list:
  // only a VARIABLE-bound parameter can have columns picked for it.
  input_params?: Record<string, string>
  columnSelections?: ColumnSelectionMap
  colNameInputs?: string[]
  // Parameters that receive an output path (PathOutput): {param: template}.
  pathOutputs?: Record<string, string>
  pathOutputNames?: Record<string, string>
  pathOutputFormats?: Record<string, string[]>
  // A plot_ node's Output section, resolved by the backend.
  figure_output?: FigureOutput
  unusedIntent?: UnusedIntentMap
  unreflectedRunOptions?: Record<string, { stated: unknown; recorded: unknown }>
  // Output types, in handle order (FunctionNode draws them from this).
  output_types?: string[]
  // Python output ports declared on the node; MATLAB marker; 3a note.
  outputPorts?: string[]
  language?: string
  outputOrderNote?: string
}

interface ParameterNodeData {
  label: string
  values: ParameterValue[]
  problem?: string | null
  missing?: string[]
  source_kind?: 'constant' | 'sweep'
}

function isFunctionNode(node: Node | null): node is Node & { data: FnNodeData } {
  return node?.type === 'functionNode'
}

interface GlueNodeData {
  label: string
  input_params?: Record<string, string>
}

function isGlueNode(node: Node | null): node is Node & { data: GlueNodeData } {
  return node?.type === 'glueNode'
}

function isParameterNode(node: Node | null): node is Node & { data: ParameterNodeData } {
  return node?.type === 'parameterNode'
}

function isVariableNode(node: Node | null): node is Node & { data: { label: string } } {
  return node?.type === 'variableNode'
}

function isPathInputNode(node: Node | null): node is Node & { data: PathInputNodeData } {
  return node?.type === 'pathInputNode'
}

function isMergeNode(node: Node | null): node is Node & { data: MergeNodeData } {
  return node?.type === 'mergeNode'
}

/** A submodule input node: its default (output nodes have no panel). */
function isInputPortNode(
  node: Node | null,
): node is Node & { data: { label: string; port_default?: { value: unknown }; default_in_use?: boolean } } {
  return node?.type === 'inputPortNode'
}

function isPipelineNode(node: Node | null): node is Node & { data: PipelineNodeData } {
  return node?.type === 'pipelineNode'
}

/** Compute the Cartesian product of value arrays. */
function cartesian(arrays: string[][]): string[][] {
  if (arrays.length === 0) return []
  return arrays.reduce<string[][]>(
    (acc, arr) => acc.flatMap(row => arr.map(v => [...row, v])),
    [[]]
  )
}

// The panels that edit a DECLARATION (a path input, a parameter, a function's
// code) keep what is being typed in local state, and are keyed by its NAME:
// selecting another one starts afresh, while a node the server re-keys
// (DAG/followSelection.ts) keeps the half-typed text. Keyed by node id, a path
// typed just after dropping a path input was thrown away when the first graph
// build gave the node its permanent id (CI and a slowed browser, 2026-12-16).
export default function Sidebar() {
  const { selectedNode } = useSelectedNode()

  // Subscribe directly to the React Flow store so we re-render when node/edge data changes.
  const nodes = useStore(s => s.nodes)
  const edges = useStore(s => s.edges)

  // The node kinds with a panel are owned by nodeSelection.SIDEBAR_NODE_TYPES.
  const hasNodeSelection = opensSidebarPanel(selectedNode?.type)

  // Compute variant combinations from constant nodes and multi-wired variable inputs
  // connected to the selected function node.
  // Re-derived whenever nodes or edges change (value edits, new connections, etc.).
  const { constantNames, inputTypeNames, variants } = useMemo(() => {
    const empty = { constantNames: [] as string[], inputTypeNames: [] as string[], variants: [] as Record<string, string>[] }
    if (!isFunctionNode(selectedNode)) return empty

    // BFS upstream: walk edges in reverse to find all ancestor node IDs.
    const visited = new Set<string>()
    const queue = [selectedNode.id]
    while (queue.length > 0) {
      const current = queue.shift()!
      for (const e of edges) {
        if (e.target === current && !visited.has(e.source)) {
          visited.add(e.source)
          queue.push(e.source)
        }
      }
    }

    // Constant variant axes
    const constantNodes = nodes.filter(
      n => n.type === 'parameterNode' && visited.has(n.id)
    ) as Array<Node & { data: ParameterNodeData }>

    const cNames = constantNodes.map(n => n.data.label)
    const cValueLists = constantNodes.map(n =>
      (n.data.values ?? []).filter((v: ParameterValue) => v.checked).map((v: ParameterValue) => v.value)
    )

    // Multi-variable input axes: find in__ handles with >1 variable source
    const inputHandleTypes: Record<string, string[]> = {}
    for (const e of edges) {
      if (e.target !== selectedNode.id) continue
      const th = e.targetHandle ?? ''
      if (!th.startsWith('in__')) continue
      const sourceNode = nodes.find(n => n.id === e.source)
      if (!sourceNode || sourceNode.type !== 'variableNode') continue
      const param = th.replace('in__', '')
      const label = (sourceNode.data as { label: string }).label
      if (!inputHandleTypes[param]) inputHandleTypes[param] = []
      if (!inputHandleTypes[param].includes(label)) {
        inputHandleTypes[param].push(label)
      }
    }

    // Only include params with >1 type as variant axes
    const itNames: string[] = []
    const itValueLists: string[][] = []
    for (const [param, types] of Object.entries(inputHandleTypes)) {
      if (types.length > 1) {
        itNames.push(param)
        itValueLists.push(types)
      }
    }

    const allNames = [...cNames, ...itNames]
    const allValueLists = [...cValueLists, ...itValueLists]

    if (allNames.length === 0) return empty
    if (allValueLists.some(vals => vals.length === 0)) {
      return { constantNames: cNames, inputTypeNames: itNames, variants: [] }
    }

    const combos = cartesian(allValueLists)
    const variantRows = combos.map(combo =>
      Object.fromEntries(allNames.map((name, i) => [name, combo[i]]))
    )

    return { constantNames: cNames, inputTypeNames: itNames, variants: variantRows }
  }, [nodes, edges, selectedNode])

  return (
    <div style={styles.root}>
      <div style={styles.content}>
        {!hasNodeSelection && <EditTab />}
        {isFunctionNode(selectedNode) && (
          <FunctionSettingsPanel
            id={selectedNode.id}
            label={(selectedNode.data as FnNodeData).label}
            endpointKind={(selectedNode.data as FnNodeData).endpoint_kind}
            // An endpoint's preview sits under the shared header.
            belowHeader={(selectedNode.data as FnNodeData).endpoint_kind ? (
              <EndpointPanel
                fnName={(selectedNode.data as FnNodeData).label}
                kind={(selectedNode.data as FnNodeData).endpoint_kind!}
              />
            ) : undefined}
            variants={variants}
            constantNames={constantNames}
            inputTypeNames={inputTypeNames}
            schemaSelection={(selectedNode.data as FnNodeData).schemaSelection ?? null}
            schemaLevel={(selectedNode.data as FnNodeData).schemaLevel ?? null}
            whereFilters={(selectedNode.data as FnNodeData).whereFilters ?? []}
            // Unset options are the backend's defaults (useRunOptionDefaults,
            // from scidb.for_each) — never restated here.
            runOptions={(selectedNode.data as FnNodeData).runOptions}
            inputParams={(selectedNode.data as FnNodeData).input_params ?? {}}
            columnSelections={(selectedNode.data as FnNodeData).columnSelections ?? {}}
            outputTypes={(selectedNode.data as FnNodeData).output_types ?? []}
            outputPorts={(selectedNode.data as FnNodeData).outputPorts}
            isMatlab={(selectedNode.data as FnNodeData).language === 'matlab'}
            outputOrderNote={(selectedNode.data as FnNodeData).outputOrderNote}
            colNameInputs={(selectedNode.data as FnNodeData).colNameInputs ?? []}
            pathOutputs={(selectedNode.data as FnNodeData).pathOutputs ?? {}}
            figureOutput={(selectedNode.data as FnNodeData).figure_output}
            pathOutputNames={(selectedNode.data as FnNodeData).pathOutputNames ?? {}}
            pathOutputFormats={(selectedNode.data as FnNodeData).pathOutputFormats ?? {}}
            unusedIntent={(selectedNode.data as FnNodeData).unusedIntent}
            unreflectedRunOptions={(selectedNode.data as FnNodeData).unreflectedRunOptions}
          />
        )}
        {isFunctionNode(selectedNode) && (
          // Remount per function: it seeds a draft buffer from the file.
          <FunctionCodeSection
            key={`function:${(selectedNode.data as FnNodeData).label}`}
            label={(selectedNode.data as FnNodeData).label}
          />
        )}
        {isGlueNode(selectedNode) && (
          <GlueSettingsPanel
            // Remount per glue step: the panel seeds a draft buffer from the
            // file, so reusing the instance would carry one step's
            // half-typed body onto another.
            key={`glue:${(selectedNode.data as GlueNodeData).label}`}
            label={(selectedNode.data as GlueNodeData).label}
            wiredType={
              Object.values((selectedNode.data as GlueNodeData).input_params ?? {})
                .find(t => !!t)
            }
          />
        )}
        {isParameterNode(selectedNode) && (
          <ParameterSettingsPanel
            // Remount per parameter: the panel seeds local draft state from
            // props, so reusing the instance across a selection change would
            // carry one parameter's half-typed edit onto another.
            key={`parameter:${(selectedNode.data as ParameterNodeData).label}`}
            id={selectedNode.id}
            label={(selectedNode.data as ParameterNodeData).label}
            values={(selectedNode.data as ParameterNodeData).values}
            problem={(selectedNode.data as ParameterNodeData).problem}
            missing={(selectedNode.data as ParameterNodeData).missing}
          />
        )}
        {isVariableNode(selectedNode) && (
          <VariableSettingsPanel
            label={(selectedNode.data as { label: string }).label}
          />
        )}
        {isPathInputNode(selectedNode) && (
          <PathInputSettingsPanel
            key={`pathInput:${(selectedNode.data as PathInputNodeData).label}`}
            id={selectedNode.id}
            label={(selectedNode.data as PathInputNodeData).label}
            template={(selectedNode.data as PathInputNodeData).template}
            root_folder={(selectedNode.data as PathInputNodeData).root_folder}
            alternate_templates={(selectedNode.data as PathInputNodeData).alternate_templates ?? []}
            aliases={(selectedNode.data as PathInputNodeData).aliases ?? {}}
            key_regex={(selectedNode.data as PathInputNodeData).key_regex ?? {}}
          />
        )}
        {isMergeNode(selectedNode) && (
          <MergeSettingsPanel
            key={selectedNode.id}
            id={selectedNode.id}
            label={(selectedNode.data as MergeNodeData).label}
            how={(selectedNode.data as MergeNodeData).how ?? 'exact'}
            hows={(selectedNode.data as MergeNodeData).hows ?? []}
            constituents={(selectedNode.data as MergeNodeData).constituents ?? []}
            recordedHow={(selectedNode.data as MergeNodeData).recorded_how}
            conflict={!!(selectedNode.data as MergeNodeData).conflict}
            inputs={(selectedNode.data as MergeNodeData).inputs}
          />
        )}
        {isInputPortNode(selectedNode) && (
          <PortSettingsPanel
            key={selectedNode.id}
            id={selectedNode.id}
            label={selectedNode.data.label}
            portDefault={selectedNode.data.port_default}
            defaultInUse={selectedNode.data.default_in_use}
          />
        )}
        {isPipelineNode(selectedNode) && (
          <PipelineSettingsPanel
            useId={selectedNode.id}
            data={selectedNode.data as PipelineNodeData}
          />
        )}
      </div>
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    height: '100%',
    overflow: 'hidden',
  },
  content: {
    flex: 1,
    overflowY: 'auto',
    padding: '8px 0',
  },
}
