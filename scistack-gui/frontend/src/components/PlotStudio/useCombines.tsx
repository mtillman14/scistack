// PlotStudio state, part 3 of 8: Data > Layers and Structure > Combine (the
// edits themselves live in layers.ts and combine.ts).
import { useState, useCallback, useEffect, useMemo } from 'react'
import { callBackend } from '../../api'
import { addCombine, type LevelGroup, renameCombine, switchSlot, removeCombine } from './combine'
import { KIND_LABELS, type AddLayerKind, type LayerKindInfo, type Spec } from './plotStudioTypes'
import type { Layer } from '../../generated/api-types'
import {
  X_SLOT,
  addAxisLine,
  addLayer,
  BLANK_LAYER_NAME,
  blankLayer,
  emptyLayer,
  fillSlot,
  isAxisLine,
  isFilled,
  newLayer,
  layersOf,
  leadLayer,
  removeLayer,
  renameLayer,
  setLayerKind,
  setSlotVariable,
  setSlotVariant,
  valueSlotName,
} from './layers'
import { describeSelection, asSelection } from './locationSelection'
import { orderGroups, placeGroupLayer } from './groups'
import type { StudioCoreState } from './useStudioCore'
import type { StepByStepState } from './useStepByStep'

/** PlotStudio: Structure > Combine (the edits themselves live in combine.ts). Moved verbatim out of usePlotStudio (grug
 *  plotstudio_split); called in order by usePlotStudio. */
/** The candidates key of a NEW axis line (no layer has this name: a layer
 *  name is never empty-bracketed). */
const AXIS_KEY = '[axis line]'

export function useCombines(s: StudioCoreState & StepByStepState) {
  const {
    variable,
    describe,
    spec,
    setSpec,
    capabilities,
    factors,
    factorDepths,
    grouping,
    setAddingVariant,
    setSelectedLayer,
    capsSpecRef,
    specKey,
    csvPath,
    sourceParams,
  } = s

  // --- combines (Structure > Combine; the edits live in `combine.ts`) ------
  //
  // Which combine row is expanded. ONE at a time, held here rather than in
  // each row: a row's own state was lost whenever it remounted, which is how
  // an edited combine kept springing back open. A new combine opens; every
  // other row shows its one-line summary.
  const [openCombine, setOpenCombine] = useState<number | null>(null)

  const addLevelGroup = useCallback((source: string, levels: (string | number)[]) => {
    setSpec(prev => {
      if (!prev) return prev
      const taken = factors.map(f => f.name)
      const next = addCombine(prev, source, levels, taken)
      setOpenCombine((next.level_groups ?? []).length - 1)
      console.debug('[combine] add', source, '->', (next.level_groups ?? [])[(next.level_groups ?? []).length - 1]?.name)
      return next
    })
  }, [factors])

  /** Mapping / catch-all edits. The name has its own edit, `renameLevelGroup`,
   *  because the slot (role, grouping position, colour) is keyed by it. */
  const editLevelGroup = useCallback((index: number, patch: Partial<LevelGroup>) => {
    setSpec(prev => {
      if (!prev) return prev
      const groups = [...(prev.level_groups ?? [])]
      if (!groups[index]) return prev
      groups[index] = { ...groups[index], ...patch }
      return { ...prev, level_groups: groups }
    })
  }, [])

  const renameLevelGroup = useCallback((index: number, name: string) => {
    setSpec(prev => (prev ? renameCombine(prev, index, name) : prev))
  }, [])

  /** The slot dropdown in Grouping / Factors: hand `source`'s slot to `choice`. */
  const switchCombineSlot = useCallback((source: string, choice: string) => {
    console.debug('[combine] slot', source, '->', choice)
    setSpec(prev => (prev ? switchSlot(prev, source, choice) : prev))
  }, [])

  const removeLevelGroup = useCallback((index: number) => {
    setOpenCombine(open => (open === index ? null : open !== null && open > index ? open - 1 : open))
    setSpec(prev => (prev ? removeCombine(prev, index) : prev))
  }, [])

  // --- layers (Data > Layers; the edits live in `layers.ts`) ----------------
  //
  // A row is a drawn layer, in spec order (axis lines are the Figure group's).
  // The ROW INDEX is only the list position; every edit goes by layer NAME,
  // which is unique in the spec (`uniqueLayerName`).
  const drawn = useMemo(() => layersOf(spec).filter(l => !isAxisLine(l)), [spec?.layers])

  /** The type held by the type-less "+ Add layer" picker (no type list yet:
   *  `addLayerFromPicker`); never set since "+ Add layer…" adds at once. */
  const [addingKind, setAddingKind] = useState<AddLayerKind | null>(null)
  /** "+ Add layer…": the layer is added AT ONCE, selected, every input empty
   *  (user, 2026-12-10). Its settings show in the Layer pane with their
   *  defaults, and each input is a "+ Variable Variant" button that opens
   *  the canvas picker. It is not part of the figure until its value is
   *  chosen (`scistackplot.model.slots.is_filled`). Before, choosing a type
   *  opened the picker and nothing existed until Apply. */
  const startAddLayer = useCallback((entry: AddLayerKind) => {
    console.info('[layers] add: type', entry.kind, entry.available ? '' : `(refused: ${entry.reason})`)
    if (!entry.available || !spec) return
    const layer = emptyLayer(spec, entry.kind as NonNullable<Layer['kind']>, KIND_LABELS[entry.kind] ?? entry.kind)
    console.info('[layers] added empty', layer.name, 'inputs', entry.slots)
    setSpec(prev => (prev ? addLayer(prev, layer) : prev))
    setSelectedLayer(layer.name)
  }, [spec, setSelectedLayer])

  /** "+ Add layer" (levels-first plan, Stage 2): a BLANK layer, added at
   *  once and selected. It has no plot type: its variable brings one
   *  (`fillLayerInput`), and the type can be changed afterwards. */
  const addBlankLayer = useCallback(() => {
    if (!spec) return
    const layer = blankLayer(spec)
    console.info('[layers] added blank', layer.name)
    setSpec(prev => (prev ? addLayer(prev, layer) : prev))
    setSelectedLayer(layer.name)
  }, [spec, setSelectedLayer])

  /** An input chosen on the canvas (the Layer pane's input buttons): the
   *  variable and its variant. The plot's FIRST variable also brings its
   *  default figure (roles, grouping, colour: `plot_describe` →
   *  `roles.default_spec`, the one owner of what a variable opens on); the
   *  layer keeps its type and whatever was set on it while it was empty. */
  const fillLayerInput = useCallback(
    (layerName: string, slot: string, variable: string, variant: Record<string, string>) => {
      const layer = layersOf(spec).find(l => l.name === layerName)
      if (!spec || !layer) return
      // A blank layer has no type yet: the backend names one for its variable.
      const blank = !layer.kind
      const typeLabel = blank ? BLANK_LAYER_NAME : KIND_LABELS[layer.kind!] ?? layer.kind!
      if (blank) {
        const first = !leadLayer(spec)
        console.info('[layers] input', layerName, slot, '=', variable, '(a blank layer: asking its plot type)',
          first ? '(the plot\'s first variable: with its default figure)' : '')
        const position = layersOf(spec).findIndex(l => l.name === layerName)
        Promise.all([
          callBackend('plot_layer_label', { spec, variable, variant }),
          first ? callBackend('plot_describe', { variable, ...sourceParams }) : Promise.resolve(null),
        ])
          .then(([labelled, described]) => {
            const { label = '', kind, slots = [slot] } = labelled as { label?: string; kind?: string; slots?: string[] }
            const opened = (described as { spec?: Spec } | null)?.spec
            const target = slots.includes('y') ? 'y' : slots.includes('value') ? 'value' : slots[0] ?? slot
            console.info('[layers] blank layer', layerName, 'is a', kind, 'of', variable, 'in slot', target)
            const edit = (prev: Spec): Spec => {
              // The plot's first variable brings its default figure (levels,
              // roles, colour); the layers and the plot's own name and look stay.
              const base: Spec = opened
                ? { ...opened, ...(prev.name ? { name: prev.name } : {}), ...(prev.style ? { style: prev.style } : {}), layers: prev.layers }
                : prev
              const typed = kind ? setLayerKind(base, layerName, kind as NonNullable<Layer['kind']>, slots) : base
              return fillSlot(typed, layerName, target, variable, variant, BLANK_LAYER_NAME, label)
            }
            setSpec(prev => (prev ? edit(prev) : prev))
            const named = layersOf(edit(spec))[position]?.name
            if (named && named !== layerName) setSelectedLayer(current => (current === layerName ? named : current))
          })
          .catch(err => console.error('[layers] could not fill the blank layer', layerName, 'with', variable, err))
        return
      }
      const filling = !isFilled(layer) && isFilled({ ...layer, slots: { ...layer.slots, [slot]: { variable } } })
      console.info('[layers] input', layerName, slot, '=', variable, Object.keys(variant).length ? variant : '(default variant)',
        filling ? '(its first variable)' : '')
      const fill = (prev: Spec, label = '') => fillSlot(prev, layerName, slot, variable, variant, typeLabel, label)
      // Its first variable renames the layer: the selection follows the
      // name, or the Layer pane would fall back to another layer.
      const position = layersOf(spec).findIndex(l => l.name === layerName)
      const follow = (label = '') => {
        const named = layersOf(fill(spec, label))[position]?.name
        if (named && named !== layerName) {
          console.info('[layers] renamed', layerName, '->', named)
          setSelectedLayer(current => (current === layerName ? named : current))
        }
      }
      if (filling && !leadLayer(spec)) {
        console.info('[layers] first variable of the plot:', variable, 'brings its default figure')
        callBackend('plot_describe', { variable, ...sourceParams })
          .then(raw => {
            const opened = (raw as { spec?: Spec }).spec
            const first = opened?.layers?.[0]
            setSpec(prev => {
              if (!prev) return prev
              if (!opened || !first) return fill(prev)
              // The default layer's settings under this layer's own, as its
              // type draws them (a type change re-keys the slots the same way).
              const typed = first.kind === layer.kind
                ? first
                : setLayerKind({ layers: [first] } as Spec, first.name, layer.kind!, [slot]).layers![0]
              const merged = layersOf(prev).map(l => (l.name === layerName ? { ...typed, ...l } : l))
              return fill({
                ...opened,
                ...(prev.name ? { name: prev.name } : {}),
                ...(prev.style ? { style: prev.style } : {}),
                layers: merged,
              })
            })
            follow()
          })
          .catch(err => {
            console.error('[layers] could not open', variable, err)
            setSpec(prev => (prev ? fill(prev) : prev))
            follow()
          })
        return
      }
      const drawsIt = layersOf(spec).some(l => Object.values(l.slots ?? {}).some(s => s.variable === variable))
      if (!filling || !drawsIt) {
        setSpec(prev => (prev ? fill(prev) : prev))
        follow()
        return
      }
      // Another layer of the same variable: named by what differs
      // ("FilteredEMG · low_hz=50"), the words from the backend.
      callBackend('plot_layer_label', { spec, variable, variant })
        .then(raw => (raw as { label?: string }).label ?? '')
        .catch(err => {
          console.warn('[layers] no label for', variable, err)
          return ''
        })
        .then(label => {
          setSpec(prev => (prev ? fill(prev, label) : prev))
          follow(label)
        })
    },
    [spec, sourceParams, setSelectedLayer]
  )
  /** An axis line (an "Event / axis lines" choice): one variable, no variant. */
  const addAxisLineLayer = useCallback((variable: string) => {
    console.info('[layers] add: axis line', variable)
    setSpec(prev => (prev ? addAxisLine(prev, variable) : prev))
  }, [])

  /** Commit what "+ Add layer" picked: a variable and, optionally, its
   *  variant. A layer joins the lead's stack group, so it takes the lead's
   *  kind (an x–y lead also lends its x: another y against the same x). On
   *  an empty plot the first layer is the variable's DEFAULT figure, from
   *  the backend (`plot_describe` → `roles.default_spec`, the one owner of
   *  what a variable opens on). */
  const addLayerFromPicker = useCallback(
    (next: { selection: Record<string, unknown>; name: string; variable?: string }) => {
      setAddingVariant(false)
      const chosen = addingKind
      setAddingKind(null)
      const variable = next.variable
      if (!variable) return
      const variant = next.selection as Record<string, string>
      const lead = leadLayer(spec)
      if (!lead) {
        console.info('[layers] first layer:', variable, 'from its default figure')
        callBackend('plot_describe', { variable, ...sourceParams })
          .then(raw => {
            const opened = (raw as { spec?: Spec }).spec
            const first = opened?.layers?.[0]
            if (!opened || !first) return
            const slot = valueSlotName(first)
            let layer: Layer = slot && Object.keys(variant).length
              ? { ...first, slots: { ...first.slots, [slot]: { variable, variant } } }
              : first
            // The type chosen first wins over the variable's default one
            // (its slots re-keyed as a type change re-keys them).
            if (chosen && chosen.kind !== first.kind) {
              console.info('[layers] first layer drawn as', chosen.kind, 'not', first.kind)
              layer = setLayerKind({ layers: [layer] } as Spec, layer.name, chosen.kind as NonNullable<Layer['kind']>, chosen.slots).layers![0]
            }
            // The variable's default figure (roles, groups, colour) with the
            // empty plot's own name and look kept.
            setSpec(prev => ({
              ...opened,
              ...(prev?.name ? { name: prev.name } : {}),
              ...(prev?.style ? { style: prev.style } : {}),
              layers: [{ ...layer, name: next.name || layer.name }],
            }))
          })
          .catch(err => console.error('[layers] could not open', variable, err))
        return
      }
      // The type chosen first; without one (an older caller), the lead's.
      const kind = (chosen?.kind ?? (lead.kind === 'custom' ? 'point' : lead.kind)) as NonNullable<Layer['kind']>
      const slotNames = chosen?.slots ?? Object.keys(lead.slots ?? { value: null })
      console.info('[layers] add', variable, 'as', kind, Object.keys(variant).length ? variant : '(default variant)')
      const layer = newLayer(lead, kind, slotNames, variable, variant, next.name || variable)
      const drawsIt = layersOf(spec).some(l => Object.values(l.slots ?? {}).some(s => s.variable === variable))
      if (next.name || !drawsIt) {
        setSpec(prev => (prev ? addLayer(prev, layer) : prev))
        return
      }
      // Another layer of the same variable: name it by what differs
      // ("FilteredEMG · low_hz=50"), the words from the backend.
      callBackend('plot_layer_label', { spec, variable, variant })
        .then(raw => (raw as { label?: string }).label ?? '')
        .catch(err => {
          console.warn('[layers] no label for', variable, err)
          return ''
        })
        .then(label => {
          console.info('[layers] another', variable, 'labelled', JSON.stringify(label))
          setSpec(prev => (prev ? addLayer(prev, layer, label) : prev))
        })
    },
    [spec, sourceParams, addingKind]
  )

  const removeLayerRow = useCallback((index: number) => {
    const name = drawn[index]?.name
    if (name === undefined) return
    setSpec(prev => (prev ? removeLayer(prev, name) : prev))
  }, [drawn])

  /** Rename a row, change its variable (a new variable starts at its default
   *  variant), or set its variant (a reopened plot's frozen version goes:
   *  choosing is an explicit statement of what to draw). */
  const editLayerRow = useCallback(
    (index: number, patch: { name?: string; variable?: string; variant?: Record<string, string> }) => {
      const layer = drawn[index]
      if (!layer) return
      const slot = valueSlotName(layer)
      setSpec(prev => {
        if (!prev) return prev
        let next = prev
        if (slot && patch.variable !== undefined) next = setSlotVariable(next, layer.name, slot, patch.variable)
        if (slot && patch.variant !== undefined) next = setSlotVariant(next, layer.name, slot, patch.variant)
        if (patch.name !== undefined) next = renameLayer(next, layer.name, patch.name)
        return next
      })
    },
    [drawn]
  )

  /** A row's plot type: re-keyed onto the slots the backend names for it. */
  const setLayerRowKind = useCallback((index: number, entry: LayerKindInfo) => {
    const layer = drawn[index]
    if (!layer) return
    const custom = entry.function ? { function: entry.function } : undefined
    console.info('[layers] kind', layer.name, layer.kind, '->', entry.kind, entry.slots)
    setSpec(prev => (prev ? setLayerKind(prev, layer.name, entry.kind as NonNullable<Layer['kind']>, entry.slots ?? ['value'], custom) : prev))
  }, [drawn])

  // Which variables each row's slots may take (`plot_slot_candidates`, the
  // one owner), refetched when a layer's name, variable or kind changes.
  const candidateKey = JSON.stringify(drawn.map(l => [l.name, l.kind, Object.entries(l.slots ?? {}).map(([k, v]) => [k, v.variable])]))
  const [candidates, setCandidates] = useState<Record<string, Record<string, string[]>>>({})
  useEffect(() => {
    if (csvPath || !spec) return
    let cancelled = false
    // '' = a new layer's value; AXIS_KEY = a new axis line's variable
    // (`slot_candidates(slot="axis_line")`, the owner of what one takes).
    const asks: [string, string | null, string][] = [['', null, 'value'], [AXIS_KEY, null, 'axis_line']]
    for (const layer of drawn) {
      const slot = valueSlotName(layer)
      if (slot) asks.push([layer.name, layer.name, slot])
      if (layer.slots && X_SLOT in layer.slots) asks.push([layer.name, layer.name, X_SLOT])
    }
    Promise.all(asks.map(([, layer, slot]) =>
      callBackend('plot_slot_candidates', { spec, layer, slot }).then(r => (r as { offered: string[] }).offered ?? [])
    ))
      .then(lists => {
        if (cancelled) return
        const out: Record<string, Record<string, string[]>> = {}
        asks.forEach(([key, , slot], i) => { out[key] = { ...(out[key] ?? {}), [slot]: lists[i] } })
        setCandidates(out)
      })
      .catch(err => console.warn('[layers] slot candidates failed', err))
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [candidateKey, csvPath])
  /** What "+ Add layer" may pick: any plottable variable (a layer that
   *  cannot stack with the lead is reduced apart, Stage 7). A CSV has one
   *  table: its measures. */
  /** The new axis line's variables (`slots.AXIS_LINE_SHAPES`, via the backend). */
  const axisCandidates = candidates[AXIS_KEY]?.axis_line ?? []
  /** The types "+ Add layer" offers, each with why it cannot go on top. */
  const addKinds = capabilities?.add_layer ?? []
  const addable = csvPath
    ? (describe?.catalog?.measures ?? []).filter(m => m.plottable).map(m => m.name)
    : candidates['']?.value ?? []

  // Schema keys get their own section: "plot subject 01, trial 2" is a
  // different question from "narrow this factor", asked far more often, and the
  // keys are the same few every time. Everything else filterable — a struct's
  // fields, a joined group variable — lands in Filters. Variant factors are
  // excluded: selecting variants is the Variants section's job, and offering it
  // twice is how the two answers start disagreeing.
  const schemaKeys = useMemo(
    () => factors.filter(f => f.is_schema_key),
    [factors]
  )
  const otherFilterable = useMemo(
    () => factors.filter(f => !f.is_schema_key && !f.is_variant),
    [factors]
  )
  const schemaKeyNames = useMemo(() => schemaKeys.map(f => f.name), [schemaKeys])

  const locationSummary = useMemo(
    () => describeSelection(asSelection(spec?.location_filter)),
    [spec?.location_filter]
  )

  // Which variant the location picker describes: with one layer, its slot's
  // variant; with several no single variant is "the" one, so the picker
  // falls back to the source's default the same way the canvas does.
  const pickerSelection = useMemo(() => {
    if (drawn.length !== 1) return null
    const slot = valueSlotName(drawn[0])
    return slot ? (drawn[0].slots?.[slot]?.variant ?? null) : null
  }, [drawn])
  // Membership from roles, order from `groups` — the same reconciliation the
  // backend does, so the control shows what the figure will draw.
  //
  // Derived from the SPEC rather than read off `capabilities.grouping.layers`,
  // for the reason the Variants rows are: the spec updates on the click and
  // the capability report is a debounced echo, so a checkbox reading the echo
  // would visibly lag the tick. The backend's copy is what the FIGURE uses;
  // this one only has to agree with it, and `ordered_groups` is the shared
  // definition both are written from.
  const groupLayers = useMemo(() => {
    // A source its combine replaced never groups — the backend collapses it
    // whatever the spec says — so it never shows as a layer either.
    const replaced = new Set(factors.filter(f => f.combined_into).map(f => f.name))
    const holders = Object.entries(spec?.roles ?? {})
      .filter(([name, role]) => role === 'group' && !replaced.has(name))
      .map(([name]) => name)
    return orderGroups(spec?.groups ?? [], holders, factorDepths)
  }, [spec?.roles, spec?.groups, factorDepths, factors])

  const groupableVariables = describe?.groupable_variables ?? []
  const [groupPickerOpen, setGroupPickerOpen] = useState(false)

  /** Apply the picker's selection: replace `factor_variables` wholesale.
   *
   *  Wholesale because the popup shows every grouping at once and opens with
   *  the current ones ticked — so what comes back IS the answer, unticking
   *  included. Merging would make unticking impossible.
   *
   *  Each grouping still arrives with a role (`roles.role_for_new_grouping`,
   *  published on the capability report): a grouping ticked is a request for
   *  one mark per level, so it joins the grouping list — or becomes a facet
   *  when the tick layers are full. Never left to default. */
  const applyGroupings = useCallback(
    (groups: { variable: string; column: string | null; variant: Record<string, unknown> }[]) => {
      setGroupPickerOpen(false)
      setSpec(prev => {
        if (!prev) return prev
        const names = new Set(groups.map(g => g.column ?? g.variable))
        const gone = (prev.factor_variables ?? [])
          .map(f => f.column ?? f.variable)
          .filter(name => !names.has(name))
        const fresh = (capsSpecRef.current === specKey && grouping?.new_grouping_role) || 'group'
        const roles = { ...prev.roles }
        for (const name of gone) delete roles[name]
        let layers = (prev.groups ?? []).filter(name => !gone.includes(name))
        const color = prev.color && gone.includes(prev.color) ? null : prev.color
        // Under a figure level a grouping variable is a row of the grouping
        // order like any key: the levels decide what it does, so it gets no
        // role of its own (an explicit one would win over them). Its place
        // in the order is the backend's default until the user moves it.
        const levelled = Boolean(prev.figure_level)
        for (const group of groups) {
          const name = group.column ?? group.variable
          if (roles[name] || levelled) continue // a decision already made is never overwritten
          roles[name] = fresh
          if (fresh === 'group') layers = placeGroupLayer(layers, name, factorDepths)
        }
        const next = { ...prev, factor_variables: groups, roles, groups: layers, color }
        if (gone.length > 0 && prev.key_order) {
          const order = prev.key_order.filter(key => !gone.includes(key))
          if (order.length > 0) next.key_order = order
          else delete next.key_order
        }
        if (prev.figure_level && gone.includes(prev.figure_level)) next.figure_level = '*'
        if (prev.mark_level && gone.includes(prev.mark_level)) delete next.mark_level
        console.info('[grouping] group by', groups.map(g => g.column ?? g.variable), levelled ? '(rows of the grouping order)' : '(roles set)', 'removed', gone)
        return next
      })
    },
    [factorDepths, grouping?.new_grouping_role, specKey]
  )
  // Only real factors can be bucketed — not a factor this spec already derived
  // (bucketing a bucket answers nothing) and not a variant axis.
  const derivedNames = useMemo(
    () => new Set((spec?.level_groups ?? []).map(g => g.name)),
    [spec?.level_groups]
  )
  const bucketable = useMemo(
    () =>
      factors.filter(
        f => !f.is_variant && !f.combined_from && !derivedNames.has(f.name)
      ),
    [factors, derivedNames]
  )
  // What the Grouping and Factors lists show: every factor but a source a
  // combine has replaced — that one is reached through the combine's name
  // dropdown, and the backend keeps it collapsed (`roles.complete_assignment`).
  const listedFactors = useMemo(
    () => factors.filter(f => !f.combined_into),
    [factors]
  )
  // Source levels per combine source, for the Combine section's editor and
  // summaries. A replaced source is still in `factors` with every level.
  const sourceLevels = useCallback(
    (source: string) => factors.find(f => f.name === source)?.levels ?? [],
    [factors]
  )

  // Rows come from the SPEC, annotations from the backend. The spec is the
  // source of truth and updates on the keystroke; `capabilities` is a debounced
  // echo, so rendering rows from it would make "+ Add layer" appear to do
  // nothing for a moment. Annotations match by layer NAME.
  const layerRows = useMemo(
    () =>
      drawn.map((layer, index) => {
        const info = capabilities?.layers?.find(e => e.name === layer.name)
        const slot = valueSlotName(layer)
        const value = slot ? layer.slots?.[slot] : undefined
        return {
          name: layer.name,
          kind: layer.kind,
          slot,
          variable: value?.variable ?? '',
          variant: value?.variant ?? {},
          /** What the slot resolved to, in words ("latest" as the version). */
          label: (slot && info?.slots?.[slot]?.label) || '',
          x: layer.slots?.[X_SLOT]?.variable ?? null,
          hasX: Boolean(layer.slots && X_SLOT in layer.slots)
            || Boolean(info?.kinds?.find(k => k.kind === layer.kind)?.slots?.includes(X_SLOT)),
          lead: index === 0,
          rows: info?.rows,
          drawn: info?.drawn,
          notes: info?.notes ?? [],
          follows: info?.follows ?? null,
          kinds: info?.kinds ?? [],
          /** The row's own settings (Stage 8: on the layer, not the figure). */
          summary: Boolean(layer.summary),
          shade: layer.shade ?? 'mono',
          colour: layer.colour ?? null,
          panel: layer.panel ?? null,
          panelConflict: capabilities?.panels?.conflicts?.[layer.name] ?? null,
          frozen: value?.follow_latest ? {} : value?.frozen ?? {},
          followLatest: Boolean(value?.follow_latest),
          candidates: candidates[layer.name] ?? {},
        }
      }),
    [drawn, capabilities, candidates]
  )

  return {
    openCombine,
    setOpenCombine,
    addLevelGroup,
    editLevelGroup,
    renameLevelGroup,
    switchCombineSlot,
    removeLevelGroup,
    addLayerFromPicker,
    fillLayerInput,
    startAddLayer,
    addBlankLayer,
    addAxisLineLayer,
    axisCandidates,
    addKinds,
    removeLayerRow,
    editLayerRow,
    setLayerRowKind,
    addable,
    schemaKeys,
    otherFilterable,
    schemaKeyNames,
    locationSummary,
    pickerSelection,
    groupLayers,
    groupableVariables,
    groupPickerOpen,
    setGroupPickerOpen,
    applyGroupings,
    derivedNames,
    bucketable,
    listedFactors,
    sourceLevels,
    layerRows,
  }
}

export type LayerRow = ReturnType<typeof useCombines>['layerRows'][number]

export type CombinesState = ReturnType<typeof useCombines>
