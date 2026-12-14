# Plan: "One panel per" owns its keys; "One line per" cannot contradict it

Status: BUILT 2026-12-13 (approved the same day). Written up in
`docs/claude/plot-layers-and-levels.md`, "The panels own their keys".

Decided by the user: unticking a panel key brings it back to "One line per"
TICKED (no surprise averaging).

Differences from the draft below:
- Panel keys are KEPT in each layer's stored `group_by` (and added on read by
  `partition.split_set`) rather than stripped from it. One rule either way:
  a panel key always splits.
- A column factor ticked in "One line per" beside derived keys is on the same
  axes by default (it was a panel each). Otherwise ticking it there would
  still have been a second way to ask for panels.

## The report (user, 2026-12-13)

`SegmentedEMG_TimeNormalized`, keys `muscle` / `muscle_side` read from the
column names, one figure per cycle. Figure > Panels showed `ColName` ticked
under "One panel per", and one panel was drawn with a line per column. The
panels appeared only after ticking `ColName` in the layer's "One line per".

Log (`scistack-debug.log`, 21:35:13): `offers: group by ['muscle',
'muscle_side'] of ['muscle', 'muscle_side', 'ColName'] (... stored=False)`,
caption `Average over: ColName`. So the backend was told nothing about
ColName and averaged it, while the rail showed it ticked for panels.

User: "That is two owners of the same concept. The 'One line per' options
should not be able to conflict with the figure-level per-panel options. The
available 'One line per' keys should take into account the per-panel
settings. If per-panel is changed to something that conflicts with 'One line
per', the figure-level per-panel settings win and 'One line per' gets reset
with the new set of possible keys."

## Today's rule (what is being changed)

"Group by alone decides whether a key splits the marks; a stored panel role
only PLACES a key that is already split" (user decision 2026-12-12,
`roles.complete_assignment`: `X is arranged as facet but the Group by
averages it: averaged`). Panels lists only keys some layer is already
grouped by, which is the circular dependency behind the report.

## The new rule

1. **A panel key always splits.** A key ticked in "One panel per" gets a
   panel per level in every shown layer whose table has it. Nothing a layer
   stores can average it.
2. **"One line per" offers the keys that are left**: the keys inside the
   figure that are not panel keys. It says how the lines WITHIN a panel are
   told apart.
3. **"One panel per" offers every key inside the figure** (and a table's
   columns), not only the ones a layer is grouped by.
4. **Panels win on change.** Ticking a key in Panels removes it from each
   layer's stored "One line per" set (it is no longer a choice there).
   Unticking it returns it to the offers.

## One owner

- Backend, `scistackplot.model.partition` / `levels._with_group_level`: the
  set that splits a layer's marks is `panel keys ∪ the layer's stored set`.
  `levels.group_by_report` leaves panel keys out of `offers` and reports them
  as `panel_keys` (for the sentence: "One line per muscle, in each ColName
  panel"). `roles.complete_assignment` drops the "arranged as facet but the
  Group by averages it" branch: a FACET role now splits.
- `capabilities.panels` (new): the keys "One panel per" offers and which are
  ticked, so the rail stops working that out (`FigureGroup.panelCandidates`,
  `layers.panelFields`, `groupedKeys`, `arrangedKeys` go).
- Frontend: `setArrangement` also strips a newly ticked panel key from every
  layer's `group_by` (one reducer, tested in `layers.test.ts`).
- `ColName` beside column-name keys: default stays "averaged" (unticked in
  both places); ticking it in Panels is now enough.

## Logging and tests

- `[partition] <layer>: panel keys [...] split the marks; group by [...] of [...]`.
- The two diagnostics added while hunting this (request summary in
  `plot_service`, the stored-role warning in `roles`) stay.
- scistackplot: a FACET role alone gives a panel per level with nothing
  stored on the layer; a stored set naming a panel key is ignored for it;
  the report's offers exclude panel keys.
- e2e: the user's sequence on a wide table (column-name keys, tick ColName
  in Panels only, a panel per column; "One line per" no longer offers it).

## Open question

Unticking a panel key: does it come back to "One line per" **ticked** (the
panels' lines move onto one axes, nothing is averaged by surprise;
recommended) or **unticked** (averaged until ticked)?

## Not migrated

Beta: saved plots are not converted. A plot that stored a panel role for a
key its layer averaged will now draw panels for it.
