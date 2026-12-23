# Derived-key filters on a step's input (`scidb.Keep`)

A step can be given only the data with one derived-key value:

```python
for_each(aggTableData, {"structVector": Keep(SegmentedXSENS, joint_laterality="Ipsi")},
         [AggIpsi], subject=[], session=[])
```

```
record            LHIP      RHIP          joint_side: LHIP -> L, RHIP -> R
cycle 1, side L   [101]     NaN x 101     side:       SegmentedXSENS.side
cycle 2, side R   NaN x 101 [101]         joint_laterality: joint_side == side -> Ipsi / Contra
```

1. A field whose value is another one, or which has none, is blanked: `NaN` at
   the same size (whole numbers and logicals become floats), `None` for text.
   Names never change, so records still stack and pool.
2. A record with no field left is not passed.
3. A call left with no record does not run ("no data"), `as_table` or not.

All four kinds of key filter. Several keys: all must match. The filter belongs
to ONE input. `Fixed`, `Variant`, `AcrossVariants`, a column selection and
`for_columns` combine with it in either order; `Merge`, `EachOf` and a path are
refused. With `for_columns`, a column that does not match is still called, with
`NaN`.

## Owners

| What | Where |
| --- | --- |
| The wrapper; what is loaded without it (`without_keep`); `settle_keeps` | `scidb.model.keep` |
| Which level a definition gives a row | `scifor.derived` (plots use it too) |
| Matching and blanking a run's frames, refusals, log lines | `scidb.run.keep_input` |
| The stored form (`keep`, `keep_definitions` in the edge's selector) | `scidb.provenance.intent` |
| "The key was edited since" | `scidb.provenance.keep_drift` |
| The node's setting | the input's `columnSelections` entry, field `keep` |

`settle_keeps` runs first (`foreach._run_concrete`, the MATLAB bridge's
`for_each_prepare`): it puts `Keep` innermost, so `isinstance(spec, Fixed)`
checks keep working, and attaches each key's definition with the definitions of
the keys it reads.

**All loaded records stay input edges**, whatever the filter kept; the filter
itself is on the edge. So the skip check and the status need no filter of their
own, and an unfiltered input stores the same bytes as before. A filter is not a
column selection: it does not pool variants (`intent.selects_columns`).

MATLAB (`+scidb/Keep.m`) only carries the pairs over: prepare returns frames
that are already blanked.

## Out of date

- Editing or deleting a key, or a key it reads, makes the results that used it
  "outdated", and those made from them. A column-name key's WHOLE list is
  recorded, so adding a name to it does so too, even one the input lacks.
- Re-recording the values of a `variable` key does not by itself: only the
  key's definition is compared (decision D2).
- A place where the filter keeps nothing is "not counted" in the status, until
  its data or the key changes (`status.nothing_kept`, `state._kept_nothing_at`).

## Things that surprise

- **Two steps filtered Ipsi and Contra need two output variables.** Saved to
  the same one, the later run replaces the earlier for a load, as two column
  selections do.
- **A row whose `variable` key has no recorded value.** A run gives it no level,
  so it is left out, with a WARN. A PLOT shows such a row as `(missing)`, and a
  where key then finds it different ("Contra").
- **A field the key does not name** (`time` beside `LHIP`, `RHIP`) is blanked,
  with a WARN naming it.
- **The GUI runs the filter the node shows, and only that.** One recorded by the
  last run is logged, not applied: otherwise a filter the user removed would
  come back. Adoption puts a script's filter on the node.
- **A removed filter is marked until the step runs again**: the node shows
  `filter removed` and the Inputs section says what the last run kept
  (`graph_builder.mark_unused_intent`, `stated: null`). The run compared is the
  newest that wrote the node's OWN outputs (`latest_runs`' `by_output`), so an
  Ipsi step and a Contra step of one function do not flag each other.
- **Preview** on an input goes through `keep_input.filter_frame`, the run's code.

Log lines start with `[derived_keys]`: what was kept and blanked per input,
rows kept per field (DEBUG), refusals with the real values, and old -> new
definitions.

Tests: `scidb/tests/test_keep_input.py`, `scimatlab/tests/test_bridge_keep.py`,
`scimatlab/tests/matlab/scidb/TestKeep.m`,
`scistack-gui/tests/test_keep_filter_gui.py`,
`scistackplotdb/tests/test_keep_plot_parity.py`.
