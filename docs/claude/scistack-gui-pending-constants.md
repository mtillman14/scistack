# A Parameter's current values (was: pending constants)

Owner: `scistack-gui/scistack_gui/domain/parameter_values.py`.
Plan: `.claude/plan-parameter-current-values.md` (user decisions 2026-12-16).

## The rule

A Parameter's values are the ones its declaration holds (`scistack_entities.toml`
or a `scidb.Parameter` in source). Nothing else is a value.

- **Which of them a tab uses** is that tab's choice: `parameter-values-per-tab.md`.
- **A run uses only those.** History never chooses a value, and nothing falls
  back to an older one.
- **No declaration, or no values, stops the run** with a message naming the
  Parameter. That includes a plain script constant (`low_hz=20` in a script):
  declare `low_hz` to run the step from the canvas.
- **The node shows only those.** An overwritten value is in the database's
  history, not on the node. An undeclared Parameter shows "not declared".

## What history still does

A wiring id leaves constants out, so one node has recorded rows for every value it
ever ran with. `derive_target_for_node` builds the combinations from the current
values, then for each one:

- a recorded row that ran with those values is reused. It carries the exact typed
  constants, column selectors and AcrossVariants pooling, so an unchanged step is
  skipped;
- otherwise the target is built from the edges and the node's settings.

"Ran with those values" is scidb's rule (`entities.is_declared_value`): MATLAB's
`6.0` is a declared `6`.

## Not run yet

A current value a step has not run is a synthesized row on the function node
(`staged: True`, state `pending`, yellow), so editing a value makes the step and
everything below it not up to date (`graph_builder._values_not_run`).

## What was removed, and why

Until 2026-12-16 five readers each had their own order over: values staged in the
GUI ("pending"), values recorded by ANY call of the same function, values stored on
the canvas ("stated"), and the declaration. A new `pandas.read_excel` step wired to
`sheet_name_demographics` ran with `'ROM'`, recorded by another `read_excel` step,
and saved 52 ROM rows as Demographics.

The frontend had stopped staging values (the settings panel edits the declaration),
so pending and stated values were removed whole: the endpoints, the stores, and
adoption's copy of recorded values. Old `_intent` rows with aspect `constants` stay
in existing databases and are not read.
