# Plan: one Derived keys window, the project as the only owner

**Drafted:** 2026-12-14. **Status:** approved 2026-12-14 ("Please continue");
D5 and D6 decided the same day (below). No conversion of older plots.
**Mock:** https://claude.ai/artifact/PCACUmM48succpuT9Epzzn
**Read first:** `docs/claude/derived-keys-project-store.md`,
`docs/claude/plot-key-board.md`, `.claude/plan-plot-studio-key-board.md`,
`.claude/plan-named-where-filters.md`, `docs/claude/grugbrain-principles.md`.

## The request (user, 2026-12-14)

- Derived keys are made in ONE window. It opens from the header's
  "⋯ > Derived keys" and from a new "Derived keys" button in Plot Studio.
- Three tabs: "From column names", "where=", "Categorical variables".
- Each tab: the keys in a list on the left; the selected key on the right, to
  view and edit; add and delete buttons.
- A change made with Plot Studio open shows in Plot Studio at once.
- A `where=` key has a name and a formula. The formula may use schema keys and
  derived keys of the other two kinds.
- Wherever a variable is chosen, use the DAG variable picker (with optional
  column selection), not a dropdown.

## Decided (user, 2026-12-14)

- **D1. The project owns every derived key.** A plot no longer holds its own
  copy, override or plot-only key.
- **D2. A formula is `==` or `!=` between two keys, or a key and a literal**
  (`MuscleSide == side`, `side == "L"`). No `and` / `or`.
- **D3. The two outcomes keep their own names** (`Ipsi` / `Contra`; default
  `True` / `False`).
- **D4. Plot Studio no longer defines `where=`.** The unnamed pair
  (`PlotSpec.key_matches`, Figure > Filters "Compare two keys") goes. The plot
  keeps only which rows to plot (all / only one outcome), on the key board.
- **Categorical variables** means a recorded variable with a small set of
  values (Gender: M / F; AgeRange: 18-35 / 36-64 / 65+), picked on the DAG
  picker, so a plot can be stratified by it. It replaces "Group by a
  variable" (`PlotSpec.factor_variables`, Figure > Grouping order).

## Decided later (user, 2026-12-14)

- **D5. "Not used" row: yes.** Derived keys only (a schema key is never
  there); a key in it does nothing; a new key starts there, in old and new
  plots; whole figure, not per layer. Condition: the board shows only the
  schema keys in the plotted records' own address (a record at
  [subject, session, task, trial, cycle] never shows `rep`); the board
  already reads the table's own `hierarchy_keys`.
- **D6. Keys typed by hand: kept, in a fourth tab** ("Typed by hand").
- **No conversion of older plots**, no migration code (beta).

## What changes, by owner

| Concept | Owner after | Today |
|---|---|---|
| Every derived key's definition | `scidb.store.derived_keys` | the store, plus `PlotSpec.derived_keys` (own copy, override, off) |
| Which derived keys a plot uses | `PlotSpec.uses` (new) | implied: mapping keys always on, comparison keys by copy |
| Keys in effect for a spec | `BaseSource.derived_keys_for(spec)` = project keys named in `uses` | `model.derived.merged(project, own)` |
| A `where=` formula (parse, print, what it means) | `scistackplot.model.derived` + `reduce.derived_keys` | `compare_with` pair only; plus `PlotSpec.key_matches` |
| A categorical variable key (variable, variant, column) | the store; joined by the source when used | `PlotSpec.factor_variables`, per plot |
| The editor | `DerivedKeysDialog.tsx` (the only one) | the dialog, `DerivedKeysEditor`, `ComparisonKeysEditor`, `KeyComparisons` |

## Stages (one commit each; suites run between)

### Stage 0: check the assumptions (read only)

Planned from the docs, not every source file. Confirm:

- every reader of `PlotSpec.derived_keys`, `key_matches`, `factor_variables`
  (LSP `findReferences`), including codegen, presets, restore, stats;
- how a joined grouping variable stores its variant today, and what the DAG
  picker (`GroupingDagPopup`, `VariantDagPopup`, `DagPicker`) returns;
- that the board's rows are produced in one place (`model.board`) so a "Not
  used" row is one addition;
- what the existing `MAX_GROUP_LEVELS` refusal says for a variable with too
  many values.

### Stage 1: the store holds all four kinds

- `where=`: the stored comparison gains an operator (`==` / `!=`) and a
  literal right side. Outcome names as today.
- Categorical variable: a new kind, `{name, variable, variant, column}`.
  Refused when the variable has more values than `MAX_GROUP_LEVELS`.
- Rule: a `where=` may name schema keys, column-name keys, categorical keys
  and typed keys, never another `where=`. Deleting or renaming a key that a
  `where=` names is refused, with the names of the formulas that use it.
- Log `[derived_keys]` on every set / delete / refusal. Tests in
  `scidb/tests/test_derived_keys.py`.

### Stage 2: a plot uses the project's keys (`PlotSpec.uses`)

- `derived_keys_for(spec)` returns the project's keys named in `uses`. The
  source joins a used categorical variable itself.
- A used key the project no longer has: a figure warning, the plot draws
  without it.
- Load of an older plot (one WARN per plot, in the log):
  - own copy equal to the project's -> `uses`;
  - own copy that differs, or plot-only -> saved to the project (under
    `<name> (<plot>)` when the name is taken) and used;
  - `key_matches` pair -> a project `where=` named `<a> == <b>`, used, with a
    filter keeping `True`;
  - `factor_variables` entry -> a project categorical key, used.
- Then `PlotSpec.derived_keys`, `key_matches`, `factor_variables` are removed
  from the spec, the wire and codegen.
- Tests: scistackplot (owner, each conversion), scistackplotdb (real
  database), scistackstats.

### Stage 3: the "Not used" row (if D5 is approved)

- `model.board`: a fifth row; `board.moved` adds or removes the name in
  `uses`. A new plot starts with every derived key there.
- Tests: `test_board.py`, `keyBoardCore.test.ts`.

### Stage 4: the window

- `DerivedKeysDialog.tsx` rebuilt: tabs, list, detail, "+ New key",
  "Delete key". Each edit is saved at once; a refusal is shown as sent.
- `where=` tab: name, formula field, palette of usable keys, two outcome
  names. The backend parses the formula; the GUI shows its error text.
- Variables are chosen with the DAG picker (tab 1: whose column names to
  list; tab 3: variable, variant, column).
- Plot Studio (and Stat Studio's rail): a "Derived keys" button opening the
  same component. `scistack:derived-keys-changed` already re-resolves an open
  plot (`useProjectDerivedKeys`, `useStudioCore`).
- Removed: `DerivedKeysEditor`, `ComparisonKeysEditor`, `KeyComparisons`,
  "+ Group by a variable", and the `derivedKeys.ts` edits only they call.
- Tests: `test_derived_keys_api.py`; one e2e journey per tab; one journey
  that edits a key with a plot open and sees the figure change.

### Stage 5: docs

Rewrite `docs/claude/derived-keys-project-store.md`; update
`plot-key-board.md`, `plot-studio-controls.md`, `plot-layers-and-levels.md`.

## Not in this plan

- `and` / `or` in a formula; binning a number into ranges (Age -> AgeRange).
- Pipeline (`for_each`) use of derived keys.
- A per-layer "Not used".

## As built (2026-12-14): where it differs from the stages above

- **Stage 2, the spec fields stay.** `PlotSpec.derived_keys`,
  `factor_variables` and `key_matches` are still fields: they are the
  ENGINE's form, which ~100 readers use. The GUI never stores them. A plot
  stores `uses` (names); `BaseSource.spec_in_use` lowers the names to those
  fields from the project's keys (`ScidbSource.project_keys`,
  `model.derived.in_use`) before anything reads the spec. A script may
  still write the fields by hand.
- **No conversion on load.** A plot saved with its own keys keeps drawing
  them (the fields are still read); the GUI has no editor for them any more.
- **Taking a key out of use is a backend patch**: `board.unuse[key]`
  (`model.board.unused`): out of `uses`, every row, the filters and each
  layer's Group by / Colour by / own filter.
- **A where= with a text** (`side == "L"`): `DerivedKey.literal`.
- **Stat Studio** (no key board): a tick per project key in its Grouping
  section (`DerivedKeysInUse`), writing the same `uses`.
- **Figure > Filters and Key order: both sections removed** (user,
  2026-12-14). Range filter dropped; level pickers dropped; key order is the
  order of the chips within a row of the key board (`placedBeside`,
  `setFigureOrder` / `setKeyOrder`). See docs/claude/plot-key-board.md.
- **Not done yet:** the e2e journeys that drove the removed editors
  (`test_plot_key_comparison_journey`, `test_plot_ipsi_contra_panels_journey`,
  `test_plot_keys_agree_journey`, parts of `test_plot_levels_first_journey`
  and `test_plot_axis_line_heel_strikes_journey`) still name them.
