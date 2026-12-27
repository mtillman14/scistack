# Variant pins (the default) and variant deletion

*Written 2026-09-30, before implementation, from `.claude/plan-variants-popup.md`
(rev 2). Sections marked **(planned)** describe agreed behaviour that is not
built yet; update them as stages land.*

The GUI's **Variants** popup (right-click a Variable node → Variants) shows one
card per variant. Each card has two actions: **Make current** and **Delete**.
They are opposites in every way that matters, and this doc exists so they are
never confused:

| | Make current (pin) | Delete |
|---|---|---|
| what it changes | which variant an **unnamed** load gets | whether the records exist |
| other variants | untouched, still loadable by name | untouched (unless downstream of the deleted one) |
| reversible | yes: release or move the pin | yes, until the trash is purged (`restore_deleted`, 2026-11-19; see `deleting-entries-with-data.md`) |
| storage | `_variant_pin` row (history kept) | rows removed; `_variant_tombstone` row written |
| uses `_record.excluded` | **no** | no |

## 1. What a "variant" is here (a card)

*Built 2026-09-30 (Stage 1): `scidb/inspect/variant_cards.py`,
`Inspector.variant_cards`, `scidb variants X --cards [--json] [--locations]`,
tests `scidb/tests/test_variant_cards.py` (not yet run).* One closure build
feeds both coordinate walks (`branch_params_batch` / `chain_batch` now take
`closure=`) and the per-card upstream DAG. "Current" on a card is judged per
location against the real `_find_record(version_id="latest")` load, never
re-derived. A selection that another card also satisfies is reported
(`selection_exact=False`, `overlaps_with`), never hidden.

A card is a **full-chain** variant: a distinct combination of upstream constants,
per-function code versions and run options along the WHOLE upstream chain. In
`variant-space.md` terms, it is one point in the coordinate space
(`branch_params` + `__code__.*` + `__run__.*`).

**The one-hop gap this fixes.** `Inspector.variants` / `topologies` (the
`scidb variants` command) groups by the producing call (`call_id`) and reports
only that call's direct constants. Two records that differ only two steps
upstream (`filter.low_hz=10` vs `20`) are one row there. Cards group by the full
coordinate instead. `variants`/`topologies` stay as they are, because they
answer the topology question ("how many node shapes produced this?").

Each card carries a `selection`: the canonical pin dict that names it. The
invariant is `records_for_variant(variable, card.selection) == card.record_ids`.
The GUI never builds a selection itself. It forwards the card's.

`distinguishing` is computed in scidb: the axes whose value differs from at
least one sibling card. The collapsed card header shows only these.

**Order: newest first** (user, 2026-10-01), meaning the most recently SAVED card
on top, the same "newest" as `variant_pins.pin_newest`. Cards saved at the same
instant (one run's batch) keep a stable order by producer, then selection text.
scidb owns the order (`build_variant_cards`); the popup and `scidb variants
--cards` show it as given.

**V-numbers** (2026-10-16). Each card has an `ordinal`: the variable's
variants numbered by FIRST save, oldest = V1 (`_assign_ordinals`). Variants
one run saved at the same instant number in the stable tie order (low_hz
10/20/30 → V1/V2/V3). A new variant takes the next number. Deleting one
renumbers the later ones; that is accepted, and `card_id` stays the identity.
The popup card header, `scidb variants --cards` (`[V2]`) and the canvas node
all print this one number. Display order stays newest first, so V-numbers
read descending down the popup.

**The canvas Variable node shows the current card(s)** (2026-10-16). Before
this it printed every record of the type: all variants pooled, plus replaced
saves.
- The flow: `graph_service.build_graph` → `variant_cards_service.attach_canvas_variants`
  → `canvas_variants` → scidb `current_variants`. It runs after the graph is
  narrowed to its canvas (since 2026-12-21), so a tab reads only the variables
  it draws, plus those inside its submodules (the left panel counts them).
- `current_variants` calls `build_variant_cards(detail=False)` per variable.
  That is the SAME build with the per-location lists, runs and upstream DAG
  skipped. Grouping, the `latest` verdict and `_mark_defaults` run unchanged,
  so `is_default` is the popup's. `TestLightBuildParity` pins that.
- The node keeps the `is_default` cards in card order. With one current card:
  `★ V3 of 3 · 48 records` plus `cardHeading`. With several (a sweep, no pin):
  the first one plus "+N more current". With one variant: just "48 records".
- The text comes from `frontend/.../DAG/variableNodeText.ts`, which reuses the
  popup's `cardHeading` / `statusBadge`.
- The pooled count stays in `total_records` for the tooltip.
- Timing: INFO `[pipeline] canvas_variants: N variable(s) in X ms`, and scidb's
  `current_variants: ... (slowest Foo Y ms)`. If the canvas gets slow, batch
  the closure across variables. Measure first.

## 2. Pins: "current" means the DEFAULT, never "the only one"

*Built 2026-09-30 (Stage 2), pytest not yet run. `scidb/store/variant_pins.py`
(`_variant_pin` table created at DB init; `pin_variant`, `release_pin`,
`active_pins`, `pin_history`, `effective_default`, `default_load_args`,
`default_records_by_schema`). `Mutator.pin_variant` / `release_pin`,
`Inspector.variant_pins`, and the CLI commands `scidb pin X --variant K=V --reason`,
`scidb unpin X --reason` and `scidb pins [X] [--history]`. Wired consumers:
`foreach._load_var_type_as_spread` (via `_load_input(use_default=)`, which
`AcrossVariants` turns off), `BaseVariable.load` with no variant kwargs, and
`expected_invocations_for_function`. Plot Studio and stats are wired in a
later stage. Which pins reach a variable is decided by the variable-TYPE
ancestry (`_type_parents`, one join, cached on the connection and keyed by
invocation count). A pin whose selection spans two cards is refused. Cards
carry `is_default`, `is_pinned` and `pin_conflict`. A terminal for_each that
saves to a pinned variable logs `[default]` at INFO.*

**Known limit:** an input that NAMES a variant (`Variant(X, ...)`) is still
predicted over the default, or over every variant when there is no pin. This is
the older xfail in `test_variant_pin_node_state.py`, and pins neither cause nor
fix it.

"Current" answers *which variant do I get when I don't say?* It does **not**
hide the others. Plotting variant A against variant B, or running a step on a
named `Variant(X, low_hz=10)`, must keep working when B is pinned.

### Why not `_record.excluded`

`exclude_variant` sets `_record.excluded`, and `_find_record` skips excluded
records on **every** load, named or not. That is hiding. Using it for pins
would make non-default variants unreachable, which is exactly what the user
ruled out.

### The default is a filter in coordinate space

A pin stores the card's `selection`. Selection keys are coordinate keys, and a
downstream record's coordinate contains its upstream constants. So a pin on an
upstream variable narrows downstream defaults with no extra machinery:

```
effective_default(V) = merge over the pins on V's upstream chain and V itself;
                       per key, the pin NEAREST to V wins.
```

It is applied as a `branch_params_filter` through `records_for_variant`, so the
collapse trap (`variant.pin_loads_uncollapsed`) is respected.

**One owner:** `scidb.store.variant_pins.effective_default(db, variable)`.

**Consumers**, where an unnamed load gets the default:

- the for_each input loader, for an input with no `Variant(...)`;
- `load()` with no variant kwargs;
- the node-state / expected-invocation predictor. **It must consume the
  default**, or a pinned chain plans red forever while waiting for variants the
  default skips;
- Plot Studio's default variant selection;
- stats' default input resolution.

**Not consumers:**

- `version_id="all"`, record_id lookups, `Inspector`, and explicit `Variant(...)`;
- `AcrossVariants(X)`, which pools every variant on purpose.

### Rules the user decided (2026-09-30)

- **One default per variable** once pinned. With no pin, today's behaviour
  applies: every current variant flows.
- **Strict gaps.** If the pinned variant does not exist at a location, the
  default load returns nothing there and downstream skips that location. It
  never falls back to another variant, because a figure mixing settings across
  subjects is the worse failure.
- **A downstream pin may disagree with an upstream one**, and the nearer pin
  wins for that variable and below. The card flags the disagreement.
- **Sticky.** A new run never moves a pin. Before a GUI run that would write to
  a pinned variable, the user chooses Keep pin / Move pin to the new output /
  Cancel. Terminal runs log an INFO note instead.
- **History.** `_variant_pin(variable, selection_json, reason,
  pinned_at, released_at)`. Moving or releasing a pin sets `released_at` and
  never removes the row.
- **Code versions are stored by hash, read as labels** (2026-12-06). A card
  names a code version by ordinal (`__code__.fn: "v2"`), and ordinals are
  recomputed from the versions that still have records, so deleting or
  restoring a version renumbers the others. A pin stored as `"v2"` used to
  silently select different code after a delete, and the pin could even be
  released because of the wrong variant's deletion. Now `pin_variant` stores
  `"sha:<function_hash>"` (`_stored_form`), and `active_pins` / `pin_history`
  turn it back into today's label (`_live_form`). Every consumer still sees
  labels. Two edge cases: a function with one version left has no code axis,
  so the key is dropped on read; a hash with no records left stays `"sha:…"`
  and matches nothing (a strict gap). Rows written before this fix still hold
  labels and behave as before (beta: no migration). Tests:
  `scidb/tests/test_pin_code_version_stability.py`.

### A replaced Parameter value is not part of the default

*Built 2026-12-16 (`.claude/plan-replaced-values-do-not-flow.md`).* With or
without pins, an input that names no variant never gets a record made with a
Parameter value that is no longer in use. `sheet = "a"` ran, then the
declaration became `"b"` and it ran again: the step below reads b's records. If
`b` has not run for a subject, the step below gets nothing for that subject.

**The rule has one owner**, `provenance.query.replaced_inputs`: the Parameter
feeding the argument, as declared now, does not hold the recorded value, or the
value is unticked. `replaced_value_records` follows it up a record's chain.

| Fact | Who says it |
|---|---|
| What each Parameter holds now | `project.entities.declared_parameters` (the entities file; the GUI gives its registry) |
| Which Parameter a step recorded | `_invocation_input.declared_name` |
| Which Parameter is wired in now, which values are not used for each variable (`parameter-values-per-tab.md`), and which arguments each function takes now (a value passed to a removed argument is not in use, 2026-12-17) | `store.canvas_facts`, stated by `scistack_gui.services.canvas_facts_service` wherever it enters the tab's key scope. A script states none of them |

- It judges by Parameter, never by `fn.argument`: two `read_excel` steps fed by
  two Parameters share `read_excel.sheet_name`.
- The wiring wins over the recorded name, so rewiring a step drops the old
  Parameter's values, and renaming a Parameter keeps its results.
- Nothing is judged when the Parameter is not declared, or when a script passed
  a plain constant (unless its argument was removed).
- It is a filter on record ids after the pin (`VALUES_PIN` in the filter dict),
  because it excludes values and a pin selects one. A value a pin names is kept.
- Nothing is deleted. `Variant(...)`, a pin, `AcrossVariants`,
  `load(version="all")` and `load(sheet="a")` still reach the old records.
- Node state: a replaced value's config is expected to have only what it already
  produced, so new data does not keep its step red.
- Plots and stats order a replaced value's level last, because a layer that
  names no variant opens on the first level. It can still be picked. Ticks do not
  apply there (a plot is on no canvas).

Log line: `replaced_value_records: N of M record(s) left out: [...]`.

**Known limit:** a Parameter that reaches a step through glue is judged by its
recorded name, so rewiring the glue's input is not noticed; replacing or
unticking the value is.

## 3. Delete: real deletion, the one sanctioned exception

*Built 2026-09-30 (Stage 3), pytest not yet run. `scidb/store/variant_delete.py`
(`delete_plan`, `delete_variant`, `tombstones`; the `_variant_tombstone` table is
created at DB init). `Mutator.delete_variant(targets, reason,
expect_fingerprint=)`, `Inspector.delete_plan` / `tombstones`, and the CLI
`scidb delete-variant [X] --card ID | --variant K=V | --constant FN.PARAM=V |
--parameter NAME=V --reason R [--yes] [--fingerprint F]` (a dry run unless
`--yes`) and `scidb tombstones [X]`. Targets are unioned. Card and selection
targets take WHOLE cards, not `records_for_variant`, so older saves of the
variant go too and cannot be promoted back to "latest". `delete_variant`
re-plans inside its transaction and refuses a changed fingerprint. Records
hidden with `exclude_variant` are on no card and are not deleted by a card
target.*

The project never deletes data. The exception is this button, for **erroneous
runs that shouldn't be part of the record** (user, 2026-09-30). **Amended
2026-11-19 (GitHub #26):** the sidebar's right-click Delete is the second
surface, by user decision; both go through this one `delete_plan` /
`delete_variant`, and both are undoable through the trash. Do not add a third
without asking. See `deleting-entries-with-data.md`.

- **Scope:** the variant's records **and everything computed from them**
  (downstream closure). Deleting only the card would leave records whose inputs
  no longer exist.
- **Dry run first:** `delete_plan(targets)` → records per variable with counts,
  and the locations each variable loses. The GUI enables the button only once
  the plan is shown.
- **What is removed:**
  - `<Type>_data` rows, `_record_save`, `_record`;
  - `_invocation_output` edges;
  - `_invocation_input` edges into deleted records;
  - `_invocation`s left with no output, and their `_run_invocation` rows;
  - `_run`s left with no invocation.
- **What survives:**
  - shared `__constant__` / `__pathinput__` records, which other variants use;
  - files written to disk (`generates_file`);
  - runs and invocations that also produced surviving records.
- **Atomic:** one transaction, so a failure deletes nothing.
- **Trash (2026-11-19, GitHub #26):** every deleted row is first saved as
  Parquet in `<db>.trash/<tombstone_id>/` (`scidb.store.trash`, state in
  `_trash`). `restore_deleted` puts it back and re-activates released pins;
  `delete_again` redoes it; `purge_trash` makes it permanent. CLI:
  `scidb restore-deleted ID`, `scidb purge-trash [--yes]`; `scidb tombstones`
  shows each delete's trash state.
- **Tombstone:** `_variant_tombstone` row: variable, selection, counts per
  variable, reason (required), who, when. The database can then answer "where
  did those go?".
- A pin that pointed at a deleted variant is released, with reason "variant
  deleted".

### Removing the value from the canvas Parameter

If the deleted variant's constants still sit in a canvas Parameter, the next
Run all recomputes it. The confirmation therefore offers "also remove
`low_hz=10` from the Parameter".

Deleting one card does **not** by itself retire a value, because another card
may still use `low_hz=10` with different code. So ticking the box widens the
deletion to **every variant of every variable** built with that value through
any port the Parameter feeds. `delete_plan` takes a list of targets for this
reason, and the confirmation lists every affected variable. Removing the value
reuses the existing Parameter-edit path.

**Resolved 2026-09-30 (Stage 4): scidb owns it.** `parameter.parameter_node_name`
(the recorded `declared_name`, else the argument name) is the canvas Parameter
node's identity, so the delete target `{"parameter": N, "value": X}` matches
edges by that rule and needs no canvas wiring. `UpstreamStep.parameter_names`
exposes the same mapping per card. The GUI adds only source facts: whether the
Parameter still declares the value, and whether its file is editable
(`entity_editability`).

## 4. Where things live

| | owner |
|---|---|
| cards (full-chain grouping, selection, distinguishing) | `Inspector.variant_cards` (`scidb/inspect/api.py`), helpers in `scidb/inspect/variant_cards.py` |
| pins, `effective_default` | `scidb/store/variant_pins.py` (planned) |
| delete plan / execute / tombstone | `scidb/store/variant_delete.py` (planned) |
| write entry points | `Mutator.pin_variant` / `release_pin` / `delete_variant` (planned) |
| CLI | `scidb variants X --cards`, `scidb pin`, `scidb unpin`, `scidb delete-variant` |
| GUI backend | `scistack_gui/services/variant_cards_service.py` + `api/variants.py`: RPCs `variable_variants`, `pin_variant`, `release_pin`, `pin_newest_variant`, `delete_variant_plan`, `delete_variant`, `run_pin_conflicts` (built Stage 4) |
| GUI | `components/Variants/VariantsPopup.tsx` (right-click a Variable → Variants), helpers `variantCards.ts`, before-run gate `RunPinGate.tsx` (node Run + pipeline Run). The old Provenance/Variants panels, their header buttons and the `variable_provenance` / `variable_topologies` RPCs were removed (Stage 5) |

## See also

- `variant-space.md`: the coordinate vs the selector, and the three axes
- `variant-provenance-introspection.md`: `trace`, `records_for_variant`, the
  collapse trap
- `function-version-variants.md`: code-version ordinals
