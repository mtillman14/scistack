# The data view's variant picker and column headers

How the Data popup (▦ Data, `DataView/DataViewPopup.tsx`) chooses which
variant of a variable it shows, how the GUI's choice comes back to scidb, and
which column header each view uses. The wider data view (rows, cells,
roll-up, states) is in [pipeline-status.md](pipeline-status.md).

## Owners

| Concept | Owner | Consumers |
| --- | --- | --- |
| Which variant is shown, the choices, the newest run | `scidb.provenance.data_view._variant_choice` | `DataViewPopup` picker, "Run report ▸" |
| Are two variants the same (record grouping) | `scidb.run.bindings.variant_signature` | everything that groups records |
| Does a selection asked by the GUI name this card | `data_view._same_selection` | `_variant_choice` only |
| The variant cards (numbering, labels, "current") | `scidb.inspect.variant_cards.build_variant_cards` | the picker, the Variants popup, the canvas |
| A column's header text | `dataView.ts` `columnHeader` | `DataViewPopup` |

## Which variant is shown

A variant picker appears only when the view is **focused on one variable**
(`variables` names exactly one). The full view has none, and the reply's
`variant` is `None` there.

`_variant_choice(db, name, asked)` decides:

1. **The asked one**, when the request's `variants` names this variable.
   `{}` means "every variant pooled" (`selected` = `None`).
2. Otherwise, **the current variant** when exactly one card is `is_default`.
3. Otherwise **every variant pooled**.

The GUI's state (`DataViewPopup`'s `variant`) mirrors that:
`undefined` = let scidb pick (rule 2/3), `{}` = pooled, else a card's
`selection`. Entry points that pass a variant:
The step view's Last run (an output's variant button) passes the run's selection.
Every other entry passes none. Focusing another variable (a column header,
"◂ All variables") resets it to `undefined`.

## The wire round trip (the bug this doc was written for)

The picker's options are the reply's `choices`, each with its `selection`.
Picking one sends that `selection` back as `variants: {name: selection}`.
On the way it goes Python → JSON → browser → `JSON.stringify` → Python.
**JavaScript writes the float `2.0` as `2`.** So a card whose selection is
`{"k": 2.0}` comes back as `{"k": 2}`.

`variant_signature` is sorted JSON text, so it reads those as two different
variants (`'{"k": 2.0}'` vs `'{"k": 2}'`). Until 2026-12-03 `_variant_choice`
matched the asked selection to a card by that text. No card matched,
`selected_card_id` came back `null`, and the picker snapped back to
"All variants (pooled)". The default path (rule 2) never crossed the wire,
so opening a variable's view showed the right variant, but choosing any
variant in the picker did not.

The fix, in scidb (not the GUI):

- `_same_selection(a, b)` compares the **decoded** signatures
  (`json.loads(variant_signature(x))`), so `2 == 2.0`, and a tuple and a list
  are equal.
- When a card matches, `selected` becomes **the card's own selection**
  (Python values), so `location_status` filters the column's records exactly
  as the card counted them, not with the wire's rewritten values.
- When an asked selection matches no card, a `Log.warn` names the asked
  selection and every card's selection. That line is the first thing to check
  if the picker snaps back again.

`variant_signature` is deliberately not changed: it is the record-grouping
identity used across scidb, and loosening it there would change grouping.
`_same_selection` answers a narrower question ("does what the GUI sent back
name this card") and has one consumer.

Regression test:
`scidb/tests/test_pipeline_status.py::TestDataViewVariants::test_a_selection_asked_back_over_the_wire_still_names_its_card`.
It rewrites the float the way `JSON.stringify` does, then asks.

### Generalising

Any GUI control that sends a scidb value back for comparison has the same
risk: floats that are whole numbers, tuples, and non-JSON values (`default=str`
on the Python side). Where possible, compare decoded values, or send an id
(here a `card_id` would also work) instead of the value itself.

## Column headers

`columnHeader(column, focusedOnOne)`:

- **Focused on one variable** (`variables !== null && columns.length === 1`):
  the column says `status`, because the title already names the variable.
- **Every other view**, including the full ("All variables") view with a
  single column and a step's several outputs: the variable's name.

Until 2026-12-03 the rule was `columnCount === 1`, so a full view with one
column was headed "status". The hover tooltip always named the variable.
Test: `dataView.test.ts`, "focused on one variable the column says status".

## Logs

| Where | Line |
| --- | --- |
| scidb | `[data_view] <var>: N variant(s); showing V2 (asked) …`. `selection {...} (asked)` instead of `V2` means no card matched |
| scidb | `[data_view] <var>: asked selection … names no variant card; cards: …` |
| GUI console | `[DataView] variant V2 …` on pick; `[DataView] 1 column(s) … ; variant V2` on reply |
