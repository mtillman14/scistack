# A Parameter's values, tab by tab

Plan: `.claude/plan-parameter-value-per-tab.md` (user decisions 2026-12-27).
Values and history: `scistack-gui-pending-constants.md`.

One `sheet_name` runs "ROM" in the ROM tab and "MMT" in the MMT tab.

- **The declaration** (entities file or source) says which values EXIST.
- **A tab's choice** says which of them that tab USES. "Chosen" means typed or
  ticked while in that tab.

## The rule

Owner: `domain/parameter_values.py`, `ParameterValues._decide`.

1. A tab that has chosen uses exactly those values.
2. A tab that has not uses the only value there is.
3. Several values and some tab has chosen: a tab that has not cannot run
   ("no value in this tab yet").
4. No tab ever chose: every value, everywhere. Code-only projects stay here.

Around the edges:

- A chosen value that is no longer declared is ignored, and the message names it.
  It never falls back to another tab's value.
- An empty choice (everything unticked or removed) means no value here.
- `6.0` is `6` (`is_one_of`, the one text comparison).
- A step inside a submodule uses the tab it is run from (`domain.tabs.tab_for`).
- A run that names no node takes each step with its own tab's values. A step whose
  tab cannot be told is refused when the tabs differ.

## Edits

Owner: `services/parameter_service.edit_in_tab`; the request says what it does
(`action`).

| Action | This tab | The declaration | Other tabs |
|---|---|---|---|
| `add` (typed) | gains the value; a tab that was only sharing REPLACES, with a note | gains it | unchanged |
| `remove` | loses it | loses it when no other tab uses it | unchanged |
| `tick` / `untick` | gains / loses it | unchanged | unchanged |
| `replace` (Generate) | exactly these | old ones no tab uses go | unchanged |
| `edit` | new text | new text | changed too, wherever it was used |

**Choosing in one tab never changes another.** A tab holding the Parameter that has
not chosen, and would now run with something else, gets what it had saved as a
*kept* choice (`Choice.kept`). A kept choice was not made there, so the first value
typed in that tab still replaces it.

A PUT without `action` writes the whole declaration (scripts, the API).

## Who reads it

Ask for a `ParameterValues` and never read the registry's values directly:

| For | Use |
|---|---|
| a run or a plan of one node, MATLAB commands included | `ParameterValues.for_node(db, node_id, view)` |
| a canvas, an export | `ParameterValues.for_canvas(db, canvas)` |
| glue extras | `with_glue_values` puts the values on the binding |
| why a step can't run | `problem(name)` (Runs list, Step view, node, panel) |

**Replaced values downstream** (`variant-pins-and-deletion.md`): the canvas fact
`unused` is `{variable: {Parameter: [value]}}` with `"*"` for the rest. It is per
variable because the MMT tab may read a table the ROM tab makes: "ROM" is not used
by the MMT tab, but it is still the current value of that table.

## Storage

`_intent`, aspect `parameter_values`, subject the Parameter, scope the tab id
(`intent_store.parameter_choices` / `set_parameter_choices`). Undo covers it with
the file edit. Duplicating a tab copies its choices, a submodule set up before it is
placed hands them to its first tab, and an export carries `parameter_choices`.
There is no list of hidden values any more: unticking is a choice of the others.

Log: `grep '\[parameter-values\]' scistack-debug.log`: what each argument got and
why ("chosen in tab ROM", "only value"), and every edit with the tabs it touched.

Tests: `test_parameter_values_per_tab.py`, `test_parameter_values_as_before.py`
(same runs as the unticked-values list it replaced), the browser journey
`test_parameter_values_per_tab_journey.py`.
