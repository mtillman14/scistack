# Plan: named `where=` filters (named comparisons)

Status: BUILT 2026-12-13, stages 1 to 4 (written up in
`docs/claude/derived-keys-project-store.md`, "A named where="). Stage 5 is
OUT. Stage 3's stored shape was to be settled together; the user then said
"please implement the rest of the stages", so a shape was chosen (a second
table, `_derived_key_comparison`; the project's comparisons are a library a
plot copies from) and is described in that note for review.

Decided by the user (2026-12-13):
- Naming can be in Plot Studio or the header's Derived keys window ("doesn't
  matter"). Built in Plot Studio, Figure > Filters.
- Default outcome names: `True` / `False` (not `Same` / `Different`).
- Stage 5 (pipeline `where=`): left out.
- Also wanted: plot only one outcome's rows (only Ipsi). Built: the "Plot"
  select of a named comparison.

Differences from the draft below:
- The comparison-key editor has ONE home, Figure > Filters ("Named
  comparisons"). It left the layer's Derived keys disclosure, which keeps a
  line pointing to it (both tabs stay mounted: two homes were two copies).
- Title and file name are unchanged (they never named a `where=`); the
  caption says the name.

## The request (user, 2026-12-13)

"The where= filter doesn't get named anywhere. I would like to be able to
name it and reference it by name elsewhere."

Answers to the scope questions:

- Referenced: per layer in the plot, in other plots of the project, in the
  caption / title / exported code, and in Statistics and pipeline `where=`.
- Built on comparison keys ("a named comparison should be built on that"),
  and: "I don't see a Derived keys > '+ Key from a comparison...' UI. Just
  make sure it is visible/accessible."

## What exists today

- `PlotSpec.key_matches = [("muscle_side", "side")]`: the unnamed `where=`
  row (Figure > Filters, `KeyComparisons.tsx`; owner `reduction.MatchKeys`).
  Applies to every layer of the one plot. Caption: `Only where: muscle_side = side`.
- A **comparison key**: `DerivedKey("muscle_side", {"equal": "Ipsi",
  "differ": "Contra"}, compare_with="side")`, named (say `Laterality`). Owner
  `reduce.derived_keys`; same equality as `where=`. Stored on the plot only.
  Its only editor is inside the collapsed "Derived keys" disclosure of a
  layer (Layers tab), which is why it was not found.
- Value filters (`Filter(column, include=[...])`) already work on any key,
  derived keys included.

## The one idea

A named `where=` is **a comparison key plus an ordinary filter on its level**:

    Laterality = (muscle_side compared with SegmentedEMG.side) -> Ipsi / Contra
    where Laterality is Ipsi

One owner of the pair (the comparison key), one owner of "which rows are
kept" (the existing `Filter`). No new filter type, no second definition of
the same pair. `key_matches` stays as the unnamed form.

## Stages

### 1. Name it where the user already is (Figure > Filters)

- Each `where=` row gets **Name...**: it becomes a comparison key (name, and
  names for "agree" / "differ", defaults `Same` / `Different`) plus a filter
  keeping the outcome the row kept (`=` keeps agree, `!=` keeps differ). The
  `key_matches` entry is removed in the same edit, so the pair has one owner.
- Named comparisons are **listed in Filters** (name, the pair, which outcome
  is kept: agree / differ / both), with rename and remove. "+ where=..."
  offers "a named comparison" beside "two keys".
- The Derived keys disclosure keeps its editor but both read the same
  definitions (`derivedKeys.ts` edits, already shared pickers `useKeyPairs`).
- Caption / title / file name / exported code say `Only where: Laterality =
  Ipsi` (the filter's own text; the pair is in the key's definition line of
  the exported code, as today).
- Tests: `derivedKeys.test.ts` (convert, round trip), a scistackplot test
  that the named form keeps exactly the rows the unnamed one did, one e2e
  journey (name a where=, see it in the caption, rename it).

### 2. Per layer

- `Layer.where: list[Filter]` (new field): filters that apply to one layer
  only, restricted to keys the layer's table has. Rail: Layer settings,
  "Rows: all / Ipsi / Contra" per named comparison.
- Owner: `reduce.layers` applies it while building that layer's table, with
  the same `Filter` step the figure's filters use. Log per layer:
  `[layers] <name>: where Laterality = Ipsi: n -> m row(s)`.
- A layer filter and a figure filter on the same key that keep nothing
  together is a figure warning.

### 3. Other plots in the project

- The project store (`scidb.store.derived_keys`, table `_derived_key`)
  accepts comparison keys: `compare_with`, and when a side is another
  variable's column, which variable and column (so opening the key in a
  plot joins it). This is the "to be designed later" item in
  `docs/claude/derived-keys-project-store.md`.
- A plot switches a project comparison on by using it (filter, colour, one
  line per); the plot's own definition still wins by name, as for mapping keys.
- The project dialog (header > Derived keys) lists and edits them.

### 4. Statistics

- StatStudio reads the same derived keys (it already reads mapping keys:
  `scistackstats/tests/test_derived_keys_stats.py`), so a named comparison
  is a factor or a row filter there with no new concept.

### 5. Pipeline `where=` (recommend: NOT in this plan)

`for_each(where=...)` selects **locations** (schema ids). `muscle_side =
side` compares a **column name** of a wide table with a value at the
location: it keeps some columns of a record, not some records. It has no
meaning as a `for_each` filter without also defining what a function is
handed (a table with half its columns). That is a separate design. What
would carry over cleanly is a comparison of two keys / variables that both
live at the location level; say if that narrower case is wanted.

## Order and size

1 is small (frontend edits + one caption path) and gives the name. 2 is one
new field with one owner. 3 is the store change and needs a decision on the
stored shape of a joined side. 4 follows from 3. Suggest building 1 and 2,
then deciding 3's stored shape together.

## Open questions

1. Stage 5: leave out, or build the narrower location-level case?
2. Default outcome names when naming a row: `Same` / `Different`, or ask?
3. Should naming be required for new `where=` rows, or stay optional?
