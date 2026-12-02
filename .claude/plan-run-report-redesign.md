# Plan: Run report popup redesign (2026-12-02)

Files: `scistack-gui/frontend/src/components/RunReport/*`,
`scistack-gui/frontend/src/components/DataView/*`,
`scidb/src/scidb/provenance/{run_report,run_summary,whats_new,findings,status,data_view}.py`,
`scidb/src/scidb/inspect/variant_cards.py`, tests + `docs/claude/run-report.md`.

## Findings

- Two verdicts: run summary (`RunSummary.verdict`: ok/partial/failed/
  cancelled/stopped/nothing_ran, icons in frontend `VERDICT_ICON`, NOTE 4
  violation) and step verdict (`status.run_verdict`, "Did it work?").
- Run picker already defaults to the run opened (`target.tabs[i].runId`); a
  right-click opens on the newest run. Keep.
- "What's new?" (`whats_new.py`) only ever adds: first-ever saves in the run,
  plus resaves, plus composition before → after.
- "What looks odd?" mixes stored run findings (`findings.py`: empty / all NaN /
  NaN introduced / shape mismatch / outlier) with `run_report._data_attention`
  (per stored column: differing shapes, NaN cells). A dict of vectors is
  stored one column per field, so every field with varying lengths is
  flagged "different shapes".
- Inputs card lists Variable inputs only; constants, PathInputs and selectors
  sit in "What was it run with?".
- Variant ID = `VariantCard.ordinal` (V3, display), `card_id` (identity),
  `selection` (pin dict; `records_for_variant(variable, selection)`).
- Data view `variants=` is a branch-params filter only (no code version / run axes).

## Changes

1. **Status banner (one owner).** scidb `run_summary` owns `VERDICT_GLYPHS`,
   `VERDICT_LABELS`, `VERDICT_MEANINGS` (like `status.MEANINGS`); report wire
   carries them; frontend `VERDICT_ICON` deleted. Big coloured banner at top:
   glyph + label + status line. Hover = legend of every verdict glyph + name +
   one-line meaning. The step verdict's reasons ("Did it work?") become
   bullet lines under the banner (kept: they link to the Data popup).
2. **Run picker**: unchanged behaviour (defaults to the opened run).
3. **Header line**: duration, run id, origin (GUI / script / MATLAB) kept.
4. **Changed schema key combinations** (replaces What's new): per output,
   locations ADDED and REMOVED vs the comparison baseline (see Q1), each with
   a reason: `new data` (first record at that location), `included again`
   (an exclusion lifted), `excluded` (a new exclusion). Compact lines via
   `inventory.describe_locations`. Owner: new `scidb.provenance.combo_changes`
   (replaces `whats_new`; GUI only consumer).
5. **What looks odd? by data kind** — one owner,
   `scidb.provenance.findings.shape_rule(kind)`, used by both the run-time
   checks and `run_report._data_attention`:
   | kind | odd when |
   |---|---|
   | scalar numeric | outlier (> 5 MAD), as today |
   | vector | never for length (lengths vary by design) |
   | 2D matrix | column count differs (rows may vary) |
   | N-D array | shape differs |
   | dict / table | the field set differs (a field present at some locations, missing/blank at others) |
   | string | nothing shape-related |
   Empty / all-NaN / NaN-introduced stay for every kind.
6. **Inputs: every input kind.** One row per function parameter: kind badge
   (Variable / Parameter / Constant / PathInput), its value or variable +
   variant(s) + selector. Moved out of "What was it run with?" (which keeps
   function version, run options, where, on_error/skip/save).
7. **Outputs**: name, data kind (`describe_data_kind`), shape summary (from
   the records once read: e.g. "Fx, Fy: vectors of 900–1,200"), the
   variant(s) this run wrote (`V3 · low_hz=20`), and an **Open in Data ▸**
   button per output (per variant when several). Counts dropped here.
8. **Combinations section removed** (the Data popup is the per-location view;
   failed / no-data locations are its ✕ / ↓ cells).
9. **Variant-aware Data popup.** `DataViewRequest.variant = {variable,
   selection, ordinal}`; scidb `status.variable_status` filters with
   `records_for_variant(selection)` (the card's own invariant) instead of the
   branch-params filter. The focused header shows a variant picker
   (`V3 · low_hz=20 ▾`, from `variant_cards`) and **Run report ▸** for that
   variant's newest run (`card.runs[0]`).

## Logging / tests

- `[combo_changes] run=… var=… +N (new data a, included b) −M (excluded c) vs run=…`
- `[findings] shape_rule kind=… -> …` debug per variable.
- `[RunReport] open data view var=… V3`; `[DataView] variant V3 selection=…`.
- pytest: combo_changes (new data, include lifted, new exclusion);
  shape_rule per kind (dict of vectors with varying lengths not flagged,
  dict missing a field flagged); data_view with a selection returns only that
  card's cells; run report inputs include constants and PathInputs.
- node: verdict legend from the wire; inputs rows; outputs button builds the
  request.
