# Plan: end-to-end regression for the red XSENS submodule

Test: `scistack-gui/tests/e2e/test_xsens_submodule_journey.py`
Oracle (plain Python, no scidb): `scistack-gui/tests/e2e/xsens_oracle.py`
Step code: `scistack-gui/tests/e2e/projects/xsens_submodule/xsens_steps.py`

## The workflow it follows (scistack-debug.log, 2026-12-08)

1. Wizard: new database `xsens`, schema `subject, trial` (trial undeclared).
2. On main: PathInput `data/{subject}/6mwt-{trial}.csv` over zero-padded files
   (S01: 001-003, S02: 001-002) -> `load_xsens` -> RawXSENS -> `filter_xsens`
   -> FilteredXSENS, all wired by mouse.
3. Box-select, "Extract 5 nodes to submodule" `xsens` (the user's
   `extract_to_submodule`). The PathInput becomes the submodule's input port.
4. Inside the submodule: ▶ Run `load_xsens`, ▶ Run `filter_xsens`.
5. Back on main: select the PathInput, tick Numeric for `trial`, confirm the
   respelling.
6. ⋯ > Clear data…, type `clear`.
7. ▶ Run on the submodule node, then ▶ Run in the plan preview (the user's
   `start_pipeline_run`).

## Checkpoints (each saves `<name>.png` beside server.log)

| | What it reads | Expected |
|---|---|---|
| X1 | `data-run-state` of both steps; ▦ Data cells (`data-variable`/`data-state`); Preview… numbers at S01/001 and S02/002 | green; every location present at "001".."003"; knee values = oracle |
| X2 | `key-numeric-trial` checkbox | ticked |
| X3 | submodule `data-run-state` | red |
| X4 | submodule + both steps green; one `filter_xsens` node; ▦ Data lists "1".."3" present and no "00x" row; Preview numbers | green; values = oracle; no graph notice after the re-run |
| X5 | database file (server stopped) | records with data exactly at the canonical locations, values = oracle |

## Verified

- With every fix: passes in about 47 s.
- With Part A reverted (`realized_inputless_invocations` without
  `has_data_sql`): fails at X4 with the submodule, `load_xsens` and
  `filter_xsens` red. That is the reported bug.

## Frontend hooks added for it

- `data-run-state` on function nodes (`FunctionNode.tsx`) and submodule nodes
  (`PipelineNode.tsx`, which also gained `data-testid="node-submodule"` and
  `data-label`).
- `data-testid="key-numeric-<key>"` on the Numeric checkbox
  (`PathInputSettingsPanel.tsx`).
- `data-variable` / `data-state` on ▦ Data cells (`DataViewPopup.tsx`).
- `data-testid="data-preview"` / `"data-preview-rows"` (`DataPreviewPopup.tsx`).

## A bug the journey found on the way (fixed)

A node stayed red after its first successful run inside a submodule: the
refresh started by `dag_updated` joined a `get_pipeline` request sent before
the run saved (`api.ts` coalescing). A change notice now ends sharing
(`frontend/src/requestCoalescer.ts`, unit-tested; docs/claude/gui-debugging.md).
