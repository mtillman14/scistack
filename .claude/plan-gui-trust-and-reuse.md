# Plan: trust what a tab shows, and reuse an analysis on another tab

*2026-12-24. Source: rebuilding afl.duckdb through the GUI and building the 5x
STS tab by copying 6MWT steps (29 logged issues; numbers below are that log's).
The user approved the order and asked for it to be done unattended, ending in a
release. Simplest version of each; nothing here migrates stored data.*

## Stage 1: bugs that lose or misplace data

| # | What the user saw | Fix | Layer |
|---|---|---|---|
| 18 | `meanStdStruct` for EMG saved the mean, not the SD, and said success | a node's outputs are compared only with recorded orders that name one of them | GUI `run_output_types` |
| 2 | a step whose glue has an extra Parameter could not be re-run | the canvas's extras always win over recorded values | GUI `derive_target_for_node` |
| 29 | "Two nodes are wired the same" after every run of a copied step | only nodes on ONE tab are duplicates | GUI `node_identity` |
| 26 | adding a second path alias erased the first | the panel sends the one change; the backend merges it into the declaration | GUI `path_input_service` |
| 20 | one STS file saved as 15 trials | a loader never takes values for a key its path cannot supply from the database | scidb `foreach_prepare` |
| 21 | STS data saved with no task | a loader on a tab within ONE task saves that task when the output's other records name it | scidb `foreach_prepare` |

Decisions made here:
- D1 (#20): the key is left blank ("not recorded"), not asked about. A run has no
  dialog, and "not recorded" is already a value every step and view handles. Only
  when the path supplies at least one other key: a fully static path keeps
  running once per location.
- D2 (#21): only when other records of the output name the key. Demographics,
  saved per subject on a tab within a task, must stay per subject.

## Stage 2: green means this tab's data

- #16 a variable's count on a tab covers only the tab's Within. With nothing
  for this tab it says "none here" and has no colour. Not red: a colour is the
  same from every tab (user rule, 2026-12-21).
- #18b a run that leaves one of the step's outputs unsaved says so in its output.
- #13 dropped: the node is already red while its input is outdated, and the
  user removed the "from outdated inputs" wording earlier.
- Found while testing stage 1: a place holding only "not recorded" data was
  also planned as "all trials", which nothing can fill, so the step stayed red
  after every run. Fixed in scidb `planned_locations`.

## Stage 3: see where files will be saved

- The PathInput panel lists the files found and the location each is saved at.

## Stage 4: reuse on another tab

- #24 paste reconnects a copied node to a PathInput, Parameter or variable of
  the same name already on the target tab. Only between different tabs (on the
  same tab it would make exact duplicates), and only when there is exactly one
  such node; the rest are listed in a message.
- #22, #23 "Pasting…" while it runs; pasted nodes land clear of existing ones;
  the canvas zooms out far enough to show a large tab.

## Stage 5: messages

- #28 a dismissed notice stays dismissed. #3 the submodule Run dialog names the
  reason, not "500". #14 "function not found" names the file that was skipped.

## Not in this plan

The run history's "This pipeline only" listing other tabs' runs of a shared
submodule (#16), graph build time (#27; measure first), 0 combos in the dialog (#4), 2000 vs
2000.0 in glue extras (#11, mixed MATLAB/Python only), a "Reuse for another
task…" wizard.

## Risks

- #20/#21 change where NEW loads are saved. Existing records are untouched.
- #29 keeps attribution as it is; only the warning is per tab.
