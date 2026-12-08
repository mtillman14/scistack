# Plan: a skipped run refreshes non-identity details (option B)

Follows `.claude/plan-rerun-skip-and-ragged-pathinput-combos.md`. Decision
2026-12-08: keep skip_computed on by default (option B), document the
edited-file gap, and make a skipped run record what a reproduced run records.

## Problem

A skipped combination writes nothing, so details that are not part of
invocation identity keep the earlier run's version: step name (`_run_step`),
declared parameter names (edge `declared_name`), PathInput spec (moved folder),
the run row (history lists one run), and output order. Results are correct;
labels, paths and history lag. 12 scidb tests fail on this.

## Approach: reuse the one writer

`provenance.save.record_run` already handles a run that reproduces existing
invocations: graph `ON CONFLICT DO NOTHING`, and it appends `_run`,
`_run_invocation`, `_run_step`, `_run_outputs`, the declared names and the
PathInput spec log. All appends (append-only rule holds).

1. `provenance.done.done_combos` also returns each done combination's existing
   output record ids (same query, one more column).
2. Skip path (`_apply_pre_combo_hook` and the save stage): for the skipped
   combinations, build `GraphRecord`s for those existing outputs with the save
   path's own metadata builder (`foreach_save._row_save_metadata`, so the
   identity-drift check in `record_run` holds by construction) and pass them to
   `record_run` with the run's run_id, parameter_names, path_input_specs,
   output types. Only when save=True; never for dry run / Try.
3. Output order is NOT refreshed: a changed `outputs=` order would make the
   handles claim an order the stored values do not have. Instead the skip
   check treats "latest recorded order for this invocation differs" as not
   done (recompute). Invocation ids unchanged.
4. GUI: checkbox tooltip adds "Turn off after editing a file a function reads".

## Logging

INFO `[skip-refresh] <fn>: N skipped combination(s) recorded on run <id>
(step=..., names=..., specs=...) in X ms`; DEBUG per output order mismatch
`[recompute] ... outputs order changed (A,B -> B,A)`.

## Tests

The 12 failing tests become the checks (test_run_step, test_parameter_declared_names,
test_save_path_append_only, test_variant_provenance, test_output_order_recorded,
test_pathoutput_variants, ...); only the edited-file tests
(test_reload_supersedes_changed_file, test_latest_same_invocation) stay
`skip_computed=False`, the documented gap. Plus: a skipped run appends no data
row, and a dry run / Try records nothing.

## Open

Whether the hook (still deciding) or the set query supplies the skipped
outputs: the set query, since it already has the invocation ids. If they ever
disagree, `[skip-shadow]` says so.

## Status (2026-12-08)

Implemented as planned:
- `provenance/done.py`: `skipped_graph_records`, `output_order_change`
  (`_present_outputs` shared with `done_combos`).
- `foreach_prepare._apply_pre_combo_hook` returns the skipped combos
  (`_ForEachState.skipped_combos`); a changed order skips nothing.
- `foreach_save`: skipped records ride the run's `record_run`;
  `record_skipped_only` when nothing was computed (never fails the run).
- MATLAB `for_each.m` 0-combo path passes `save=do_save`.
- GUI tooltip warns about edited files.
- Tests: `scidb/tests/test_skip_refreshes_run_details.py`, bridge
  `test_all_skipped_save_records_the_run`; the previously failing tests pass
  unchanged, except forced re-run pins (edited files, PathOutput path
  observation, EachOf where that matches all, run report "resaves").
