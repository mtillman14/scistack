# A replaced Parameter value's records are not used by later runs

Status: approved 2026-12-16, questions answered. Built 2026-12-16
(how it works: `docs/claude/variant-pins-and-deletion.md` §2). Direction decided by
the user (option A): "If I replace a value rather than tacking on a new one,
then clearly the replaced value should no longer be used in future runs."
Follows `plan-parameter-current-values.md`, which fixed which value a step RUNS with.

## The problem

`sheet_name_demographics` goes from `"Demographics"` to `"Demographics_v2"` and
`read_excel` runs again. `compute_bmi` below it then runs on both tables and saves
two BMIs per subject. Seen 2026-12-16 with a script `for_each`: 2 iterations for one
subject. The same run from the canvas is not tested yet (stage 1 does).

## The rule

A record is **out of date by value** when any step above it took a constant from
declared Parameter P, P is declared now, and that value is not one of P's values.
As built, P is the Parameter wired into that argument now when the canvas says, else
the recorded one: otherwise renaming a Parameter would look like rewiring its step.

An input that names no variant never gets such a record. Nothing is deleted.

| Change | Steps below use |
|---|---|
| `20` replaced by `30` | 30's records only |
| `20` becomes `[20, 30]` | both |
| `[20, 30]` becomes `30` | 30's only |
| `30` put back to `20` | 20's again, without re-running it |
| value unticked on the node | not that value's records (decision 1) |
| step rewired from Parameter A to B | only B's records (decision 2) |
| P not declared, or a plain script constant | unchanged: nothing says it was replaced |

Asking for an old value still works: `Variant(X, ...)`, a pin, `AcrossVariants`,
`load(version="all")`, and `load(sheet_name="Demographics")`.

If the new value has not run at a location yet, the step below gets nothing there.
It does not fall back to the old record (same as pins, "strict gaps").

This also covers the 52 ROM rows saved as `Demographics`: they were recorded under
`sheet_name_demographics` with `ROM`, which it does not hold.

## Where it lives

scidb, in the existing owner of "which variants does an unnamed input get":
`scidb/store/variant_pins.py`. The run loader, `load()`, node state, plots and stats
already read it, so they cannot disagree. No GUI code decides this.

- The Parameter's name is already stored per recorded step (`declared_name`), all
  the way up the chain. No schema change.
- "Is this value current" is `entities.is_declared_value` (MATLAB's 6.0 is 6).
- A pin is a filter of one value per key; this is an exclusion that may allow
  several. So it is a second step after the pin, on record ids, not a fake pin.

## Stages

1. **Failing tests first**, in scidb and through the canvas run endpoint: the table
   above; two steps down, not just one; the two-`read_excel` project with a step
   below each, on one tab and on two.
2. **One source of declared values for scidb.** The entities file is readable there
   (`load_for_project`). Parameters declared in a Python module are only known to the
   GUI's registry today. Check this first: it decides how the values reach scidb.
3. **The rule**, in `variant_pins`, used by the loader and `load()`. One INFO line per
   input naming how many records were left out, the Parameter, and the old value.
4. **Node state** reads the same answer, so a step below is not "up to date" while its
   only records came from the replaced value, and not red forever either.
5. **Plots, stats and the Variable node's "current" card** follow. Check each one
   reads the owner; fix any that does not.
6. **Unticked values and rewired steps** (decisions 1 and 2), after 1-5 work.
7. Docs: `variant-pins-and-deletion.md` §2.

## Risks

- Speed: the chain walk runs per unnamed input. `branch_params_batch` already does a
  walk; reuse it, and skip everything when no record names a declared Parameter.
- Unticked values and wires are canvas state, which scidb does not read. The GUI has
  to hand them to the one rule as facts; it must not filter records itself.
- Unticking is per canvas. A step below runs from one canvas, so that canvas's ticks
  apply. A script run has no canvas: only declared values apply to it.

## Decisions (user, 2026-12-16)

1. **Unticking** means "not used in future runs": steps below stop using that value's
   records too, not only the step the Parameter feeds.
2. **Rewiring** a step to another Parameter: steps below use only the records made
   with the new one.
3. **Plots** start with current values' results only; replaced values stay selectable
   in the Variants picker.
4. A location where the new value has not run yet is skipped. No falling back to the
   old record.
