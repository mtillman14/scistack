# Plan: a plot_ function returns its figure; SciStack saves it

Status: built 2026-12-16, all four stages. MATLAB's `.m` side has not been run
(no MATLAB on the machine it was written on); its bridge is tested.

What differs from the plan below:
- The default root folder is `plots/` (user), from `[outputs] folder`. It
  applies to any relative figure template, for `plot_` steps only.
- The default template is `{name}/{auto}.png`; `{auto}` is settled by
  `foreach_prepare.settle_figure_template`. `{auto}` also works in a stated one.
- "Which input variables" is a column of the database's own variant rule
  (`figure_inputs` in `scidb_record_variant()`).
- Found by the browser test and fixed: a step that makes one call over the
  whole dataset stayed red after every run; Plot Studio refused a placed node
  right after its first Run, because the node had just been given its permanent id.
Background: `docs/claude/plotting-leaf-nodes.md`, `custom-plot-kinds.md`,
`input-markers-colname-pathinput-pathoutput.md`.

## Problem

`def plot_joint_mmt(group_df, group=..., muscle_pairs=...)` cannot run.
`_endpoint_policy` demands a `PathOutput` input, and `_make_plot_wrapper` hands
it to the function as an argument, so every `plot_` function must declare a
path parameter it does not use. On the canvas the path field is drawn on an
unwired argument, so a function with none has nowhere to state one.

## The rule

- A `plot_` function returns its figure. scidb names the file and saves it.
- A function that declares a path parameter still receives the path.
- Where the file goes and what the figure is called are settings of the node
  (or of the `for_each` call), and both have defaults.
- It is a setting, not an output node: a step makes one named figure per
  iteration, so an edge would carry no choice.

## Design

| Concept | Owner |
|---|---|
| The default name | `figure_identity.default_output_name` (exists) |
| The default template | new `figure_identity.default_path_output(fn, keys)` |
| The key a path has when no argument takes it | new constant `figure_identity.FIGURE_PATH_PARAM` |
| Whether the function receives the path | `foreach_load._make_plot_wrapper` |

1. **Default template**: built from everything that tells two figures of one
   function apart, in this order: input variable names, constants passed to the
   call, iterated keys. Example: `plots/joint_mmt/MMT_df_parsed_S01.png`. It is
   always the same for the same call, whatever ran before. Uses the existing
   `{param}` tokens (`foreach_prepare._name_inputs_in_paths`). Two column
   selections of one variable need different labels too.
2. **Undeclared path**: a `PathOutput` under a name the function does not
   declare is kept for saving and dropped before the call. Its key is
   normalized to `FIGURE_PATH_PARAM`, because `{param: name}` is part of call
   identity and an arbitrary spelling must not change ids.
3. **Identity**: functions that declare a path parameter keep their ids, so
   nothing already recorded becomes stale.
4. **No guessing**: the default applies only when every required argument is
   filled. If `filename` is declared and unfilled, the run is refused and names
   it, so a forgotten data input never silently receives a path.

## Stages

1. **scidb.** Default and undeclared paths, with an INFO line giving the
   template and whether it was stated or defaulted. `figure_preview
   ._with_output_path` uses the same owner. Check that scifor accepts an input
   the function does not declare. Refusals raise as setup errors, so the journal
   stops saying "SciStack internal error, not caused by your code".
   Tests: no path at all; undeclared path; declared path unchanged with the same
   call id; function that saves its own file; `save=False`; unfilled `filename`.
2. **GUI.** An **Output** section on a Python `plot_` node: figure name, path
   template, the default shown as placeholder text. Same stored statement
   (`pathOutputs` / `pathOutputNames`), so no migration. A declared, unwired
   path argument is filled from this section too.
   Two nodes of one function keep one figure name; their inputs tell them apart
   (decision 2). Copies of a saved plot still get their own names, as today.
3. **Template and docs.** `plot_function_template` drops `filename`; update the
   docs above.
4. **MATLAB, later.** Arguments are positional there, so
   `plot_endpoint_call` has to leave the path out of `varargin` by `nargin`.
   Until then MATLAB keeps today's rule.

## Decisions (user, 2026-12-16)

1. **Upstream variants**: add `{variant}` automatically, only to a default
   template and only when two variants in the call would share a file. A stated
   template still errors.
2. **No `name=` needed to tell figures apart.** The input variables and the
   variant do that. `name=` stays optional, for choosing a figure's name.

## What decision 2 needs (tested 2026-12-16)

One function, one figure name, separate `for_each` calls:

| Calls differ by | Records today | Files today |
|---|---|---|
| input variable (`VarA`, then `VarB`) | **the second supersedes the first** | separate only if the template has `{y}` |
| constant (`color="r"`, then `"b"`) | both current | separate only if the template has `{color}`; **`{variant}` does not cover the call's own constants, so the file is overwritten** |

- Files: the default template above covers both rows.
- Records: `provenance.query.variant_keys_batch` ("THE variant of each record",
  rule owned by the database function `scidb_record_variant()`) must count the
  input variables' names for a figure record. Limited to figures: for data
  variables, the rule stays as it is. Figures superseded under the old rule
  become current again, so check what that does to existing projects.
- Loading: `load_figure("joint_mmt", subject=1)` then finds one figure per
  variable. It needs a way to say which, and its docstring promises a list where
  it now raises `AmbiguousVersionError`.

This is part of stage 1, with tests for each row of the table.
