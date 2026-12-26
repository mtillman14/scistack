# A submodule's bar, its "why" line and its Step view

Built 2026-12-26 (`.claude/plan-submodule-step-view.md`). The user: "A submodule was red and I couldn't
tell why. And there were 44 records in the output variables and I couldn't easily tell the status of each
record like I can in one function node's Step view."

## The rule: the worst step behind a record

Owner: `scidb/provenance/step_group.py` (`group_status`). It reads verdicts already made; it asks the
database nothing.

A group of steps is judged by what comes **out** of it. One record of an end result takes the worst state
of any step inside that leads to it, at the same place:

- Order (the four colours of a coverage bar): failed, then not there yet, then out of date, then up to
  date. On a tie, the step furthest upstream.
- It looks **past** steps that are up to date: the step above can have failed on its last run while its
  older result is still there and everything below it is "up to date".
- Places match on the keys both have: a cycle reads its trial; a subject mean reads every trial under it.
- "Missing" and "no file to load here" count only for a record that is itself not there. A loader with no
  file at 18 places is not why an existing record failed.
- An excluded place stops the walk and is counted nowhere.
- A cause outside the group is not searched for. The cell's own sentence names the variable.

One place counts once, by its worst end result, as for a function node with several outputs.

`GroupStatus`: `verdict` (counts and sentences, the same shape as a step's), `variables`, `cause_of(place)`,
`starts_at` (steps to look at first: those that need running, then the worst), `to_run` (in order).

## What the node carries

Owner: `scistack_gui/services/submodule_status_service.py` (`describe`), from the verdicts the canvas build
has already made (`attach_step_verdicts` returns them in full). No query of its own.

| field on the `pipelineNode` | what it is |
| --- | --- |
| `inside` | its steps and nested submodules in order, each with state, sentence, `judged_as`, `waits_on` |
| `output_variables` | the variables that come out of its output ports (`domain.ports.port_sources`) |
| `group` | the bar's counts, "Starts at", "Run, in this order" |
| `why` | the line under the bar: the step to look at first, or "waits on X, not up to date" |

`outputs` is still the node's **port names** (its connection points). Don't put variables there.

The steps are the ones the node's colour is made of (`scope_service._steps_inside`), so list, bar and
colour can't disagree. With no output port, the end results are what no step inside reads.

**Red without a step to run**: a node is also red when something it reads is not up to date
(`graph_service._colour_nodes`, `waits`). Then nothing inside needs running, and `why` says what it waits on.

## The panel

`StepView/SubmoduleView.tsx`. The list is the node's own data. The table is asked for:

- `data_view` part `submodule`: each step is judged on its own `judged_as`, inside its own canvas's key
  scope, under one shared read; then `Inspector.steps_view` (`data_view.steps_view`) makes one table. Columns
  have a `role`: `input`, `output`, `inside`. The switch shows or hides `inside` ones, in the browser only.
- `run_report` part `latest`: each step's newest stored run, the one its own view opens on.

A step opened from the list is read from the submodule's node (`findInside` in `StepView/submodule.ts`), so
the canvas doesn't move and the step isn't judged as "every use of this function". The same lookup serves a
step reached from a run summary.

## Asking less

`sciduckdb/read_memo.py`: inside `current_record_snapshot`, the same question with the same values is
answered from memory. Any write, rollback or table change forgets everything. Never remembered: queries with
a clock, a random value, a sequence or a file, and answers over 50 000 rows. Judging 8 steps of a real
project asked 672 queries, 355 of them exact repeats.

## Lines to grep

| line | says |
| --- | --- |
| `[submodule] placement … bar …; why: …; waits on …; N hidden step(s) left out` | what each node shows |
| `[submodule_view] … step(s) judged in … ms; {counts}; to run: …` | what the panel counted |
| `[submodule_view] … drawn with …, the view counts …` (WARNING) | panel and node disagree; normal once, right after a change |
| `[step_group]`, `[steps_view]` | the rule's and the table's counts and times |
| `[read_memo] queries asked=…, repeats answered from memory=…` | how many queries were spared |
| `[StepView] open submodule … from=…` (browser) | how the panel was opened |

Tests: `scidb/tests/test_step_group.py`, `scistack-gui/tests/test_submodule_step_view.py`,
`scistack-gui/tests/e2e/test_submodule_step_view_journey.py`, `StepView/submodule.test.ts`,
`sciduckdb/tests/test_read_memo.py`, `scidb/tests/test_judging_remembers_reads.py`.
