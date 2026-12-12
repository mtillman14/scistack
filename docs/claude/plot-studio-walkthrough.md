# Plot Studio walkthrough: from a variable to the figure you want

A user-facing guide to the levels-first rail (2026-12-12). It says what to
click and what each choice does. For where each control lives in the code
and what it writes, see `plot-studio-controls.md`; for what the levels mean
in the backend, `plot-layers-and-levels.md`.

The rail described here is the **Advanced** view. Plot Studio opens on
"Step by step"; click **Advanced** at the top of the rail.

## The idea in three sentences

Every schema key of your dataset (say `subject`, `session`, `trial`) does
one of three things in a plot:

1. it makes **separate figures** (the keys at or above "One figure per"),
2. it is **averaged over** (the keys below a layer's "One … per"),
3. or it is **laid out inside the figure** (the keys in between: side by
   side, by colour, or in panels).

You choose two levels and the rest follows.

## The workflow

### 1. One figure per

The first control, pinned at the top of the rail. Choose what one figure is:

- **the whole dataset**: a single figure holding everything;
- **subject**: one figure for each subject;
- **session**: one figure for each subject and session;
- and so on down the keys.

A level is greyed when the plotted variable does not have it. Hover it, or
read the line under the control, for the reason, for example: "BodyMass is
recorded per subject: it has no trial to make one figure of."

Use the ◀ ▶ arrows above the preview to step through the figures.

### 2. + Add layer

A layer is one thing drawn in the figure: a set of lines, bars, points, or
an event marker. **+ Add layer** adds a blank one called "Layer" and
selects it. Nothing is drawn yet, and the figure stays as it was.

The plot you opened from a variable already has that variable as its first
layer, so you can skip this step for a one-layer figure.

### 3. Data: the Variable Variant

In the Layer settings, click **+ Variable Variant**. The pipeline canvas
opens: click the variable, choose its variant if it has several (the latest
code is the default), and click **Apply**.

- The layer takes the variable's name and a plot type that suits it.
- The button stays, now reading `⋔ KneeAngle`. Click it any time to change
  the variable or its variant.

**Columns.** When the variable is a table (several columns, or a struct
such as `Emg` with one trace per muscle), a **Columns** fold appears under
the button. Open it and untick the columns you do not want. "all columns"
puts them back. Each layer has its own selection, so two layers can draw
different columns of the same table. A struct column's fields are listed
as `column.field`.

### 4. Plot type

The list holds only what this variable can be drawn as. A greyed entry has
its reason on hover: one number per record cannot be a line; a bar cannot
sit on top of a line in the same panel.

**Axis line (event marker)** is in this list too. It draws a vertical or
horizontal line at the variable's value (one number per record, or a short
list of event times). It is offered for a layer that is not the first one,
when the first layer has a numeric axis to cross. Its **Direction** control
appears below.

### 5. One bar / line / point per

This is the layer's level: what one mark is.

- At the deepest key (**trial**), every record is drawn. The rail says
  "Each bar is one record: nothing is averaged."
- At a key above it (**session**), each mark is the mean of the records
  under it. The rail says "Each bar is the mean over trial." A **Spread**
  control appears (± SD, ± SEM, 95% CI, IQR, none).

The same rule holds for every plot type. A line per trial is every trace; a
line per session is the mean trace with its spread shaded. There is no
separate "Mean ± spread" type to choose.

The first option, **Same as the figure (…)**, means the layer uses the
figure's default (next step). Choose a level here to override it for this
layer only.

A typical overlay: duplicate a line layer, leave the first at **trial**
and set the copy to **session**. You get every trial's trace with the
session mean on top.

If you set a layer above the figure's own level (a mean per subject in a
figure per trial), it is allowed: a note tells you the same mean is drawn
in each of that subject's figures.

## Figure settings: inside each figure

Open the **Figure** group.

**One mark per** is the default level for every layer that has not chosen
its own. Set it once and all layers follow; "Automatic" lets each plot type
use its usual level.

**Arranged as.** Each key between the figure and the marks has a row:

| Choice | What you see |
|---|---|
| Automatic | the plot decides (usually side by side on the x axis for bars, panels for lines) |
| On the same axes | its levels share one set of axes |
| On the same axes, by colour | the same, each level in its own colour |
| In separate panels | one panel per level |

A table's columns have a row here too.

**Key order.** Levels read the keys top to bottom. If two keys are crossed
rather than nested (every subject did every task), the order decides what
"one figure per task" means:

- with `subject › task › trial`, it is one figure per subject **and** task;
- move **task** above **subject** (the ↑ button) and it is one figure per
  task holding every subject.

The order belongs to this plot only. "use the dataset's order" resets it.
Changing the order clears any "Arranged as" choices, since they depend on
which key is above which.

## Worked example

Keys `subject › task › trial`, variable `JointAngles` (a trace per trial).
Goal: one figure per task, one mean line per subject, each trial faint
underneath.

1. Open Plot Studio on `JointAngles`, click **Advanced**.
2. Figure › Key order: move **task** above **subject**.
3. **One figure per**: task.
4. Select the `JointAngles` layer. **One line per**: trial.
5. **Duplicate**. On the copy, **One line per**: subject. It now reads
   "Each line is the mean over trial."
6. On the first layer, lower **Opacity** under Style.

## Good to know

- **Saving and exporting** carry all of this: the levels, column
  selections and key order are part of the saved plot and of the exported
  code.
- **Text variables** (categories rather than numbers) are counted, not
  averaged, and do not have a level yet.
- **Showing the individual records under a mean** on a bar or box is still
  in Not yet redesigned › Statistics.
- **Grouping by a recorded variable** ("Group by…") is still in Not yet
  redesigned › Structure › Grouping.
- **Roles key by key** (the old Factors and Shelves) are folded away in
  Not yet redesigned › Structure. They still work, and an explicit role set
  there wins over the levels.
- A plot saved before levels existed may open with "One figure per" reading
  "choose…". Pick a level to move it to the new rules.
