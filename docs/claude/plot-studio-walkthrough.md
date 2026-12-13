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
2. it is **averaged over** (the keys left out of a layer's **Group by**),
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

An axis line draws ONE column: for a table-valued variable, open
**Columns** and keep the one holding the positions (the layer asks for this
until one is left). A variable recorded below the trace it is drawn on (a
heel strike per cycle on a per-trial trace) draws one line per record.
**Colour by** paints each line by a level of something recorded with it: a
schema key, a column of the same table (`SegmentedEMG.Side`), or another
variable (`Gender`). "The trace it sits on" is the default. The levels are
listed in the legend ("Side: L"), and a colour pinned for that key or
column in the project's `[colors]` is used.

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

What one mark is belongs to each layer, not to the figure: select a layer
and look at its **Group by** row. Each key is a chip. A lit chip splits the
layer's marks (one bar per session); an unlit one is averaged over. The
sentence underneath says the result ("Each bar is the mean over trial.").
**Every record** lights them all; **One per figure** unlights them all.
Order does not matter here: the chips are a set. The Grouping order list
below only decides how the lit keys nest on the axis and in panels.

**Arranged as.** Each key between the figure and the marks has a row:

| Choice | What you see |
|---|---|
| Automatic | the plot decides (usually side by side on the x axis for bars, panels for lines) |
| On the same axes | its levels share one set of axes |
| On the same axes, by colour | the same, each level in its own colour |
| In separate panels | one panel per level |

A table's columns have a row here too.

**Grouping order.** One list, outermost first, of everything that can
group the plot: the dataset's schema keys, any variable stored in the
database that you group by, and (when two or more layers are drawn
together) the layers themselves. Levels read it top to bottom. Drag a row
onto another to put it in that place, or use ↑ ↓ to move it one step.

- **Crossed keys.** If every subject did every task, the order decides
  what "one figure per task" means. With `subject › task › trial` it is
  one figure per subject **and** task; move **task** above **subject** and
  it is one figure per task holding every subject.
- **+ Group by a variable…** adds a stored categorical variable (Side:
  Left / Right, Gender, a condition label) as a row. Pick it on the canvas,
  tick it, Apply. From then on it behaves exactly like a schema key: it is
  offered in **One figure per** and as a chip in every layer's **Group
  by**, and it has an **Arranged as** row. It lands
  just above the key it is recorded at (a label per subject above
  `subject`, a label per trial above `trial`). ✕ on its row stops grouping
  by it.
- **Layers.** With two or more layers of the same type and level, a
  **Layers** row appears at the bottom: every tick holds one mark per
  layer. Move it up past a key and each layer becomes its own cluster with
  that key inside it.

The order belongs to this plot only. "use the default order" resets it.
Moving a row clears any "Arranged as" choices, since they depend on which
row is above which.

One limit: a figure level AT a variable (one figure per Side) previews and
saves as images, but cannot be added to the pipeline as a step, because a
step runs once per schema location. Grouping by a variable inside a figure
exports normally.

## Worked example: grouping by a key and a stored variable

Keys `subject › task › trial`; `StepLength` (a number per trial); `Side`
(Left or Right, a label per trial). Goal: bars of the mean ± SD over all
subjects and trials, by task and side.

1. Open Plot Studio on `StepLength`, click **Advanced**. **Plot type**:
   Bar + error.
2. **One figure per**: the whole dataset.
3. Figure › Inside each figure › Grouping order: **+ Group by a
   variable…**, pick `Side`, tick it, Apply. The list reads
   `subject › task › Side › trial`.
4. Move **task** to the top, then **Side** above **subject**:
   `task › Side › subject › trial`.
5. In the layer's **Group by**, light **task** and **Side** and leave
   subject and trial unlit. The rail says "Each bar is the mean over
   subject, trial." You get a cluster per task with a Left and a Right bar
   in each.
6. To group the other way, move **Side** above **task**: a Left cluster
   and a Right cluster, a bar per task in each. Same means, one row moved,
   and the Group by is untouched.

The same list works for a time series: with `JointAngles` drawn as a line
and **Group by** lit for Side only, each line is the mean trace of that side,
and Side's **Arranged as** row puts the two on the same axes, in colour, or
in separate panels.

## When a key is in the column names

A table like JointAngles has columns LHIP, RHIP, LKNEE, RKNEE: the joint
and the side are in the names, not in the dataset's keys. Under the
layer's Data, open **Keys from column names** and press **+ add a key**.
Name it (Joint) and type each column's level (HIP for LHIP and RHIP, KNEE
for the other two). Add Side the same way. Joint and Side now appear
wherever a key does: **One figure per** Joint gives a figure per joint;
Side is a **Group by** chip and a **Colour by** choice. A column whose
cell you leave empty is left out of the plot.

## Shading a stretch of the axis

To shade where something is true (a muscle is on, two conditions differ):
add a layer, pick the variable that says so, and choose the plot type
**Axis line**. Set **Draw as** to *Shaded regions*. The variable must hold
a list per record: either one true / false value per sample of the trace
(every run of true is shaded), or the start and end positions themselves.
Pick the layer's **Colour**; **Opacity** makes it fainter or stronger. The
region is drawn behind the lines, on every figure the variable covers: a
variable saved once for the whole dataset is shaded on all of them.

## Colour by, per layer

Under Group by, every layer has **Colour by**: a schema key, a column of
its own table, or another recorded variable (Gender, a condition label).
It is that layer's alone, so one layer can be coloured by muscle and
another by Gender in the same figure; the legend lists both and no two
levels share a colour. A key you colour by always splits the marks, even
when its Group by chip is unlit: bars per subject coloured by session are
one bar per subject and session, and the sentence under Group by says so.
"The figure's colour" means nothing of its own.

## Worked example: a mean over faint trials

Keys `subject › task › trial`, variable `JointAngles` (a trace per trial).
Goal: one figure per task, one mean line per subject, each trial faint
underneath.

1. Open Plot Studio on `JointAngles`, click **Advanced**.
2. Figure › Grouping order: move **task** above **subject**.
3. **One figure per**: task.
4. Select the `JointAngles` layer. **Group by**: Every record.
5. **Duplicate**. On the copy, unlight **trial** in Group by. It now reads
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
- **The older "Group by…" button** in Not yet redesigned › Structure ›
  Grouping opens the same picker and still works.
- **Roles key by key** (the old Factors and Shelves) are folded away in
  Not yet redesigned › Structure. They still work, and an explicit role set
  there wins over the levels.
- A plot saved before levels existed may open with "One figure per" reading
  "choose…". Pick a level to move it to the new rules.
