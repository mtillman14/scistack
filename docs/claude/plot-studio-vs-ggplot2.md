# Plot Studio's rail compared with ggplot2's layers

**Written:** 2026-12-08. Status: **implemented** on branch
`plot-studio-layers-and-levels` (plan: `.claude/plan-plot-studio-layers-and-levels.md`).
Where the build deviates from the decisions below:

- Panel sharing is a derived `Panel` factor, not a LevelGroup.
- Axis lines are their own `PlotSpec.references` list, not a
  `VariantSet.reference`.

Still deferred:

- "Show data" under a 1-D Summary.
- Widening `where` (decision 8).
- An own panel for an axis line that matches no series (it is refused
  instead).
- Axis lines in exported code (they appear in the preview only, and codegen
  WARNs).
The rail as built is described in [plot-studio-controls.md](plot-studio-controls.md).
This doc explains how the rail relates to ggplot2's grammar of graphics, what
to borrow from it, and what to leave out.

## ggplot2's layers

A basic ggplot2 figure is built from these parts. Each one answers a single
question and is independent of the others:

| # | Layer | Question it answers | Example |
|---|---|---|---|
| 1 | **Data** | Which rows? | `ggplot(df)`, with `dplyr::filter` done beforehand |
| 2 | **Aesthetics** (`aes`) | Which column drives which visual channel? | `aes(x = session, y = speed, colour = group)` |
| 3 | **Geoms** | What mark is drawn? | `geom_col`, `geom_boxplot`, `geom_line` |
| 4 | **Stats** | How are rows turned into what the geom draws? | `stat_summary(fun.data = mean_se)`, `stat_bin` |
| 5 | **Position** | How do overlapping marks share space? | `position_dodge`, `position_jitter` |
| 6 | **Facets** | How is the figure split into panels? | `facet_wrap(~muscle)`, `facet_grid(side ~ phase)` |
| 7 | **Scales** | How do data values become visual values (axis range, breaks, labels, colours), and what does the legend show? | `scale_y_continuous(limits=)`, `scale_colour_manual(values=)` |
| 8 | **Coordinates** | Which coordinate system? | `coord_flip`, `coord_cartesian(ylim=)` |
| 9 | **Labels** | What are the titles called? | `labs(title=, x=, y=)` |
| 10 | **Theme** | Everything that does not depend on the data: fonts, grid, legend position | `theme_bw()`, `theme(text = element_text(size = 9))` |

(Size on paper is not part of the figure; it is set by `ggsave(width=, height=)`.)

Layers 3 to 5 are combined per **layer** (`geom_* + stat + position`), and a
plot can stack any number of layers. That ability to stack is where the
grammar's power comes from.

## How the current rail lines up

| Rail group / section | ggplot2 layer(s) | Notes |
|---|---|---|
| **Data**: Variants, Schema keys, Filters, Time zone | 1 Data | Close match. Variants have no ggplot equivalent (in ggplot they would be a column). |
| **Chart**: Plot type | 3 Geom + 4 Stat + 5 Position, fixed together | A kind is a *bundle*: bar = `geom_col` + `stat_summary(mean)` + error bars + no dodge. This is like seaborn's `catplot(kind=)`, not ggplot. |
| **Chart**: Per-record value | 4 Stat (a pre-stat on 1-D cells) | |
| **Structure**: Grouping list + colour | 2 Aesthetics (x, nested x, colour, linetype) | One ordered list feeds several channels; ggplot sets each channel separately. |
| **Structure**: Factors (Separate panels) + Layout | 6 Facets | Close match; the matcher-rule layout is more powerful than `facet_grid`. |
| **Structure**: Factors (Separate figures) | none | ggplot draws one figure; iterating sits outside it (`purrr::walk`). |
| **Structure**: Factors (Average over) | 4 Stat | The collapse chain (deepest first, nested, unweighted) is a stat that is hierarchy-aware. ggplot's `stat_summary` pools flat rows. |
| **Structure**: Combine | 1 Data (`forcats::fct_collapse`) | Data preparation that sits in Structure. |
| **Structure**: Compare | 4 Stat / 1 Data (a transform: difference, % change) | |
| **Statistics**: Summary | 4 Stat | |
| **Statistics**: Show sample | an extra layer: `geom_jitter` + `geom_line` | The one place the rail stacks layers, as a fixed overlay. |
| **Statistics**: Difference bars | an extra annotation layer (`ggsignif`) | |
| **Appearance**: Size | `ggsave` | |
| **Appearance**: Y axis, Panels (limits) | 7 Scale (y) / 8 Coord (`ylim`) | |
| **Appearance**: Panels (Y titles) | 9 Labels, per facet | |
| **Appearance**: X tick labels | 7 Scale (x: missing levels = `drop=FALSE`) + 10 Theme (rotation) | |
| **Appearance**: Marks | geom parameters (`linewidth`) | |
| **Appearance**: Text | 10 Theme | |
| **Appearance**: Labels (titles, aliases) | 9 Labels + 7 Scale labels | Aliases are `scale_*(labels=)` for every scale at once. |
| **Appearance**: Colours | 7 Scale (colour) | |

### Are they similar?

**The order is the same; the cuts are made in different places.**

Both start with data, then the mapping, then the mark and its statistic, then
how it looks. The difference is in what each puts together:

- ggplot keeps the **channels** separate (x, colour and facet are each one
  argument) and keeps **the mark and its statistic** separate (geom vs stat).
- The rail puts the channels together in one **Structure** group, because
  "every factor has exactly one role" is the real invariant. It ties the mark
  to its statistic through **Plot type**, because only some combinations are
  valid for a given measure shape (`available_plots`).
- ggplot has a **Scale** for each channel, which owns that channel's range,
  breaks, labels, colours and legend. The rail has no notion of a scale.
  Scale settings are spread across Appearance: Y axis, Panels, X tick labels,
  Labels and Colours, and the choice of which layer is coloured is in Structure.

## Pros and cons

### ggplot2's layering

Pros:
- **Each concept is in one place.** All y-axis settings live in
  `scale_y_*`; all colour settings in `scale_colour_*`. This matches
  CLAUDE.md NOTE 4 (one owner per concept).
- **Everything combines with everything.** Any geom works with any stat or
  position, and a new idea is a new layer rather than a new kind.
- **Users can bring their knowledge with them.** Many scientists already think
  in aes, geoms, facets and scales.

Cons:
- **Most combinations are invalid for a given shape of data**, and the grammar
  doesn't stop you building them. A GUI that exposes geoms and stats
  separately has to gray out most of the grid, or it produces figures that are
  silently wrong.
- **It knows nothing about hierarchy.** `stat_summary` pools rows. The collapse
  chain, variant pooling and "the last collapsed key is the sample" have no home.
- **Its order is the grammar's order, not the order you work in.** You pick an
  aesthetic before you know which geom is allowed.
- **Its colour dodges marks sideways.** The rail decided on 2026-09-21 that
  colour only paints (see [grouping-and-collapse.md](grouping-and-collapse.md)).

### The current rail

Pros:
- **Ordered by workflow**, with the backend deciding what is offered
  (`capabilities`). You can only build valid figures.
- **Domain words** (Compare · Separate panels · Separate figures · Average
  over), which match how a scientist describes the design of an experiment.
- **Aware of hierarchy**: nested grouping, the collapse chain, variants.

Cons:
- **Structure is overloaded.** It holds aesthetics (Grouping), facets
  (Factors/Layout), data preparation (Combine) and a statistic (Compare,
  Average over) in five sections. The one-role invariant is spread across
  Grouping and Factors, so you can't see it at a glance.
- **Appearance is a grab bag.** Scales, coordinates, labels, theme, geom
  parameters and size share one group. The settings for one axis are spread
  over three sections (Y axis, Panels, Labels), and the settings for colour
  are split between Structure and Appearance.
- **The statistic is hidden inside the kind.** The Statistics group appears
  only when something is collapsed, so it is easy to miss.

## Proposal: borrow two ideas, not the grammar

1. **Shelves for Structure** (from Tableau, which is the grammar of graphics
   turned into a GUI). Each factor is a chip. There are four zones, one per
   role: *Compare* (ordered, outermost first left to right, one chip marked as
   colour), *Separate panels*, *Separate figures* and *Average over* (in
   collapse order, deepest first). A chip can sit in exactly one zone, so the
   invariant is visible. Combine stays as an action on a chip ("Combine levels
   of…"). Compare-to-reference stays under the Compare zone. The spec does not
   change: the zones write `roles`, `groups` and `color`.
2. **Appearance organised by scale.** **X axis** (order, missing levels,
   tick rotation and thinning, hide repeated ticks, title) · **Y axis**
   (scope, min/max, title, per-panel overrides) · **Colour** (which layer,
   palette per level, mark colour, legend) · **Text & marks** (theme: font,
   sizes, weights) · **Size**. The spec fields do not change; only the place
   each control sits in the UI changes.

Leave out: geoms that stack freely, stats the user chooses, `position_*`,
`coord_*`. The fixed overlays (Show sample, Difference bars, Compare) cover the
layers people actually ask for.

## Brainstorm, 2026-12-08: an empty studio, variables as layers, a plot level

Still brainstorming; nothing here is built. Mockup: the "One rail: variables
as layers" artboard on the canvas https://claude.ai/artifact/7Zd9yaAdetdyD25k3Gefiy.

**The part of ggplot worth borrowing is its layers, not its channels.** A
ggplot plot is a stack of layers, each with its own data. In Plot Studio a
layer is a **variable + variant**, and the user never picks a geom or stat:
the mark comes from what scidb already knows about the variable (its shape and
its schema level). A data frame cannot know these, so ggplot cannot do this.

### Decisions (user, 2026-12-08)

1. **"Plot at level L" means one figure per location at L.** For example,
   "subject" means one figure per subject. "Whole dataset" is the root level.
2. **Summary averages only the deepest key; the colour survives.** Summary mode
   always keeps an optional **Show data** toggle, which draws the finer-level
   marks faint, behind the summary.
3. **One rail.** "What's on x?" picks the mode. Time/index (vectors) and a
   variable (x–y) are numeric. A schema key is categorical and uses the
   Grouping/shelves model above. The plot level drives roles in both modes.
4. **The user chooses "Colour by"** from the keys inside the figure, or none.
   There is no automatic hue rule.
5. **Keys left over go to panels.** Any key inside the figure that is neither
   the colour nor the shade becomes a panel key.
6. **Coarser variables become reference lines, under the same rules as finer
   ones.** (Widened 2026-12-08: ANY scalar can be drawn as lines on a vector
   panel's x or y when its unit matches, for example a per-trial peak-angle time as one
   vertical line per trial trace, coloured like that trace. Coarser is just the
   case with fewer lines.) A reference line can be on **x or y** (whichever axis shares its
   units). With a wider key selection (for example, all subjects instead of
   this figure's subject) it becomes several lines, or a mean and band.

### Principles that follow

- **The studio can be empty.** Removing every variable leaves the plot level,
  mode, scales and appearance untouched. A setting that names data no longer
  present goes dormant and is never deleted (the per-panel "Not in this
  figure" precedent). Opening the studio from a variable becomes "empty studio
  + add this variable", which is one code path. This reverses
  `plot-variant-rows.md` §1 ("the section always has something to edit").
- **Adding or removing a variable is as cheap as changing a font size.** The
  rail starts with a layer list: one row per variable, a variant picker that
  shows coverage ("data at 38 of 40 trials"), the derived mark as read-only
  text, and remove.
- **The plot level replaces most per-factor role picking.** Keys at or above
  it become figures. Keys below it are drawn inside the figure. Per-factor
  role overrides become Advanced.

### The mark rule (one pure function in `scistackplot`, like `available_plots`)

Inputs: the variable's shape, its level L_v, the plot level L_p, the user's
colour key, Individual/Summary, and (for reference lines) axis and key selection.

- **Keys inside the figure** are the keys deeper than L_p, down to L_v.
- **Colour** is the user's colour key (decision 4).
- **Shade** is the deepest key inside the figure, unless it is the colour key
  or Summary is on. The user picks gradient (order) or mono.
- **Panels** take every other key inside the figure (decision 5). With several
  variables in different units, `variable` is a panel key too.

| case | mark |
|---|---|
| L_v = L_p | one mark: scalar → point, 1-D → line, 2-D → heatmap |
| L_v deeper than L_p, Individual | one mark per deepest location, coloured by the colour key, shaded by the shade key |
| L_v deeper than L_p, Summary | mean ± SD or 95% CI over the deepest key, one per colour level; Show data puts the individual marks back, faint |
| coarser scalar (L_v at or above L_p) | a **reference line** on the panel whose x or y units match. Key selection "this location" gives one line. A wider selection (siblings, such as all subjects) gives one line per location, or Summary: mean line + band. Same rules as the finer marks (decision 6). |

### Decisions (user, 2026-12-08, second round)

7. **A reference line with no matching panel gets its own panel.**
8. **Reuse existing machinery wherever it fits.** The "wider key selection" of
   a reference layer is a `location_filter` on that layer, not a new concept.
9. **The user decides which panel each variable goes to.** Usually every panel
   gets the same inputs, split by a schema key, but not always. So each layer
   has a panel choice: its own panel, or a panel shared with another layer.
   **An addition that doesn't fit what is already plotted is rejected:** the
   target panel's x, y or both are in other units. The backend owns this check
   (a `capabilities` reason), and the GUI shows the reason.
10. **Scalars measured below the figure level are the existing categorical
    model.** Their x is a schema key. How fine the data is decides which kinds
    are allowed: a bar can show one scalar per tick, a violin cannot. With
    keys under Average over, a bar shows an arbitrarily coarser view (group
    means ± error). This is exactly `available_plots(shape, roles)` today: a
    distribution needs a sample, and the sample is the outermost collapsed key.

### How the two models meet

The plot level and the role model are one model:

| key's place | role today |
|---|---|
| above or at the plot level | `ITERATE` (one figure per location), set by the plot level instead of per key |
| on x (categorical) | `GROUP` (nested ticks, `MAX_X_LAYERS`) |
| colour | the coloured grouping layer: paint on an x layer in categorical plots, its own series in numeric plots |
| panels | `FACET` |
| averaged | `COLLAPSE` (deepest first, nested; the outermost is the sample) |
| deepest, not averaged, Individual mode | drawn one mark each, shaded: the sample overlay (`show_sample`, `sample_color`) |

So the plot level is a shortcut that writes `ITERATE` for every key at or
above it. The shelves (Compare / Panels / Average over) hold the keys below
it. The "Separate figures" shelf is replaced by the plot level.

### Decisions (user, 2026-12-08, third round)

11. **In categorical plots, leftover keys default to Average over**, not
    panels. Decision 5 (leftovers → panels) still holds for numeric plots
    (lines over time, x–y), where every mark is drawn individually.
12. **There is no numeric "order" x.** A scalar measured below the figure level
    goes on a categorical x (a schema key) or becomes the sample. It is never
    plotted against a key's ordinal position as a number.

### About the mockups

The canvas artboards are design sketches, not implementation. They are
hand-written HTML with invented data and their own look. Use them to show
which controls exist, where they sit and how they react. They are not a spec
for pixels, styling or components. The real UI is built in `PlotStudio.tsx`
with its `--ps-*` tokens and existing `Group`/`Section` components. All of its
logic (mark rule, unit checks, kind availability) lives in `scistackplot`,
not in the GUI.

### Role visibility

A caption strip above the preview: `Figures: one per subject (showing 03) ·
Panels: variable · Colour: condition · Shade: trial · gradient · Reference: Toe-off`. It is preview
only, not exported by default. Legends are titled with the factor name, and a
gradient shade gets a ramp ("trial 1 → 5") instead of one entry per level.

Before implementing either, read [grugbrain-principles.md](grugbrain-principles.md)
(PlotStudio.tsx is a hot spot) and update [plot-studio-controls.md](plot-studio-controls.md),
which owns the control → field map.

### Decisions (user, 2026-12-10): each layer reduced on its own, type first

Plan: `.claude/plan-plot-per-layer-reduction.md`. Two workflows the rail
could not express: a mean ± spread band with a scatter of two scalars on top,
each in its own colour; and a line with another variable's 1-D vector drawn
as event lines. What changed, closer to ggplot2's `geom_* + stat_*` per layer:

- **Each layer has its own statistic.** Individual / Summary and shade are
  layer fields. Layers that stack AND reduce alike still share one table
  (dodged boxes, compare-to-Layer need it); others are reduced apart and
  overlaid (`compiled.reduction_groups`, `reduce/compose.py`). Unlike
  ggplot2, Colour by and the plot level stay figure-wide.
- **D1: a new layer goes on top of the first.** One that cannot (another
  axis scale, `slots.scale_problem`; other units) is refused with the reason;
  "Own panel" is an explicit choice on the row.
- **Type first.** "+ Add layer" asks for the plot type, then the variable;
  the type is chosen on the layer's row only (the Chart tile grid is gone).
- **Event lines.** An axis line's variable may be a 1-D vector: one line per
  element, on its record's trace (refused under a Summary).
- **Deferred:** Export code draws the lead reduction group only and names
  the rest in a comment (one helper per layer is the plan's later step).
