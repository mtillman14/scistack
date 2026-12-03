# Plotting Walkthrough

<!-- Code variant of plotting/walkthrough.ui.md. Ground truth (each code block
     was run against the Best Player data on 2026-12-03):
     scistackplot render / PlotSpec / Filter / CustomPlot (render(plot_types=)),
     scistackplot.export.custom (plot type contract: inspect_function, the
     value column named after the parameter, accepts), scidb.figure_hooks
     (finish, apply_figure_hooks, note_skipped_language for MATLAB),
     scifor.project.figure_hooks ([[figure_hooks]] in scistack.toml),
     scidb.run.foreach_config._compute_fn_hash (hooks folded into a plot_
     function's hash, so a hook change re-draws), scimatlab +scidb/for_each.m
     plot_endpoint_call. Design notes: docs/claude/custom-plot-kinds.md,
     docs/claude/figure-hooks.md. -->

This page takes one dataset from a quick figure to a set of figures that are re-drawn whenever the data changes, drawn with your own plot type and finished in your lab's house style. Every step is a few lines of Python.

| Step | What you get |
| --- | --- |
| [1. A figure from a script](#step-1-a-figure-from-a-script) | One figure, described rather than drawn by hand |
| [2. A figure for every player, kept up to date](#step-2-a-figure-for-every-player-kept-up-to-date) | A `plot_` pipeline step: re-drawn when its data changes, with a record of what drew it |
| [3. Your own plot type](#step-3-your-own-plot-type) | A drawing function that works with any variable, in scripts and in Plot Studio |
| [4. Your house style on every figure](#step-4-your-house-style-on-every-figure) | A figure hook: fonts, colours and a footer on every figure the project makes |

## Before you start

The data is the box scores from [Best Player - scidb](../examples/best-player-scidb.md): a `GameStats` record for each `player` and `game`, holding `minutes`, `shots_made`, `shots_attempted` and `points`. If you've worked through that page, use its project. Otherwise, these lines make a project with just that data (save [game_stats.csv](../examples/data/game_stats.csv){ download="game_stats.csv" } next to the script):

```python
import pandas as pd
import scidb
from scidb import BaseVariable


class GameStats(BaseVariable):
    """One player's box score line for one game."""


def load_game_stats(csv_path):
    return pd.read_csv(csv_path)


db = scidb.configure_database("best_player.duckdb", ["player", "game"])
scidb.for_each(load_game_stats, inputs={"csv_path": "game_stats.csv"}, outputs=[GameStats])
```

The plotting steps below are in Python. MATLAB functions can be pipeline `plot_` steps too (step 2 shows how), but plot types and figure hooks are Python only for now.

## Step 1: a figure from a script

Rather than drawing bars yourself, you **describe** the figure: what's on the x axis, what's averaged, and which kind of chart. `scistackplot` draws it.

```python
from scistackplot import Filter, PlotKind, PlotSpec, Role, render
from scistackplotdb import ScidbSource

table = ScidbSource(db).get_table(["GameStats"])

spec = PlotSpec(
    measures=["GameStats"],
    roles={"player": Role.GROUP, "game": Role.COLLAPSE},
    groups=["player"],
    kind=PlotKind.BAR,
    filters=[Filter("ColName", include=["points"])],
)
fig = render(table, spec)
fig.savefig("points_per_game.png")
```

- **`roles`** give each schema key a job. `player` is **grouped**: one bar per player along the x axis. `game` is **collapsed**: each bar averages that player's games, and its error bar shows the spread across them.
- **`filters`** keep only the `points` column. `GameStats` holds four columns, so `get_table` lists them in a column called `ColName`, and the filter picks one.
- **`render`** returns an ordinary matplotlib figure, so you can keep editing it or save it however you like.

The `PlotSpec` is the same description Plot Studio (the GUI) builds when you click through its settings. A figure made in Plot Studio can be exported as code like this, and the same description drives [statistics](../examples/best-player-scidb.md) with `scistackstats`.

## Step 2: a figure for every player, kept up to date

A figure made in a script is drawn once. A **`plot_` step** is part of your pipeline: `for_each` draws one figure per location, saves each to a file, records which code and data drew it, and re-draws only what's out of date.

/// tab | Python
```python
import matplotlib.pyplot as plt
from scidb import PathOutput


def plot_player_points(games, filename):
    """Points in each of one player's games."""
    fig, ax = plt.subplots(figsize=(4, 3))
    ax.plot(games["points"].to_numpy(), "o-")
    ax.set_xlabel("game")
    ax.set_ylabel("points")
    return fig


scidb.for_each(
    plot_player_points,
    inputs={
        "games": GameStats,
        "filename": PathOutput("figures/{player}.png", name="player_points"),
    },
    player=[],
    skip_computed=True,
)
```
///

/// tab | MATLAB
```matlab
% plot_player_points.m
function fig = plot_player_points(games, filename)
    fig = figure('Visible', 'off');
    plot(games.points, 'o-');
    xlabel('game');
    ylabel('points');
end
```

```matlab
scidb.for_each(@plot_player_points, ...
    struct("games", GameStats(), ...
           "filename", scifor.PathOutput("figures/{player}.png", name="player_points")), ...
    {PointsFigure()}, player=[], skip_computed=true);
```
///

- **The name starts with `plot_`.** That tells `for_each` the function draws a figure. It returns the figure, and `for_each` saves it to the `filename` path.
- **`PathOutput("figures/{player}.png", name="player_points")`** names each file after its location: `figures/Avery.png`, `figures/Blake.png`, and so on. The `name` is which figure this is: `scidb.load_figure("player_points", player="Avery")` loads it back. A `plot_` step declares no output variable (in MATLAB it still lists one).
- **`player=[]`** draws one figure per player (all of a player's games arrive together as one table).
- **`skip_computed=True`** re-draws only the figures whose data or code changed. Run the script again unchanged and all nine are skipped.
- **Each file is stamped.** The PNG carries a record of the code and data that drew it, so `scidb report` can tell you, months later, where a figure in your paper came from.

## Step 3: your own plot type

Sometimes no built-in chart shows what you want. Here, a bar of each player's average hides how much their games vary. A dot for every game, with the average marked, shows both.

Write the drawing part as a **plot type**: a function whose name starts with `plot_` and that takes an `ax`. Put it in its own file, for example `plot_types.py`:

```python
def plot_game_dots(y, ax, context=None, dot_size: float = 20.0, show_mean: bool = True):
    """Every game as a dot, with the player's average as a bar."""
    players = list(dict.fromkeys(y["player"]))
    for i, player in enumerate(players):
        x = context.x({"player": player}) if context else i
        values = y.loc[y["player"] == player, "y"].to_numpy(dtype=float)
        ax.scatter([x] * len(values), values, s=dot_size, alpha=0.5)
        if show_mean:
            ax.hlines(values.mean(), x - 0.3, x + 0.3, color="black", linewidth=2)


plot_game_dots.accepts = {"shapes": ["scalar"]}
```

The function's signature is all SciStack needs to know about it:

| Part | Meaning |
| --- | --- |
| **`y`** | The data: one row per value, with your schema keys as columns. The values are in a column named after the parameter (`y["y"]`), whatever the variable is called, so the same function works for every variable. |
| **`ax`** | The matplotlib axes to draw on. The figure, its size, labels, legend and colours are handled for you. |
| **Parameters with a default** (`dot_size`, `show_mean`) | **Options.** In Plot Studio they appear as controls: a number box and a checkbox. |
| **`context`** (optional) | Where each group sits on the x axis (`context.x(...)`), its colour (`context.color_of(...)`), and the variable's name (`context.label("y")`). It's `None` when you call the function yourself. |
| **`plot_game_dots.accepts`** (optional) | Where it makes sense: here, only for variables with one number per record (`"scalar"`). |

Draw it by naming it in the spec. Everything else from step 1 still applies:

```python
from scistackplot import CustomPlot

from plot_types import plot_game_dots

spec = PlotSpec(
    measures=["GameStats"],
    roles={"player": Role.GROUP, "game": Role.COLLAPSE},
    groups=["player"],
    kind=PlotKind.CUSTOM,
    custom=CustomPlot("plot_game_dots", options={"dot_size": 12}),
    filters=[Filter("ColName", include=["points"])],
)
fig = render(table, spec, plot_types=[plot_game_dots])
fig.savefig("game_dots.png")
```

A plot type is plain matplotlib, so it also works without SciStack:

```python
fig, ax = plt.subplots()
plot_game_dots(my_dataframe, ax=ax)   # a DataFrame with "player" and "y" columns
```

**In Plot Studio** the plot type appears in every variable's **Chart** list, under **This project**, next to the built-in charts. **To share it,** put it in a [library](../sharing/libraries.md): every project that uses the library, yours or anyone else's, gets it in the same list.

## Step 4: your house style on every figure

Suppose every figure your lab makes should use your fonts and text colour, with a footer. Rather than adding that to each plotting function, write it once as a **figure hook**: a function whose first parameter is the finished figure. Put it in, say, `branding.py`:

```python
import matplotlib.text

TEXT_COLOR = "#6e6259"


def apply_branding(fig, context=None, font_family: str = "DejaVu Serif",
                   text_color: str = TEXT_COLOR, footer: str = "Best Player"):
    """Our house style, on every figure."""
    for text in fig.findobj(matplotlib.text.Text):
        text.set_fontfamily(font_family)
        text.set_color(text_color)
    for ax in fig.get_axes():
        ax.tick_params(axis="both", colors=text_color)
    if footer:
        fig.text(0.99, 0.01, footer, ha="right", fontsize=7, color=text_color)
```

Then list it in the project's `scistack.toml`. Options set here replace the defaults:

```toml
[[figure_hooks]]
function = "apply_branding"
footer = "Best Player 2026"
```

From now on it finishes every figure before it's saved:

| Figure | How the hook runs |
| --- | --- |
| A `plot_` pipeline step (step 2) | Automatically, before each file is saved. Changing the hook or its options marks those figures out of date, so the next run re-draws them. |
| Plot Studio, built-in charts and your plot types | Automatically, in the preview and when saving. |
| A figure from a script (steps 1 and 3) | Call `scidb.apply_figure_hooks(fig)` before saving. |

```python
import branding  # noqa: F401  so the name in scistack.toml can be found

fig = scidb.apply_figure_hooks(render(table, spec, plot_types=[plot_game_dots]))
fig.savefig("game_dots_branded.png")
```

/// warning | Change the finished figure, not `plt.rcParams`
A hook runs **after** the figure is drawn. matplotlib reads `rcParams` when each piece of text is made, so setting `plt.rcParams["font.family"]` or `["text.color"]` in a hook changes nothing that's already on the figure. Instead, change the text itself, as `apply_branding` does with `fig.findobj(matplotlib.text.Text)`. That reaches every title, label, tick label, legend entry and annotation. To use a font from files, register it first with `matplotlib.font_manager.fontManager.addfont(path)`.
///

- **Several hooks** run in the order they're listed in `scistack.toml`.
- **To leave one figure out,** set `plot_player_points.figure_hooks = False` on the function.
- **If a hook raises an error,** the figure isn't saved, and the message names the hook. A figure saved without its branding would look finished when it isn't.
- **Each saved file records** which hooks finished it.
- **MATLAB figures aren't finished by hooks.** A hook takes a matplotlib figure, and a MATLAB `plot_` step saves its figure in MATLAB. When hooks are listed, the run log says that the MATLAB figures are saved without them.

## What you've built

```text
best-player/
├── game_stats.csv
├── best_player.duckdb
├── plot_types.py        # plot_game_dots: a chart for any variable
├── branding.py          # apply_branding: the house style
├── scistack.toml        # [[figure_hooks]] apply_branding
└── figures/             # one stamped, branded PNG per player
```

## Next steps

- [Libraries](../sharing/libraries.md): share `plot_types.py` and `branding.py` with other projects.
- [Writing Functions](../getting-started/writing-functions.md): the rules every pipeline function follows, `plot_` steps included.
- Switch to the GUI docs (top of the page) to build the same figures in Plot Studio.
