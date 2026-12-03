# Plotting Walkthrough

<!-- GUI variant of plotting/walkthrough.md. Ground truth: scistack-gui
     PlotStudioRail.tsx (Chart grid sections "This project" / library name,
     "✚ New plot type…", Appearance → "Figure hooks"), PlotTypeControls.tsx
     (NewFileForm: Name / In / Create, opens the file in the editor;
     PlotTypePanel options and "— choose a variable —"), FigureHooksSection.tsx
     ("Apply to this figure", "— add a hook —" / Add, ↑ ↓ ✕), toolbar
     "Add to pipeline" (custom_plot_service.generate_code →
     scistackplotdb.generate_plot_type_endpoint), scidb.figure_hooks
     (note_skipped_language: MATLAB figures are not finished by hooks).
     Design notes: docs/claude/custom-plot-kinds.md, docs/claude/figure-hooks.md.
     The example project is docs/examples/best-player.ui.md. -->

This page takes the Best Player figure from a built-in bar chart to a chart of your own design, kept up to date by the pipeline and finished in your lab's house style.

| Step | What you get |
| --- | --- |
| [1. The figure you start from](#step-1-the-figure-you-start-from) | Points per game, a built-in bar chart |
| [2. Your own plot type](#step-2-your-own-plot-type) | A chart you write once and pick for any variable |
| [3. Keep it up to date](#step-3-keep-it-up-to-date) | A pipeline step that re-draws the figure when the data or the chart's code changes |
| [4. Your house style on every figure](#step-4-your-house-style-on-every-figure) | A figure hook: fonts, colours and a footer on every figure the project makes |

## Before you start

Work through [Best Player](../examples/best-player.md) up to step 5, so the canvas has `GameStats` and you've seen Plot Studio. You'll also write two short Python functions. [Writing Functions](../getting-started/writing-functions.md) covers the basics, but you can copy the ones below as they are.

## Step 1: the figure you start from

Open Plot Studio on `GameStats` and set up **Points per game** as in [Best Player step 5](../examples/best-player.md#step-5-plot-points-per-game-without-morgan): `player` in **Grouping**, `game` set to **Average over**, and a filter on `ColName` that keeps only `points`.

Each bar is a player's average. What it hides is how much their games vary: Jordan's tall bar comes from two games, Avery's from twenty. **Show sample** in the Statistics group adds the points, but say you want a chart of your own: a dot for every game, with the average marked as a short line.

## Step 2: your own plot type

1. Open the **Chart** group and click **✚ New plot type…** at the end of the list.
2. **Name:** `plot_game_dots`. **In:** your project's code folder. Click **Create**.
3. The new file opens in the editor, holding a working example. Replace it with:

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

4. Save the file. In the Chart list, under **This project**, click **Game dots**.

/// info | 📷 Screenshot
**Show:** the Chart group with the built-in charts and, under **This project**, the **Game dots** tile selected, its `dot_size` and `show_mean` controls below it, and the dot chart in the preview.
///

The figure keeps everything you set in the other groups: the filter, the grouping, the axis titles, the size. Your function only draws the marks. Here's how Plot Studio reads it:

| In the code | In Plot Studio |
| --- | --- |
| The name starts with `plot_` and it takes `ax` | It's listed in the Chart group of every variable it suits. |
| `y["y"]` | The plotted values, whatever the variable is called. That's why the same chart works for `GameStats`, or for any other variable. |
| `dot_size: float = 20.0`, `show_mean: bool = True` | **Options**, shown under the tile as `dot_size` (a number box) and `show_mean` (a checkbox), starting at your defaults. Change them and the preview re-draws. |
| `context` | Where each player sits on the x axis (`context.x(...)`), so your dots line up with the axis labels Plot Studio draws. |
| `plot_game_dots.accepts = {"shapes": ["scalar"]}` | Offered only for variables with one number per record. For any other variable the tile is greyed out, with the reason on hover. |

A plot type with a second parameter without a default, such as `def plot_pair(y, x, ax)`, draws two variables. Choose the second one in the menu that appears under the tile.

**Save it like any figure.** Name it in **Saved plots**, or save the look as a **Preset**. Your plot type and its options are part of both.

**Share it.** A plot type in a [library](../sharing/libraries.md) is listed under the library's name in every project that uses the library.

## Step 3: keep it up to date

A figure in Plot Studio is drawn when you open it. To have the pipeline re-draw it whenever the box scores change, click **Add to pipeline** in the toolbar.

A `plot_` step appears on the canvas after `GameStats`. It draws the same figure with your plot type and saves it to a file each time it runs. If you later edit `plot_game_dots`, the step is marked out of date, and the next run re-draws the figure with the new code.

/// info | 📷 Screenshot
**Show:** the canvas with `GameStats` → the new `plot_` step, and Plot Studio's toolbar with **Add to pipeline** highlighted.
///

**Export code** writes the same step as a Python file instead, for you to add to the pipeline yourself.

## Step 4: your house style on every figure

Suppose every figure your lab makes should use your fonts and text colour, with a footer. Rather than setting that on each figure, write it once as a **figure hook**: a function that finishes every figure before it's shown or saved.

1. Open **Appearance → Figure hooks** and click **✚ New hook…**.
2. **Name:** `apply_branding`. **In:** your project's code folder. Click **Create**.
3. Replace the example in the file that opens with:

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

4. Save the file. Back in **Figure hooks**, `apply_branding` is chosen in the **— add a hook —** menu. Click **Add**.
5. The hook's options appear under it. Set `footer` to `Best Player 2026`.

The preview now shows the branded figure. The hook runs on **every** figure in the project: built-in charts, your plot types, and the pipeline's `plot_` steps.

/// info | 📷 Screenshot
**Show:** Appearance → Figure hooks with `apply_branding` listed, its `font_family`, `text_color` and `footer` options, and the branded dot chart with the footer in the bottom right corner.
///

- **The preview is the saved file.** While hooks are on, the preview shows exactly what the hooks made.
- **Changing a hook re-draws the pipeline's figures.** Edit `apply_branding` or one of its options, and every `plot_` step is marked out of date. Nothing else in the pipeline is.
- **Several hooks** run from top to bottom. Use **↑** and **↓** to reorder them, and **✕** to remove one.
- **To leave one figure out,** untick **Apply to this figure**.
- **If a hook raises an error,** the figure isn't shown or saved, and the message names the hook.

/// warning | Change the finished figure, not `plt.rcParams`
A hook runs **after** the figure is drawn. matplotlib reads `rcParams` when each piece of text is made, so setting `plt.rcParams["font.family"]` or `["text.color"]` in a hook changes nothing that's already on the figure. Instead, change the text itself, as `apply_branding` does with `fig.findobj(matplotlib.text.Text)`. That reaches every title, label, tick label, legend entry and annotation. To use a font from files, register it first with `matplotlib.font_manager.fontManager.addfont(path)`.
///

/// note | MATLAB figures
Plot types and figure hooks are Python. A MATLAB `plot_` step on the canvas still draws and saves its figure, but hooks don't finish it: a hook takes a matplotlib figure. When hooks are listed, the run log says that the MATLAB figures are saved without them.
///

## What you've built

| Where | What |
| --- | --- |
| `plot_game_dots.py` | A chart you can pick for any variable, in this project and, through a library, in others |
| `apply_branding.py` | Your house style |
| `scistack.toml` | The project's list of figure hooks and their options |
| The canvas | A `plot_` step that re-draws the figure when the data, the chart or the house style changes |

## Next steps

- [Visualize](../gui/visualize.md): every Plot Studio setting, plot types and figure hooks included.
- [Libraries](../sharing/libraries.md): share `plot_game_dots` and `apply_branding` with other projects.
