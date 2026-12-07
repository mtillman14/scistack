import glob
from pathlib import Path
from typing import Iterable

import matplotlib.axes
import matplotlib.figure
import matplotlib.pyplot as plt
import matplotlib.font_manager as fm
import matplotlib
import matplotlib.text
import numpy as np

# Page 15 of the SRALab branding guidelines
MAIN_COLORS = {
    "orange": "#f36c21",
    "red": "#ed1c2c",
    "grey": "#6e6259",
    "white": "#ffffff"
}

ACCENT_COLORS = {
    "PMS 121": "#ffd757",       # Dark yellow
    "PMS 109": "#ffd100",       # Yellow
    "PMS 2296": "#d6e865",      # Light green
    "PMS 7465": "#40c1ac",      # Teal
    "PMS 637": "#4ec3e0",       # Blue
    "PMS 259": "#6d2077",       # Purple
    "PMS 208": "#861f41"        # Maroon
}

EXTENDED_COLORS = {
    "PMS 100": "#fff68d",       # Light yellow
    "PMS 113": "#ffed46",       # Yellow
    "PMS 7406": "#ffcb05",      # Gold
    "PMS 135": "#fec558",       # Light orange
    "PMS 124": "#fdb913",       # Orange-yellow
    "PMS 137": "#faa21b",       # Orange
    "PMS 1565": "#f89d6b",      # Light coral orange
    "PMS 157": "#f1a053",       # Muted orange
    "PMS 151": "#f58220",       # Bright orange
    "PMS 2018": "#f68628",      # Deep orange
    "PMS 1645": "#f36c3d",      # Red-orange
    "PMS 680": "#d197ba",       # Light purple/mauve
    "PMS 695": "#ba6a79",       # Dusty rose
    "PMS 7637": "#a03753",      # Dark maroon red
    "PMS 2291": "#a6ce39",      # Light green
    "PMS 2192": "#238fcf",      # Blue
    "PMS 2145": "#1655a1",      # Dark blue
    "PMS BLUE 072": "#2c318c"   # Navy/indigo
}

# Purpose-specific colors
TEXT_COLOR = MAIN_COLORS["grey"]
TEXT_VALUES_COLOR = MAIN_COLORS["white"]
# Numeric bar labels that have been pushed outside their bar (because the bar
# was too short to contain them) sit on the figure background rather than on
# the bar's fill, so they need a dark colour instead of white.
TEXT_VALUES_OUTSIDE_COLOR = TEXT_COLOR
############# ORIGINAL VALUES ###############
# LEFT_COLOR = MAIN_COLORS["orange"]
# RIGHT_COLOR = MAIN_COLORS["red"]
# SPM_COLOR = MAIN_COLORS["red"]
# NORMS_COLOR = MAIN_COLORS["orange"]
# PATIENT_VALUE_COLOR = ACCENT_COLORS["PMS 637"]
# FUNCTIONAL_ROM_COLOR = TEXT_COLOR
# NORMAL_ROM_COLOR = "#a6ce39" # PMS 2291
# TEXT_VALUES_COLOR = MAIN_COLORS["white"]
############# ORIGINAL VALUES ###############

LEFT_COLOR = EXTENDED_COLORS["PMS BLUE 072"]
RIGHT_COLOR = ACCENT_COLORS["PMS 637"]
SPM_COLOR = MAIN_COLORS["red"]
NORMS_COLOR = MAIN_COLORS["orange"]
PATIENT_VALUE_COLOR = EXTENDED_COLORS["PMS 2145"]
FUNCTIONAL_ROM_COLOR = MAIN_COLORS["grey"]
NORMAL_ROM_COLOR = NORMS_COLOR
TEXT_VALUES_COLOR = MAIN_COLORS["white"]

# Purpose-specific alphas
NORMAL_ROM_ALPHA = 0.75
FUNCTIONAL_ROM_ALPHA = 0.85
GRID_ALPHA = 0.3
NORMS_SHADED_ALPHA = 0.3
SCATTER_HLINE_ALPHA = 0.3
TIMESERIES_SHADED_ALPHA = 0.2
# SPM_ALPHA = 0.6 # Original
SPM_ALPHA = 0.2

# Purpose-specific sizes
SCATTER_POINT_SIZE = 240
SCATTER_HLINE_WIDTH = 3
SCATTER_HLINE_STYLE = "--"
NORMS_2D_LINE_WIDTH = 2 # ROM horizontal lines, 2D line plot, etc.
NORMS_BAR_GRAPH_LINE_WIDTH = 3
GRID_LINE_STYLE = "--"
TIMESERIES_LINE_WIDTH = 3

# Numeric bar labels: vertical offset from the bar's base (or from the bar's
# top, once the label has been moved outside), as a fraction of the y-axis
# maximum. Matches the offset used at draw time in the plotting functions, and
# is also the clearance left between a reference line and a label lifted above
# it.
BAR_VALUE_LABEL_OFFSET_FRAC = 0.02
# Extra clearance required above the label before it counts as fitting inside
# its bar, also as a fraction of the y-axis maximum.
BAR_VALUE_LABEL_MARGIN_FRAC = 0.02

# Title at the top of the plot
SUPER_TITLE_FONT_SIZE = 50

# Ylabel
YLABEL_FONT_SIZE = 30

# Title for each subplot (i.e. each group of bars)
TITLE_FONT_SIZE = YLABEL_FONT_SIZE

# Size of the xtick and ytick labels
LABEL_FONT_SIZE = 22

def get_current_ax(fig: matplotlib.figure.Figure = None) -> matplotlib.axes.Axes:
    """Convenience function to get the current axes"""
    if fig is None:
        fig = plt.gcf()

    return fig.gca()

def set_default_font_and_text_color(font_dir: Path):
    """Add the font to matplotlib. Run this at the top of the main function"""
    font_files = glob.glob(str(font_dir / r"*.otf"))

    for font_file in font_files:
        fm.fontManager.addfont(font_file)

    plt.rcParams['font.family'] = 'Gibson'

    # Make mathtext (e.g. r'VO$_2$ Max') use Gibson too, so subscripts match
    plt.rcParams['mathtext.fontset'] = 'custom'
    plt.rcParams['mathtext.rm'] = 'Gibson'
    plt.rcParams['mathtext.it'] = 'Gibson:italic'
    plt.rcParams['mathtext.bf'] = 'Gibson:bold'
    plt.rcParams['mathtext.cal'] = 'Gibson'   # suppresses the 'cursive' fallback warning
    
    plt.rcParams['text.color'] = TEXT_COLOR        # titles, legend, suptitle, ax.text
    plt.rcParams['axes.labelcolor'] = TEXT_COLOR   # set_xlabel / set_ylabel text
    plt.rcParams['xtick.color'] = TEXT_COLOR       # x tick marks AND tick labels
    plt.rcParams['ytick.color'] = TEXT_COLOR       # y tick marks AND tick labels


def brand_figure(fig: matplotlib.figure.Figure = None) -> None:
    """Apply branding to a figure."""
    if fig is None:
        fig = plt.gcf()

    # Apply whole-figure branding here
    format_super_title(fig)
    format_super_ylabel(fig)
    format_super_xlabel(fig)

    axes_list = fig.get_axes()
    for ax in axes_list:
        brand_axes(ax)

    if fig._suptitle:
        fig._suptitle.remove() # Remove all chart headers

    plt.tight_layout()


def brand_axes(ax: matplotlib.axes.Axes = None) -> None:
    """Apply branding to a single axes."""
    if ax is None:
        ax = get_current_ax()

    format_ylabel(ax)
    format_xlabel(ax)
    format_title(ax)
    format_ticks(ax)
    format_legend(ax)
    format_text_labels(ax)


def format_super_title(objs: matplotlib.text.Text = None):
    """Format the plot's super title:
        - Sets font size
    """
    # Fallback: Directly access the private suptitle attribute
    if objs is None:        
        fig = plt.gcf()

    if isinstance(objs, matplotlib.figure.Figure):
        fig = objs

    objs = fig._suptitle

    if objs is None:
        return

    if not isinstance(objs, Iterable):
        objs = [objs]    

    for obj in objs:
        obj.set_fontsize(SUPER_TITLE_FONT_SIZE)


def format_super_ylabel(objs: matplotlib.text.Text = None):
    """Format the plot's super ylabel:
        - Sets font size
    """
    # Fallback: Directly access the private suptitle attribute
    if objs is None:        
        fig = plt.gcf()

    if isinstance(objs, matplotlib.figure.Figure):
        fig = objs

    objs = fig._supylabel

    if objs is None:
        return

    if not isinstance(objs, Iterable):
        objs = [objs]    

    for obj in objs:
        obj.set_fontsize(YLABEL_FONT_SIZE)


def format_super_xlabel(objs: matplotlib.text.Text = None):
    """Format the plot's super xlabel:
        - Sets font size
    """
    # Fallback: Directly access the private suptitle attribute
    if objs is None:        
        fig = plt.gcf()

    if isinstance(objs, matplotlib.figure.Figure):
        fig = objs

    objs = fig._supxlabel

    if objs is None:
        return

    if not isinstance(objs, Iterable):
        objs = [objs]    

    for obj in objs:
        obj.set_fontsize(YLABEL_FONT_SIZE)


def format_xlabel(objs: matplotlib.text.Text = None):
    """Format the plot's xlabel
        - Sets font size
    """
    if objs is None:
        ax = get_current_ax()
        objs = ax.xaxis.label

    if isinstance(objs, matplotlib.axes.Axes):
        objs = objs.xaxis.label

    if not isinstance(objs, Iterable):
        objs = [objs]

    for obj in objs:
        obj.set_fontsize(YLABEL_FONT_SIZE)

    

def format_ylabel(objs: matplotlib.text.Text = None):
    """Format the plot's ylabel:
        - Sets font size
    """    
    if objs is None: 
        ax = get_current_ax()
        objs = ax.yaxis.label

    if isinstance(objs, matplotlib.axes.Axes):
        objs = objs.yaxis.label

    if not isinstance(objs, Iterable):
        objs = [objs]

    for obj in objs:
        obj.set_fontsize(YLABEL_FONT_SIZE)


def format_title(objs: matplotlib.text.Text = None):
    """Format one plot's title (not the super title)
        - Sets font size
    """
    if objs is None:
        ax = get_current_ax()
        objs = ax.title

    if isinstance(objs, matplotlib.axes.Axes):
        objs = objs.title

    if not isinstance(objs, Iterable):
        objs = [objs]

    for obj in objs:
        obj.set_fontsize(TITLE_FONT_SIZE)


def format_ticks(objs: matplotlib.axes.Axes = None):
    """Format the tick labels
        - Sets font size
    """
    if objs is None:
        objs = get_current_ax()

    if not isinstance(objs, Iterable):
        objs = [objs]

    for obj in objs:
        obj.tick_params(axis="both", labelsize=LABEL_FONT_SIZE)


def format_text_labels(objs: matplotlib.axes.Axes = None):
    """Format free-floating text/annotations added via ax.text() or ax.annotate()
       (e.g. numeric bar labels).
        - Sets font size
        - Sets color
    """
    if objs is None:
        objs = get_current_ax()

    if not isinstance(objs, Iterable):
        objs = [objs]

    for obj in objs:
        for text in obj.texts:
            text.set_fontsize(YLABEL_FONT_SIZE)


def format_legend(objs: matplotlib.legend.Legend = None):
    """Format the legend
        - Sets font size
        - Sets frame alpha
        - Sets edge color
    """
    if objs is None:
        ax = get_current_ax()
        objs = ax.get_legend()

    if isinstance(objs, matplotlib.axes.Axes):
        objs = objs.get_legend()

    if objs is None:
        return

    if not isinstance(objs, Iterable):
        objs = [objs]

    for obj in objs:
        # Font size
        for text in obj.get_texts():
            text.set_fontsize(LABEL_FONT_SIZE)

        frame = obj.get_frame()
        frame.set_alpha(0.9)
        frame.set_edgecolor(MAIN_COLORS["grey"])                


def _get_renderer(fig: matplotlib.figure.Figure):
    """Return a renderer for `fig`, drawing the canvas first so that the
    geometry we measure reflects the final (post-tight_layout) layout.
    """
    fig.canvas.draw()

    if hasattr(fig.canvas, "get_renderer"):
        return fig.canvas.get_renderer()

    return fig._get_renderer()   # matplotlib >= 3.6


def _text_height_in_data_coords(text: matplotlib.text.Text, renderer) -> float:
    """Height of a rendered text artist, expressed in its axes' data units."""
    bbox = text.get_window_extent(renderer=renderer)
    (_, y0), (_, y1) = text.axes.transData.inverted().transform(bbox.get_points())
    return abs(y1 - y0)


def reposition_bar_value_labels(bar_label_groups, y_max: float,
                                fig: matplotlib.figure.Figure = None,
                                group_lines=None) -> None:
    """Move numeric bar labels out of their bars when they don't fit inside,
    then lift them clear of any horizontal reference lines they would cross.

    `bar_label_groups` is an iterable of groups, each group an iterable of
    (rect, text) pairs that are treated all-or-nothing: if any bar in the group
    is too short to contain its label, then every label in that group is
    recoloured to TEXT_VALUES_OUTSIDE_COLOR and -- for non-negative bars --
    moved above the top of its bar.

    A label "fits" when its bar is at least

        BAR_VALUE_LABEL_OFFSET_FRAC * y_max
        + text_height
        + BAR_VALUE_LABEL_MARGIN_FRAC * y_max

    tall, i.e. the label as actually drawn sits fully inside the bar with a
    little clearance above it.

    Negative bars grow away from the label, so their labels already sit outside
    the bar and are left where they are -- but they still count towards the
    group's fit check (using the bar's length, not its signed height), and they
    are still recoloured along with the rest of the group.

    `group_lines`, if given, is a parallel iterable: one collection of y-values
    per group, naming the horizontal reference lines drawn on that group's axes
    (e.g. functional / normal ROM, or an MMT goal). Once the labels have been
    moved above their bars, those lines are walked lowest-first; if any moved
    label in the group would cross a line, every moved label in the group is
    lifted to sit BAR_VALUE_LABEL_OFFSET_FRAC * y_max above it, and the
    remaining higher lines are then re-checked against the new position. Lines
    are treated as infinitely thin. Labels that already clear every line stay
    above their own bars, and labels left at the base (negative bars) are never
    lifted.

    A lift never moves a label downwards: if one label in the group already
    sits above the line, the group is levelled at that higher position instead,
    so that a lift can't push a label back down inside a tall bar.

    Must be called *after* `brand_figure`, since the label font size and the
    final axes geometry are only settled there.
    """
    if fig is None:
        fig = plt.gcf()

    bar_label_groups = list(bar_label_groups)
    if group_lines is None:
        group_lines = [() for _ in bar_label_groups]
    group_lines = list(group_lines)

    groups = []
    for group, lines in zip(bar_label_groups, group_lines):
        pairs = [
            (rect, text) for rect, text in group
            if rect is not None and text is not None
        ]
        if not pairs:
            continue

        line_ys = sorted(
            float(line_y) for line_y in (lines or ())
            if line_y is not None and not np.isnan(float(line_y))
        )
        groups.append((pairs, line_ys))

    if not groups:
        return

    offset = BAR_VALUE_LABEL_OFFSET_FRAC * y_max
    margin = BAR_VALUE_LABEL_MARGIN_FRAC * y_max
    renderer = _get_renderer(fig)

    for pairs, line_ys in groups:
        text_heights = {
            id(text): _text_height_in_data_coords(text, renderer)
            for _, text in pairs
        }

        needs_move = any(
            abs(rect.get_height()) < offset + text_heights[id(text)] + margin
            for rect, text in pairs
        )
        if not needs_move:
            continue

        moved = []
        for rect, text in pairs:
            text.set_color(TEXT_VALUES_OUTSIDE_COLOR)

            height = rect.get_height()
            if height < 0:
                # Label is already outside a downward bar; leave it at its
                # current 0.02 * y_max position above the axis.
                continue

            x, _ = text.get_position()
            text.set_position((x, rect.get_y() + height + offset))
            text.set_verticalalignment("bottom")
            moved.append(text)

        if not moved:
            continue

        # Lift the moved labels clear of the reference lines, lowest line
        # first, so that clearing a lower line can expose a collision with a
        # higher one.
        for line_y in line_ys:
            crosses = any(
                text.get_position()[1] <= line_y <= text.get_position()[1] + text_heights[id(text)]
                for text in moved
            )
            if not crosses:
                continue

            new_y = max(
                [line_y + offset] + [text.get_position()[1] for text in moved]
            )
            for text in moved:
                x, _ = text.get_position()
                text.set_position((x, new_y))