"""The starting point for a ``plot_`` function: the one template the GUI's
"New plot function" (and any CLI) writes. The contract it shows is
``foreach_load._make_plot_wrapper``'s."""

from __future__ import annotations

_TEMPLATE = '''\
import matplotlib.pyplot as plt
import numpy as np


def {name}(y, filename, marker_size: float = 30.0):
    """One line saying what it draws."""
    # Drag this function onto the canvas and connect a variable to `y`. Add a
    # parameter for each further input. The step's level decides what one call
    # receives; `filename` is where the returned figure will be saved, so do
    # not save it here.
    values = np.atleast_1d(np.asarray(y, dtype=float)).ravel()

    fig, ax = plt.subplots(figsize=(5, 3.5), layout="constrained")
    ax.scatter(np.arange(len(values)), values, s=marker_size)
    ax.set_xlabel("Sample")
    ax.set_ylabel("Value")
    return fig
'''


def plot_function_template(name: str) -> str:
    """The source for a new plot function called ``name``."""
    if not name.isidentifier() or not name.startswith("plot_"):
        raise ValueError(
            f"{name!r} is not a plot function's name: it must be a Python name starting "
            f"with 'plot_' (for example plot_raincloud)."
        )
    return _TEMPLATE.format(name=name)
