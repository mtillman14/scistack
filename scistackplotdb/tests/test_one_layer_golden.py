"""A one-layer plot must resolve exactly as it did before per-layer reduction.

``.claude/plan-plot-per-layer-reduction.md`` reroutes every plot through a
per-layer resolve and a compose step. With ONE drawn layer, compose must hand
back that layer's figures unchanged. This pins it: each case below was resolved
by the code BEFORE the change (2026-12-10, commit 7aa71e19) and saved as JSON
in ``golden/one_layer/``; the test resolves it again and compares
``ResolvedPlot.to_dict()`` (every figure, panel, row, limit and label the GUI
and the renderers read).

Floats are rounded to 9 significant digits on both sides, so a last-bit
difference in a numpy reduction is not a failure; anything larger is.

A deliberate change to what a one-layer plot draws regenerates the files:

    SCISTACK_UPDATE_GOLDEN=1 python -m pytest scistackplotdb/tests/test_one_layer_golden.py

and the diff of ``golden/one_layer/`` is reviewed in the commit like code.
"""

from __future__ import annotations

import json
import math
import os
from dataclasses import replace
from pathlib import Path

import pytest
from scistackplot import Layer, PlotKind, PlotSpec, Slot, resolve
from scistackplot.model.spec import WHOLE_DATASET

from scistackplotdb import ScidbSource

pytest.importorskip("seaborn")

GOLDEN = Path(__file__).parent / "golden" / "one_layer"
UPDATE = os.environ.get("SCISTACK_UPDATE_GOLDEN") == "1"


def _double(value):
    """Module level: ``for_each`` hashes the callable (conftest ``_label``)."""
    return float(value) * 2.0


def _with_axis_line(spec: PlotSpec, variable: str, axis: str) -> PlotSpec:
    line = Layer(variable, PlotKind.AXIS_LINE, {"value": Slot(variable)}, axis=axis)
    return replace(spec, layers=[*spec.layers, line])


#: ``name -> spec``. One per path the compose step reroutes: a 1-D line per
#: record, a band averaged over records, a coloured + shaded line, an x–y
#: scatter, two categorical kinds (one with a sample overlay), and an axis
#: line (not a drawn layer, so still a one-layer plot). Built with
#: ``PlotSpec.of``, which routes each setting to the plot or the layer by
#: name, so these survive settings moving onto ``Layer`` (Stage 1).
CASES = {
    "line_per_trial": lambda: PlotSpec.of("Signal", "line", figure_level="trial"),
    "band_per_subject": lambda: PlotSpec.of("Signal", "band", figure_level="subject", summary=True),
    "line_coloured_and_shaded": lambda: PlotSpec.of(
        "Signal", "line", figure_level="subject", color="session", shade="gradient"
    ),
    "scatter_per_subject": lambda: PlotSpec.of(
        "Scaled", "scatter", x="StepLength", figure_level="subject"
    ),
    "box_whole_dataset": lambda: PlotSpec.of("StepLength", "box", figure_level=WHOLE_DATASET),
    "bar_with_sample": lambda: PlotSpec.of(
        "StepLength", "bar", figure_level=WHOLE_DATASET, show_sample=["session"]
    ),
    "line_with_axis_line": lambda: _with_axis_line(
        PlotSpec.of("Signal", "line", figure_level="subject", color="session"), "StepLength", "y"
    ),
}


@pytest.fixture
def scaled(seeded):
    from scidb import for_each

    from conftest import Scaled, StepLength

    for_each(_double, inputs={"value": StepLength}, outputs=[Scaled], subject=[], session=[], trial=[])
    return seeded


def _rounded(value):
    """``value`` with every float rounded to 9 significant digits (module
    docstring); NaN and infinities as strings, so JSON compares them."""
    if isinstance(value, float):
        if not math.isfinite(value):
            return str(value)
        return float(f"{value:.9g}")
    if isinstance(value, dict):
        return {str(k): _rounded(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_rounded(v) for v in value]
    return value


def _snapshot(spec: PlotSpec, db) -> list:
    figures = resolve(spec, ScidbSource(db).layer_table(spec))
    # Through JSON first, so numpy scalars and dates compare as the GUI sees them.
    return _rounded(json.loads(json.dumps([f.to_dict() for f in figures], default=str)))


@pytest.mark.parametrize("name", sorted(CASES))
def test_a_one_layer_plot_resolves_as_it_did_before(name, scaled):
    got = _snapshot(CASES[name](), scaled)
    path = GOLDEN / f"{name}.json"
    if UPDATE:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(got, indent=1, sort_keys=True) + "\n")
        pytest.skip(f"wrote {path.name}")
    assert path.exists(), f"no golden for {name}: run with SCISTACK_UPDATE_GOLDEN=1"
    want = json.loads(path.read_text())
    assert got == want, f"{name}: a one-layer plot resolves differently (diff against {path})"
