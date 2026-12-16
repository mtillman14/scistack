"""A plot opens on a Parameter's CURRENT value; a replaced one stays pickable
(.claude/plan-replaced-values-do-not-flow.md, decision 3).

A layer naming no variant draws the first level. "2.0" sorts before "3.0", so
after 2 was replaced by 3 the plot opened on the replaced value.
"""

from __future__ import annotations

import numpy as np
import pytest
from scidb import Parameter, for_each
from scidb.project.entities import use_declared_parameters
from scistackplot import Slot
from scistackplot.reduce.variants import slot_selection

from scistackplotdb import ScidbSource

from conftest import Scaled, Signal


def _scale(signal, gain):
    return float(np.mean(signal) * gain)


@pytest.fixture
def declared():
    values: dict = {}
    use_declared_parameters(lambda: values)
    yield values
    use_declared_parameters(None)


def _run(gain):
    for_each(
        _scale, inputs={"signal": Signal, "gain": gain}, outputs=[Scaled],
        parameter_names={"gain": "gain"}, subject=[], session=[], trial=[],
    )


@pytest.mark.parametrize("table", ["variant_table", "get_table"])
def test_a_plot_opens_on_the_current_value(seeded, declared, table):
    declared["gain"] = Parameter(2.0, 3.0)
    _run(2.0)
    _run(3.0)
    source = ScidbSource(seeded)

    def opens_on():
        built = getattr(source, table)("Scaled" if table == "variant_table" else ["Scaled"])
        levels = next(f.levels for f in built.variant_factors if f.name == "_scale.gain")
        return slot_selection(built, Slot("Scaled"))["_scale.gain"], [str(v) for v in levels]

    assert opens_on() == ("2.0", ["2.0", "3.0"])
    declared["gain"] = Parameter(3.0)  # the same source: its cache must notice
    assert opens_on() == ("3.0", ["3.0", "2.0"])
