"""The table of ``scistack-debug.log`` 2026-12-14 (plotting
``SegmentedXSENS_TimeNormalized``), small enough to count by hand: the shape
the key board was designed on (``.claude/plan-plot-studio-key-board.md``).

One subject, session and task; five trials of 10, 9, 9, 8, 8 gait cycles
(44 records); each record a table of six columns (a joint angle per side).
``joint`` and ``joint_side`` are read from the column names. Each cycle is a
left or a right one (``side``: odd cycles R), so 23 are R and 21 are L.
"""

from __future__ import annotations

import pandas as pd

from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model.derived import DerivedKey

VARIABLE = "Angles"
SCHEMA_KEYS = ["subject", "session", "task", "trial", "cycle"]
CYCLES_PER_TRIAL = {"1": 10, "2": 9, "3": 9, "4": 8, "5": 8}
RECORDS = [(trial, str(cycle)) for trial, n in CYCLES_PER_TRIAL.items() for cycle in range(1, n + 1)]
JOINTS, SIDES = ["HIP", "KNEE", "ANKLE"], ["R", "L"]
COLUMNS = [f"{side}{joint}" for side in SIDES for joint in JOINTS]
N_SAMPLES = 5
DERIVED_KEYS = {
    "joint": DerivedKey(None, {column: column[1:] for column in COLUMNS}),
    "joint_side": DerivedKey(None, {column: column[0] for column in COLUMNS}),
}
#: The figure the user was after: one per subject, session, task and joint.
FIGURE_KEYS = ["subject", "session", "task", "joint"]


def side_of(cycle: str) -> str:
    return "R" if int(cycle) % 2 else "L"


def height(trial: str, cycle: str, column: str) -> float:
    """A flat trace whose height names its cell."""
    return 1000.0 * COLUMNS.index(column) + 10.0 * int(trial) + int(cycle)


def angles(*, with_side: bool = False) -> LongTable:
    rows = [
        {
            "subject": "PLT003", "session": "E01", "task": "6MWT", "trial": trial, "cycle": cycle,
            **({"side": side_of(cycle)} if with_side else {}),
            "ColName": column, VARIABLE: [height(trial, cycle, column)] * N_SAMPLES,
        }
        for trial, cycle in RECORDS for column in COLUMNS
    ]
    keys = [*SCHEMA_KEYS, *(["side"] if with_side else [])]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=[*keys, "ColName"], measures=[VARIABLE], name=VARIABLE,
        schema_levels=keys, field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return angles()


def table_with_side_for(variable, groupings):
    return angles(with_side=True)


def layer(name: str = VARIABLE, **fields) -> Layer:
    return Layer(name, PlotKind.LINE, {"value": Slot(VARIABLE)}, **fields)


def spec(*layers: Layer, **fields) -> PlotSpec:
    return PlotSpec(layers=list(layers) or [layer()], derived_keys=DERIVED_KEYS, **fields)


def lines_in(panel) -> int:
    """How many lines a panel draws: its rows at the first sample."""
    return int((panel.frame["__x"] == panel.frame["__x"].min()).sum())
