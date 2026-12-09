"""Files and expected values for the xsens journey, in plain Python.

Never imports scidb, scifor, scistack_gui or pandas' rolling window: the
expected filter is computed by hand, so a checkpoint compares SciStack against
something that cannot share its bugs.
"""

from __future__ import annotations

import csv
from pathlib import Path

E2E = Path(__file__).resolve().parent
STEPS_PY = E2E / "projects" / "xsens_submodule" / "xsens_steps.py"

KEYS = ["subject", "trial"]
#: Zero-padded on disk, like 6mwt-001.xlsx in the real project.
TRIALS = {"S01": ["001", "002", "003"], "S02": ["001", "002"]}
FRAMES = 6
TEMPLATE = "data/{subject}/6mwt-{trial}.csv"


def knee(subject: str, trial: str) -> list[float]:
    s, t = int(subject[1:]), int(trial)
    return [float((s * 7 + t * 3 + f * f) % 17) + 0.25 * f for f in range(FRAMES)]


def write_files(project: Path) -> list[Path]:
    paths = []
    for subject, trials in TRIALS.items():
        for trial in trials:
            path = project / TEMPLATE.format(subject=subject, trial=trial)
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("w", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["frame", "knee"])
                for f, k in enumerate(knee(subject, trial)):
                    w.writerow([f, k])
            paths.append(path)
    return paths


def moving_average(values: list[float], window: int = 3) -> list[float]:
    out = []
    for i in range(len(values)):
        chunk = values[max(0, i - window + 1): i + 1]
        out.append(sum(chunk) / len(chunk))
    return out


def locations(spelling: str) -> list[tuple[str, str]]:
    """Every (subject, trial). *spelling* ``disk`` keeps "001"; ``numeric``
    is how a numeric-declared key stores it ("1")."""
    out = []
    for subject, trials in TRIALS.items():
        for trial in trials:
            out.append((subject, trial if spelling == "disk" else str(int(trial))))
    return out


def raw(subject: str, trial: str) -> list[float]:
    return knee(subject, trial)


def filtered(subject: str, trial: str) -> list[float]:
    return moving_average(knee(subject, trial))


def close(a: list[float], b: list[float], tol: float = 1e-9) -> bool:
    return len(a) == len(b) and all(abs(x - y) <= tol for x, y in zip(a, b))
