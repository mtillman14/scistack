"""Expected values for the Best Player journeys, by plain pandas.

The oracle never imports scidb, scifor or scistack_gui: it answers from the
CSV files alone, so a checkpoint compares SciStack against something that
cannot share its bugs (.claude/plan-e2e-best-player-submodules.md §1).
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

E2E = Path(__file__).resolve().parent
REPO = E2E.parents[2]

#: Season 1: the walkthrough's file, read in place, never copied.
SEASON1_CSV = REPO / "docs" / "examples" / "data" / "game_stats.csv"
#: Season 2: small and deterministic, Jordan healthy.
SEASON2_CSV = E2E / "projects" / "best_player" / "season2_stats.csv"
ANALYSIS_PY = E2E / "projects" / "best_player" / "analysis.py"

KEYS = ["player", "game"]
MEASURES = ["minutes", "shots_made", "shots_attempted", "points"]


def game_stats(csv: Path = SEASON1_CSV) -> pd.DataFrame:
    return pd.read_csv(csv, dtype={"player": str, "game": str})


def coverage(csv: Path = SEASON1_CSV) -> dict:
    """Records present, combinations possible, and games missed per player."""
    df = game_stats(csv)
    players, games = sorted(df.player.unique()), sorted(df.game.unique())
    possible = len(players) * len(games)
    missed = {p: len(games) - int((df.player == p).sum()) for p in players}
    return {
        "present": len(df),
        "possible": possible,
        "missing": possible - len(df),
        "missed": {p: n for p, n in missed.items() if n},
    }


def shooting_pct(csv: Path = SEASON1_CSV) -> dict[tuple[str, str], float]:
    df = game_stats(csv)
    pct = df.shots_made / df.shots_attempted
    return {(p, g): float(v) for p, g, v in zip(df.player, df.game, pct)}


def season_average(csv: Path = SEASON1_CSV, min_games: int = 3) -> dict[str, float]:
    """Per player: the mean of their per-game shooting percentages, NaN below
    *min_games* games."""
    df = game_stats(csv)
    df = df.assign(pct=df.shots_made / df.shots_attempted)
    out = {}
    for player, rows in df.groupby("player"):
        out[str(player)] = float(rows.pct.mean()) if len(rows) >= min_games else float("nan")
    return out


def same(expected: dict, actual: dict, tol: float = 1e-9) -> list[str]:
    """Differences between two {key: float} maps, NaN equal to NaN; [] when equal."""
    diffs = []
    for key in sorted(set(expected) | set(actual), key=str):
        if key not in actual:
            diffs.append(f"{key}: missing (expected {expected[key]})")
        elif key not in expected:
            diffs.append(f"{key}: unexpected {actual[key]}")
        else:
            e, a = expected[key], actual[key]
            if np.isnan(e) and np.isnan(a):
                continue
            if np.isnan(e) or np.isnan(a) or abs(e - a) > tol:
                diffs.append(f"{key}: expected {e}, got {a}")
    return diffs
