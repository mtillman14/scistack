"""Best Player journeys: the two functions the user writes in their editor.

J1 writes this file into the project, as saving in an editor does, and the
GUI discovers it. The differential cross-check imports the same file, so
there is one owner of what the steps compute
(.claude/plan-e2e-best-player-submodules.md).
"""

import numpy as np
import pandas as pd


def _values(x, column):
    """The numbers of *column* in one record or one player's records,
    whatever shape the step receives (a one-row table, a table, a Series,
    an array or a scalar)."""
    if isinstance(x, pd.DataFrame):
        x = x[column] if column in x.columns else x.iloc[:, -1]
    return np.asarray(x, dtype=float).ravel()


def shooting_pct(game_stats):
    """One box score line in: shots made over shots attempted."""
    made = _values(game_stats, "shots_made")[0]
    attempted = _values(game_stats, "shots_attempted")[0]
    return float(made / attempted)


def season_average(shooting_pct, min_games=3):
    """One player's games in: the mean shooting percentage, or NaN when the
    player has fewer than *min_games* games."""
    values = _values(shooting_pct, "ShootingPct")
    if len(values) < min_games:
        return float("nan")
    return float(values.mean())
