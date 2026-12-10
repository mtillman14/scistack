"""The Best Player journeys: a user builds the analysis in the GUI.

The plan, with every checkpoint (C1, C2, ...), is
``.claude/plan-e2e-best-player-submodules.md``. Each checkpoint compares what
the screen and the database show with ``best_player_oracle`` (plain pandas),
and saves ``<checkpoint>.png`` next to the project's ``server.log``.

Every action is a gesture the user makes: clicks, typing, drags. The API is
only read, to check results and to wait for what the GUI does not show (a
drawn line that the server has stored).

J1 builds the project from nothing and leaves a snapshot of the project
folder; the cross-check (and, later, J2) start from that snapshot.
"""

from __future__ import annotations

import logging
import math
import shutil
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import pytest
from scidb.provenance.status import GLYPHS, MISSING, PRESENT

import best_player_oracle as oracle
import gui_e2e as g
from gui_e2e import page  # noqa: F401  (the fixture)

g.require_playwright()

logger = logging.getLogger("gui_e2e")

KEYS = ["player", "game"]
DB_FILE = "best_player.duckdb"

#: J1's project folder after its server stopped (set by test_j1, read by the
#: tests that start from it). Session-long: the journeys build on each other.
SNAPSHOTS: dict[str, Path] = {}


# --- what the screen shows ---------------------------------------------------


def data_view_rows(page) -> tuple[list[str], list[tuple[str, str, str]]]:
    """The ▦ Data view, every row expanded: (footer cells, [(location, glyph, title)]).
    The glyph is the cell's state (status.GLYPHS); the title is its detail
    when it has one, else its state, so the glyph is what to compare."""
    dv = page.get_by_test_id("data-view")
    dv.wait_for()
    # Loaded when the footer shows "present/expected".
    page.wait_for_function(
        "[...document.querySelectorAll('[data-testid=\"data-view\"] tfoot td')].some(td => td.innerText.includes('/'))"
    )
    dv.get_by_role("button", name="Expand all").click()
    count, t0 = -1, time.monotonic()
    while True:  # expanded when the row count stops changing
        page.wait_for_timeout(500)
        now = dv.locator("tbody tr").count()
        if now == count or time.monotonic() - t0 > 30:
            break
        count = now
    logger.info("data view: %d rows after Expand all (%.1fs)", count, time.monotonic() - t0)
    foot = dv.evaluate("el => [...el.querySelectorAll('tfoot td')].map(td => td.innerText.trim())")
    rows = dv.evaluate(
        """el => [...el.querySelectorAll('tbody tr')].map(tr => {
             const tds = [...tr.querySelectorAll('td')];
             return [(tds[0]?.innerText || '').trim(), (tds[1]?.innerText || '').trim(),
                     tds[1]?.getAttribute('title') || ''];
           })"""
    )
    logger.info("data view: cell glyphs %s", dict(Counter(r[1] for r in rows)))
    return foot, [tuple(r) for r in rows]


def games_missed_per_player(rows: list[tuple[str, str, str]], n_games: int) -> tuple[dict, list[str]]:
    """From data view rows: {player: games missed}, and the game rows that are
    neither present (✓) nor missing (∅). The view lists every planned
    location (plan-data-view-full-rows.md), so a missed game is a ∅ row; a
    player row names the player. Present + missed must cover every game."""
    present: dict[str, int] = {}
    missed: dict[str, int] = {}
    unexpected = []
    player = None
    for loc, glyph, title in rows:
        loc = loc.lstrip("▾▸ ")
        if loc.startswith("player "):
            player = loc.split(" ", 1)[1]
            present.setdefault(player, 0)
        elif player is not None and glyph == GLYPHS[PRESENT]:
            present[player] += 1
        elif player is not None and glyph == GLYPHS[MISSING]:
            missed[player] = missed.get(player, 0) + 1
        else:
            unexpected.append(f"{player} {loc}: {glyph} {title}")
    for p, n in present.items():
        if n + missed.get(p, 0) != n_games:
            unexpected.append(f"{p}: {n} present + {missed.get(p, 0)} missed != {n_games} games")
    return missed, unexpected


def plot_points(server, variable: str) -> dict:
    """``/api/variables/<v>/plot-data``: {(player, game) or player: value}."""
    body = g.api_get(server, f"variables/{variable}/plot-data")
    if not body.get("points"):
        # Say why in the checkpoint's log, not just "missing" per key
        # (an intermittent C3 failure, 2026-12-09, returned no points).
        logger.warning("[journey] plot-data %s: no points: eligible=%s reason=%r",
                       variable, body.get("eligible"), body.get("reason"))
    out = {}
    for p in body["points"]:
        key = (p["player"], p["game"]) if p.get("game") is not None else p["player"]
        out[key] = float("nan") if p["value"] is None else float(p["value"])
    return out


def as_floats(records: list[dict], key) -> dict:
    return {key(r): (float("nan") if r["value"] is None else r["value"]) for r in records}


# --- J1 ----------------------------------------------------------------------


def test_j1_build_from_nothing(page, tmp_path_factory):  # noqa: F811
    t_start = time.monotonic()
    project = tmp_path_factory.mktemp("j1") / "best_player"
    (project / "data").mkdir(parents=True)
    shutil.copy(oracle.SEASON1_CSV, project / "data" / "game_stats.csv")
    cov = oracle.coverage()
    n_games = len(oracle.game_stats().game.unique())

    with g.gui_server(project, []) as srv:
        page.goto(srv["url"])

        # 1. No database yet: the wizard creates best_player, schema player, game.
        page.get_by_text("Create new database").click()
        page.get_by_placeholder("/path/to/my_study").fill(str(project))
        page.get_by_placeholder("my_study (.duckdb appended automatically)").fill("best_player")
        page.get_by_placeholder("subject, session, trial", exact=False).fill(", ".join(KEYS))
        page.get_by_role("button", name="Create Database").click()
        page.wait_for_function("document.querySelector('.react-flow__pane') !== null")
        g.dismiss_graph_notice(page)
        logger.info("[journey] J1 project created in %.1fs", time.monotonic() - t_start)

        # 2. Path input game_stats_csv -> pandas.read_csv -> GameStats; ▶ Run.
        g.new_palette_entry(page, srv, "pathInput", "New path input", "param name…", "game_stats_csv")
        g.place_from_palette(page, srv, "pathInput", "game_stats_csv", 0.15, 0.4)
        path_input = g.canvas_node(page, "pathInputNode", "game_stats_csv")
        path_input.click(position={"x": 6, "y": 6})
        template = page.get_by_placeholder("{subject}/{trial}.csv")
        template.fill("data/game_stats.csv")
        template.press("Enter")

        g.palette_tab(page, srv, "function")
        page.get_by_title("New function", exact=False).click()
        page.locator("select").filter(has_text="Python library").select_option("python")
        page.get_by_placeholder("numpy.mean").fill("pandas.read_csv")
        page.keyboard.press("Enter")
        read_csv = "pandas.read_csv"
        g.palette_item(page, read_csv).wait_for()
        g.place_from_palette(page, srv, "function", read_csv, 0.45, 0.4)
        g.new_palette_entry(page, srv, "variable", "New variable type", "VariableName…", "GameStats")
        g.place_from_palette(page, srv, "variable", "GameStats", 0.75, 0.4)
        g.move_node(page, path_input, 0.02, 0.45)
        g.move_node(page, g.canvas_node(page, "functionNode", read_csv), 0.36, 0.45)
        g.move_node(page, g.canvas_node(page, "variableNode", "GameStats"), 0.72, 0.45)
        g.fit_view(page)
        fn_read = g.node(page, "function", read_csv)
        game_stats = g.canvas_node(page, "variableNode", "GameStats")
        g.connect(page, srv, g.handle(path_input, "source"),
                  g.handle(fn_read, "target", "in__filepath_or_buffer"), "game_stats_csv -> read_csv")
        g.connect(page, srv, g.handle(fn_read, "source"), g.handle(game_stats, "target"), "read_csv -> GameStats")
        done = g.run(page, srv, read_csv)

        def c1():
            diffs = []
            if not done.get("success") or done.get("failed_combos"):
                diffs.append(f"run report: {done}")
            # One call over the whole CSV; it saves one record per row.
            if done.get("completed_combos") != 1:
                diffs.append(f"completed_combos {done.get('completed_combos')}, expected 1 (one call)")
            try:
                game_stats.filter(has_text=f"{cov['present']} records").wait_for(timeout=30_000)
            except Exception:
                diffs.append(f"GameStats node shows {game_stats.inner_text()!r}, "
                             f"expected '{cov['present']} records'")
            states = {n["label"]: n["run_state"] for n in g.canvas_summary(srv)["nodes"]}
            if states.get(read_csv) != "green":
                diffs.append(f"read_csv run_state {states.get(read_csv)!r}, expected green ({states})")
            return diffs

        g.checkpoint(page, srv, "C1", c1)

        # 3. ▦ Data on GameStats: who missed games?
        page.get_by_role("button", name="▦ Data").click()
        foot, rows = data_view_rows(page)

        def c2():
            diffs = []
            want_foot = f"{cov['present']}/{cov['possible']}"
            if want_foot not in foot:
                diffs.append(f"footer {foot}, expected {want_foot}")
            missed, unexpected = games_missed_per_player(rows, n_games)
            if missed != cov["missed"]:
                diffs.append(f"missed games (∅ rows) {missed}, expected {cov['missed']}")
            if unexpected:
                diffs.append(f"rows neither present nor missing: {unexpected[:5]}")
            return diffs

        g.checkpoint(page, srv, "C2", c2)
        close = page.get_by_test_id("data-view").get_by_role("button", name="×")
        if close.count():
            close.first.click()
        else:
            page.keyboard.press("Escape")
        page.get_by_test_id("data-view").wait_for(state="detached")

        # 4. The user saves analysis.py next to the package, then Refresh Code.
        shutil.copy(oracle.ANALYSIS_PY, project / "src" / "best_player" / "analysis.py")
        page.get_by_role("button", name="Refresh Code").click()
        g.palette_tab(page, srv, "function")
        for fname in ("shooting_pct", "season_average"):
            g.palette_item(page, fname).wait_for()
        g.place_from_palette(page, srv, "function", "shooting_pct", 0.2, 0.75)
        g.place_from_palette(page, srv, "function", "season_average", 0.6, 0.75)
        for vname in ("ShootingPct", "SeasonAvg"):
            g.new_palette_entry(page, srv, "variable", "New variable type", "VariableName…", vname)
        g.place_from_palette(page, srv, "variable", "ShootingPct", 0.4, 0.75)
        g.place_from_palette(page, srv, "variable", "SeasonAvg", 0.8, 0.75)
        layout = [("pathInputNode", "game_stats_csv", 0.02, 0.15), ("functionNode", read_csv, 0.30, 0.15),
                  ("variableNode", "GameStats", 0.62, 0.15), ("functionNode", "shooting_pct", 0.02, 0.6),
                  ("variableNode", "ShootingPct", 0.26, 0.6), ("functionNode", "season_average", 0.50, 0.6),
                  ("variableNode", "SeasonAvg", 0.78, 0.6)]
        for rf_type, text, fx, fy in layout:
            g.move_node(page, g.canvas_node(page, rf_type, text), fx, fy)
        g.fit_view(page)
        fn_pct, fn_avg = g.node(page, "function", "shooting_pct"), g.node(page, "function", "season_average")
        var_pct = g.canvas_node(page, "variableNode", "ShootingPct")
        var_avg = g.canvas_node(page, "variableNode", "SeasonAvg")
        g.connect(page, srv, g.handle(game_stats, "source"), g.handle(fn_pct, "target", "in__game_stats"),
                  "GameStats -> shooting_pct")
        g.connect(page, srv, g.handle(fn_pct, "source"), g.handle(var_pct, "target"), "shooting_pct -> ShootingPct")
        g.connect(page, srv, g.handle(var_pct, "source"), g.handle(fn_avg, "target", "in__shooting_pct"),
                  "ShootingPct -> season_average")
        g.connect(page, srv, g.handle(fn_avg, "source"), g.handle(var_avg, "target"), "season_average -> SeasonAvg")

        # season_average runs once per player. The panel shows an unset level
        # as "Automatic" with every key ticked; unticking game hands each
        # player's games to the function together.
        fn_avg.click(position={"x": 4, "y": 4})
        page.locator("label").filter(has_text="game").locator("input[type=checkbox]").first.click()
        t0 = time.monotonic()
        while True:  # the panel shows the tick at once; wait until it is stored
            level = next(n["data"].get("schemaLevel") for n in g.api_get(srv, "pipeline")["nodes"]
                         if n["data"].get("label") == "season_average")
            if level == ["player"]:
                break
            assert time.monotonic() - t0 < 60, f"season_average level never stored: {level}"
            time.sleep(0.3)
        logger.info("step per player: stored in %.1fs", time.monotonic() - t0)
        runs = {fname: g.run(page, srv, fname) for fname in ("shooting_pct", "season_average")}

        def c3():
            diffs = [f"{f}: {d}" for f, d in runs.items() if not d.get("success") or d.get("failed_combos")]
            pct_diffs = oracle.same(oracle.shooting_pct(), plot_points(srv, "ShootingPct"))
            diffs += [f"ShootingPct {d}" for d in pct_diffs[:10]]
            diffs += [f"SeasonAvg {d}" for d in oracle.same(oracle.season_average(), plot_points(srv, "SeasonAvg"))]
            states = {n["label"]: n["run_state"] for n in g.canvas_summary(srv)["nodes"]
                      if n["label"] in (read_csv, "shooting_pct", "season_average")}
            if set(states.values()) != {"green"}:
                diffs.append(f"steps not up to date: {states}")
            return diffs

        g.checkpoint(page, srv, "C3", c3)

        # 5. Plot Studio on SeasonAvg: a bar per player, saved.
        var_avg.click(position={"x": 4, "y": 4})
        g.open_plot_studio(page, srv, "SeasonAvg")
        # g.click: CI (2026-12-09) found the button covered by "<div> from <div>
        # subtree" for 60 s; on a cover this names its testid/class chain and
        # text and saves a screenshot.
        g.click(page, srv, page.get_by_role("button", name="Advanced"), "Advanced view")
        # The layer's type, on its row (Stage 8 of plan-plot-per-layer-
        # reduction removed the Chart group's tile grid).
        page.get_by_test_id("layer-kind-select").first.select_option(label="Bar + error")
        page.wait_for_function(
            "[...document.querySelectorAll('.js-plotly-plot')].some(gd => (gd.data || []).some(t => t.type === 'bar'))"
        )
        page.get_by_role("button", name="Save plot…").click()
        page.get_by_placeholder("Plot name").fill("Shooting by player")
        t0 = time.monotonic()
        page.get_by_role("button", name="Save", exact=True).click()
        # The box closes once the plot is stored and (Add to pipeline,
        # ticked by default) placed on the canvas: about 2 s.
        page.get_by_placeholder("Plot name").wait_for(state="detached")
        logger.info("step save plot: box closed after %.1fs", time.monotonic() - t0)

        def c4():
            bars = [t for fig in g.plotly_data(page) for t in fig if t["type"] == "bar"]
            if len(bars) != 1:
                return [f"expected one bar trace, got {len(bars)}: {g.plotly_data(page)}"]
            heights = dict(zip(bars[0]["x"], bars[0]["y"]))
            expected = {p: v for p, v in oracle.season_average().items() if not math.isnan(v)}
            diffs = [f"bar {d}" for d in oracle.same(expected, heights)]
            if not page.get_by_role("button", name="Not plotted: 1 of 9").is_visible():
                diffs.append("no 'Not plotted: 1 of 9' (Jordan's average is NaN)")
            saved = [p["name"] for p in g.api_post(srv, "plot/saved/list", {"variable": "SeasonAvg"})["plots"]]
            if saved != ["Shooting by player"]:
                diffs.append(f"saved plots {saved}, expected ['Shooting by player']")
            return diffs

        g.checkpoint(page, srv, "C4", c4)
        assert page.smoke_errors == [], page.smoke_errors

    # The server has stopped: read the database file itself.
    values = g.db_values(project, DB_FILE, KEYS, ["GameStats", "ShootingPct", "SeasonAvg"])
    stored_keys = sorted((r["player"], r["game"]) for r in values["GameStats"])
    assert stored_keys == sorted(oracle.shooting_pct()), "GameStats locations differ from the CSV rows"
    assert oracle.same(oracle.shooting_pct(), as_floats(values["ShootingPct"], lambda r: (r["player"], r["game"]))) == []
    assert oracle.same(oracle.season_average(), as_floats(values["SeasonAvg"], lambda r: r["player"])) == []

    snapshot = tmp_path_factory.mktemp("j1_snapshot") / "best_player"
    shutil.copytree(project, snapshot)
    SNAPSHOTS["J1"] = snapshot
    logger.info("[journey] J1 done in %.1fs; snapshot %s", time.monotonic() - t_start, snapshot)


# --- Cross-check: the same pipeline in code ----------------------------------

_CROSS_CHECK_SCRIPT = r"""
import json, math, sys
import pandas as pd
import scidb
from scidb import BaseVariable
sys.path.insert(0, ".")
from analysis import shooting_pct, season_average

class GameStats(BaseVariable): pass
class ShootingPct(BaseVariable): pass
class SeasonAvg(BaseVariable): pass

scidb.configure_database("code.duckdb", ["player", "game"])
scidb.for_each(pd.read_csv, inputs={"filepath_or_buffer": "game_stats.csv"}, outputs=[GameStats])
scidb.for_each(shooting_pct, inputs={"game_stats": GameStats}, outputs=[ShootingPct], player=[], game=[])
scidb.for_each(season_average, inputs={"shooting_pct": ShootingPct}, outputs=[SeasonAvg], player=[])
df = SeasonAvg.load(as_df=True)
out = {r["player"]: (None if math.isnan(float(r["data"])) else float(r["data"])) for r in df.to_dict("records")}
print("CROSSCHECK" + json.dumps(out))
"""


def test_cross_check_gui_against_code(tmp_path):
    """The same pipeline in plain code, on a fresh database, gives the GUI's
    SeasonAvg: checks the GUI and the oracle against each other."""
    if "J1" not in SNAPSHOTS:
        pytest.skip("needs J1's snapshot (run test_j1_build_from_nothing first)")
    shutil.copy(oracle.SEASON1_CSV, tmp_path / "game_stats.csv")
    shutil.copy(oracle.ANALYSIS_PY, tmp_path / "analysis.py")
    t0 = time.monotonic()
    out = subprocess.run([sys.executable, "-c", _CROSS_CHECK_SCRIPT], capture_output=True, text=True,
                         timeout=300, cwd=tmp_path)
    line = next((ln for ln in out.stdout.splitlines() if ln.startswith("CROSSCHECK")), None)
    assert line, f"the code pipeline failed:\n{out.stderr[-3000:]}"
    logger.info("[journey] cross-check pipeline ran in %.1fs", time.monotonic() - t0)
    import json

    nan = float("nan")
    code = {p: (nan if v is None else v) for p, v in json.loads(line[len("CROSSCHECK"):]).items()}
    gui = as_floats(g.db_values(SNAPSHOTS["J1"], DB_FILE, KEYS, ["SeasonAvg"])["SeasonAvg"], lambda r: r["player"])
    assert oracle.same(gui, code) == [], "code and GUI disagree"
    assert oracle.same(oracle.season_average(), code) == [], "code and oracle disagree"
