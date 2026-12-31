"""A custom ``plot_`` function, from the palette to a file, in a real browser.

The user writes a function that returns a figure. Nothing in it, and nothing
on its node, says where the figure goes. Then: drag it onto the canvas,
connect a variable, press ▶ Run, and the file is there; open the node in Plot
Studio and the same figure is shown, with the path Run saved it to
(.claude/plan-figure-path-not-an-argument.md).

Three functions, so data, axis and level all differ:

| function | data | x-axis | one figure per |
|---|---|---|---|
| ``plot_force_by_session`` | a number per trial, pooled | categorical (session) | subject |
| ``plot_knee_curve`` | an array per trial | numeric (% of the trial) | trial |
| ``plot_force_and_knee`` | two variables, pooled | numeric | the whole dataset |

Every file is compared pixel for pixel with the same function called here on
numbers worked out by hand, so the test fails when the function is given the
wrong rows, not only when no file is written. The second one also uses the
settings: the root folder (Paths), the figure's name and its file.

Opt-in like every e2e test (gui_e2e.py). Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_custom_plot_saves_itself_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import base64
import importlib.util
import io
import logging
import textwrap
from pathlib import Path

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import (  # noqa: E402,F401 (page is a fixture)
    STEP_TIMEOUT_MS, api_get, canvas_summary, click, connect, dismiss_graph_notice, fit_view, gui_server, handle,
    node, open_canvas, page, palette_tab, place_from_palette, run, screenshot, seed, server_log_lines,
)

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

log = logging.getLogger(__name__)

SUBJECTS, SESSIONS, TRIALS = ("S1", "S2"), ("post", "pre"), ("1", "2")

MODULE = textwrap.dedent(
    '''
    import matplotlib.pyplot as plt
    import numpy as np
    from scidb import BaseVariable


    class GripForce(BaseVariable):
        pass


    class KneeAngle(BaseVariable):
        pass


    def plot_force_by_session(trials):
        """Categorical x: the mean force of each session, over its trials."""
        sessions = sorted(trials["session"].astype(str).unique())
        value = [c for c in trials.columns if c not in ("subject", "session", "trial")][0]
        means = [trials.loc[trials["session"].astype(str) == s, value].astype(float).mean() for s in sessions]
        fig, ax = plt.subplots(figsize=(3, 2.5))
        ax.bar(sessions, means, color="tab:blue")
        ax.set_ylabel("Force (N)")
        return fig


    def plot_knee_curve(angle, subject, color="tab:red"):
        """Numeric x: one trial's curve."""
        y = np.ravel(np.asarray(angle, dtype=float))
        fig, ax = plt.subplots(figsize=(4, 2.5))
        ax.plot(np.linspace(0, 100, len(y)), y, color=color)
        ax.set_xlabel("% of trial")
        ax.set_title(f"subject {subject}")
        return fig


    def plot_force_and_knee(force, knee):
        """Numeric x, two variables, every trial in one figure."""
        def last(table):
            return [c for c in table.columns if c not in ("subject", "session", "trial")][0]

        x = force[last(force)].astype(float).to_numpy()
        y = np.array([np.max(a) for a in knee[last(knee)]])
        fig, ax = plt.subplots(figsize=(3, 3))
        ax.scatter(np.sort(x), np.sort(y), color="tab:green")
        return fig
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database
    from my_plots import GripForce, KneeAngle

    db = configure_database({db!r}, ["subject", "session", "trial"])
    for i, s in enumerate({subjects!r}):
        for j, e in enumerate({sessions!r}):
            for k, t in enumerate({trials!r}):
                GripForce.save(100.0 * (i + 1) + 10 * j + k, subject=s, session=e, trial=t)
                KneeAngle.save(np.arange(5.0) * (i + 1) + 10 * j + k, subject=s, session=e, trial=t)
    db.close()
    print("SEEDED")
    '''
)


def force(i: int, j: int, k: int) -> float:
    return 100.0 * (i + 1) + 10 * j + k


def knee(i: int, j: int, k: int) -> np.ndarray:
    return np.arange(5.0) * (i + 1) + 10 * j + k


@pytest.fixture
def server(tmp_path):
    (tmp_path / "my_plots.py").write_text(MODULE)
    (tmp_path / "scistack.toml").write_text('modules = ["my_plots.py"]\n')
    db = tmp_path / "study.duckdb"
    seed(tmp_path, SEED.format(project=str(tmp_path), db=str(db), subjects=SUBJECTS, sessions=SESSIONS, trials=TRIALS))
    with gui_server(tmp_path, [str(db)]) as srv:
        yield srv


@pytest.fixture
def mine(server):
    """The user's module, loaded here to draw what each file should show."""
    spec = importlib.util.spec_from_file_location("my_plots_expected", server["project"] / "my_plots.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    plt.close("all")


def _pixels(source) -> np.ndarray:
    return matplotlib.image.imread(source, format="png")


def _drawn(figure, dpi="figure") -> np.ndarray:
    buffer = io.BytesIO()
    figure.savefig(buffer, format="png", dpi=dpi)
    plt.close(figure)
    buffer.seek(0)
    return _pixels(buffer)


def _images(server, root: str = ".") -> list[str]:
    """Every figure file under the project (the tests' own screenshots are
    directly in it, so only sub-folders count)."""
    base = Path(server["project"])
    return sorted(
        p.relative_to(base).as_posix() for p in (base / root).rglob("*")
        if p.suffix in (".png", ".svg") and p.parent != base
    )


def _place(page, server, function: str, inputs: dict[str, str]) -> None:
    """Drag the variables and the function from the palette and wire them."""
    open_canvas(page, server, min_nodes=0)
    for at, variable in enumerate(dict.fromkeys(inputs.values())):
        place_from_palette(page, server, "variable", variable, 0.15, 0.2 + 0.35 * at)
    palette_tab(page, server, "function")
    page.locator("select").filter(has_text="Process (").first.select_option("plot")  # plot_ functions have their own list
    place_from_palette(page, server, "function", function, 0.6, 0.35)
    fit_view(page)
    screenshot(page, server, "placed")
    for argument, variable in inputs.items():
        connect(
            page, server,
            handle(node(page, "variable", variable), "source"),
            handle(node(page, "function", function), "target", f"in__{argument}"),
            f"{variable} -> {argument}",
        )


def _one_figure_per(page, server, function: str, keys: list[str]) -> None:
    """Tick exactly *keys* in the node's Schema Level section."""
    # By its corner: the middle of a node can be a button ("+ argument").
    node(page, "function", function).click(position={"x": 6, "y": 6})
    page.get_by_test_id("figure-output").wait_for(timeout=STEP_TIMEOUT_MS)
    section = page.locator("section").filter(has=page.get_by_text("Schema Level", exact=True))
    # The backend resolves the level; until then no box shows its real state.
    section.filter(has_text="subject").filter(has_not_text="resolving").wait_for(timeout=STEP_TIMEOUT_MS)
    for key in ("trial", "session", "subject"):  # innermost first
        box = section.locator("label").filter(has_text=key).locator("input")
        if box.is_checked() != (key in keys):
            with page.expect_response(_saves_the_node):
                box.click()
    expected = {key: key in keys for key in ("subject", "session", "trial")}
    ticked = {key: section.locator("label").filter(has_text=key).locator("input").is_checked() for key in expected}
    assert ticked == expected


def _as_table(page) -> None:
    """Run Options > As table: pooled rows arrive with their schema columns."""
    box = page.locator("label").filter(has_text="Keep schema columns in DataFrames").locator("input")
    with page.expect_response(_saves_the_node):
        box.click()
    assert box.is_checked()


def _saves_the_node(response) -> bool:
    return response.request.method in ("PUT", "POST") and "config" in response.url


def _run(page, server, function: str, figures: int) -> None:
    done = run(page, server, function)
    assert done["success"] is True and done["completed_combos"] == figures, (
        f"{done}\n{server_log_lines(server)}\n{canvas_summary(server)}"
    )
    # The figure's own record joins the canvas, which says so once.
    dismiss_graph_notice(page)


def _open_in_plot_studio(page, server, function: str) -> dict:
    """Right-click > Open in Plot Studio; returns the first figure's reply."""
    node(page, "function", function).click(button="right")
    screenshot(page, server, "menu")
    try:
        with page.expect_response(lambda r: "node-figure" in r.url, timeout=STEP_TIMEOUT_MS) as drawn:
            page.get_by_text("Open in Plot Studio").click()
    except Exception as exc:
        shot = screenshot(page, server, "viewer-not-opened")
        raise AssertionError(f"no figure was asked for ({type(exc).__name__}): {shot}\n{server_log_lines(server)}") from exc
    return _shown(page, server, drawn.value.json())


def _shown(page, server, reply: dict) -> dict:
    """The viewer shows this figure: an image that really loaded, and its path."""
    assert reply["ok"] is True, f"{reply['error']}\n{reply['traceback']}"
    viewer = page.get_by_test_id("node-figure")
    page.wait_for_function(
        """data => [...document.querySelectorAll('[data-testid="node-figure"] img')]
                     .some(i => i.src.endsWith(data) && i.complete && i.naturalWidth > 100)""",
        arg=reply["result"]["data"],
    )
    assert reply["figure"]["path"] in viewer.get_by_test_id("node-figure-path").inner_text()
    assert page.get_by_test_id("node-figure-error").count() == 0
    screenshot(page, server, f"viewer-{reply['figure_index']}")
    return reply


def _viewer_pixels(reply: dict) -> np.ndarray:
    return _pixels(io.BytesIO(base64.b64decode(reply["result"]["data"])))


def _set_plot_folder(page, server, name: str) -> None:
    """⋯ > Paths > Output folder: the root folder, once for the project."""
    page.get_by_text("⋯", exact=True).first.click()
    page.get_by_text("Paths…").click()
    folder = page.get_by_text("Output folder", exact=True).locator("xpath=..")
    assert "plots (the default)" in folder.inner_text()
    folder.get_by_role("button", name="Set").click()
    folder.locator("input").fill(name)
    with page.expect_response(lambda r: "output-folder" in r.url) as stored:
        folder.get_by_role("button", name="Save").click()
    assert stored.value.json()["ok"] is True, stored.value.text()
    folder.get_by_text(name).first.wait_for()
    screenshot(page, server, "paths")
    page.locator('button[title="Close"]').first.click()
    page.get_by_text("Output folder", exact=True).wait_for(state="detached")
    assert f'folder = "{name}"' in (server["project"] / "scistack.toml").read_text()


def test_a_categorical_plot_per_subject_needs_no_settings(page, server, mine):
    _place(page, server, "plot_force_by_session", {"trials": "GripForce"})
    _one_figure_per(page, server, "plot_force_by_session", ["subject"])
    _as_table(page)

    # The Output section: nothing to fill in, and it says where files go.
    section = page.get_by_test_id("figure-output")
    assert section.get_by_test_id("figure-output-name").input_value() == "force_by_session"
    assert section.get_by_test_id("figure-output-path").input_value() == ""
    assert "plots" in section.inner_text()
    screenshot(page, server, "output-section")

    assert _images(server) == []
    _run(page, server, "plot_force_by_session", figures=2)
    assert _images(server) == [f"plots/force_by_session/GripForce_{s}.png" for s in SUBJECTS]

    tables = [
        pd.DataFrame(
            [(s, e, t, force(i, j, k)) for j, e in enumerate(SESSIONS) for k, t in enumerate(TRIALS)],
            columns=["subject", "session", "trial", "GripForce"],
        )
        for i, s in enumerate(SUBJECTS)
    ]
    for s, table in zip(SUBJECTS, tables, strict=True):
        saved = _pixels(server["project"] / f"plots/force_by_session/GripForce_{s}.png")
        assert np.array_equal(saved, _drawn(mine.plot_force_by_session(table))), s

    # Plot Studio shows each of them, and the path it was saved to.
    first = _open_in_plot_studio(page, server, "plot_force_by_session")
    assert first["figure_labels"] == ["subject=S1", "subject=S2"]
    assert first["figure"]["path"] == "plots/force_by_session/GripForce_S1.png"
    dpi = first["result"]["dpi"]
    assert np.array_equal(_viewer_pixels(first), _drawn(mine.plot_force_by_session(tables[0]), dpi))
    with page.expect_response(lambda r: "node-figure" in r.url) as drawn:
        page.get_by_role("button", name="Next figure").click()
    second = _shown(page, server, drawn.value.json())
    assert second["figure"]["path"] == "plots/force_by_session/GripForce_S2.png"
    assert np.array_equal(_viewer_pixels(second), _drawn(mine.plot_force_by_session(tables[1]), dpi))
    assert page.smoke_errors == []


def test_a_numeric_plot_per_trial_uses_the_folder_name_and_file_settings(page, server, mine):
    _place(page, server, "plot_knee_curve", {"angle": "KneeAngle"})

    _set_plot_folder(page, server, "results/figures")
    _one_figure_per(page, server, "plot_knee_curve", ["subject", "session", "trial"])
    for field, text in (("figure-output-name", "knee"), ("figure-output-path", "curves/{subject}/{auto}.png")):
        box = page.get_by_test_id(field)
        box.fill(text)
        with page.expect_response(_saves_the_node):
            box.press("Enter")

    _run(page, server, "plot_knee_curve", figures=8)
    expected = {
        f"results/figures/curves/{s}/KneeAngle_{s}_{e}_{t}.png": (s, knee(i, j, k))
        for i, s in enumerate(SUBJECTS) for j, e in enumerate(SESSIONS) for k, t in enumerate(TRIALS)
    }
    assert _images(server) == sorted(expected)
    for name, (s, y) in expected.items():
        assert np.array_equal(_pixels(server["project"] / name), _drawn(mine.plot_knee_curve(y, s))), name

    reply = _open_in_plot_studio(page, server, "plot_knee_curve")
    assert len(reply["figure_labels"]) == 8
    shown = Path(reply["figure"]["path"])
    assert shown == server["project"] / "results/figures/curves/S1/KneeAngle_S1_post_1.png"
    assert np.array_equal(
        _viewer_pixels(reply), _drawn(mine.plot_knee_curve(knee(0, 0, 0), "S1"), reply["result"]["dpi"])
    )
    assert page.smoke_errors == []


def test_two_variables_over_the_whole_dataset_make_one_file(page, server, mine):
    _place(page, server, "plot_force_and_knee", {"force": "GripForce", "knee": "KneeAngle"})
    _one_figure_per(page, server, "plot_force_and_knee", [])
    _as_table(page)
    _run(page, server, "plot_force_and_knee", figures=1)
    assert _images(server) == ["plots/force_and_knee/GripForce_KneeAngle.png"]

    at = [(i, j, k) for i in range(2) for j in range(2) for k in range(2)]
    figure = mine.plot_force_and_knee(
        pd.DataFrame({"f": [force(*a) for a in at]}), pd.DataFrame({"k": [knee(*a) for a in at]})
    )
    assert np.array_equal(_pixels(server["project"] / "plots/force_and_knee/GripForce_KneeAngle.png"), _drawn(figure))
    reply = _open_in_plot_studio(page, server, "plot_force_and_knee")
    assert reply["figure"]["path"] == "plots/force_and_knee/GripForce_KneeAngle.png"

    # A second Run is up to date; the node says so and nothing new is written.
    page.get_by_role("button", name="Close", exact=True).first.click()
    before = (server["project"] / "plots/force_and_knee/GripForce_KneeAngle.png").stat().st_mtime_ns
    assert run(page, server, "plot_force_and_knee")["success"] is True
    assert (server["project"] / "plots/force_and_knee/GripForce_KneeAngle.png").stat().st_mtime_ns == before
    page.locator(
        '[data-testid="node-function"][data-label="plot_force_and_knee"][data-run-state="green"]'
    ).first.wait_for(timeout=STEP_TIMEOUT_MS)
    # The path is a setting of the node, not an argument of the function.
    node_data = next(n["data"] for n in api_get(server, "pipeline")["nodes"]
                     if n["data"].get("label") == "plot_force_and_knee")
    assert "figure_path" not in (node_data.get("input_ports") or [])

    # A new plot folder: the next Run saves the figure there as well.
    _set_plot_folder(page, server, "results")
    _run(page, server, "plot_force_and_knee", figures=1)
    moved = server["project"] / "results/force_and_knee/GripForce_KneeAngle.png"
    assert np.array_equal(_pixels(moved), _pixels(server["project"] / "plots/force_and_knee/GripForce_KneeAngle.png"))
    assert page.smoke_errors == []
