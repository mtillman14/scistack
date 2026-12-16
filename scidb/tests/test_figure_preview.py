"""``scidb.preview_figure``: one figure of a ``plot_`` step, drawn by the run's
own code and handed back instead of saved (Plot Studio's view of a canvas
``plot_`` node, .claude/plan-custom-plot-fidelity.md stage 3)."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pytest  # noqa: E402

from scidb import BaseVariable, EachOf, PathOutput, configure_database, for_each, preview_figure  # noqa: E402
from scidb.run.pipeline import Pipeline  # noqa: E402
from scidb.store.database import _local  # noqa: E402

CALLS: list[dict] = []


class PreviewStep(BaseVariable):
    schema_version = 1


class PreviewStride(BaseVariable):
    schema_version = 1


def plot_preview(y, filename, gain: float = 1.0, context=None):
    CALLS.append({"y": np.asarray(y).tolist(), "filename": filename, "gain": gain, "context": context})
    fig, ax = plt.subplots(figsize=(3, 2))
    ax.plot(np.asarray(y) * gain)
    return fig


def plot_saves_itself(y, filename):
    fig, ax = plt.subplots(figsize=(3, 2))
    fig.savefig(filename)
    plt.close(fig)
    return filename


def plot_raises(y, filename):
    raise ValueError("bad axis")


def plot_interactive(y, filename):
    import plotly.graph_objects as go

    return go.Figure(go.Scatter(y=np.asarray(y)))


@pytest.fixture
def db(tmp_path):
    from scifor.project.root import set_project_root

    set_project_root(tmp_path)
    (tmp_path / "scistack.toml").write_text("modules = []\n")
    CALLS.clear()
    database = configure_database(tmp_path / "t.duckdb", ["subject"])
    for subject, value in (("S1", 1.0), ("S2", 2.0)):
        PreviewStep.save(np.array([value, value]), subject=subject)
        PreviewStride.save(np.array([value * 10, value * 10]), subject=subject)
    yield database
    database.close()
    if hasattr(_local, "database"):
        delattr(_local, "database")
    set_project_root(None)


def _steps(db, fn, inputs, **options):
    pipe = Pipeline("one node", db=db)
    for_each(fn, inputs, [], pipeline=pipe, db=db, subject=[], **options)
    return pipe.steps


def _size(figure):
    if isinstance(figure, Path):
        return figure.name, figure.stat().st_size > 0
    size = tuple(figure.get_size_inches())
    plt.close(figure)
    return size


def test_every_figure_is_listed_and_only_the_chosen_one_is_drawn(db, tmp_path):
    inputs = {"y": EachOf(PreviewStep, PreviewStride), "gain": EachOf(1.0, 3.0),
              "filename": PathOutput(str(tmp_path / "out" / "{subject}.png"), name="p")}
    preview = preview_figure(_steps(db, plot_preview, inputs), show=_size, index=6)
    assert preview.labels == [
        f"subject={s}, y={v}, gain={g}"
        for v in ("PreviewStep", "PreviewStride") for g in ("1", "3") for s in ("S1", "S2")
    ]
    [call] = CALLS
    assert (call["y"], call["gain"]) == ([10.0, 10.0], 3.0)
    assert preview.result == pytest.approx((3, 2))
    # It is told the real file, and lent a scratch one.
    assert call["context"].path == preview.figures[6]["path"]
    assert Path(call["context"].path).name == "S1_PreviewStride_3.png"
    assert (call["context"].purpose, call["context"].inputs["y"]) == ("preview", "PreviewStride")
    assert not str(call["filename"]).startswith(str(tmp_path / "out"))


def test_the_preview_gives_the_function_what_a_run_gives_it(db, tmp_path):
    inputs = {"y": PreviewStep, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="p")}
    preview_figure(_steps(db, plot_preview, inputs), show=_size, index=1)
    for_each(plot_preview, inputs, [], subject=["S2"])
    previewed, ran = CALLS
    assert previewed["y"] == ran["y"] and previewed["gain"] == ran["gain"]
    assert previewed["context"].path == ran["context"].path == ran["filename"]


def _rows(db):
    tables = [r[0] for r in db._duck.fetchall("SELECT table_name FROM information_schema.tables ORDER BY 1")]
    return {t: db._duck.fetchall(f'SELECT count(*) FROM "{t}"')[0][0] for t in tables}


def test_a_preview_records_and_writes_nothing(db, tmp_path):
    from scistacklog import Log

    journal = tmp_path / "scistack.log"
    Log.set_path(tmp_path / "debug.log", journal_path=journal)
    before = _rows(db)
    files = set(tmp_path.rglob("*.png"))
    for fn in (plot_preview, plot_saves_itself):
        preview_figure(
            _steps(db, fn, {"y": PreviewStep, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="p")}),
            show=_size,
        )
    assert _rows(db) == before
    assert set(tmp_path.rglob("*.png")) == files
    assert not journal.exists() or "plot_" not in journal.read_text()


def test_a_function_that_saves_its_own_file_is_shown_from_that_file(db, tmp_path):
    steps = _steps(db, plot_saves_itself, {"y": PreviewStep, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="p")})
    assert preview_figure(steps, show=_size).result == ("S1.png", True)


def test_the_functions_own_exception_is_raised(db, tmp_path):
    steps = _steps(db, plot_raises, {"y": PreviewStep, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="p")})
    with pytest.raises(ValueError, match="bad axis") as caught:
        preview_figure(steps, show=_size)
    assert caught.traceback[-1].name == "plot_raises"


def test_an_index_past_the_end_draws_the_last_figure(db, tmp_path):
    steps = _steps(db, plot_preview, {"y": PreviewStep, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="p")})
    preview = preview_figure(steps, show=_size, index=9)
    assert preview.index == 1 and CALLS[-1]["y"] == [2.0, 2.0]


def test_upstream_settings_name_the_figures(db, tmp_path):
    for_each(scale_for_preview, {"y": PreviewStep, "low_hz": EachOf(5, 20)}, [PreviewStride], subject=["S1"])
    steps = _steps(db, plot_preview, {
        "y": PreviewStride, "filename": PathOutput(str(tmp_path / "{subject}_{low_hz}.png"), name="p")})
    preview = preview_figure(steps, show=_size)
    s1 = [(label, f["location"]) for label, f in zip(preview.labels, preview.figures) if "20" in label or "=5" in label]
    assert len(s1) == 2 and s1[0][0] != s1[1][0]
    assert all(location == {"subject": "S1"} for _label, location in s1)


def scale_for_preview(y, low_hz):
    return np.asarray(y) * low_hz


def test_a_node_with_no_output_path_yet_can_still_be_looked_at(db):
    preview = preview_figure(_steps(db, plot_preview, {"y": PreviewStep}), show=_size)
    assert len(preview.figures) == 2 and preview.result == pytest.approx((3, 2))


def test_a_plotly_figure_is_shown_and_saved(db, tmp_path):
    pytest.importorskip("plotly")
    inputs = {"y": PreviewStep, "filename": PathOutput(str(tmp_path / "web" / "{subject}.html"), name="p")}
    preview = preview_figure(_steps(db, plot_interactive, inputs), show=lambda fig: len(fig.data))
    assert preview.result == 1
    for_each(plot_interactive, inputs, [], subject=["S1"])
    assert (tmp_path / "web" / "S1.html").exists()
