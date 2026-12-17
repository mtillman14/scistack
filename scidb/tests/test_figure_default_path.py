"""A ``plot_`` function returns its figure; scidb names the file and saves it.

Plan: .claude/plan-figure-path-not-an-argument.md. Concept:
docs/claude/plotting-leaf-nodes.md. Owners: ``figure_identity
.with_figure_path`` (which path a step has), ``foreach_prepare
.settle_figure_template`` (what ``{auto}`` says), ``scifor.project.outputs
.under_plot_folder`` (the ``plots`` default), and the database's
``scidb_record_variant()`` (which figures are current).
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest
from scifor.project import outputs, schema_order
from scifor.project.root import set_project_root

from scidb import (
    BaseVariable,
    ColName,
    EachOf,
    PathOutput,
    configure_database,
    for_each,
    load_figure,
    plot_function_template,
    preview_figure,
)
from scidb.model.exceptions import NotFoundError, UnfilledPlotArgumentError
from scidb.model.figure_identity import FIGURE_PATH_PARAM
from scidb.run.foreach_config import ForEachConfig
from scidb.run.pipeline import Pipeline
from scidb.store.database import _local


class VarA(BaseVariable):
    schema_version = 1


class VarB(BaseVariable):
    schema_version = 1


class Wide(BaseVariable):
    schema_version = 1


class Filtered(BaseVariable):
    schema_version = 1


SEEN: list[dict] = []


def _numbers(y) -> np.ndarray:
    """One call's numbers, whether it gets one array or a pooled table of them."""
    if isinstance(y, pd.DataFrame) or (isinstance(y, np.ndarray) and y.dtype == object):
        parts = [_numbers(cell) for cell in np.asarray(y, dtype=object).ravel() if not isinstance(cell, str)]
        return np.concatenate(parts)
    return np.ravel(np.asarray(y, dtype=float))


def _figure(y):
    fig, ax = plt.subplots(figsize=(2, 1.5))
    ax.plot(_numbers(y))
    return fig


def plot_thing(y, color="k", groups=None):
    SEEN.append({"y": _numbers(y).tolist(), "color": color})
    return _figure(y)


def plot_takes_path(y, filename):
    SEEN.append({"filename": filename})
    return _figure(y)


def plot_takes_anything(y, **kwargs):
    SEEN.append(kwargs)
    return _figure(y)


def plot_one_column(y, column):
    return _figure(y)


def scale(x, factor):
    return np.asarray(x) * factor


@pytest.fixture
def db(tmp_path, monkeypatch):
    (tmp_path / "scistack.toml").write_text("modules = []\n")
    monkeypatch.chdir(tmp_path)
    set_project_root(tmp_path)
    outputs.clear_cache()
    schema_order.clear_cache()
    SEEN.clear()
    database = configure_database(tmp_path / "t.duckdb", ["subject", "session"])
    for i, subject in enumerate(("S1", "S2")):
        for j, session in enumerate(("pre", "post")):
            at = {"subject": subject, "session": session}
            VarA.save(np.arange(3.0) + i + 10 * j, **at)
            VarB.save(np.arange(3.0) * 100 + i, **at)
            Wide.save(pd.DataFrame({"left": [1.0, 2.0], "right": [3.0, 4.0]}), **at)
    yield database
    database.close()
    if hasattr(_local, "database"):
        delattr(_local, "database")
    set_project_root(None)
    outputs.clear_cache()
    schema_order.clear_cache()


def _files(root: Path) -> list[str]:
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*.png"))


# --- no path stated -----------------------------------------------------------


def test_returning_the_figure_is_enough(db, tmp_path):
    for_each(plot_thing, {"y": VarA}, subject=[], session=[])
    assert _files(tmp_path) == [
        f"plots/thing/VarA_{s}_{e}.png" for s in ("S1", "S2") for e in ("post", "pre")
    ]
    assert len(SEEN) == 4
    figure = load_figure("thing", subject="S1", session="pre")
    assert Path(figure.data) == Path("plots/thing/VarA_S1_pre.png")
    assert figure.figure_inputs == {"y": "VarA"}


@pytest.mark.parametrize(
    "keys, files",
    [
        ({"subject": []}, ["plots/thing/VarA_S1.png", "plots/thing/VarA_S2.png"]),
        ({"session": []}, ["plots/thing/VarA_post.png", "plots/thing/VarA_pre.png"]),
        ({}, ["plots/thing/VarA.png"]),
    ],
)
def test_the_file_is_named_by_the_keys_the_step_iterates(db, tmp_path, keys, files):
    for_each(plot_thing, {"y": VarA}, **keys)
    assert _files(tmp_path) == files


def test_a_second_run_is_up_to_date_and_writes_the_same_file(db, tmp_path):
    for_each(plot_thing, {"y": VarA}, subject=[])
    for_each(plot_thing, {"y": VarA}, subject=[], skip_computed=True)
    assert len(SEEN) == 2
    for_each(plot_thing, {"y": VarA}, subject=[], skip_computed=False)
    assert len(SEEN) == 4 and len(_files(tmp_path)) == 2


# The path is not part of which figure it is, so the skip check alone said "up
# to date" and Run wrote nothing at the new place (2026-12-16).


def test_a_new_file_setting_is_written_by_the_next_run(db, tmp_path):
    def run(template):
        path = PathOutput(template, name="thing")
        for_each(plot_thing, {"y": VarA, FIGURE_PATH_PARAM: path}, subject=[], skip_computed=True)

    run("a/{subject}.png")
    run("b/{subject}.png")
    assert len(SEEN) == 4
    assert _files(tmp_path) == ["plots/a/S1.png", "plots/a/S2.png", "plots/b/S1.png", "plots/b/S2.png"]
    # Still one figure, now recorded at its new place.
    assert Path(load_figure("thing", subject="S1").data) == Path("plots/b/S1.png")
    run("b/{subject}.png")
    assert len(SEEN) == 4


def test_a_new_plot_folder_is_filled_by_the_next_run(db, tmp_path):
    for_each(plot_thing, {"y": VarA}, subject=[], skip_computed=True)
    (tmp_path / "scistack.toml").write_text('modules = []\n[outputs]\nfolder = "results"\n')
    outputs.clear_cache()
    schema_order.clear_cache()
    for _ in range(2):
        for_each(plot_thing, {"y": VarA}, subject=[], skip_computed=True)
    assert len(SEEN) == 4
    assert [f for f in _files(tmp_path) if f.startswith("results")] == [
        "results/thing/VarA_S1.png", "results/thing/VarA_S2.png"
    ]


def test_only_a_deleted_file_is_drawn_again(db, tmp_path):
    for_each(plot_thing, {"y": VarA}, subject=[], skip_computed=True)
    (tmp_path / "plots/thing/VarA_S2.png").unlink()
    for_each(plot_thing, {"y": VarA}, subject=[], skip_computed=True)
    assert len(SEEN) == 3 and len(_files(tmp_path)) == 2


def test_a_figure_per_column_is_up_to_date_too(db, tmp_path):
    def run():
        for_each(plot_one_column, {"y": Wide.for_columns(["left", "right"]), "column": ColName()},
                 subject=["S1"], session=["pre"], skip_computed=True)

    run()
    before = {f: (tmp_path / f).stat().st_mtime_ns for f in _files(tmp_path)}
    run()
    assert len(before) == 2
    assert {f: (tmp_path / f).stat().st_mtime_ns for f in _files(tmp_path)} == before


def test_a_draft_is_saved_to_the_file_but_not_recorded(db, tmp_path):
    for_each(plot_thing, {"y": VarA}, subject=[], save=False)
    assert len(_files(tmp_path)) == 2
    with pytest.raises(NotFoundError):
        load_figure("thing", subject="S1")


def test_the_preview_shows_the_path_the_run_writes(db, tmp_path):
    pipe = Pipeline("one", db=db)
    for_each(plot_thing, {"y": VarA}, pipeline=pipe, db=db, subject=[])
    shown = preview_figure(pipe.steps, show=lambda fig: plt.close(fig) or True)
    assert shown.result is True and _files(tmp_path) == []
    pipe.run_all()
    assert sorted(f["path"] for f in shown.figures) == _files(tmp_path)


def test_the_pipeline_knows_the_figure_before_it_runs(db):
    pipe = Pipeline("one", db=db)
    for_each(plot_thing, {"y": VarA}, pipeline=pipe, db=db, subject=[])
    assert [c.__name__ for c in pipe.steps[0].output_classes()] == ["Figure_thing"]


# --- a path under a name the function does not take -----------------------------


def test_an_undeclared_path_is_only_used_to_save(db, tmp_path):
    for_each(plot_thing, {"y": VarA, "anything": PathOutput("mine/{subject}.png", name="m")}, subject=[])
    assert _files(tmp_path) == ["plots/mine/S1.png", "plots/mine/S2.png"]
    # Its spelling is not identity: another one is the same, up-to-date step.
    for_each(plot_thing, {"y": VarA, "other": PathOutput("mine/{subject}.png", name="m")}, subject=[])
    assert len(SEEN) == 2


def test_a_declared_path_is_passed_and_keeps_its_call_id(db, tmp_path):
    from scidb.model.figure_identity import with_figure_path

    inputs = {"y": VarA, "filename": PathOutput("{subject}.png", name="p")}
    assert with_figure_path(plot_takes_path, inputs) is inputs
    for_each(plot_takes_path, inputs, subject=[])
    assert [Path(s["filename"]).as_posix() for s in SEEN] == ["plots/S1.png", "plots/S2.png"]
    settled = {"y": VarA, "filename": PathOutput("plots/elsewhere.png", name="p")}
    assert ForEachConfig(plot_takes_path, inputs).to_call_id() == ForEachConfig(plot_takes_path, settled).to_call_id()


def test_a_kwargs_function_gets_a_stated_path_but_not_the_default(db):
    for_each(plot_takes_anything, {"y": VarA}, schema_keys=["subject"])
    assert not any(FIGURE_PATH_PARAM in s for s in SEEN)
    SEEN.clear()
    for_each(plot_takes_anything, {"y": VarA, "out": PathOutput("{subject}.png", name="o")}, subject=[])
    assert all("out" in s for s in SEEN)


def test_a_forgotten_argument_is_named_and_never_given_a_path(db, tmp_path):
    with pytest.raises(UnfilledPlotArgumentError, match="'filename' of plotting function 'plot_takes_path'") as err:
        for_each(plot_takes_path, {"y": VarA}, subject=[])
    assert SEEN == [] and _files(tmp_path) == []
    from scifor.failures import run_failure

    assert run_failure(err.value, fn_name="plot_takes_path").blame == "setup"


# --- two calls never share a file -----------------------------------------------


def test_variables_and_constants_each_get_their_own_file_and_record(db, tmp_path):
    """Both rows of the plan's table: a second variable used to replace the
    first one's record, and a second constant the first one's file."""
    for inputs in (
        {"y": VarA, "color": "r"}, {"y": VarA, "color": "b"},
        {"y": VarB, "color": "r"}, {"y": VarB, "color": "b"},
    ):
        for_each(plot_thing, inputs, subject=["S1"])
    assert _files(tmp_path) == [
        f"plots/thing/{v}_color-{c}_S1.png" for v in ("VarA", "VarB") for c in ("b", "r")
    ]
    everything = load_figure("thing", subject="S1")
    assert sorted(f.data for f in everything) == _files(tmp_path)
    [a, b] = load_figure("thing", y=VarB, subject="S1")
    assert a.figure_inputs == b.figure_inputs == {"y": "VarB"}
    one = load_figure("thing", y=VarB, color="r", subject="S1")
    assert one.data == "plots/thing/VarB_color-r_S1.png"
    with pytest.raises(NotFoundError):
        load_figure("thing", y=Wide, subject="S1")


def test_the_database_says_which_figures_are_current(db):
    for variable in (VarA, VarB, VarA):
        for_each(plot_thing, {"y": variable}, subject=["S1"], skip_computed=False)
    rows = db._duck.fetchall(
        "SELECT figure_inputs, is_current FROM scidb_current_record(types := ['Figure_thing'])"
    )
    assert sorted(i[0] for i, current in rows if current) == ["y=VarA", "y=VarB"]


def test_a_swapped_input_still_replaces_a_variables_record(db):
    """The figure rule is for figures only."""
    for variable in (VarA, VarB):
        for_each(scale, {"x": variable, "factor": 2}, [Filtered], subject=["S1"], session=["pre"])
    loaded = Filtered.load(subject="S1", session="pre")
    assert not isinstance(loaded, list) and np.asarray(loaded.data)[1] == 200.0
    assert db._duck.fetchall(
        "SELECT count(*) FROM scidb_record_variant(types := ['Filtered']) WHERE figure_inputs IS NOT NULL"
    ) == [(0,)]


def test_constants_that_would_spell_the_same_file_do_not(db, tmp_path):
    long = "x" * 90
    values = ["a/b", "a-b", "a:b", long + "1", long + "2", [1, 2], [1, 3]]
    for value in values:
        for_each(plot_thing, {"y": VarA, "groups": value}, subject=["S1"])
    files = _files(tmp_path / "plots" / "thing")
    assert len(files) == len(values), files
    assert "VarA_groups-a-b_S1.png" in files
    assert all(len(f) < 140 and not set(f) & set('<>:"\\|?*{} ') for f in files), files


def test_each_alternative_and_column_selection_has_its_own_file(db, tmp_path):
    for_each(plot_thing, {"y": EachOf(VarA, Wide["left"], Wide["right"]), "color": EachOf("r", "b")}, subject=["S1"])
    assert _files(tmp_path / "plots" / "thing") == sorted(
        f"{v}_color-{c}_S1.png" for v in ("VarA", "Wide-left", "Wide-right") for c in ("r", "b")
    )


def test_each_column_of_an_iterated_table_has_its_own_file(db, tmp_path):
    for_each(plot_one_column, {"y": Wide.for_columns(["left", "right"]), "column": ColName()}, subject=["S1"])
    files = _files(tmp_path / "plots" / "one_column")
    assert files == ["Wide_left_S1.png", "Wide_right_S1.png"]


# --- upstream variants ------------------------------------------------------------


def test_the_variant_joins_the_name_only_when_a_file_would_be_shared(db, tmp_path):
    for_each(scale, {"x": VarA, "factor": 2}, [Filtered], subject=[], session=[])
    for_each(plot_thing, {"y": Filtered}, subject=[], session=[])
    plain = _files(tmp_path)
    assert "plots/thing/Filtered_S1_pre.png" in plain and len(plain) == 4
    for_each(scale, {"x": VarA, "factor": 3}, [Filtered], subject=[], session=[])
    for_each(plot_thing, {"y": Filtered}, subject=[], session=[], skip_computed=False)
    named = sorted(set(_files(tmp_path)) - set(plain))
    assert len(named) == 8 and all(f.count("_") == 3 for f in named), named


def test_the_same_at_a_coarser_level(db, tmp_path):
    for factor in (2, 3):
        for_each(scale, {"x": VarA, "factor": factor}, [Filtered], subject=[], session=[])
    for_each(plot_thing, {"y": Filtered}, subject=["S1"])
    assert len(_files(tmp_path)) == 2


def test_a_stated_template_still_refuses_to_overwrite(db):
    for factor in (2, 3):
        for_each(scale, {"x": VarA, "factor": factor}, [Filtered], subject=[], session=[])
    with pytest.raises(ValueError, match="SAME path"):
        for_each(plot_thing, {"y": Filtered, "p": PathOutput("{subject}.png", name="t")}, subject=["S1"])


def test_auto_works_in_a_stated_template(db, tmp_path):
    for_each(plot_thing, {"y": EachOf(VarA, VarB), "p": PathOutput("deck/{name}-{auto}.png", name="t")}, subject=["S1"])
    assert _files(tmp_path) == ["plots/deck/t-VarA_S1.png", "plots/deck/t-VarB_S1.png"]


# --- the root folder ---------------------------------------------------------------


def test_the_log_says_which_folder_on_disk(db, tmp_path, caplog):
    """The stored path is relative; the log names the folder to open."""
    with caplog.at_level("INFO", logger="scidb"):
        for_each(plot_thing, {"y": VarA}, subject=["S1"])
    folder = str(tmp_path / "plots" / "thing")
    assert f"in the folder {folder}" in caplog.text
    assert f"created output folder {folder}" in caplog.text


def test_the_project_folder_replaces_plots(db, tmp_path):
    (tmp_path / "scistack.toml").write_text('modules = []\n[outputs]\nfolder = "results/figs"\n')
    outputs.clear_cache()
    for_each(plot_thing, {"y": VarA}, subject=["S1"])
    assert _files(tmp_path) == ["results/figs/thing/VarA_S1.png"]


def test_plots_is_not_nested_and_an_absolute_path_is_not_moved(db, tmp_path):
    for_each(plot_thing, {"y": VarA, "p": PathOutput("plots/a_{subject}.png", name="a")}, subject=["S1"])
    for_each(plot_thing, {"y": VarA, "p": PathOutput(str(tmp_path / "abs" / "{subject}.png"), name="b")}, subject=["S1"])
    assert _files(tmp_path) == ["abs/S1.png", "plots/a_S1.png"]


def test_other_functions_output_paths_do_not_move(db, tmp_path):
    """A data file may be read back by a later PathInput."""
    paths = []

    def export(y, filename):
        paths.append(Path(filename).as_posix())
        return 1.0

    for_each(export, {"y": VarA, "filename": PathOutput("{subject}.csv", name="e")}, [Filtered], subject=["S1"])
    assert paths == ["S1.csv"]


def test_the_starting_point_runs_as_it_is_written(db, tmp_path):
    scope: dict = {}
    exec(plot_function_template("plot_fresh"), scope)
    for_each(scope["plot_fresh"], {"y": VarA}, subject=["S1"], session=["pre"])
    assert _files(tmp_path) == ["plots/fresh/VarA_S1_pre.png"]
