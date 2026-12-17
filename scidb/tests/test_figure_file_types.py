"""One figure, several files: ``PathOutput(..., formats=["png", "svg", "eps"])``.

Plan: .claude/plan-pipeline-run-and-plot-outputs.md (stage 6). Owners:
``scifor.PathOutput.files`` (which files a path has), ``figure_identity
.artifact_files`` (which files a recorded figure has), ``foreach_prepare
._figure_file_missing`` (when a missing one is drawn again).
"""

from __future__ import annotations

import logging
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pytest
from scifor.project import outputs, schema_order
from scifor.project.root import set_project_root

from scidb import BaseVariable, PathOutput, configure_database, for_each, load_figure
from scidb.artifact_stamp import read_artifact_stamp
from scidb.model.figure_identity import DEFAULT_FIGURE_TEMPLATE
from scidb.provenance.intent import (
    normalize_pathoutput_formats,
    normalize_pathoutput_names,
    pathoutput_statement,
)
from scidb.store.database import _local


class SignalFT(BaseVariable):
    schema_version = 1


DRAWN: list[int] = []


def plot_types(y):
    DRAWN.append(1)
    fig, ax = plt.subplots(figsize=(2, 1.5))
    ax.plot(np.ravel(y))
    return fig


def plot_saves_itself(y, filename):
    Path(filename).parent.mkdir(parents=True, exist_ok=True)
    fig, _ax = plt.subplots()
    fig.savefig(filename)
    plt.close(fig)
    return filename


@pytest.fixture
def db(tmp_path, monkeypatch):
    (tmp_path / "scistack.toml").write_text("modules = []\n")
    monkeypatch.chdir(tmp_path)
    set_project_root(tmp_path)
    outputs.clear_cache()
    schema_order.clear_cache()
    DRAWN.clear()
    database = configure_database(tmp_path / "t.duckdb", ["subject"])
    for i, subject in enumerate(("S1", "S2")):
        SignalFT.save(np.arange(3.0) + i, subject=subject)
    yield database
    database.close()
    if hasattr(_local, "database"):
        delattr(_local, "database")
    set_project_root(None)
    outputs.clear_cache()
    schema_order.clear_cache()


def _files(root: Path) -> list[str]:
    return sorted(p.name for p in (root / "plots").rglob("*.*"))


def _run(*formats, fn=plot_types, template=DEFAULT_FIGURE_TEMPLATE, param="figure_path", **kw):
    output = PathOutput(template, name="types", formats=formats)
    return for_each(fn, {"y": SignalFT, param: output}, subject=[], **kw)


# --- the path -------------------------------------------------------------------


def test_the_types_replace_the_extension_and_png_comes_first():
    po = PathOutput("a/{subject}.pdf", name="x", formats=["EPS", ".svg", "png", "svg"])
    assert po.formats == ("png", "eps", "svg")
    path = po.resolve({"subject": "S1"})
    assert po.files(path) == ["a/S1.png", "a/S1.eps", "a/S1.svg"]
    assert po.with_template("b.png").formats == po.formats
    assert eval(repr(po)).formats == po.formats  # noqa: S307 - an exported script runs this


def test_a_value_with_a_dot_in_it_is_not_an_extension():
    po = PathOutput("cut_{hz}", name="x", formats=["svg"])
    assert po.resolve({"hz": 0.5}) == "cut_0.5.svg"
    assert PathOutput("cut_0.5", name="x", formats=["svg"]).resolve({}) == "cut_0.5.svg"


def test_no_types_leaves_the_path_alone():
    po = PathOutput("a.pdf", name="x")
    assert po.files(po.resolve({})) == ["a.pdf"]
    assert "formats" not in repr(po)


def test_a_bad_type_is_refused():
    with pytest.raises(ValueError, match="file types such as"):
        PathOutput("a.png", name="x", formats=["p/ng"])


# --- a run ----------------------------------------------------------------------


def test_one_run_saves_every_type_and_stamps_each(db, tmp_path):
    _run("png", "svg", "eps")
    names = [f"SignalFT_{s}.{e}" for s in ("S1", "S2") for e in ("eps", "png", "svg")]
    assert _files(tmp_path) == names
    assert len(DRAWN) == 2  # drawn once per figure, not once per file

    record = load_figure("types", subject="S1")
    assert record.data.endswith("SignalFT_S1.png")
    for ext in ("png", "svg", "eps"):
        stamp = read_artifact_stamp(tmp_path / "plots" / "types" / f"SignalFT_S1.{ext}")
        assert stamp["record_id"] == record.record_id, ext
    (entry, *_rest) = db.inspect.report(fn="plot_types").figures
    assert sorted(Path(f).suffix for f in entry.other_files) == [".eps", ".svg"]


def test_adding_a_type_draws_again_and_the_same_types_do_not(db, tmp_path):
    _run("png")
    first = load_figure("types", subject="S1").record_id
    _run("png")
    assert len(DRAWN) == 2
    _run("png", "svg")
    assert len(DRAWN) == 4
    _run("png", "svg")
    assert len(DRAWN) == 4
    # Which files there are is not which figure this is.
    assert load_figure("types", subject="S1").record_id == first
    # One type fewer is up to date, and leaves the old files.
    _run("svg")
    assert len(DRAWN) == 4
    assert len(_files(tmp_path)) == 4


def test_a_deleted_file_is_drawn_again(db, tmp_path):
    _run("png", "svg")
    (tmp_path / "plots/types/SignalFT_S2.svg").unlink()
    _run("png", "svg")
    assert len(DRAWN) == 3
    assert (tmp_path / "plots/types/SignalFT_S2.svg").exists()


def test_a_draft_saves_every_type(db, tmp_path):
    _run("png", "svg", save=False)
    assert len(_files(tmp_path)) == 4
    assert read_artifact_stamp(tmp_path / "plots/types/SignalFT_S1.svg")["draft"] is True


def test_a_function_that_saves_its_own_file_takes_one_type(db, tmp_path, caplog):
    _run("svg", fn=plot_saves_itself, param="filename", template="own_{subject}.png")
    assert _files(tmp_path) == ["own_S1.svg", "own_S2.svg"]
    with caplog.at_level(logging.INFO):
        _run("png", "eps", fn=plot_saves_itself, param="filename", template="two_{subject}.png")
    assert "saves its own file, so SciStack cannot save it as png, eps" in caplog.text
    assert not list(tmp_path.rglob("*.eps"))


# --- the stored setting ---------------------------------------------------------


def test_the_statement_carries_the_types_beside_the_name():
    assert pathoutput_statement("a.png", None) == "a.png"
    stated = {"p": pathoutput_statement("a.png", "n", ["svg", "png"])}
    assert stated == {"p": {"template": "a.png", "name": "n", "formats": ["png", "svg"]}}
    assert normalize_pathoutput_formats(stated) == {"p": ["png", "svg"]}
    assert normalize_pathoutput_names(stated) == {"p": "n"}
    assert normalize_pathoutput_formats({"p": "a.png"}) == {}
