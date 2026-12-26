"""Figure identity: named PathOutputs, display-only text, output-less plot_ steps.

Plan: .claude/plan-plot-canvas-display-text.md (stages 0-1).
Concept: docs/claude/display-only-parameters.md.

A figure's identity = function + inputs + identity settings + NAME. Display
text (title, axis labels) is not identity: editing it replaces that named
figure and never adds a variant.
"""

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pytest
from scidb.store.database import _local

from scidb import (
    BaseVariable,
    FigureRecord,
    PathOutput,
    configure_database,
    for_each,
    load_figure,
)
from scidb.model.exceptions import NotFoundError
from scidb.model.figure_identity import figure_type, figure_type_name

SCHEMA = ["subject"]


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "fig.duckdb", SCHEMA)
    yield db
    db.close()
    if hasattr(_local, "database"):
        delattr(_local, "database")


class StepLen(BaseVariable):
    schema_version = 1


CALLS: list = []


def plot_thing(y, filename, title=None):
    CALLS.append(title)
    fig, ax = plt.subplots()
    ax.plot(np.asarray(y).ravel())
    if title:
        ax.set_title(title)
    return fig


plot_thing.display_params = ("title",)


def _seed():
    for s in ("1", "2"):
        StepLen.save(np.array([1.0, 2.0, 3.0]) * int(s), subject=s)


def _run(db, tmp_path, name, title, **kw):
    return for_each(
        plot_thing,
        inputs={
            "y": StepLen,
            "filename": PathOutput(str(tmp_path / "plots" / "{name}" / "{subject}.png"), name=name),
            "title": title,
        },
        subject=["1", "2"],
        db=db,
        **kw,
    )


def test_title_change_replaces(db, tmp_path):
    """One named instance; change only the title -> ONE latest figure per location."""
    _seed()
    _run(db, tmp_path, "my_thing", "Step length")
    first = load_figure("my_thing", subject="1")
    _run(db, tmp_path, "my_thing", "Step length (m)")
    second = load_figure("my_thing", subject="1")
    # Not a list: the newer record superseded the older one (no rival variant).
    assert not isinstance(second, list)
    assert second.record_id != first.record_id
    assert second.data.endswith("1.png")
    # The implicit type: exactly one latest per location, no ambiguity.
    loaded = figure_type("my_thing").load(subject="1", db=db)
    assert not isinstance(loaded, list)
    assert isinstance(loaded, FigureRecord)
    rows = db._duck.fetchall(
        "SELECT record_id FROM _record WHERE type = ?", [figure_type_name("my_thing")]
    )
    assert len(rows) == 4  # 2 locations x 2 titles, all kept in history


def test_title_change_rerenders_with_skip_computed(db, tmp_path):
    _seed()
    CALLS.clear()
    _run(db, tmp_path, "my_thing", "A", skip_computed=True)
    assert CALLS == ["A", "A"]
    _run(db, tmp_path, "my_thing", "A", skip_computed=True)
    assert CALLS == ["A", "A"], "unchanged figure must be skipped"
    _run(db, tmp_path, "my_thing", "B", skip_computed=True)
    assert CALLS == ["A", "A", "B", "B"], "a title edit makes the figure stale"


def test_two_named_instances_coexist(db, tmp_path):
    """Same function, same input, two names, two titles -> two figures, two files."""
    _seed()
    _run(db, tmp_path, "my_thing", "Step length")
    _run(db, tmp_path, "my_thing_2", "Step length (L)", skip_computed=True)
    a = load_figure("my_thing", subject="1")
    b = load_figure("my_thing_2", subject="1")
    assert a.record_id != b.record_id
    assert a.data != b.data
    assert (tmp_path / "plots" / "my_thing" / "1.png").exists()
    assert (tmp_path / "plots" / "my_thing_2" / "1.png").exists()
    # Each name records into its own implicit type: neither supersedes the other.
    assert figure_type("my_thing") is not figure_type("my_thing_2")
    assert figure_type("my_thing").load(subject="1", db=db).record_id == a.record_id


def test_plot_without_outputs(db, tmp_path):
    """No outputs=: recorded, loadable by name, skip_computed works."""
    _seed()
    CALLS.clear()
    _run(db, tmp_path, "solo", None, skip_computed=True)
    assert len(CALLS) == 2
    fig = load_figure("solo", subject="2")
    assert fig.data.endswith("2.png")
    with pytest.raises(NotFoundError):
        load_figure("nobody", subject="2")
    _run(db, tmp_path, "solo", None, skip_computed=True)
    assert len(CALLS) == 2


def test_plot_outputs_is_an_error(db, tmp_path):
    _seed()

    class Fig(BaseVariable):
        pass

    with pytest.raises(TypeError, match="takes no outputs="):
        for_each(
            plot_thing,
            inputs={"y": StepLen, "filename": PathOutput("x/{subject}.png", name="n")},
            outputs=[Fig],
            subject=["1"],
            db=db,
        )


def test_pathoutput_requires_name():
    with pytest.raises(TypeError, match="PathOutput requires name="):
        PathOutput("plots/{subject}.png")
    with pytest.raises(ValueError):
        PathOutput("plots/{subject}.png", name=" ")
    po = PathOutput("plots/{name}/{subject}.png", name="a")
    assert po.resolve({"subject": 1}) == "plots/a/1.png"
    assert po.to_key() == PathOutput("elsewhere/{subject}.png", name="a").to_key()


def test_stat_step_name_in_ids(db, tmp_path):
    """A stat_ step with a named PathOutput: the name reaches its call id."""
    from scidb.run.foreach_config import ForEachConfig

    def stat_x(df, filename):
        return {}

    a = ForEachConfig(stat_x, {"df": StepLen, "filename": PathOutput("r.pdf", name="a")})
    b = ForEachConfig(stat_x, {"df": StepLen, "filename": PathOutput("r.pdf", name="b")})
    c = ForEachConfig(stat_x, {"df": StepLen, "filename": PathOutput("moved/r.pdf", name="a")})
    assert a.to_call_id() != b.to_call_id()
    assert a.to_call_id() == c.to_call_id()


def test_display_params_not_in_call_id():
    from scidb.run.foreach_config import ForEachConfig

    po = PathOutput("p/{subject}.png", name="n")
    a = ForEachConfig(plot_thing, {"y": StepLen, "filename": po, "title": "A"})
    b = ForEachConfig(plot_thing, {"y": StepLen, "filename": po, "title": "B"})
    assert a.to_call_id() == b.to_call_id()
    assert a.to_config_keys()["__display"] == {"title": "A"}
    assert "title" not in a.to_config_keys()["__constants"]


def test_backward_ids_match_forward(db, tmp_path):
    """History rebuilds each named instance's call id, wiring id and
    invocation ids exactly as the forward run computed them."""
    from scidb.provenance import query as q
    from scidb.run.foreach_config import ForEachConfig
    from scidb.store.database import call_site_wiring_ids

    _seed()
    _run(db, tmp_path, "my_thing", "A")
    _run(db, tmp_path, "my_thing_2", "B")

    def fwd(name, title):
        po = PathOutput(str(tmp_path / "plots" / "{name}" / "{subject}.png"), name=name)
        return ForEachConfig(plot_thing, {"y": StepLen, "filename": po, "title": title})

    rows = [v for v in q.pipeline_variants(db._duck) if v["function_name"] == "plot_thing"]
    by_name = {v["path_outputs"]["filename"]: v for v in rows}
    assert set(by_name) == {"my_thing", "my_thing_2"}
    assert by_name["my_thing"]["call_id"] == fwd("my_thing", "A").to_call_id()
    assert by_name["my_thing_2"]["call_id"] == fwd("my_thing_2", "B").to_call_id()
    # The title is not a constant of the call site.
    assert "title" not in by_name["my_thing"]["constants"]

    cfgs = q.function_variant_configs(db._duck, "plot_thing")
    assert {q.config_call_id("plot_thing", c) for c in cfgs} == {
        fwd("my_thing", "A").to_call_id(),
        fwd("my_thing_2", "B").to_call_id(),
    }
    # Two canvas nodes: two wiring ids.
    wids = call_site_wiring_ids(db.get_aggregated_variants())
    assert len({w for (fn, _cid), w in wids.items() if fn == "plot_thing"}) == 2
    # Every stored invocation is reproducible by today's recipe.
    invs = [r[0] for r in db._duck.fetchall(
        "SELECT invocation_id FROM _invocation WHERE function_name = 'plot_thing'")]
    assert invs and all(q.invocation_id_is_current(db._duck, i) for i in invs)


def test_duplicate_named_step_in_pipeline_is_refused(db, tmp_path):
    _seed()
    pipe = db.pipeline("figs")
    with pipe:
        _run(db, tmp_path, "same", "A")
        _run(db, tmp_path, "other", "A")  # another name: fine
        with pytest.raises(ValueError, match="give one a different name|Give one a different name"):
            _run(db, tmp_path, "same", "B")


class TestPlainClassUnderAFigureName:
    """2026-12-21: opening Figure_joint_rom in the data view registered a
    plain class with that name; the next run of plot_joint_rom resolved its
    output by name, got the plain class, and was refused ("takes no
    outputs="). A figure's name always means its figure type."""

    def test_preview_class_of_a_figure_is_the_figure_type(self, db, tmp_path):
        from scidb.inspect.preview import _variable_class

        _seed()
        _run(db, tmp_path, "seen", None)
        cls = _variable_class(figure_type_name("seen"))
        assert issubclass(cls, FigureRecord)
        assert cls is figure_type("seen")

    def test_a_stand_in_is_never_registered(self):
        from scidb.inspect.preview import _variable_class

        cls = _variable_class("NothingDeclaresThis")
        assert cls.__name__ == "NothingDeclaresThis"
        assert BaseVariable._all_subclasses.get("NothingDeclaresThis") is None

    def test_rerun_after_a_plain_class_took_the_name(self, db, tmp_path):
        _seed()
        _run(db, tmp_path, "taken", None)
        name = figure_type_name("taken")
        type(name, (BaseVariable,), {})  # what the old data view did
        resolved = BaseVariable.get_subclass_by_name(name)
        assert issubclass(resolved, FigureRecord)
        assert figure_type("taken") is resolved
        # The canvas re-run passes the recorded output by name.
        _run(db, tmp_path, "taken", "again", outputs=[resolved])
        assert load_figure("taken", subject="1").data.endswith("1.png")

    def test_data_view_refuses_a_figure(self, db, tmp_path):
        from scidb.provenance.data_view import data_view

        _seed()
        _run(db, tmp_path, "pic", None)
        with pytest.raises(ValueError, match="open it in Plot Studio"):
            data_view(db, [figure_type_name("pic")])
        shown = [c["variable"] for c in data_view(db)["columns"]]
        assert figure_type_name("pic") not in shown
        assert "StepLen" in shown


# ---------------------------------------------------------------------------
# The picture, the file, and the step view of a plot step
# (scidb.run.pictures, scidb.provenance.figure_files; 2026-12-26)
# ---------------------------------------------------------------------------


class FigY(BaseVariable):
    schema_version = 1


def plot_pic(y, filename):
    fig, ax = plt.subplots()
    ax.plot(np.asarray(y).ravel())
    return fig


@pytest.fixture
def by_minute(tmp_path):
    database = configure_database(tmp_path / "pic.duckdb", ["subject", "minute"])
    for m in ("1", "2"):
        FigY.save(np.arange(4.0) * int(m), subject="A", minute=m)
    yield database
    database.close()
    if hasattr(_local, "database"):
        delattr(_local, "database")


def _draw(tmp_path, name="{subject}_{minute}.png", fn=plot_pic, **out):
    template = PathOutput(str(tmp_path / "out" / name), name="pic", **out)
    for_each(fn, {"y": FigY, "filename": template}, subject=[], minute=[], skip_computed=False)


def _tiles(database, fn="plot_pic"):
    from scidb.provenance.run_report import run_report
    from scidb.provenance.run_summary import run_summaries

    out = run_report(database, run_summaries(database._duck, fn)[0].run_id).outcomes
    counts = {}
    for t in out["tiles"]:
        assert not t["parts"] or t["count"] == sum(p["count"] for p in t["parts"])
        counts.update({f"{t['label']} · {p['label']}": p["count"] for p in t["parts"] if p["count"]})
        if t["count"] and not t["parts"]:
            counts[t["label"]] = t["count"]
    return counts, out["column"]["cells"]


@pytest.mark.parametrize("ext", ["png", "svg", "pdf"])
def test_a_redraw_says_whether_the_picture_changed(by_minute, tmp_path, ext):
    name = "{subject}_{minute}." + ext
    _draw(tmp_path, name)
    assert _tiles(by_minute)[0] == {"Drawn for the first time": 2}
    _draw(tmp_path, name)
    assert _tiles(by_minute)[0] == {"Already drawn · redrawn, same picture": 2}
    FigY.save(np.array([9.0, 0.0, 9.0, 0.0]), subject="A", minute="1")
    FigY.save(np.arange(4.0) * 2 + 0.0, subject="A", minute="2")
    _draw(tmp_path, name)
    counts, _cells = _tiles(by_minute)
    assert counts["Redrawn: new data · picture changed"] == 1 and sum(counts.values()) == 2


def test_figures_in_one_file_are_each_compared_with_their_own(by_minute, tmp_path):
    """The 12 figures of plot_6MWT_distance_with_CI went to 2 files: by the
    time a file is stamped it holds the last minute's picture."""
    _draw(tmp_path, "{subject}.png")
    FigY.save(np.array([9.0, 0.0, 9.0, 0.0]), subject="A", minute="1")
    _draw(tmp_path, "{subject}.png")
    counts, cells = _tiles(by_minute)
    assert counts == {"Redrawn: new data · picture changed": 1, "Already drawn · redrawn, same picture": 1}
    assert cells["subject=A|minute=1"]["label"] == "Redrawn: new data · picture changed"


def test_a_figure_from_before_fingerprints_is_not_compared(by_minute, tmp_path, monkeypatch):
    from scidb.run import foreach_save

    with monkeypatch.context() as before:
        before.setattr(foreach_save, "store_picture", lambda *a: None)
        _draw(tmp_path)
    _draw(tmp_path)
    assert _tiles(by_minute)[0] == {"Already drawn · redrawn, picture not compared": 2}


def test_the_stamp_holds_the_fingerprint(by_minute, tmp_path):
    from scidb import read_artifact_stamp

    _draw(tmp_path)
    stamp = read_artifact_stamp(tmp_path / "out" / "A_1.png")
    stored = dict(by_minute._duck.fetchall("SELECT record_id, fingerprint FROM _figure_picture"))
    assert stamp["picture"].startswith("png:") and stored[stamp["record_id"]] == stamp["picture"]


def _step(database, fn=plot_pic):
    from scidb.provenance import data_view
    from scidb.provenance.status import step_status

    return data_view.step_view(database, step_status(database, fn))


def test_the_step_view_of_a_plot(by_minute, tmp_path):
    _draw(tmp_path)
    view = _step(by_minute)
    assert view["figures"] == {"per": ["subject", "minute"], "shared": ""}
    figure = next(c for c in view["columns"] if c["role"] == "output")
    assert figure["label"] == "Figure"
    cell = figure["cells"]["subject=A|minute=1"]
    assert (cell["file"]["state"], cell["file"]["name"]) == ("ok", "A_1.png")
    (tmp_path / "out" / "A_1.png").unlink()
    view = _step(by_minute)
    cell = next(c for c in view["columns"] if c["role"] == "output")["cells"]["subject=A|minute=1"]
    assert cell["file"]["state"] == "missing" and "file not found" in cell["detail"]
    assert cell["state"] == "present" and view["verdict"]["needs_running"] is False, "D4: told, never judged"


def test_figures_that_share_a_file_are_said(by_minute, tmp_path, caplog):
    with caplog.at_level("INFO"):
        _draw(tmp_path, "{subject}.png")
        view = _step(by_minute)
    assert view["figures"]["shared"] == (
        "2 figures are saved to 1 file, so each minute overwrites the last. "
        "Add {minute} to the file name, or draw one figure per subject."
    )
    states = {
        k: c["file"]["state"] for k, c in
        next(c for c in view["columns"] if c["role"] == "output")["cells"].items()
    }
    assert states == {"subject=A|minute=1": "overwritten", "subject=A|minute=2": "ok"}
    assert "[figure_files] Figure_pic: 2 figure(s), 1 file(s), 1 overwritten, 0 missing" in caplog.text
