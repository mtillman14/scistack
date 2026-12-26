"""A plot_ node on the canvas runs with no output line drawn.

A ``plot_`` step records its figure into an implicit type (scidb
``figure_identity``), so there is no variable to draw a line to. Until
2026-12-15 the canvas refused such a node ("no output line is drawn from it"),
and a drawn line was refused by scidb, so a plot_ node placed by hand could
not run at all (``execution_service.with_implicit_figure``).
"""

import numpy as np
import pytest

matplotlib = pytest.importorskip("matplotlib")
pytest.importorskip("matplotlib.image")
matplotlib.use("Agg")

from scistack_gui.project import registry
from scistack_gui.services import execution_service, graph_service, layout_service, run_service
from scistack_gui.stores import intent_store

NODE = "fn__plot_whole__28a5ffd24d8e48f9"


def plot_whole(signal, filename):
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots()
    ax.plot(np.asarray(signal).ravel())
    return fig


@pytest.fixture
def canvas(populated_db, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)  # a run enters the project root
    registry._functions["plot_whole"] = plot_whole
    layout_service.put_layout(NODE, 0.0, 0.0, node_type="functionNode", label="plot_whole")
    layout_service.put_edge(populated_db, "e1", "var__RawSignal", NODE, None, "in__signal")
    intent_store.set_pathoutput_inputs(
        populated_db, NODE, {"filename": str(tmp_path / "out" / "{subject}_{session}.png")}
    )
    messages: list[dict] = []
    monkeypatch.setattr(run_service, "push_message", messages.append)

    def run():
        messages.clear()
        run_service._run_in_thread("r1", "plot_whole", [], populated_db, node_id=NODE)
        return next(m for m in messages if m.get("type") == "run_done")

    yield populated_db, tmp_path / "out", run
    registry._functions.pop("plot_whole", None)


def _function_nodes(db):
    nodes = graph_service.build_graph(db)["nodes"]
    return [n for n in nodes if n["type"] == "functionNode" and n["data"]["label"] == "plot_whole"]


def _wirings(db):
    return {
        (r[0].split("__")[1], r[1]): r[0]
        for r in db._duck.fetchall("SELECT node_id, wiring_id FROM _node_wiring")
    }


def test_the_run_button_writes_the_figures(canvas):
    db, out, run = canvas
    assert execution_service.no_target_reason(db, NODE) is None
    done = run()
    assert done["success"] is True, done
    files = sorted(p.name for p in out.glob("*.png"))
    assert len(files) == done["completed_combos"] > 1
    nodes = _function_nodes(db)
    assert len(nodes) == 1, [n["id"] for n in nodes]
    assert nodes[0]["data"]["run_state"] == "green"
    again = run()
    assert again["success"] is True, again


def test_the_viewer_lists_and_draws_what_the_run_wrote(canvas):
    """Two variables on one input: Run writes one set of figures per variable
    and Plot Studio lists the same files, each pixel for pixel the same."""
    pytest.importorskip("scistackplot")
    from scistack_gui.services import node_figure_service

    db, out, run = canvas
    layout_service.put_edge(db, "e2", "var__FilteredSignal", NODE, None, "in__signal")
    done = run()
    assert done["success"] is True, done
    nodes = _function_nodes(db)
    # One node still, holding both variables' wirings. (Its colour follows the
    # fixture's bandpass_filter, which is red.)
    assert [n["id"] for n in nodes] == [NODE]
    assert nodes[0]["data"]["verdict"]["word"] == "succeeded"
    claimed = {w for (fn, w), n in _wirings(db).items() if fn == "plot_whole" and n == NODE}
    assert len(claimed) == 2
    written = {p.name: p for p in out.glob("*.png")}
    first = node_figure_service.draw(db, NODE)
    assert first["ok"] is True, first["error"]
    paths = []
    for index in range(len(first["figure_labels"])):
        saved = out.parent / f"viewer_{index}.png"
        reply = node_figure_service.save(db, NODE, str(saved), figure_index=index)
        assert reply["ok"] is True, reply["error"]
        paths.append(reply["figure"]["path"].rsplit("/", 1)[-1])
        assert (matplotlib.image.imread(saved) == matplotlib.image.imread(written[paths[-1]])).all()
    assert sorted(paths) == sorted(written)


def test_a_pipeline_run_compiles_it(canvas):
    db, _out, _run = canvas
    built: dict = {}
    execution_service.build_backend_pipeline(db, "main", built)
    assert NODE in {step.tag for pipe in built.values() for step in pipe.steps}


def test_a_hook_in_the_projects_own_file_is_found_by_a_canvas_run(canvas, monkeypatch):
    """The GUI loads project files without putting them in ``sys.modules``, so
    scidb could not see such a hook: the run failed and a finished figure
    showed as out of date (``scidb.set_figure_hook_lookup``)."""
    import importlib.util

    from scifor.project import config_file
    from scifor.project import figure_hooks as config_hooks
    from scifor.project.root import set_project_root

    db, out, run = canvas
    root = out.parent
    (root / "brand.py").write_text("def stamp(fig):\n    fig.text(0.5, 0.5, 'LAB')\n")
    spec = importlib.util.spec_from_file_location("_loaded_by_location", root / "brand.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(registry._functions, "stamp", module.stamp)
    (root / "scistack.toml").write_text('modules = []\n\n[[figure_hooks]]\nfunction = "stamp"\n')
    set_project_root(root)
    config_file._forget_cached_reads()
    config_hooks.clear_cache()
    try:
        done = run()
        assert done["success"] is True, done
        assert _function_nodes(db)[0]["data"]["run_state"] == "green"
    finally:
        set_project_root(None)
        config_file._forget_cached_reads()
        config_hooks.clear_cache()


def test_after_a_restart_a_finished_node_is_still_green(canvas):
    """No code declares the figure's type, so a new process has to make it."""
    from scidb import BaseVariable
    from scidb.model import figure_identity

    db, _out, run = canvas
    assert run()["success"] is True
    figure_identity._FIGURE_TYPES.clear()
    BaseVariable.unregister("Figure_whole")
    assert _function_nodes(db)[0]["data"]["run_state"] == "green"
    assert issubclass(registry.get_variable_class("Figure_whole"), figure_identity.FigureRecord)
    with pytest.raises(KeyError):
        registry.get_variable_class("NoSuchVariable")


def test_a_plot_is_judged_with_its_figure_box_removed(canvas, caplog):
    """Removing the figure's box takes it off the node's outputs. The plot
    still records its figure, so it is still judged: until 2026-12-26 it had
    no verdict and stayed red whatever it had drawn."""
    from scistack_gui.stores import layout

    db, _out, run = canvas
    assert run()["success"] is True
    layout.delete_node("var__Figure_whole")
    (node,) = _function_nodes(db)
    assert node["data"]["output_types"] == [], "the box is gone from the canvas"
    assert node["data"]["verdict"]["word"] == "succeeded"
    assert node["data"]["run_state"] == "green"
    assert node["data"]["judged_as"]["outputs"] == ["Figure_whole"]


def test_a_plots_own_locations_are_followed_with_its_box_removed(canvas):
    """Its location filter moves a place without data between "not selected"
    (left out) and "missing input" (the filter lifted)."""
    from scistack_gui.stores import layout, pipeline_store
    from tests.conftest import RawSignal

    db, _out, run = canvas
    assert run()["success"] is True
    layout.delete_node("var__Figure_whole")
    RawSignal.save(np.zeros(10), subject=3, session="pre")

    def verdict(selection):
        pipeline_store.update_node_config(db, NODE, {"schemaSelection": selection})
        (node,) = _function_nodes(db)
        return node["data"]["verdict"]["status_line"], node

    line, node = verdict({"include": [[["subject", "1"]], [["subject", "2"]]]})
    assert node["data"]["run_state"] == "green", line
    assert "2 not selected" in line, "subject 3, in each session"
    line, node = verdict(None)
    assert node["data"]["run_state"] == "red"
    assert "not selected" not in line


def test_a_plot_follows_the_locations_the_step_before_leaves_out(canvas):
    """User decision D5, 2026-12-26: estimate_vo2max ran at minute 6 only, and
    its plot said "10 missing input" of the other minutes. The canvas tells
    scidb which locations each step leaves out, for MATLAB runs too."""
    from scistack_gui.services import canvas_facts_service, matlab_command_format
    from scistack_gui.stores import pipeline_store
    from tests.conftest import RawSignal

    db, _out, run = canvas
    maker = "fn__bandpass_filter__11111111aaaaaaaa"
    layout_service.put_layout(maker, 0.0, 0.0, node_type="functionNode", label="bandpass_filter")
    layout_service.put_edge(db, "m1", "var__RawSignal", maker, None, "in__signal")
    layout_service.put_edge(db, "m2", maker, "var__FilteredSignal", "out__0", None)
    layout_service.put_edge(db, "e1", "var__FilteredSignal", NODE, None, "in__signal")
    assert run()["success"] is True
    RawSignal.save(np.zeros(10), subject=3, session="pre")

    def line(selection):
        pipeline_store.update_node_config(db, maker, {"schemaSelection": selection})
        (node,) = _function_nodes(db)
        return node["data"]["verdict"]["status_line"]

    assert canvas_facts_service.on_node(db, NODE).get("makers") is None, "no step selects locations"
    assert "not selected" not in line(None)
    left_out = line({"include": [[["subject", "1"]], [["subject", "2"]]]})
    assert "not selected" in left_out and "missing" not in left_out

    facts = canvas_facts_service.on_node(db, NODE)
    (made,) = facts["makers"]["FilteredSignal"]
    assert (made["step"], made["inputs"]) == ("bandpass_filter", ["RawSignal"])
    said = "\n".join(matlab_command_format._run_origin_lines(canvas_facts=facts))
    assert '"makers"' in said and "bandpass_filter" in said
