"""
A canvas plot_ node in Plot Studio: a viewer of what Run draws
(services/node_figure_service.py, .claude/plan-custom-plot-fidelity.md).

The node's code and settings decide everything. These tests check that the
viewer lists every figure the node draws, gives the function what a run gives
it, applies the project's hooks, records nothing, and that every refusal is a
message with the fix.
"""

import json

import numpy as np
import pytest

pytest.importorskip("scistackplot")
pytest.importorskip("scistackplotdb")
matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

from scistack_gui.project import registry as _registry
from scistack_gui.services import custom_plot_service, layout_service, node_figure_service, plot_service
from scistack_gui.stores import intent_store

NODE = "fn__plot_whole__a1b2c3"
CALLS: list[dict] = []


def plot_whole(signal, filename, context=None):
    import matplotlib.pyplot as plt

    CALLS.append({"signal": np.asarray(signal).tolist(), "filename": str(filename), "context": context})
    fig, ax = plt.subplots(figsize=(4, 2))
    ax.plot(np.asarray(signal).ravel())
    return fig


def plot_broken(signal, filename):
    raise ValueError("this plot_ function is broken")


def plot_panel(signal, ax):
    ax.plot([0, 1])


def brand(fig, context=None):
    CALLS.append({"hook": context.purpose})


def grey_text():
    import matplotlib.pyplot as plt

    plt.rcParams["text.color"] = "#6e6259"


@pytest.fixture
def db(populated_db, tmp_path, monkeypatch):
    from scifor.project import config_file
    from scifor.project import figure_hooks as config_hooks
    from scifor.project.root import set_project_root

    from scistack_gui.project.config import set_project_root_hint

    monkeypatch.chdir(tmp_path)  # drawing enters the project root, as a run does
    (tmp_path / "scistack.toml").write_text("modules = []\n")
    set_project_root_hint(tmp_path)
    set_project_root(tmp_path)
    config_file._forget_cached_reads()
    config_hooks.clear_cache()
    plot_service.invalidate()
    CALLS.clear()
    functions = [plot_whole, plot_broken, plot_panel, brand, grey_text]
    _registry._functions.update({f.__name__: f for f in functions})
    yield populated_db
    for f in functions:
        _registry._functions.pop(f.__name__, None)
    set_project_root_hint(None)
    set_project_root(None)
    config_file._forget_cached_reads()
    config_hooks.clear_cache()
    plot_service.invalidate()


def _place(db, function="plot_whole", node=NODE, variables=("RawSignal",), path="{subject}_{session}.png"):
    layout_service.put_layout(node, 0.0, 0.0, node_type="functionNode", label=function)
    for variable in variables:
        layout_service.put_edge(db, f"e_{variable}_{node}", f"var__{variable}", node, None, "in__signal")
    if path:
        intent_store.set_pathoutput_inputs(db, node, {"filename": path})
    return node


def _png_size(result):
    assert (result["kind"], result["mime"]) == ("image", "image/png")
    return result["width_in"], result["height_in"]


def test_opening_a_node_names_its_function_and_code(db):
    reply = custom_plot_service.describe_function(db, _place(db))
    json.dumps(reply)
    assert "spec" not in reply
    figure = reply["node_figure"]
    assert (figure["function"], figure["node_id"], figure["hooks"]) == ("plot_whole", NODE, [])
    assert figure["file"].endswith("test_plot_custom.py") and figure["line"] > 1


def test_the_figure_is_drawn_at_its_own_size_for_one_location(db):
    node = _place(db)
    reply = node_figure_service.draw(db, node, figure_index=1)
    json.dumps(reply)
    assert reply["ok"] is True, reply["error"]
    assert _png_size(reply["result"]) == pytest.approx((4, 2))
    assert reply["figure_index"] == 1 and len(reply["figure_labels"]) > 1
    assert len(CALLS) == 1, "only the chosen figure is drawn"
    # The function got the file's real name in context, and the location's data.
    location = reply["figure"]["location"]
    assert CALLS[0]["context"].path.endswith(f"{location['subject']}_{location['session']}.png")
    assert reply["figure"]["variables"] == {"signal": "RawSignal"}


def test_several_variables_on_one_input_are_figures_of_each(db):
    node = _place(db, variables=("RawSignal", "FilteredSignal"))
    reply = node_figure_service.draw(db, node)
    assert reply["ok"] is True, reply["error"]
    labels = reply["figure_labels"]
    assert {"RawSignal", "FilteredSignal"} == {label.rsplit("signal=", 1)[1].split(",")[0] for label in labels}
    last = node_figure_service.draw(db, node, figure_index=len(labels) - 1)
    assert last["ok"] is True, last["error"]
    assert CALLS[-1]["context"].inputs["signal"] == last["figure"]["variables"]["signal"]
    assert last["figure"]["variables"] != reply["figure"]["variables"]


def test_rewiring_shows_on_the_next_draw(db):
    node = _place(db)
    node_figure_service.draw(db, node)
    layout_service.put_edge(db, f"e_RawSignal_{node}", "var__FilteredSignal", node, None, "in__signal")
    reply = node_figure_service.draw(db, node)
    assert reply["ok"] is True, reply["error"]
    assert CALLS[-1]["context"].inputs == {"signal": "FilteredSignal"}


def test_looking_records_nothing(db):
    node = _place(db)

    def counts():
        names = [r[0] for r in db._duck.fetchall("SELECT table_name FROM information_schema.tables ORDER BY 1")]
        return {n: db._duck.fetchall(f'SELECT count(*) FROM "{n}"')[0][0] for n in names}

    custom_plot_service.describe_function(db, node)
    before = counts()
    assert node_figure_service.draw(db, node)["ok"] is True
    assert counts() == before


def test_hooks_run_before_and_after_and_are_named(db, tmp_path):
    from scistack_gui.runtime import db as gui_db
    from scistack_gui.services import plot_code_service

    plot_code_service.figure_hooks(
        gui_db.get_db_path(), [{"function": "grey_text", "when": "before"}, {"function": "brand"}]
    )
    node = _place(db)
    assert custom_plot_service.describe_function(db, node)["node_figure"]["hooks"] == ["grey_text", "brand"]
    reply = node_figure_service.draw(db, node)
    assert reply["ok"] is True, reply["error"]
    assert CALLS[-1] == {"hook": "preview"}


def test_save_writes_the_one_figure(db, tmp_path):
    node = _place(db)
    out = tmp_path / "chosen" / "mine.png"
    reply = node_figure_service.save(db, node, str(out), figure_index=1)
    assert reply["ok"] is True, reply["error"]
    assert out.read_bytes()[:4] == b"\x89PNG"
    assert [p.name for p in tmp_path.rglob("*.png")] == ["mine.png"], "the run's own file is untouched"


def test_a_function_that_raises_shows_its_own_traceback(db):
    reply = node_figure_service.draw(db, _place(db, "plot_broken", node="fn__plot_broken__a9b8c7"))
    assert reply["ok"] is False
    assert "plot_broken raised ValueError: this plot_ function is broken" in reply["error"]
    assert reply["traceback"].lstrip().startswith("File") and "test_plot_custom.py" in reply["traceback"]
    assert "scifor" not in reply["traceback"]


def test_a_node_without_inputs_says_so(db):
    reply = node_figure_service.draw(db, _place(db, variables=()))
    assert reply["ok"] is False and "plot_whole" in reply["error"]


def test_a_node_with_no_output_path_yet_can_be_looked_at(db):
    reply = node_figure_service.draw(db, _place(db, path=None))
    assert reply["ok"] is True, reply["error"]


def test_a_function_taking_ax_is_refused_with_the_fix(db):
    node = _place(db, "plot_panel", node="fn__plot_panel__0a0b0c", path=None)
    with pytest.raises(custom_plot_service.CustomPlotError, match="return fig"):
        custom_plot_service.describe_function(db, node)


def test_only_plot_functions_open(db):
    node = "fn__bandpass_filter__abcdef"
    layout_service.put_layout(node, 0.0, 0.0, node_type="functionNode", label="bandpass_filter")
    with pytest.raises(custom_plot_service.CustomPlotError, match="not a plot_ function"):
        custom_plot_service.describe_function(db, node)
