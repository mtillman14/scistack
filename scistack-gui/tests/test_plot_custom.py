"""
Plot Studio opened on a plot_ node (services/custom_plot_service.py).

Custom plot kinds (.claude/plan-custom-plot-kinds.md): the user's own plot_
function draws the figure, and the node's edges bind its inputs. These tests
check the GUI half: the wiring is read through the run's owners, the panel
gets a custom spec and a capability report listing the built-ins and the function,
the preview is the function's drawing, Save writes it, and every refusal is a
message rather than a 500.
"""

import json

import pytest

pytest.importorskip("scistackplot")
pytest.importorskip("scistackplotdb")
matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

from scistack_gui.project import registry as _registry
from scistack_gui.services import custom_plot_service, layout_service, plot_service

NODE = "fn__plot_signals__a1b2c3"


@pytest.fixture(autouse=True)
def _clear_source_cache():
    plot_service.invalidate()
    yield
    plot_service.invalidate()


CALLS: list[dict] = []


def plot_signals(signal, filtered, ax, context=None, filename=None):
    """A panel-level plot_ function: both inputs onto one axes."""
    CALLS.append({"signal": signal, "filtered": filtered, "filename": filename})
    # A plot type's value column is named after its parameter.
    for frame, column in ((signal, "signal"), (filtered, "filtered")):
        for cell in frame[column]:
            ax.plot(cell)


def plot_whole(signal, filename):
    """A figure-level plot_ function: returns its own figure."""
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots()
    for cell in signal["RawSignal"]:
        ax.plot(cell)
    return fig


def plot_broken(signal, ax):
    raise ValueError("this plot_ function is broken")


def _place(db, function, node=NODE, wires=(("RawSignal", "signal"), ("FilteredSignal", "filtered"))):
    _registry._functions[function] = globals()[function]
    layout_service.put_layout(node, 0.0, 0.0, node_type="functionNode", label=function)
    for variable, param in wires:
        layout_service.put_edge(
            db,
            f"e_{variable}_{param}_{node}",
            f"var__{variable}",
            node,
            None,
            f"in__{param}",
        )


@pytest.fixture
def plot_node(populated_db):
    CALLS.clear()
    _place(populated_db, "plot_signals")
    return populated_db


def test_the_node_wiring_comes_from_its_edges(plot_node):
    wiring = custom_plot_service.node_wiring(plot_node, NODE)
    assert wiring.function == "plot_signals"
    assert wiring.variables == {"signal": "RawSignal", "filtered": "FilteredSignal"}


def test_opening_a_plot_types_node_seeds_a_variable_figure(plot_node):
    """A plot type is not bound to its node: opening the node opens its first
    slot's variable with the type selected and the other slots filled
    (.claude/plan-plot-types-first-class.md)."""
    result = custom_plot_service.describe_function(plot_node, NODE)
    json.dumps(result)
    spec = result["spec"]
    assert result["variable"] == "RawSignal"
    # One CUSTOM layer whose slots are the function's data parameters.
    [layer] = spec["layers"]
    assert layer["kind"] == "custom"
    assert layer["custom"]["function"] == "plot_signals"
    assert {p: slot["variable"] for p, slot in layer["slots"].items()} == {
        "signal": "RawSignal",
        "filtered": "FilteredSignal",
    }
    assert not layer["custom"].get("node")
    assert "plot_node" not in result
    caps = result["capabilities"]
    # A plot type keeps the whole grid: the built-ins and the function.
    assert [k["function"] for k in caps["kinds"] if "function" in k] == ["plot_signals"]
    assert any("function" not in k for k in caps["kinds"])
    assert caps["custom"]["level"] == "panel"
    assert caps["custom"]["reason"] is None
    assert caps["custom"]["slots"][0]["param"] == "filtered"


def test_resolve_previews_the_functions_drawing(plot_node):
    spec = custom_plot_service.describe_function(plot_node, NODE)["spec"]
    result = plot_service.resolve_figures(plot_node, spec, figure_index=0)
    assert result["ok"] is True, result.get("error")
    figure = result["figures"][0]
    assert figure["figure"] is None
    assert figure["custom_preview"]["kind"] == "plotly"  # the finished file, converted (render.mpl_plotly)
    assert figure["custom_preview"]["meta"]["preview"]["mode"] == "export"
    assert CALLS and CALLS[-1]["filename"] is None  # an option left at its default
    # The opening default iterates every key: one record per input per call.
    assert len(CALLS[-1]["signal"]) == 1
    json.dumps(result)


def test_a_pane_preview_is_drawn_at_the_pane_size(plot_node):
    spec = custom_plot_service.describe_function(plot_node, NODE)["spec"]
    result = plot_service.resolve_figures(
        plot_node, spec, figure_index=0, preview={"mode": "pane", "width_px": 360, "height_px": 216}
    )
    payload = result["figures"][0]["custom_preview"]
    assert (payload["width_in"], payload["height_in"]) == pytest.approx((5.0, 3.0))


def test_capabilities_route_to_the_function(plot_node):
    spec = custom_plot_service.describe_function(plot_node, NODE)["spec"]
    caps = plot_service.capabilities_for(plot_node, spec)
    assert "custom" in caps["available"]
    assert caps["data_export"]["available"] is True  # what each slot received


def test_save_writes_the_functions_figure(plot_node, tmp_path):
    spec = custom_plot_service.describe_function(plot_node, NODE)["spec"]
    out = tmp_path / "custom.png"
    result = plot_service.save_figure(plot_node, spec, str(out), figure_index=0, dpi=50)
    assert result["ok"] is True, result.get("error")
    assert result["files"] and result["files"][0].endswith(".png")


def test_a_figure_level_function_opens_and_saves(populated_db, tmp_path):
    node = "fn__plot_whole__d4e5f6"
    _place(populated_db, "plot_whole", node=node, wires=(("RawSignal", "signal"),))
    described = custom_plot_service.describe_function(populated_db, node)
    assert described["capabilities"]["custom"]["level"] == "figure"
    result = plot_service.resolve_figures(populated_db, described["spec"], figure_index=0)
    assert result["ok"] is True, result.get("error")
    assert result["figures"][0]["custom_preview"]["kind"] == "plotly"


def test_a_function_that_raises_is_a_message(populated_db):
    node = "fn__plot_broken__a9b8c7"
    _place(populated_db, "plot_broken", node=node, wires=(("RawSignal", "signal"),))
    spec = custom_plot_service.describe_function(populated_db, node)["spec"]
    result = plot_service.resolve_figures(populated_db, spec, figure_index=0)
    assert result["ok"] is False
    assert "plot_broken raised ValueError" in result["error"]


def test_a_node_with_no_variable_wired_is_refused(populated_db):
    node = "fn__plot_signals__ffffff"
    _place(populated_db, "plot_signals", node=node, wires=())
    with pytest.raises(custom_plot_service.CustomPlotError, match="no variable wired"):
        custom_plot_service.describe_function(populated_db, node)


def test_only_plot_functions_open(populated_db):
    node = "fn__bandpass_filter__abcdef"
    layout_service.put_layout(node, 0.0, 0.0, node_type="functionNode", label="bandpass_filter")
    with pytest.raises(custom_plot_service.CustomPlotError, match="not a plot_ function"):
        custom_plot_service.node_wiring(populated_db, node)


def test_a_plot_types_figure_exports_and_saves_its_data(plot_node, tmp_path):
    """A plot type's figure exports as an endpoint calling the type, and Save
    data writes what each slot received (.claude/plan-plot-types-first-class.md)."""
    spec = custom_plot_service.describe_function(plot_node, NODE)["spec"]
    exported = plot_service.export_code(plot_node, spec)
    assert "render(tables, spec, plot_types=[plot_signals])" in exported["function_source"]
    assert set(exported["foreach_source"].split('"')) >= {"signal", "filtered", "filename"}
    result = plot_service.save_plot_data(plot_node, spec, str(tmp_path / "data.csv"))
    assert result["ok"] is True, result.get("error")
    assert sorted(p.rsplit("_", 1)[-1] for p in result["files"]) == ["filtered.csv", "signal.csv"]


def test_a_figure_level_function_is_not_exported(populated_db):
    node = "fn__plot_whole__d4e5f6"
    _place(populated_db, "plot_whole", node=node, wires=(("RawSignal", "signal"),))
    spec = custom_plot_service.describe_function(populated_db, node)["spec"]
    with pytest.raises(ValueError, match="already in the"):
        plot_service.export_code(populated_db, spec)
