"""Figure hooks in the GUI, and the plot types it no longer draws
(.claude/plan-custom-plot-fidelity.md).

Integration tests over a real database and a real project config:

* functions taking ``ax`` are not offered, and a saved plot using one says
  what to do instead;
* the project's figure hooks finish the preview and the saved file by the
  same call, before and after drawing; a figure can turn them off, and the
  list is read and written through ``plot_figure_hooks``;
* "New plot function" and "New hook" write a working template into a code folder.
"""

from __future__ import annotations

import pytest

pytest.importorskip("scistackplot")
matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

from scistack_gui.project import registry as _registry  # noqa: E402
from scistack_gui.services import (  # noqa: E402
    pipeline_service,
    plot_code_service,
    plot_service,
)

CALLS: list[dict] = []
HOOKED: list[dict] = []


def plot_dots(y, ax, context=None, size: float = 10.0):
    """Dots for every sample."""
    CALLS.append({"y": y, "size": size})
    for cell in y["y"]:
        ax.plot(cell)


def plot_pairs(y, x, ax):
    """Two measures."""
    ax.plot([0, 1])


def stamp_hook(fig, context=None, footer: str = "LAB"):
    """Writes a footer."""
    HOOKED.append({"purpose": context.purpose if context else None,
                   "path": context.path if context else None,
                   "label_colour": fig.axes[0].yaxis.label.get_color()})
    fig.text(0.99, 0.01, footer, ha="right")


def house_style(colour):
    """A "before" hook: sets rcParams, takes no fig."""
    import matplotlib.pyplot as plt

    plt.rcParams["axes.labelcolor"] = colour


def broken_hook(fig):
    raise ValueError("branding failed")


FUNCTIONS = {
    "plot_dots": plot_dots, "plot_pairs": plot_pairs,
    "stamp_hook": stamp_hook, "broken_hook": broken_hook,
    "house_style": house_style,
}


@pytest.fixture
def project(populated_db, tmp_path):
    from scifor.project import config_file
    from scifor.project.root import set_project_root

    from scistack_gui.project.config import set_project_root_hint
    from scistack_gui.runtime import db as gui_db

    (tmp_path / "scistack.toml").write_text("modules = []\n", encoding="utf-8")
    set_project_root_hint(tmp_path)
    set_project_root(tmp_path)
    config_file._forget_cached_reads()
    _registry._functions.update(FUNCTIONS)
    CALLS.clear()
    HOOKED.clear()
    plot_service.invalidate()
    yield populated_db, gui_db.get_db_path(), tmp_path
    for name in FUNCTIONS:
        _registry._functions.pop(name, None)
    set_project_root_hint(None)
    set_project_root(None)
    config_file._forget_cached_reads()
    plot_service.invalidate()


def _variable_spec(db, function="plot_dots", **custom) -> dict:
    """RawSignal drawn by a plot type: one CUSTOM layer whose ``y`` slot (a
    data parameter of both test functions) holds the variable; ``plot_pairs``'
    ``x`` is left unchosen."""
    spec = plot_service.describe(db, "RawSignal")["spec"]
    spec["layers"] = [{
        "name": function,
        "kind": "custom",
        "custom": {"function": function, **custom},
        "slots": {"y": {"variable": "RawSignal"}},
    }]
    return spec


def test_functions_taking_ax_are_not_offered(project):
    """Retired 2026-12-15: not in a variable's Chart grid, not on the palette."""
    db, _path, _root = project
    caps = plot_service.describe(db, "RawSignal")["capabilities"]
    assert [k for k in caps["kinds"] if "function" in k] == []
    registry = pipeline_service.get_registry()
    assert not {"plot_dots", "plot_pairs", "stamp_hook"} & set(registry["sidebar_functions"])
    # still known, so a node already on the canvas resolves
    assert "plot_dots" in registry["functions"]


def test_a_saved_plot_using_one_says_what_to_do(project, tmp_path):
    db, _path, _root = project
    spec = _variable_spec(db)
    shown = plot_service.resolve_figures(db, spec, figure_index=0)
    saved = plot_service.save_figure(db, spec, str(tmp_path / "x.png"))
    data = plot_service.save_plot_data(db, spec, str(tmp_path / "x.csv"))
    for reply in (shown, saved, data):
        assert reply["ok"] is False
        assert "plot_dots takes 'ax'" in reply["error"] and "return fig" in reply["error"]
    with pytest.raises(ValueError, match="return fig"):
        plot_service.export_code(db, spec)
    assert CALLS == []


# ---------------------------------------------------------------------------
# Figure hooks
# ---------------------------------------------------------------------------


def test_the_hook_list_is_read_and_written(project):
    _db, path, root = project
    described = plot_code_service.figure_hooks(path)
    assert described["hooks"] == []
    assert "stamp_hook" in described["candidates"]
    written = plot_code_service.figure_hooks(path, [{"function": "stamp_hook", "footer": "ACME"}])
    assert [h["function"] for h in written["hooks"]] == ["stamp_hook"]
    assert written["hooks"][0]["option_values"] == {"footer": "ACME"}
    assert written["hooks"][0]["controls"][0]["name"] == "footer"
    assert "[[figure_hooks]]" in (root / "scistack.toml").read_text()


def test_hooks_finish_the_preview_and_the_saved_file(project, tmp_path):
    db, path, _root = project
    plot_code_service.figure_hooks(path, [{"function": "stamp_hook", "footer": "ACME"}])
    spec = plot_service.describe(db, "RawSignal")["spec"]  # a built-in kind
    result = plot_service.resolve_figures(db, spec, figure_index=0)
    assert result["ok"] is True, result.get("error")
    figure = result["figures"][0]
    assert figure["figure"] is None, "a hooked figure previews as the file"
    assert figure["custom_preview"]["meta"]["finished_by_hooks"] is True
    assert HOOKED[-1]["purpose"] == "preview"

    out = tmp_path / "hooked.png"
    saved = plot_service.save_figure(db, spec, str(out), figure_index=0, dpi=50)
    assert saved["ok"] is True, saved.get("error")
    assert HOOKED[-1]["purpose"] == "save"
    assert HOOKED[-1]["path"].endswith(".png")


def test_before_hooks_style_the_preview_and_the_saved_file(project, tmp_path):
    db, path, _root = project
    described = plot_code_service.figure_hooks(path)
    assert "house_style" in described["before_candidates"]
    assert "house_style" not in described["candidates"]
    written = plot_code_service.figure_hooks(
        path, [{"function": "house_style", "when": "before", "colour": "#6e6259"}, {"function": "stamp_hook"}]
    )
    assert [(h["when"], h["problem"]) for h in written["hooks"]] == [("before", None), ("after", None)]
    # A parameter with no default is an option too.
    assert written["hooks"][0]["controls"][0]["name"] == "colour"
    assert written["hooks"][0]["option_values"] == {"colour": "#6e6259"}
    spec = plot_service.describe(db, "RawSignal")["spec"]
    result = plot_service.resolve_figures(db, spec, figure_index=0)
    assert result["ok"] is True, result.get("error")
    assert result["figures"][0]["custom_preview"]["kind"] == "image"
    saved = plot_service.save_figure(db, spec, str(tmp_path / "s.png"), figure_index=0, dpi=50)
    assert saved["ok"] is True, saved.get("error")
    assert [(h["purpose"], h["label_colour"]) for h in HOOKED] == [("preview", "#6e6259"), ("save", "#6e6259")]
    # Exported code holds the look it was exported with.
    assert "#6e6259" in plot_service.export_code(db, spec)["function_source"]


def test_a_figure_can_turn_the_hooks_off(project):
    db, path, _root = project
    plot_code_service.figure_hooks(path, [{"function": "stamp_hook"}])
    spec = plot_service.describe(db, "RawSignal")["spec"]
    spec["hooks"] = False
    result = plot_service.resolve_figures(db, spec, figure_index=0)
    assert result["ok"] is True
    assert result["figures"][0]["figure"] is not None  # interactive again
    assert HOOKED == []


def test_a_missing_hook_is_a_message_not_a_silent_skip(project):
    db, path, _root = project
    plot_code_service.figure_hooks(path, [{"function": "no_such_hook"}])
    spec = plot_service.describe(db, "RawSignal")["spec"]
    result = plot_service.resolve_figures(db, spec, figure_index=0)
    assert result["ok"] is False and "no_such_hook" in result["error"]


# ---------------------------------------------------------------------------
# New files
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind, name", [("plot_function", "plot_mine"), ("hook", "apply_mine")])
def test_new_file_writes_a_working_template(project, monkeypatch, kind, name):
    _db, path, root = project
    monkeypatch.setattr(pipeline_service, "refresh_module", lambda: {"ok": True})
    folders = plot_code_service.code_folders(path)
    result = plot_code_service.new_file(path, kind, name, folders[0]["path"])
    written = root / f"{name}.py"
    assert result["path"] == str(written) and result["function"] == name
    namespace: dict = {}
    exec(compile(written.read_text(), str(written), "exec"), namespace)
    assert callable(namespace[name])
    with pytest.raises(FileExistsError):
        plot_code_service.new_file(path, kind, name, folders[0]["path"])


def test_new_file_refuses_a_folder_outside_the_project_code(project, tmp_path_factory):
    _db, path, _root = project
    elsewhere = tmp_path_factory.mktemp("elsewhere")
    with pytest.raises(ValueError, match="code folders"):
        plot_code_service.new_file(path, "plot_function", "plot_x", str(elsewhere))


def test_undo_removes_a_new_plot_type_file(project, monkeypatch):
    """new_file notes its write (history guard test), so Ctrl Z takes the
    file away again and redo brings it back."""
    from scistack_gui.stores import history

    _db, path, root = project
    monkeypatch.setattr(pipeline_service, "refresh_module", lambda: {"ok": True})
    history.clear()
    folder = plot_code_service.code_folders(path)[0]["path"]
    with history.recording("new-plot-file", label="new plot code file", method="plot_new_file"):
        plot_code_service.new_file(path, "plot_function", "plot_undone", folder)
    written = root / "plot_undone.py"
    assert written.exists()
    assert history.undo("new-plot-file")["status"] == "ok"
    assert not written.exists()
    assert history.redo("new-plot-file")["status"] == "ok"
    assert written.exists()
    history.clear()
