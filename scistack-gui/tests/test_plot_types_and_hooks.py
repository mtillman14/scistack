"""Plot types and figure hooks in the GUI (.claude/plan-plot-types-first-class.md).

Integration tests over a real database and a real project config:

* a variable's Chart grid lists the project's plot types, and a plot type
  drawn from a variable binds its slots from the spec (no canvas node);
* plot types and hooks stay off the sidebar palette;
* an unchosen slot is a message that names the Data group, and the report
  still carries the slot picker;
* the project's figure hooks finish the preview and the saved file by the
  same call, a figure can turn them off, and the list is read and written
  through ``plot_figure_hooks``;
* "New plot type" writes a working template into a code folder.
"""

from __future__ import annotations

import json

import pytest

pytest.importorskip("scistackplot")
matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

from scistack_gui.project import registry as _registry  # noqa: E402
from scistack_gui.services import (  # noqa: E402
    custom_plot_service,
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
                   "path": context.path if context else None})
    fig.text(0.99, 0.01, footer, ha="right")


FUNCTIONS = {"plot_dots": plot_dots, "plot_pairs": plot_pairs, "stamp_hook": stamp_hook}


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


def test_a_variables_grid_lists_the_projects_plot_types(project):
    db, _path, _root = project
    caps = plot_service.describe(db, "RawSignal")["capabilities"]
    listed = {k["function"]: k for k in caps["kinds"] if "function" in k}
    assert set(listed) == {"plot_dots", "plot_pairs"}
    assert listed["plot_dots"]["type"]["options"][0]["name"] == "size"
    assert listed["plot_dots"]["id"] == "custom:plot_dots"


def test_plot_types_and_hooks_are_not_on_the_palette(project):
    registry = pipeline_service.get_registry()
    assert not {"plot_dots", "plot_pairs", "stamp_hook"} & set(registry["sidebar_functions"])
    assert {"plot_dots", "plot_pairs"} <= set(registry["plot_types"])
    # still known, so a node already on the canvas resolves
    assert "plot_dots" in registry["functions"]


def test_a_plot_type_draws_from_a_variable_with_its_options(project):
    db, _path, _root = project
    spec = _variable_spec(db, options={"size": 4})
    result = plot_service.resolve_figures(db, spec, figure_index=0)
    assert result["ok"] is True, result.get("error")
    assert result["figures"][0]["custom_preview"]["kind"] == "plotly"  # converted from the finished file (render.mpl_plotly)
    assert CALLS[-1]["size"] == 4.0
    assert "y" in CALLS[-1]["y"].columns
    json.dumps(result)


def test_an_unchosen_slot_names_the_data_group_and_offers_the_picker(project):
    db, _path, _root = project
    spec = _variable_spec(db, function="plot_pairs")
    caps = plot_service.capabilities_for(db, spec)
    assert "under Data" in caps["custom"]["reason"]
    assert caps["custom"]["slots"][0]["param"] == "x"
    result = plot_service.resolve_figures(db, spec, figure_index=0)
    assert result["ok"] is False and "under Data" in result["error"]


def test_a_missing_plot_type_is_a_message(project):
    db, _path, _root = project
    result = plot_service.resolve_figures(db, _variable_spec(db, function="plot_gone"), figure_index=0)
    assert result["ok"] is False and "plot_gone" in result["error"]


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


@pytest.mark.parametrize("kind, name", [("plot_type", "plot_mine"), ("hook", "apply_mine")])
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
        plot_code_service.new_file(path, "plot_type", "plot_x", str(elsewhere))


def test_opening_a_figure_level_node_is_unchanged(project):
    """Decision 4: a figure-level plot_ function still opens from its node."""
    assert custom_plot_service.is_custom(
        {"layers": [{"name": "plot_x", "kind": "custom", "custom": {"function": "plot_x"}}]}
    )


def test_undo_removes_a_new_plot_type_file(project, monkeypatch):
    """new_file notes its write (history guard test), so Ctrl Z takes the
    file away again and redo brings it back."""
    from scistack_gui.stores import history

    _db, path, root = project
    monkeypatch.setattr(pipeline_service, "refresh_module", lambda: {"ok": True})
    history.clear()
    folder = plot_code_service.code_folders(path)[0]["path"]
    with history.recording("new-plot-file", label="new plot code file", method="plot_new_file"):
        plot_code_service.new_file(path, "plot_type", "plot_undone", folder)
    written = root / "plot_undone.py"
    assert written.exists()
    assert history.undo("new-plot-file")["status"] == "ok"
    assert not written.exists()
    assert history.redo("new-plot-file")["status"] == "ok"
    assert written.exists()
    history.clear()
