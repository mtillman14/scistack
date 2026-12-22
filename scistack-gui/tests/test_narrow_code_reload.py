"""Creating or saving a glue node or a function re-reads that one file.

Each of these used to re-read the config, every Python module and every
MATLAB source: 12-22 s on a real project (scistack-debug.log, 2026-12-21/22).
Like test_narrow_reload.py, the tests count the expensive work instead of
timing it. The full reload stays for the cases where one file is not enough,
and those are asserted too.
"""

import pytest

import scistack_gui.project.registry as _registry
from scistack_gui.services import function_code_service as fcs
from scistack_gui.services import glue_service


@pytest.fixture
def full_reloads(monkeypatch):
    """Counts full Python loads; both full-reload entry points go through it."""
    calls = []
    real = _registry._load_file_modules
    monkeypatch.setattr(
        _registry,
        "_load_file_modules",
        lambda paths, *a, **k: (calls.append(len(paths)), real(paths, *a, **k))[1],
    )
    return calls


@pytest.fixture
def project(glue_project):
    """A project whose glue and functions directories are already configured."""
    assert glue_service.create_glue_node("first")["ok"]
    assert fcs.create_function("first_step")["ok"]
    return glue_project


KINDS = {
    "glue": (glue_service.create_glue_node, glue_service.update_glue_source, "glue_scale"),
    "function": (fcs.create_function, fcs.update_function_source, "scale"),
}


@pytest.fixture(params=sorted(KINDS))
def kind(request):
    return KINDS[request.param]


def test_create_and_save_reload_only_that_file(project, full_reloads, kind):
    from scicanonicalhash import compute_function_hash

    create, update, name = kind
    assert create(name)["ok"]
    before = _registry.lookup_function(name)
    old_hash = compute_function_hash(before)
    assert update(name, f"def {name}(value):\n    return value * 2\n")["ok"]

    after = _registry.lookup_function(name)
    assert after(3) == 6
    assert compute_function_hash(after) != old_hash, "the next run would skip"
    assert _registry.lookup_function("first_step") is not None, "other files survive"
    assert full_reloads == []


def test_a_broken_save_rolls_back_without_a_full_reload(project, full_reloads, kind):
    create, update, name = kind
    create(name)
    assert not update(name, f"def {name}(value)\n    return value\n")["ok"]
    # Compiles, then fails on import: this one leaves a .pyc behind.
    assert not update(name, f"import no_such_module_\ndef {name}(value):\n    return value\n")["ok"]

    assert _registry.lookup_function(name)(3) == 3
    assert not [e for e in _registry.get_load_errors() if name in e["source"]]
    assert full_reloads == []


def test_quick_saves_of_the_same_length_are_all_seen(project, kind):
    """A .pyc is matched by size and whole-second mtime."""
    create, update, name = kind
    create(name)
    for factor in range(2, 9):
        assert update(name, f"def {name}(value):\n    return value * {factor}\n")["ok"]
        assert _registry.lookup_function(name)(1) == factor


def test_a_created_file_is_still_there_after_a_full_refresh(project, kind):
    from scistack_gui.services.registry_reload_service import refresh_registries

    create, _, name = kind
    create(name)
    narrow = list(_registry._config.modules)
    refresh_registries()
    assert _registry.lookup_function(name) is not None
    assert sorted(_registry._config.modules) == sorted(narrow), "one answer, either way"


def test_the_first_one_configures_its_directory_with_a_full_reload(
    glue_project, full_reloads, kind
):
    create, _, name = kind
    assert create(name)["ok"]
    assert len(full_reloads) == 1
    assert _registry.lookup_function(name) is not None


def test_a_file_others_import_updates_its_importers(project, full_reloads):
    fcs.create_function("helper_fn")
    fcs.create_function("caller_fn")
    assert fcs.update_function_source(
        "caller_fn", "from helper_fn import helper_fn\ndef caller_fn(x):\n    return helper_fn(x)\n"
    )["ok"]
    assert full_reloads == []

    assert fcs.update_function_source("helper_fn", "def helper_fn(x):\n    return x * 10\n")["ok"]

    assert _registry.lookup_function("caller_fn")(1) == 10, "the importer kept the old code"
    assert len(full_reloads) == 1


def test_refresh_code_updates_importers(project):
    """The full reload re-ran the importing file but gave it the cached import."""
    from scistack_gui.services.registry_reload_service import refresh_registries

    out = fcs.create_function("helper_b")
    fcs.create_function("caller_b")
    fcs.update_function_source(
        "caller_b", "from helper_b import helper_b\ndef caller_b(x):\n    return helper_b(x)\n"
    )
    from pathlib import Path

    Path(out["path"]).write_text("def helper_b(x):\n    return x * 1000\n")  # in an editor
    refresh_registries()
    assert _registry.lookup_function("caller_b")(1) == 1000


def test_an_entities_file_parameter_still_wins(project):
    from scistack_gui.services.target_file_service import get_or_create_target_file, write_entity

    target, _ = get_or_create_target_file()
    assert write_entity(target, section="parameters", name="RATE", rendered="5") is None
    fcs.create_function("with_rate")
    fcs.update_function_source(
        "with_rate",
        "from scidb import Parameter\nRATE = Parameter(1)\ndef with_rate(x):\n    return x\n",
    )
    assert _registry.get_parameters_registry()["RATE"].value == 5


def test_a_matlab_glue_is_read_alone_once_its_directory_is_covered(project, full_reloads):
    glue_dir = _registry._config.glue_dir
    from scistack_gui.matlab import registry as matlab_registry

    _registry._config.matlab_sources.append(glue_dir / "glue_other.m")
    assert glue_service.create_glue_node("mat", language="matlab")["ok"]
    assert "glue_mat" in matlab_registry.get_all_function_names()
    assert full_reloads == []


# -- Right-click a node -> "Refresh from file" --------------------------------


def _refresh(client, name):
    return client.post(f"/api/functions/{name}/refresh-source").json()


def test_refresh_from_file_picks_up_an_outside_edit(client, project, full_reloads, kind):
    from pathlib import Path

    create, _, name = kind
    path = Path(create(name)["path"])
    path.write_text(f"def {name}(value):\n    return value + 41\n")
    out = _refresh(client, name)
    assert out["ok"], out
    assert _registry.lookup_function(name)(1) == 42
    assert full_reloads == []


def test_refresh_from_file_works_for_a_hand_written_module(client, project, full_reloads):
    from scistack_gui.services.registry_reload_service import refresh_registries

    own = project / "own.py"
    own.write_text("def mine(x):\n    return 1\n")
    toml = project / "scistack.toml"
    toml.write_text(toml.read_text().replace("modules = []", 'modules = ["own.py"]'))
    refresh_registries()
    full_reloads.clear()
    own.write_text("def mine(x):\n    return 2\n")
    assert _refresh(client, "mine")["ok"]
    assert _registry.lookup_function("mine")(0) == 2
    assert full_reloads == []


def test_refresh_reports_a_broken_file_keeps_it_and_recovers(client, project, kind):
    from pathlib import Path

    create, _, name = kind
    path = Path(create(name)["path"])
    broken = f"def {name}(value)\n    return value\n"
    path.write_text(broken)
    out = _refresh(client, name)
    assert not out["ok"] and "SyntaxError" in out["error"]
    assert path.read_text() == broken, "the user's own edit is never rolled back"

    path.write_text(f"def {name}(value):\n    return 7\n")
    assert _refresh(client, name)["ok"]
    assert _registry.lookup_function(name)(0) == 7


def test_refresh_refuses_a_function_with_no_project_file(client, project, full_reloads):
    assert "library" in _refresh(client, "numpy.mean")["error"]
    assert "built in" in _refresh(client, "len")["error"]
    assert full_reloads == []


def test_refresh_and_code_panel_find_a_matlab_glue_file(client, project, full_reloads):
    """Its path was read from an attribute MatlabFunctionInfo does not have."""
    from pathlib import Path

    from scistack_gui.matlab import registry as matlab_registry

    _registry._config.matlab_sources.append(_registry._config.glue_dir / "glue_other.m")
    path = Path(glue_service.create_glue_node("mat", language="matlab")["path"])
    assert glue_service.read_glue_source("glue_mat")["editable"]
    path.write_text("function out = glue_mat(value, extra)\n    out = value;\nend\n")
    assert _refresh(client, "glue_mat")["ok"]
    assert matlab_registry.get_matlab_function("glue_mat").params == ["value", "extra"]
    assert full_reloads == []
