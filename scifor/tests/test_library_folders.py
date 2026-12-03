"""Library FOLDERS are found where they lie (.claude/plan-library-file-sharing.md).

``scifor.project.discovery.authored_library_dirs`` is the one owner of "where
are this project's libraries?": ``libs/<name>/`` plus every library-shaped
folder that is a ``modules`` folder entry or directly inside one. No list
names them, so moving a library folder is a cut and paste, and a library
imported into a folder the project already uses needs no further step.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from scifor.project import machine, names
from scifor.project.discovery import (
    authored_library_dirs,
    is_library_folder,
    library_dir_conflicts,
    library_parent_in_scope,
)
from scifor.project.root import clear_project_root, set_project_root


def _library(parent: Path, name: str) -> Path:
    """The folder layout scidb.project.library.write_library produces."""
    folder = parent / name
    (folder / "src" / name).mkdir(parents=True)
    (folder / "pyproject.toml").write_text(f'[project]\nname = "{name}"\nversion = "0.1.0"\n')
    (folder / "src" / name / "__init__.py").write_text("")
    (folder / "src" / name / "scistack_entities.toml").write_text('variables = []\n\n[library]\n')
    return folder


def _project(tmp_path: Path, modules: "list[str]") -> Path:
    root = tmp_path / "project"
    root.mkdir()
    body = ", ".join(f'"{m}"' for m in modules)
    (root / "scistack.toml").write_text(f"modules = [{body}]\n")
    return root


@pytest.fixture
def machine_file(tmp_path, monkeypatch):
    path = tmp_path / "home" / ".scistack" / "machine.toml"
    monkeypatch.setenv(machine.MACHINE_FILE_ENV, str(path))
    machine._cache.clear()
    yield path
    machine._cache.clear()


def test_the_shape_test(tmp_path):
    lib = _library(tmp_path, "emg_tools")
    assert is_library_folder(lib)
    # An ordinary Python project with a src/ layout is not a library.
    plain = tmp_path / "plain"
    (plain / "src" / "plain").mkdir(parents=True)
    (plain / "pyproject.toml").write_text('[project]\nname = "plain"\n')
    assert not is_library_folder(plain)
    # Entities file without a [library] table: a project, not a library.
    (plain / "src" / "plain" / "scistack_entities.toml").write_text("variables = []\n")
    assert not is_library_folder(plain)


def test_libs_and_modules_folders_are_found(tmp_path, machine_file):
    code = tmp_path / "code"
    _library(code, "emg_tools")
    _library(code / "deeper" / "nested", "too_deep")  # not searched
    (code / "loose.py").write_text("x = 1\n")
    root = _project(tmp_path, [code.as_posix()])
    _library(root / "libs", "mine")

    found = dict(authored_library_dirs(root))
    assert found == {
        "emg_tools": (code / "emg_tools").resolve(),
        "mine": (root / "libs" / "mine").resolve(),
    }
    assert library_dir_conflicts(root) == {}
    assert library_parent_in_scope(root, code)
    assert library_parent_in_scope(root, root / "libs")
    assert not library_parent_in_scope(root, tmp_path / "elsewhere")


def test_a_modules_entry_that_is_itself_a_library(tmp_path, machine_file):
    lib = _library(tmp_path / "code", "emg_tools")
    root = _project(tmp_path, [lib.as_posix()])
    assert dict(authored_library_dirs(root)) == {"emg_tools": lib.resolve()}


def test_a_machine_root_entry_is_searched(tmp_path, machine_file):
    code = tmp_path / "shared_drive"
    _library(code, "emg_tools")
    machine_file.parent.mkdir(parents=True)
    machine_file.write_text(f'machine_id = "x"\n[roots]\nlab = "{code.as_posix()}"\n')
    machine._cache.clear()
    root = _project(tmp_path, ["{lab}", "{undefined_root}/x"])
    assert dict(authored_library_dirs(root)) == {"emg_tools": (code / "emg_tools").resolve()}


def test_moving_a_library_out_of_libs_is_a_cut_and_paste(tmp_path, machine_file):
    """User requirement (2026-12-02): libs/<name>/ moved into a folder the
    project lists under modules is the same library, found by name."""
    code = tmp_path / "code"
    code.mkdir()
    root = _project(tmp_path, [code.as_posix()])
    _library(root / "libs", "emg_tools")
    before = dict(authored_library_dirs(root))
    shutil.move(str(root / "libs" / "emg_tools"), str(code / "emg_tools"))
    after = dict(authored_library_dirs(root))
    assert set(before) == set(after) == {"emg_tools"}
    assert after["emg_tools"] == (code / "emg_tools").resolve()


def test_the_same_name_in_two_folders_is_used_from_neither(tmp_path, machine_file, caplog):
    code = tmp_path / "code"
    _library(code, "emg_tools")
    root = _project(tmp_path, [code.as_posix()])
    _library(root / "libs", "emg_tools")
    with caplog.at_level("ERROR"):
        assert authored_library_dirs(root) == []
    conflicts = library_dir_conflicts(root)
    assert set(conflicts) == {"emg_tools"} and len(conflicts["emg_tools"]) == 2
    assert "is in 2 folders" in caplog.text


def test_a_found_folder_is_a_library_of_the_project_without_a_packages_entry(tmp_path, machine_file):
    code = tmp_path / "code"
    _library(code, "emg_tools")
    root = _project(tmp_path, [code.as_posix()])
    set_project_root(root)
    names.clear_cache()
    try:
        assert "emg_tools" in names.library_packages()
        assert "emg_tools" in names.authored_libraries()
    finally:
        clear_project_root()
        names.clear_cache()
