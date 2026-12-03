"""⇧ Export / Import of a library file (.scimodule), at the service level
(.claude/plan-library-file-sharing.md).

Export = ⇪ Share (or publish) + zip the library folder, so the file is
exactly what the project now uses. Import = unzip into a folder the user
picks; the project then finds the library by its FOLDER
(``scifor.project.discovery.authored_library_dirs``), exactly as one it made in
``libs/``. Moving a library folder is a cut and paste.

Uses the on-disk project of ``test_library_share.py`` (Python + MATLAB code,
a Parameter and a PathInput, submodule "emg").
"""

from __future__ import annotations

import shutil
import sys

import pytest

from scistack_gui.stores import pipeline_store as ps
from tests.test_library_share import LIB, project  # noqa: F401 -- the fixture


@pytest.fixture(autouse=True)
def _forget_library_paths(tmp_path):
    yield
    for p in list(sys.path):  # library folders joined sys.path
        if str(tmp_path) in p:
            sys.path.remove(p)
    for name in list(sys.modules):
        if name.split(".")[0] == LIB:
            sys.modules.pop(name, None)


def _export(project, out, name=LIB):  # noqa: F811
    from scistack_gui.services.library_authoring import export_library

    _, db, pid = project
    return export_library(db, pid, name, out)


def _reload(db):
    from scifor.project import names

    from scistack_gui.runtime.db import get_db_path
    from scistack_gui.services.library_service import sync_libraries
    from scistack_gui.services.registry_reload_service import reload_registries_from_disk

    names.clear_cache()
    reload_registries_from_disk(get_db_path())
    return sync_libraries(db)


def _labels(db, pid):
    return sorted(str(n.get("label")) for n in ps.get_manual_nodes(db, pid).values())


def _row(db, lib=LIB):
    from scistack_gui.services.library_service import list_libraries

    return [r for r in list_libraries(db) if r["library"] == lib]


def test_export_writes_the_library_then_the_file(project, tmp_path):  # noqa: F811
    from scidb.project.library import library_folder_files, read_scimodule
    from scifor.project.names import authored_libraries

    root, db, pid = project
    out = _export(project, tmp_path / "out" / "emg.scimodule")
    assert out["report"]["action"] == "share"
    folder = root / "libs" / LIB
    file = tmp_path / "out" / "emg.scimodule"
    assert out["file"]["path"] == str(file) and file.is_file()
    # The file IS the folder the project now uses, Python and MATLAB alike.
    manifest, files = read_scimodule(file)
    assert manifest["library"] == LIB
    assert files == library_folder_files(folder)
    assert f"src/{LIB}/matlab/+{LIB}/envelope_t10b.m" in files
    assert LIB in authored_libraries()
    assert ps.library_owner(db, pid)["library"] == LIB
    assert _row(db)[0]["folder"] == str(folder.resolve())


def test_export_again_publishes_into_the_library_first(project, tmp_path):  # noqa: F811
    first = _export(project, tmp_path / "a.scimodule")
    again = _export(project, tmp_path / "b.scimodule", name="")
    assert first["report"]["action"] == "share"
    assert again["report"]["action"] == "publish"
    assert (tmp_path / "b.scimodule").is_file()


def test_a_refused_export_writes_no_file(project, tmp_path):  # noqa: F811
    from scistack_gui.services.library_authoring import AuthoringRefused

    with pytest.raises(AuthoringRefused, match="already importable"):
        _export(project, tmp_path / "x.scimodule", name="json")
    assert not (tmp_path / "x.scimodule").exists()
    with pytest.raises(AuthoringRefused, match="absolute"):
        _export(project, "relative.scimodule")


def test_moving_the_library_folder_is_a_cut_and_paste(project, tmp_path):  # noqa: F811
    """User requirement: libs/<name>/ moved into a folder listed under
    modules is the same library; nothing else changes."""
    from scifor.project.names import authored_libraries

    from scistack_gui.project.config import add_path
    from scistack_gui.runtime.db import get_db_path

    root, db, pid = project
    _export(project, tmp_path / "a.scimodule")
    labels_before = _labels(db, pid)
    code = tmp_path / "code"
    code.mkdir()
    add_path(get_db_path(), code)
    shutil.move(str(root / "libs" / LIB), str(code / LIB))
    _reload(db)
    assert LIB in authored_libraries()  # still editable here
    assert ps.library_owner(db, pid)["library"] == LIB  # same pipeline, same owner
    assert _row(db)[0]["folder"] == str((code / LIB).resolve())
    assert _labels(db, pid) == labels_before  # still emglib_t10b.filter_emg etc.


def test_import_unzips_into_a_folder_and_the_project_uses_it(project, tmp_path):  # noqa: F811
    """A recipient: the library is not here yet (its folder moved away), the
    file is imported into a new code folder, and the project finds it."""
    from scidb.project.library import LibraryError

    from scistack_gui.services.library_service import describe_library_file, import_library_file

    root, db, pid = project
    _export(project, tmp_path / "emg.scimodule")
    shutil.move(str(root / "libs" / LIB), str(tmp_path / "away"))  # out of every code folder
    code = tmp_path / "code"
    code.mkdir()

    info = describe_library_file(str(tmp_path / "emg.scimodule"), str(code))
    assert info["library"] == LIB and info["problem"] is None and info["in_scope"] is False

    out = import_library_file(db, str(tmp_path / "emg.scimodule"), str(code), add_to_modules=True)
    assert out["used"] is True and out["added_to_modules"] == str(code)
    assert out["warnings"] == []
    row = _row(db)[0]
    assert row["authored"] and row["folder"] == str((code / LIB).resolve())
    assert row["origin"]["file"] == "emg.scimodule" and row["origin"]["changed"] == []
    assert [p["name"] for p in row["pipelines"]] == ["emg"]

    # Edit it here: the row says so. Import again: refused, nothing replaced.
    steps = code / LIB / "src" / LIB / "steps.py"
    steps.write_text(steps.read_text() + "\n# edited\n")
    assert _row(db)[0]["origin"]["changed"] == [f"src/{LIB}/steps.py"]
    with pytest.raises(LibraryError, match="changed since it was imported"):
        import_library_file(db, str(tmp_path / "emg.scimodule"), str(code))
    assert "# edited" in steps.read_text()


def test_import_without_adding_the_folder_is_not_used(project, tmp_path):  # noqa: F811
    from scistack_gui.services.library_service import import_library_file

    root, db, pid = project
    _export(project, tmp_path / "emg.scimodule")
    shutil.move(str(root / "libs" / LIB), str(tmp_path / "away"))
    out = import_library_file(db, str(tmp_path / "emg.scimodule"), str(tmp_path / "elsewhere"))
    assert out["used"] is False and out["added_to_modules"] is None
    assert "not one of this project's code folders" in out["warnings"][0]


def test_the_same_library_in_two_folders_is_reported_and_used_from_neither(project, tmp_path):  # noqa: F811
    from scistack_gui.services.library_service import import_library_file

    root, db, pid = project
    _export(project, tmp_path / "emg.scimodule")  # libs/LIB stays
    code = tmp_path / "code"
    code.mkdir()
    out = import_library_file(db, str(tmp_path / "emg.scimodule"), str(code), add_to_modules=True)
    assert out["used"] is False
    assert any("is now in 2 folders" in w for w in out["warnings"])
    rows = _row(db)
    assert len(rows) == 1 and "Neither is used" in rows[0]["errors"][0]


def test_stop_using_refuses_a_library_found_by_its_folder(project, tmp_path):  # noqa: F811
    from scistack_gui.api.libraries import LibraryName, _remove_library

    root, db, pid = project
    _export(project, tmp_path / "emg.scimodule")
    with pytest.raises(ValueError, match="move that folder out"):
        _remove_library(db, LibraryName(name=LIB))


def test_a_library_inside_a_modules_folder_is_never_loose_project_code(tmp_path):
    """Before: a modules folder entry swept a library's .py files in as bare
    project code (bandpass, not emg_tools.bandpass) and its .m files twice.
    Now the folder walk leaves a library folder to the library loader."""
    from scidb.project.library import create_library, make_document

    from scistack_gui.project.config import load_config

    code = tmp_path / "code"
    code.mkdir()
    (code / "loose.py").write_text("def mine(x):\n    return x\n")
    (code / "helper.m").write_text("function y = helper(x)\ny = x;\nend\n")
    doc = make_document("pre", "p1", [{"pipeline_id": "p1", "name": "pre"}], {"nodes": []})
    create_library(
        code / "emg_lf_t1", "emg_lf_t1", documents=[doc],
        files={"filters.py": b"def bandpass(x):\n    return x\n",
               "matlab/+emg_lf_t1/lowpass.m": b"function y = lowpass(x)\ny = x;\nend\n"},
    )
    root = tmp_path / "proj"
    root.mkdir()
    (root / "scistack.toml").write_text(
        f'modules = ["{code.as_posix()}"]\n\n[matlab]\nsources = ["{code.as_posix()}"]\n'
    )
    config = load_config(root, root / "p.duckdb")
    assert [p.name for p in config.modules] == ["loose.py"]
    assert "emg_lf_t1" in config.packages
    lowpass = [p for p in config.matlab_sources if p.name == "lowpass.m"]
    assert len(lowpass) == 1  # once, from the library loader
    assert any(p.name == "helper.m" for p in config.matlab_sources)
