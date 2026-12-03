"""The .scimodule library file: pack / unpack / origin
(.claude/plan-library-file-sharing.md, scidb.project.library).

A .scimodule is a library FOLDER zipped byte for byte (the archive format
scidb.project.archive owns), so what an Import unzips is exactly what the
exporter's project used: Python, MATLAB, pipelines and declarations alike.
"""

from __future__ import annotations

import json
import zipfile

import pytest

from scidb.project import archive, library
from scidb.project.library import (
    ORIGIN_FILE,
    LibraryError,
    changed_since_import,
    create_library,
    describe_scimodule,
    library_folder_files,
    make_document,
    pack,
    read_origin,
    unpack,
)
from scifor.project.discovery import is_library_folder

LIB = "scidb_scimod_t1"


def _doc(name="pre"):
    return make_document(name, "p1", [{"pipeline_id": "p1", "name": name}], {"nodes": []})


def _library(tmp_path, name=LIB, *, python=True, matlab=True):
    files = {}
    if python:
        files["filters.py"] = b"def bandpass(x):\n    return x\n"
    if matlab:
        files[f"matlab/+{name}/lowpass.m"] = b"function y = lowpass(x)\ny = x;\nend\n"
    dest = tmp_path / "author" / "libs" / name
    create_library(
        dest, name, files=files, documents=[_doc("pre")], variables=["RawEMG"],
        parameters={"CUTOFF": [20]}, path_inputs={"Raw": ["{subject}.csv"]},
        schema_keys=["subject"], derived_from=["lab_emg"],
    )
    return dest


def test_round_trip_is_byte_identical_with_python_matlab_and_pipelines(tmp_path):
    folder = _library(tmp_path)
    # Build / editor leftovers are not the library.
    (folder / "dist").mkdir()
    (folder / "dist" / "x.whl").write_bytes(b"wheel")
    (folder / "src" / LIB / "__pycache__").mkdir()
    (folder / "src" / LIB / "__pycache__" / "filters.cpython-311.pyc").write_bytes(b"pyc")

    out = tmp_path / "out" / "emg"  # extension appended
    packed = pack(folder, out)
    assert packed.path.name == f"emg{library.SCIMODULE_EXTENSION}"
    assert f"src/{LIB}/matlab/+{LIB}/lowpass.m" in packed.files
    assert f"src/{LIB}/pipelines/pre.json" in packed.files
    assert f"src/{LIB}/scistack_entities.toml" in packed.files
    assert not any(f.startswith("dist/") or "__pycache__" in f for f in packed.files)

    report = unpack(packed.path, tmp_path / "recipient")
    target = tmp_path / "recipient" / LIB
    assert report.folder == target.resolve()
    assert library_folder_files(target) == library_folder_files(folder)
    assert is_library_folder(target)
    assert report.derived_from == ["lab_emg"]
    origin = read_origin(target)
    assert origin["library"] == LIB and origin["file"] == packed.path.name
    assert origin["archive_sha256"] == packed.sha256
    assert changed_since_import(target) == []


def test_a_matlab_only_library_packs_and_unpacks(tmp_path):
    folder = _library(tmp_path, python=False)
    packed = pack(folder, tmp_path / "m.scimodule")
    unpack(packed.path, tmp_path / "r")
    assert (tmp_path / "r" / LIB / "src" / LIB / "matlab" / f"+{LIB}" / "lowpass.m").is_file()


def test_the_origin_file_is_never_packed(tmp_path):
    """An imported library exported again: the origin describes THIS copy."""
    packed = pack(_library(tmp_path), tmp_path / "a.scimodule")
    unpack(packed.path, tmp_path / "r")
    again = pack(tmp_path / "r" / LIB, tmp_path / "b.scimodule")
    assert ORIGIN_FILE not in again.files


def test_import_never_replaces_an_existing_folder(tmp_path):
    packed = pack(_library(tmp_path), tmp_path / "a.scimodule")
    unpack(packed.path, tmp_path / "r")
    with pytest.raises(LibraryError, match="unchanged since it was imported"):
        unpack(packed.path, tmp_path / "r")
    edited = tmp_path / "r" / LIB / "src" / LIB / "filters.py"
    edited.write_text("def bandpass(x):\n    return 2 * x\n")
    with pytest.raises(LibraryError, match="changed since it was imported"):
        unpack(packed.path, tmp_path / "r")
    assert "2 * x" in edited.read_text()  # nothing was written
    info = describe_scimodule(packed.path, tmp_path / "r")
    assert info["exists"] and "changed since it was imported" in info["problem"]
    assert describe_scimodule(packed.path, tmp_path / "elsewhere")["problem"] is None


def test_changed_since_import_names_changed_added_and_removed_files(tmp_path):
    packed = pack(_library(tmp_path), tmp_path / "a.scimodule")
    unpack(packed.path, tmp_path / "r")
    pkg = tmp_path / "r" / LIB / "src" / LIB
    (pkg / "filters.py").write_text("changed\n")
    (pkg / "new.py").write_text("x = 1\n")
    (pkg / "pipelines" / "pre.json").unlink()
    assert changed_since_import(tmp_path / "r" / LIB) == [
        f"src/{LIB}/filters.py", f"src/{LIB}/new.py", f"src/{LIB}/pipelines/pre.json",
    ]
    assert changed_since_import(_library(tmp_path, name="scidb_scimod_t2")) is None


def test_a_tampered_or_foreign_file_is_refused(tmp_path):
    packed = pack(_library(tmp_path), tmp_path / "a.scimodule")
    with zipfile.ZipFile(packed.path) as zf:
        members = {n: zf.read(n) for n in zf.namelist()}
    member = f"library/src/{LIB}/filters.py"
    members[member] = b"import os\n"
    tampered = tmp_path / "t.scimodule"
    with zipfile.ZipFile(tampered, "w") as zf:
        for n, data in members.items():
            zf.writestr(n, data)
    with pytest.raises(LibraryError, match="does not match its recorded hash"):
        unpack(tampered, tmp_path / "r")
    assert not (tmp_path / "r" / LIB).exists()

    manifest = json.loads(members[archive.MANIFEST])
    manifest["format_version"] = 99
    old = tmp_path / "v.scimodule"
    with zipfile.ZipFile(old, "w") as zf:
        for n, data in {**members, archive.MANIFEST: json.dumps(manifest).encode()}.items():
            zf.writestr(n, data)
    with pytest.raises(LibraryError, match="format 99"):
        unpack(old, tmp_path / "r")

    (tmp_path / "plain.txt").write_text("hello")
    with pytest.raises(LibraryError, match="not a SciStack library file"):
        unpack(tmp_path / "plain.txt", tmp_path / "r")


def test_a_project_bundle_is_not_a_library_file(tmp_path):
    """The two file types share the archive format; the manifest says which."""
    path = tmp_path / "p.sciproject"
    sections = {"config": {"scistack.toml": b""}}
    archive.write_archive(path, {"format_version": library.SCIMODULE_FORMAT_VERSION,
                                 "sections": archive.section_hashes(sections)}, sections)
    with pytest.raises(LibraryError, match="not a SciStack library file"):
        unpack(path, tmp_path / "r")


def test_a_library_folder_holds_no_absolute_paths(tmp_path):
    """Moving a library folder must be a cut and paste: nothing inside it may
    name where it is."""
    folder = _library(tmp_path)
    for rel, data in library_folder_files(folder).items():
        text = data.decode("utf-8", "replace")
        assert str(tmp_path) not in text and tmp_path.as_posix() not in text, rel
