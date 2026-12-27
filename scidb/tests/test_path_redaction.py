"""Hiding PathInput locations at export (issue #16, plan-pathinput-anonymity).

The promises, by default: the exporter's folders are in NO bundle member
(declarations, config, manifest, history text), PathInput names, template
shapes and root names survive, and a folder left in code refuses the export
and writes nothing. ``include_path_locations`` leaves everything as it is.
"""

from __future__ import annotations

import json
import zipfile

import duckdb
import pytest

from scidb.project import bundle
from scidb.project.bundle import (
    BundleError, ExportOptions, ExportReport, export_project, import_project, read_bundle,
)
from scidb.project.init import init_project

import scifor as _scifor
from scifor.pathinput import PathInput, split_template_location

from test_bundle import CodeLikeSection, SCHEMA

ROOT_FOLDER = "/exporter/data"
ENTITIES = (
    'variables = []\n\n[parameters]\n\n[path_inputs]\n'
    f'RAW = {{ template = "{{subject}}/{{session}}.csv", root_folder = "{ROOT_FOLDER}" }}\n'
    'ABS = { template = "/Volumes/Lab/Study/{subject}/a.csv", '
    'aliases = { subject = { S1 = ["Subj1"] } }, key_regex = { subject = "S\\\\d+" } }\n'
    'NOTES = "{subject}.txt"\n'
)


class EntitiesSection(CodeLikeSection):
    def __init__(self, extra=None):
        super().__init__()
        self.extra = extra or {}

    def export(self, ctx):
        return {"src/gait/scistack_entities.toml": ENTITIES.encode(), **self.extra}


@pytest.fixture
def project(tmp_path):
    from scidb import configure_database
    from scidb.store.database import clear_current_database

    _scifor.set_schema([])
    root = tmp_path / "gait"
    init_project(root)
    db = configure_database(root / "gait.duckdb", SCHEMA)
    (root / "scistack.toml").write_text(
        f'modules = ["{root.resolve().as_posix()}/scripts"]\n'
        'entities_file = "src/gait/scistack_entities.toml"\n'
    )
    # What history holds: a PathInput spec with its root, and free text quoting a path.
    spec = PathInput("{subject}/{session}.csv", name="RAW", root_folder=ROOT_FOLDER).to_spec()
    db._duck.execute(
        "INSERT INTO _constant VALUES ('r1', ?, 'PathInput', 'h1'), ('r2', ?, 'str', 'h2')",
        [spec, f"could not open {ROOT_FOLDER}/S01/BL.csv under {root.resolve().as_posix()}"],
    )
    yield root, db
    db.close()
    clear_current_database()
    _scifor.set_schema([])


def _export(project, tmp_path, *, hide, section=None, report=None):
    root, db = project
    return export_project(
        root, db, tmp_path / "out" / "gait",
        options=ExportOptions(include_path_locations=not hide),
        providers=[section or EntitiesSection()],
        report=report,
    )


def _all_text(out) -> str:
    """Every member that is text, joined; the Parquet members are read as tables."""
    with zipfile.ZipFile(out) as zf:
        return "\n".join(
            zf.read(n).decode("utf-8") for n in zf.namelist() if not n.endswith(".parquet")
        )


def _constant_rows(out) -> dict:
    b = read_bundle(out)
    path = out.parent / "constant.parquet"
    path.write_bytes(b.sections["history"]["_constant.parquet"])
    return dict(duckdb.connect().execute(
        "SELECT record_id, value_repr FROM read_parquet(?)", [path.as_posix()]
    ).fetchall())


def test_split_template_location():
    assert split_template_location("/Volumes/Lab/Study/{subject}/a.csv") == (
        "/Volumes/Lab/Study", "{subject}/a.csv")
    assert split_template_location("Y:\\Lab\\{subject}\\a.csv") == ("Y:/Lab", "{subject}/a.csv")
    assert split_template_location("//srv/share/x/{subject}.csv") == ("//srv/share/x", "{subject}.csv")
    assert split_template_location("/data/all/a.csv") == ("/data/all", "a.csv")
    assert split_template_location("{subject}/a.csv") == ("", "{subject}/a.csv")


def test_hide_removes_every_folder_but_keeps_names_and_shapes(project, tmp_path):
    root, _ = project
    report = ExportReport()
    out = _export(project, tmp_path, hide=True, report=report)

    text = _all_text(out)
    for secret in (ROOT_FOLDER, "/Volumes/Lab", root.resolve().as_posix()):
        assert secret not in text
    constants = _constant_rows(out)
    for secret in (ROOT_FOLDER, root.resolve().as_posix()):
        assert all(secret not in v for v in constants.values())

    entities = bundle._toml_loads(read_bundle(out).sections["code"]["src/gait/scistack_entities.toml"].decode())
    pis = entities["path_inputs"]
    # A data folder is still asked for, by a name that says nothing about it.
    assert pis["RAW"] == {"template": "{subject}/{session}.csv", "root_folder": "{gait_data}"}
    assert pis["ABS"]["root_folder"] == "{gait_data_2}"
    assert pis["NOTES"] == "{subject}.txt"
    assert pis["ABS"]["template"] == "{subject}/a.csv"
    assert pis["ABS"]["aliases"] == {"subject": {"S1": ["Subj1"]}}
    assert pis["ABS"]["key_regex"] == {"subject": "S\\d+"}
    assert pis["NOTES"] == "{subject}.txt"

    spec = json.loads(constants["r1"])
    assert spec["name"] == "RAW" and spec["root_folder"] == "{gait_data}"
    assert "<PathInput RAW>" in constants["r2"]

    manifest = read_bundle(out).manifest
    assert "root" not in manifest["project"]
    assert manifest["options"]["include_path_locations"] is False
    assert manifest["data_folders"] == {}
    assert {name for _, name in report.redaction["hidden"]} >= {"RAW", "ABS"}
    # The report never repeats the folders it hides.
    assert ROOT_FOLDER not in json.dumps(report.to_dict())


def test_preserve_is_unchanged(project, tmp_path):
    root, _ = project
    out = _export(project, tmp_path, hide=False)
    text = _all_text(out)
    assert ROOT_FOLDER in text
    assert read_bundle(out).manifest["project"]["root"] == root.resolve().as_posix()
    assert _constant_rows(out)["r1"].count(ROOT_FOLDER) == 1


def test_locations_are_left_out_by_default():
    assert ExportOptions().include_path_locations is False


def test_the_live_database_is_not_touched(project, tmp_path):
    _, db = project
    _export(project, tmp_path, hide=True)
    value = db._duck.fetchone("SELECT value_repr FROM _constant WHERE record_id = 'r1'")[0]
    assert ROOT_FOLDER in value


def test_a_folder_left_in_code_refuses_the_export_and_writes_nothing(project, tmp_path):
    section = EntitiesSection(extra={"src/gait/inputs.py": f'DATA = "{ROOT_FOLDER}/raw"\n'.encode()})
    with pytest.raises(BundleError) as err:
        _export(project, tmp_path, hide=True, section=section)
    assert "src/gait/inputs.py" in str(err.value) and "PathInput RAW" in str(err.value)
    # The refusal names the place, not the folder.
    assert ROOT_FOLDER not in str(err.value)
    assert not (tmp_path / "out").exists() or not list((tmp_path / "out").iterdir())


def test_import_of_a_hidden_bundle_asks_per_folder_and_fills_machine_toml(project, tmp_path, pin_machine_file):
    from scifor.project import machine

    out = _export(project, tmp_path, hide=True)
    project[1].close()
    info = bundle.preview(out, providers=[EntitiesSection()])
    assert info["exported_root"] is None
    assert [(r["name"], r["path_inputs"], r["was"], r["here"]) for r in info["roots"]] == [
        ("gait_data", ["RAW"], None, None), ("gait_data_2", ["ABS"], None, None),
    ]
    report = import_project(
        out, tmp_path / "copy", providers=[EntitiesSection()], path_roots={"gait_data": "/mine/raw"},
    )
    roots = {r["name"]: (r["folder"], r["status"]) for r in report.sections["path_inputs"]["roots"]}
    assert roots == {"gait_data": ("/mine/raw", "set"), "gait_data_2": (None, "not set")}
    assert machine.machine_config().roots == {"gait_data": "/mine/raw"}
    text = (tmp_path / "copy/src/gait/scistack_entities.toml").read_text()
    assert "/mine/raw" not in text
    entities = bundle._toml_loads(text)
    assert entities["path_inputs"]["RAW"]["root_folder"] == "{gait_data}"
    assert entities["path_inputs"]["ABS"]["key_regex"] == {"subject": "S\\d+"}


ROOTED = (
    'variables = []\n\n[parameters]\n\n[path_inputs]\n'
    'A = { template = "{subject}/a.csv", root_folder = "{study}" }\n'
    'B = { template = "{subject}/b.csv", root_folder = "{study}" }\n'
    'C = { template = "{subject}/c.csv", root_folder = "{lab}/deep/raw" }\n'
)


class RootedSection(CodeLikeSection):
    def __init__(self, inside=None):
        super().__init__()
        self.text = ROOTED + (
            f'D = {{ template = "{{subject}}/d.csv", root_folder = "{inside}" }}\n' if inside else ""
        )

    def export(self, ctx):
        return {"src/gait/scistack_entities.toml": self.text.encode()}


def test_a_named_root_keeps_its_name_and_hides_its_folder_everywhere(project, tmp_path):
    from scifor.project import machine

    root, db = project
    machine.set_root("study", "/exporter/study")
    machine.set_root("lab", "/exporter/lab")
    db._duck.execute("INSERT INTO _run_path_folder VALUES ('run1', 'A', '/exporter/last_year')")
    db._duck.execute(
        "INSERT INTO _constant VALUES ('r3', 'read /exporter/study/S1 and /exporter/last_year/S1', 'str', 'h3')"
    )
    section = RootedSection(inside=f"{root.resolve().as_posix()}/data")
    out = _export(project, tmp_path, hide=True, section=section)

    pis = bundle._toml_loads(read_bundle(out).sections["code"]["src/gait/scistack_entities.toml"].decode())["path_inputs"]
    assert pis["A"]["root_folder"] == pis["B"]["root_folder"] == "{study}"
    assert pis["C"]["root_folder"] == "{gait_data}"  # "{lab}/deep/raw" says where
    assert (pis["D"]["template"], pis["D"]["root_folder"]) == ("{subject}/d.csv", "data")  # in the project: no named root
    path = out.parent / "folders.parquet"
    path.write_bytes(read_bundle(out).sections["history"]["_run_path_folder.parquet"])
    assert duckdb.connect().execute("SELECT count(*) FROM read_parquet(?)", [path.as_posix()]).fetchone() == (0,)
    assert "/exporter" not in _constant_rows(out)["r3"]
    assert "/exporter" not in _all_text(out)


def test_included_locations_are_shown_but_never_used(project, tmp_path, pin_machine_file):
    from scifor.project import machine

    machine.set_root("study", "/exporter/study")
    out = _export(project, tmp_path, hide=False, section=RootedSection())
    project[1].close()
    machine.set_root("study", "/other/project", replace=True)  # the recipient has the name already
    info = bundle.preview(out, providers=[RootedSection()])
    study = next(r for r in info["roots"] if r["name"] == "study")
    assert (study["was"], study["here"]) == ("/exporter/study", "/other/project")
    assert study["path_inputs"] == ["A", "B"]

    report = import_project(
        out, tmp_path / "copy", providers=[RootedSection()], path_roots={"study": "/mine/study"},
    )
    # The other project keeps its folder; this one gets a new name, once for both.
    assert machine.machine_config().roots == {"study": "/other/project", "study_2": "/mine/study"}
    pis = bundle._toml_loads((tmp_path / "copy/src/gait/scistack_entities.toml").read_text())["path_inputs"]
    assert pis["A"]["root_folder"] == pis["B"]["root_folder"] == "{study_2}"
    assert "/exporter" not in str(report.sections["path_inputs"])


def test_two_written_folders_with_the_same_last_name_stay_two(tmp_path):
    arm = {"aliases": {}, "key_regex": {}}
    declared = {
        "A": [{**arm, "template": "a.csv", "root_folder": "/one/raw"}],
        "B": [{**arm, "template": "b.csv", "root_folder": "/two/raw"}],
        "A2": [{**arm, "template": "a2.csv", "root_folder": "/one/raw/"}],
        "OWN": [{**arm, "template": "o.csv", "root_folder": "{gait_raw}"}],
    }
    placed, roots = bundle._placed_arms(declared, {"package": "gait", "root": "/exporter/gait"})
    assert {tuple(r["path_inputs"]): r["was"] for r in roots.values()} == {
        ("A", "A2"): "/one/raw", ("B",): "/two/raw", ("OWN",): None,
    }
    assert placed["A"][0]["root_folder"] == placed["A2"][0]["root_folder"] != "{gait_raw}"


def test_a_folder_given_inside_the_new_project_needs_no_root(project, tmp_path):
    from scifor.project import machine

    out = _export(project, tmp_path, hide=True, section=RootedSection())
    project[1].close()
    copy = tmp_path / "copy"
    import_project(out, copy, providers=[RootedSection()], path_roots={"study": str(copy / "data")})
    pis = bundle._toml_loads((copy / "src/gait/scistack_entities.toml").read_text())["path_inputs"]
    assert (pis["A"]["template"], pis["A"]["root_folder"]) == ("{subject}/a.csv", "data")
    assert "study" not in machine.machine_config().roots


def test_hide_covers_specs_in_the_pathinput_spec_log(project, tmp_path):
    """A PathInput run again over MOVED files appends its new spec to the
    ``_pathinput_spec`` log (plan WP A6), not to ``_constant``. That new root
    is quoted nowhere else, so only a structural rule on the log hides it;
    the export writes the log through that rule while copying (plan D13)."""
    from sciduckdb import append_log

    from scidb.store.tables import PATHINPUT_SPEC

    _, db = project
    moved = "/moved/elsewhere/data"
    spec = PathInput("{subject}/{session}.csv", name="RAW", root_folder=moved).to_spec()
    append_log.append(db._duck, PATHINPUT_SPEC.log, [{"record_id": "r1", "value_repr": spec}])

    out = _export(project, tmp_path, hide=True)

    history = read_bundle(out).sections["history"]
    path = out.parent / "spec_log.parquet"
    path.write_bytes(history["_pathinput_spec__log.parquet"])
    rows = duckdb.connect().execute(
        "SELECT record_id, value_repr FROM read_parquet(?)", [path.as_posix()]
    ).fetchall()
    assert [r[0] for r in rows] == ["r1"]
    value = json.loads(rows[0][1])
    assert value["name"] == "RAW" and value["root_folder"] == "{gait_data_3}"
    assert value["template"] == "{subject}/{session}.csv"
    assert moved not in _all_text(out)
    # The live log keeps the real location.
    assert moved in db._duck.fetchone("SELECT value_repr FROM _pathinput_spec")[0]
