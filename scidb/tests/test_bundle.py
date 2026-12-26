"""scidb.project.bundle: the .sciproject format, with a fake section provider.

The format's own promises: one owner of the export defaults, a manifest that
lists exactly what is in the zip with hashes, a reader that refuses a
tampered, incomplete or foreign bundle, and an import that only ever makes a
NEW project and reports a section it cannot import.
"""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

import numpy as np
import pytest

import scifor as _scifor
from scidb import BaseVariable, for_each
from scidb.project import bundle, imported, table_copy
from scidb.project.imported import imported_dir, run_history_dir
from scidb.project.bundle import BundleError, ExportOptions, export_project, import_project, read_bundle
from scidb.project.init import init_project

SCHEMA = ["subject", "session"]


class FakeSection:
    name = "fake"

    def __init__(self, files=None):
        self.files = files if files is not None else {"a.txt": b"hello", "sub/b.json": b"{}"}
        self.exported_ctx = None
        self.imported = None

    def export(self, ctx):
        self.exported_ctx = ctx
        return dict(self.files)

    def import_(self, ctx, files):
        self.imported = (ctx, dict(files))
        return {"files": len(files)}


@pytest.fixture
def project(tmp_path):
    from scidb import configure_database
    from scidb.store.database import clear_current_database

    _scifor.set_schema([])
    root = tmp_path / "gait"
    init_project(root)
    db = configure_database(root / "gait.duckdb", SCHEMA)
    yield root, db
    db.close()
    clear_current_database()
    _scifor.set_schema([])


def _export(project, tmp_path, providers=None, **kw):
    root, db = project
    return export_project(root, db, tmp_path / "out" / "gait", providers=providers, **kw)


class TestOptions:
    def test_defaults_are_the_decided_ones(self):
        o = ExportOptions()
        assert (o.include_history, o.include_data, o.include_wheelhouse) == (True, False, False)

    def test_round_trip_and_unknown_keys_ignored(self):
        o = ExportOptions(include_data=True)
        assert ExportOptions.from_dict({**o.to_dict(), "future": 1}) == o


class TestExport:
    def test_writes_a_zip_with_manifest_config_and_sections(self, project, tmp_path):
        out = _export(project, tmp_path, providers=[FakeSection()])
        assert out.suffix == ".sciproject"
        with zipfile.ZipFile(out) as zf:
            names = set(zf.namelist())
            manifest = json.loads(zf.read("manifest.json"))
        assert {
            "manifest.json", "config/scistack.toml", "env/environment.json",
            "fake/a.txt", "fake/sub/b.json", "history/tables.json",
            "history/_record.parquet", "history/_invocation.parquet",
        } <= names
        # History is on by default (Stage 7); derived data is opt-in.
        assert not any(n.startswith("data/") for n in names)
        assert manifest["format_version"] == bundle.FORMAT_VERSION
        assert manifest["project"] == {
            "package": "gait",
            "database": "gait.duckdb",
            "schema_keys": SCHEMA,
            # Each key's parent: the schema tree travels with the keys.
            "schema_parents": {"subject": None, "session": "subject"},
            # No "root": where the exporter keeps things is left out by default.
        }
        assert manifest["options"] == ExportOptions().to_dict()
        # configure_database attached the logs beside the database (issue #20).
        assert set(manifest["sections"]) == {"config", "env", "history", "logs", "fake"}

    def test_logs_carry_the_last_lines_of_each_log(self, project, tmp_path):
        """Issue #20: the end of scistack.log and scistack-debug.log travel
        (LOG_TAIL_LINES each); include_logs=False leaves them out."""
        from scistacklog import Log

        assert ExportOptions().include_logs is True
        debug = Path(Log.get_path())
        journal = Path(Log.get_journal_path())
        assert debug.parent == project[0] and journal.parent == project[0]
        for i in range(bundle.LOG_TAIL_LINES + 50):
            Log.info(f"marker line {i}")
        # The journal only gets run blocks; give it something of its own.
        journal.write_text("journal head\njournal tail\n", encoding="utf-8")

        out = _export(project, tmp_path)
        with zipfile.ZipFile(out) as zf:
            assert {n for n in zf.namelist() if n.startswith("logs/")} == {
                f"logs/{debug.name}", f"logs/{journal.name}",
            }
            debug_tail = zf.read(f"logs/{debug.name}").decode("utf-8").splitlines()
            assert zf.read(f"logs/{journal.name}") == b"journal head\njournal tail\n"
        assert len(debug_tail) == bundle.LOG_TAIL_LINES
        assert not any(l.endswith("marker line 49") for l in debug_tail)  # cut from the front
        assert any(l.endswith(f"marker line {bundle.LOG_TAIL_LINES + 49}") for l in debug_tail)

        out2 = export_project(project[0], project[1], tmp_path / "nologs" / "gait",
                              options=ExportOptions(include_logs=False))
        with zipfile.ZipFile(out2) as zf:
            assert not any(n.startswith("logs/") for n in zf.namelist())

    def test_import_keeps_the_senders_logs(self, project, tmp_path):
        from scistacklog import Log

        Log.info("something the exporter saw")
        debug_name = Path(Log.get_path()).name
        out = _export(project, tmp_path)
        target = tmp_path / "copy"
        report = import_project(out, target)
        kept_at = Path(report.sections["logs"]["kept_at"])
        assert kept_at == imported_dir(target) / imported.LOGS_DIR
        assert "something the exporter saw" in (kept_at / debug_name).read_text(encoding="utf-8")
        assert not any("logs" in w for w in report.warnings)
        report_db(report).close()

    def test_logs_are_kept_when_history_is_declined(self, project, tmp_path):
        """Logs are not history: declining history leaves no run-history
        folder (test_history_can_be_declined_at_import) but keeps the logs."""
        out = _export(project, tmp_path)
        target = tmp_path / "copy"
        report = import_project(out, target, import_history=False)
        assert not run_history_dir(target).exists()
        assert Path(report.sections["logs"]["kept_at"]) == imported_dir(target) / imported.LOGS_DIR
        report_db(report).close()

    def test_everything_from_the_sender_is_under_one_imported_folder(self, project, tmp_path):
        """The import's whole footprint in .scistack/ is .scistack/imported/
        (scidb.project.imported is the one owner of the layout)."""
        out = _export(project, tmp_path)
        target = tmp_path / "copy"
        report = import_project(out, target)
        assert sorted(p.name for p in (target / ".scistack").iterdir()) == ["imported"]
        assert (imported_dir(target) / imported.IMPORT_RECORD).is_file()
        assert (imported_dir(target) / imported.ENVIRONMENT_FILE).is_file()
        assert (run_history_dir(target) / "tables.json").is_file()
        assert report.sections["history"]["kept_at"] == str(run_history_dir(target))
        report_db(report).close()

    def test_zip_for_attachment_unzips_to_the_same_bundle(self, project, tmp_path):
        """Issue #20: GitHub refuses .sciproject; the .zip it takes gives back
        the bundle byte for byte, and that bundle still reads."""
        out = _export(project, tmp_path, providers=[FakeSection()])
        wrapped = bundle.zip_for_attachment(out, tmp_path / "attach" / "gait.sciproject")
        assert wrapped.name == "gait" + bundle.ATTACHMENT_EXTENSION
        with zipfile.ZipFile(wrapped) as zf:
            assert zf.namelist() == ["gait.sciproject"]
            inner = zf.read("gait.sciproject")
        assert inner == out.read_bytes()
        unpacked = tmp_path / "unpacked" / "gait.sciproject"
        unpacked.parent.mkdir()
        unpacked.write_bytes(inner)
        assert read_bundle(unpacked).manifest["project"]["package"] == "gait"

    def test_the_provider_sees_the_project(self, project, tmp_path):
        section = FakeSection()
        _export(project, tmp_path, providers=[section], options=ExportOptions(include_data=True))
        ctx = section.exported_ctx
        assert ctx.root == project[0].resolve()
        assert ctx.package == "gait"
        assert ctx.options.include_data is True

    def test_two_sections_with_one_name_are_refused(self, project, tmp_path):
        with pytest.raises(BundleError, match="two sections"):
            _export(project, tmp_path, providers=[FakeSection(), FakeSection()])


def _rewrite(path, change):
    """Copy the zip at *path* with *change(name, data) -> (name, data)|None*."""
    src = zipfile.ZipFile(path)
    items = [(n, src.read(n)) for n in src.namelist()]
    src.close()
    with zipfile.ZipFile(path, "w") as zf:
        for name, data in items:
            out = change(name, data)
            if out is not None:
                zf.writestr(*out)


class TestRead:
    def test_round_trip(self, project, tmp_path):
        out = _export(project, tmp_path, providers=[FakeSection()])
        b = read_bundle(out)
        assert b.sections["fake"] == {"a.txt": b"hello", "sub/b.json": b"{}"}
        assert b"entities_file" in b.sections["config"]["scistack.toml"]

    def test_a_changed_file_is_refused(self, project, tmp_path):
        out = _export(project, tmp_path, providers=[FakeSection()])
        _rewrite(out, lambda n, d: (n, b"tampered") if n == "fake/a.txt" else (n, d))
        with pytest.raises(BundleError, match="hash"):
            read_bundle(out)

    def test_a_missing_file_is_refused(self, project, tmp_path):
        out = _export(project, tmp_path, providers=[FakeSection()])
        _rewrite(out, lambda n, d: None if n == "fake/a.txt" else (n, d))
        with pytest.raises(BundleError, match="missing"):
            read_bundle(out)

    def test_an_unlisted_file_is_refused(self, project, tmp_path):
        out = _export(project, tmp_path)
        with zipfile.ZipFile(out, "a") as zf:
            zf.writestr("sneaky/x.py", b"print('hi')")
        with pytest.raises(BundleError, match="not in the manifest"):
            read_bundle(out)

    def test_another_format_version_is_refused(self, project, tmp_path):
        out = _export(project, tmp_path)

        def bump(name, data):
            if name == "manifest.json":
                m = json.loads(data)
                m["format_version"] = 999
                return name, json.dumps(m)
            return name, data

        _rewrite(out, bump)
        with pytest.raises(BundleError, match="format 999"):
            read_bundle(out)

    def test_not_a_zip(self, tmp_path):
        bad = tmp_path / "x.sciproject"
        bad.write_text("nope")
        with pytest.raises(BundleError, match="not a SciStack bundle"):
            read_bundle(bad)


class TestImport:
    def _bundle(self, project, tmp_path):
        out = _export(project, tmp_path, providers=[FakeSection()])
        project[1].close()
        return out

    def test_makes_a_new_project_and_feeds_the_provider(self, project, tmp_path):
        out = self._bundle(project, tmp_path)
        section = FakeSection()
        target = tmp_path / "copy"

        report = import_project(out, target, providers=[section])

        assert report.package == "gait"
        assert report.schema_keys == SCHEMA
        assert report.db_path == target.resolve() / "gait.duckdb"
        assert report.db_path.exists()
        assert (target / "scistack.toml").read_bytes() == (project[0] / "scistack.toml").read_bytes()
        assert (target / "pyproject.toml").exists()
        assert (target / "src" / "gait" / "scistack_entities.toml").exists()
        ctx, files = section.imported
        assert files == {"a.txt": b"hello", "sub/b.json": b"{}"}
        assert ctx.schema_keys == SCHEMA
        assert report.sections["fake"] == {"files": 2}
        assert "env" in report.sections  # the dependency comparison
        report_db = ctx.db
        assert list(report_db.dataset_schema_keys) == SCHEMA
        report_db.close()

    def test_schema_keys_can_be_overridden(self, project, tmp_path):
        out = self._bundle(project, tmp_path)
        report = import_project(out, tmp_path / "copy", schema_keys=["participant"])
        assert report.schema_keys == ["participant"]

    def test_a_section_without_an_importer_is_reported(self, project, tmp_path):
        out = self._bundle(project, tmp_path)
        report = import_project(out, tmp_path / "copy", providers=[])
        assert any("'fake'" in w and "not imported" in w for w in report.warnings)

    def test_never_into_an_existing_project(self, project, tmp_path):
        out = self._bundle(project, tmp_path)
        with pytest.raises(BundleError, match="NEW project"):
            import_project(out, project[0])


# ---------------------------------------------------------------------------
# Stage 5b: environment, code-as-files phase, safe paths
# ---------------------------------------------------------------------------


class CodeLikeSection:
    """A "files"-phase provider: writes before init, with no database."""

    name = "code"
    phase = bundle.PHASE_FILES

    def __init__(self):
        self.ctx = None

    def export(self, ctx):
        return {"src/gait/__init__.py": b"EXPORTER = True\n"}

    def import_(self, ctx, files):
        self.ctx = ctx
        for rel, data in files.items():
            target = ctx.root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        return {"files": len(files)}


def test_the_env_section_records_this_python(project, tmp_path):
    import platform

    out = _export(project, tmp_path)
    env = json.loads(read_bundle(out).sections["env"]["environment.json"])
    assert env["python"] == platform.python_version()
    assert "pytest" in env["distributions"]
    assert env["matlab"] is None


def test_files_phase_runs_before_init_without_a_database(project, tmp_path):
    out = _export(project, tmp_path, providers=[CodeLikeSection()])
    project[1].close()
    section = CodeLikeSection()

    report = import_project(out, tmp_path / "copy", providers=[section])

    assert section.ctx.db is None
    # init kept the exporter's file rather than writing its own.
    assert (tmp_path / "copy" / "src" / "gait" / "__init__.py").read_text() == "EXPORTER = True\n"
    assert report.sections["code"] == {"files": 1}


def test_check_environment_reports_missing_and_different(tmp_path):
    # Dependencies are DISTRIBUTION names: scidb installs as "scistack-db".
    # "scidb" (the import name) only passed where a stale "scidb" dist lingered.
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "x"\ndependencies = ["pytest", "definitely-not-installed-xyz>=1",'
        ' "scistack-db"]\n'
    )
    import importlib.metadata

    here = importlib.metadata.version("pytest")
    report = bundle.check_environment(
        tmp_path, {"python": "3.0.0", "distributions": {"pytest": "0.0.1"}}
    )
    assert report["missing"] == ["definitely-not-installed-xyz"]
    assert report["different"] == [{"name": "pytest", "exported": "0.0.1", "here": here}]
    assert '"pytest==0.0.1"' in report["install"]
    assert '"definitely-not-installed-xyz"' in report["install"]
    assert report["python"]["exported"] == "3.0.0"


@pytest.mark.parametrize("bad", ["../escape.txt", "/etc/passwd", "C:/x.txt", "a/../../b"])
def test_unsafe_paths_are_refused(project, tmp_path, bad):
    out = _export(project, tmp_path, providers=[FakeSection({bad: b"x"})])
    with pytest.raises(BundleError, match="unsafe path"):
        read_bundle(out)


# ---------------------------------------------------------------------------
# Stage 6: another schema, PathInput roots, relative config paths
# ---------------------------------------------------------------------------

ENTITIES = (
    'variables = []\n\n[parameters]\n\n[path_inputs]\n'
    'RAW = { template = "{subject}/{session}.csv", root_folder = "/exporter/data" }\n'
    'NOTES = "{subject}.txt"\n'
)


class EntitiesSection(CodeLikeSection):
    def export(self, ctx):
        return {"src/gait/scistack_entities.toml": ENTITIES.encode()}


def _export_with_config(project, tmp_path, section=None):
    root, db = project
    (root / "scistack.toml").write_text(
        f'modules = ["{root.resolve().as_posix()}", "{root.resolve().as_posix()}/scripts"]\n'
        'entities_file = "src/gait/scistack_entities.toml"\n\n'
        '[schema_keys]\nsession = ["BL", "FU"]\n\n'
        '[aliases.session]\nname = "Session"\n'
    )
    out = _export(project, tmp_path, providers=[section or EntitiesSection()])
    db.close()
    return out


def test_into_another_schema_remaps_config_and_path_inputs(project, tmp_path):
    out = _export_with_config(project, tmp_path)
    target = tmp_path / "copy"

    report = import_project(
        out, target,
        providers=[EntitiesSection()],
        schema_keys=["participant", "visit"],
        key_map={"subject": "participant", "session": "visit"},
        path_roots={"gait_data": "/mine/raw", "NOPE": "/x"},
    )

    config = bundle._toml_loads((target / "scistack.toml").read_text())
    assert config["schema_keys"] == {"visit": ["BL", "FU"]}
    assert config["aliases"] == {"visit": {"name": "Session"}}
    # The exporter's absolute in-project paths are relative now.
    assert config["modules"] == [".", "scripts"]

    entities = bundle._toml_loads((target / "src/gait/scistack_entities.toml").read_text())
    assert entities["path_inputs"]["RAW"] == {
        "template": "{participant}/{visit}.csv", "root_folder": "{gait_data}",
    }
    assert entities["path_inputs"]["NOTES"] == "{participant}.txt"

    pi = report.sections["path_inputs"]
    assert set(pi["rewritten"]) == {"RAW", "NOTES"}
    assert pi["unknown_roots"] == ["NOPE"]
    schema = report.sections["schema"]
    assert schema["recipient"] == ["participant", "visit"]
    assert schema["key_map"] == {"subject": "participant", "session": "visit"}
    assert any("another schema" in w for w in report.warnings)


ALIASED_ENTITIES = (
    'variables = []\n\n[parameters]\n\n[path_inputs]\n'
    'XSENS = { template = "{session}/Xsens/{subject}_{session}.xlsx", '
    'root_folder = "/exporter/data", aliases = { session = { BL = ["Baseline"] } } }\n'
)


class AliasedEntitiesSection(CodeLikeSection):
    def export(self, ctx):
        return {"src/gait/scistack_entities.toml": ALIASED_ENTITIES.encode()}


def test_path_input_aliases_follow_their_placeholder_through_a_key_map(project, tmp_path):
    """The import rewrite re-renders every arm; it used to rebuild arms from
    template + root_folder only, which would drop the aliases."""
    out = _export_with_config(project, tmp_path, AliasedEntitiesSection())
    target = tmp_path / "copy"

    import_project(
        out, target,
        providers=[AliasedEntitiesSection()],
        schema_keys=["participant", "visit"],
        key_map={"subject": "participant", "session": "visit"},
        path_roots={"gait_data": "/mine/raw"},
    )

    entities = bundle._toml_loads((target / "src/gait/scistack_entities.toml").read_text())
    assert entities["path_inputs"]["XSENS"] == {
        "template": "{visit}/Xsens/{participant}_{visit}.xlsx",
        "root_folder": "{gait_data}",
        "aliases": {"visit": {"BL": ["Baseline"]}},
    }


def test_a_data_folder_not_given_is_reported(project, tmp_path):
    out = _export_with_config(project, tmp_path)
    report = import_project(out, tmp_path / "copy", providers=[EntitiesSection()])
    pi = report.sections["path_inputs"]
    assert pi["roots"] == [
        {"name": "gait_data", "folder": None, "path_inputs": ["RAW"], "status": "not set"}
    ]
    assert report.sections["schema"]["flagged"]


def test_the_same_schema_keeps_config_bytes(project, tmp_path):
    root, db = project
    original = (root / "scistack.toml").read_bytes()
    out = _export(project, tmp_path)
    db.close()
    import_project(out, tmp_path / "copy")
    assert (tmp_path / "copy" / "scistack.toml").read_bytes() == original


def test_a_key_map_off_the_recipient_schema_is_refused(project, tmp_path):
    out = _export(project, tmp_path)
    project[1].close()
    with pytest.raises(BundleError, match="recipient"):
        import_project(out, tmp_path / "copy", schema_keys=["participant"],
                       key_map={"subject": "patient"})


# ---------------------------------------------------------------------------
# Stage 7: history and data
# ---------------------------------------------------------------------------


class BundleRaw(BaseVariable):
    pass


class BundleOut(BaseVariable):
    pass


def _double(x):
    return x * 2


def _with_history(project):
    """A saved input, a run, and an exclusion in the source project."""
    from scidb.store.exclusions import exclude_schema

    root, db = project
    BundleRaw.save(np.array([1.0, 2.0]), subject="S01", session="1")
    BundleRaw.save(np.array([3.0]), subject="S02", session="1")
    for_each(_double, {"x": BundleRaw}, [BundleOut], subject=["S01", "S02"], session=["1"])
    exclude_schema("bad recording", db=db, subject="S03")
    return root, db


def _count(db, table):
    return db._duck.fetchone(f'SELECT count(*) FROM "{table}"')[0]


def test_table_copy_keeps_rows_keys_and_views(tmp_path):
    from scidb import configure_database
    from scidb.store.database import clear_current_database

    a = configure_database(tmp_path / "a.duckdb", SCHEMA)
    a._duck.execute("CREATE TABLE t_copy (k VARCHAR PRIMARY KEY, v DOUBLE[])")
    a._duck.execute("INSERT INTO t_copy VALUES ('x', [1.0, 2.0]), ('y', [])")
    a._duck.execute("CREATE VIEW t_view AS SELECT k FROM t_copy")
    files = table_copy.dump(a._duck, ["t_copy", "missing_table"], ["t_view"])
    a.close()

    b = configure_database(tmp_path / "b.duckdb", SCHEMA)
    try:
        out = table_copy.load(b._duck, files)
        assert out["tables"] == {"t_copy": 2}
        assert b._duck.fetchall("SELECT k, v FROM t_copy ORDER BY k") == [
            ("x", [1.0, 2.0]), ("y", []),
        ]
        assert b._duck.fetchall("SELECT k FROM t_view ORDER BY k") == [("x",), ("y",)]
        with pytest.raises(Exception):  # the primary key survived the copy
            b._duck.execute("INSERT INTO t_copy VALUES ('x', [])")
    finally:
        b.close()
        clear_current_database()


def test_history_without_data_is_kept_as_files_not_loaded(project, tmp_path):
    root, db = _with_history(project)
    out = _export(project, tmp_path)
    db.close()

    report = import_project(out, tmp_path / "copy")

    hist = report.sections["history"]
    assert hist["live"] is False
    kept_at = Path(hist["kept_at"])
    assert (kept_at / "tables.json").exists() and (kept_at / "_record.parquet").exists()
    assert kept_at == run_history_dir((tmp_path / "copy").resolve())
    target = report_db(report)
    assert _count(target, "_record") == 0  # the live database stays consistent
    # Dataset intent governs a re-run, so the exclusion is live.
    assert set(hist["intent_loaded"]) == {
        "__scidb_schema_overrides", "_schema_key_type", "_schema_key_role", "_ragged_shared",
        "_schema_key_expectation", "_expectation_mark",
    }
    assert _count(target, "__scidb_schema_overrides") >= 1
    target.close()


def test_data_with_history_loads_live_and_verbatim(project, tmp_path):
    root, db = _with_history(project)
    source_records = _count(db, "_record")
    out = _export(project, tmp_path, options=ExportOptions(include_data=True))
    db.close()

    report = import_project(out, tmp_path / "copy")

    assert report.sections["history"]["live"] is True
    target = report_db(report)
    assert _count(target, "_record") == source_records
    loaded = BundleOut.load(subject="S01", session="1")
    assert np.array_equal(np.asarray(loaded.data), np.array([2.0, 4.0]))
    target.close()


def test_data_is_not_imported_into_another_schema(project, tmp_path):
    root, db = _with_history(project)
    out = _export(project, tmp_path, options=ExportOptions(include_data=True))
    db.close()

    report = import_project(out, tmp_path / "copy", schema_keys=["participant", "visit"],
                            key_map={"subject": "participant", "session": "visit"})

    hist = report.sections["history"]
    assert hist["live"] is False
    assert "schema changed" in hist["data"]
    assert hist["intent_loaded"] == []  # its keys are the exporter's
    assert hist["kept_at"]
    assert any("dataset rules NOT applied" in w and "another schema" in w
               and "1 schema exclusion" in w for w in report.warnings), report.warnings
    report_db(report).close()


def test_data_without_history_is_refused(project, tmp_path):
    with pytest.raises(BundleError, match="needs its history"):
        _export(project, tmp_path, options=ExportOptions(include_history=False, include_data=True))


def test_history_can_be_declined_at_import(project, tmp_path):
    _with_history(project)
    out = _export(project, tmp_path)
    project[1].close()
    report = import_project(out, tmp_path / "copy", import_history=False)
    assert report.sections["history"]["kept_at"] is None
    assert not run_history_dir(tmp_path / "copy").exists()
    assert any("opted out" in w for w in report.warnings)
    report_db(report).close()


# --- Dataset intent: schema key types travel; what cannot is warned about ----


def _numeric_session(project):
    """Declare ``session`` numeric before any save, then the usual history."""
    project[1].set_schema_key_type("session", "numeric")
    return _with_history(project)


def test_schema_key_types_go_live_with_history_kept_as_files(project, tmp_path):
    """Key types define stored identity ("1" vs "001"), so they are dataset
    intent: live even when the history is only kept as files."""
    root, db = _numeric_session(project)
    out = _export(project, tmp_path)
    db.close()

    report = import_project(out, tmp_path / "copy")

    assert "_schema_key_type" in report.sections["history"]["intent_loaded"]
    target = report_db(report)
    # The open database's cache sees them, not only the table.
    assert target.dataset_schema_key_types == {"session": "numeric"}
    assert not any("NOT applied" in w for w in report.warnings), report.warnings
    target.close()


def test_schema_key_types_go_live_with_a_live_history(project, tmp_path):
    root, db = _numeric_session(project)
    out = _export(project, tmp_path, options=ExportOptions(include_data=True))
    db.close()

    report = import_project(out, tmp_path / "copy")

    assert report.sections["history"]["live"] is True
    target = report_db(report)
    assert target.dataset_schema_key_types == {"session": "numeric"}
    target.close()


def test_the_manifest_counts_the_dataset_intent(project, tmp_path):
    root, db = _numeric_session(project)
    out = _export(project, tmp_path)
    manifest = read_bundle(out).manifest
    assert manifest["intent_rows"]["__scidb_schema_overrides"] >= 1
    assert manifest["intent_rows"]["_schema_key_type"] >= 1


def test_export_without_history_warns_at_import(project, tmp_path):
    root, db = _numeric_session(project)
    out = _export(project, tmp_path, options=ExportOptions(include_history=False))
    db.close()

    report = import_project(out, tmp_path / "copy")

    msgs = [w for w in report.warnings if "dataset rules NOT applied" in w]
    assert len(msgs) == 1, report.warnings
    assert "exported without its run history" in msgs[0]
    assert "schema exclusion" in msgs[0] and "schema key type" in msgs[0]
    assert "set_schema_key_type" in msgs[0]  # says how to put them back
    report_db(report).close()


def test_declined_history_warns_about_the_dataset_rules(project, tmp_path):
    _numeric_session(project)
    out = _export(project, tmp_path)
    project[1].close()

    report = import_project(out, tmp_path / "copy", import_history=False)

    assert any("dataset rules NOT applied" in w and "declined at import" in w
               for w in report.warnings), report.warnings
    report_db(report).close()


def test_no_dataset_rules_means_no_warning(project, tmp_path):
    """A project with no exclusions or key types has nothing to lose."""
    out = _export(project, tmp_path, options=ExportOptions(include_history=False))
    project[1].close()

    report = import_project(out, tmp_path / "copy")

    assert not any("NOT applied" in w for w in report.warnings), report.warnings
    report_db(report).close()


# --- Expected locations: rules and run outcomes through export / import -----
# One test per row of .claude/plan-bundle-expectation-rules.md's table, and
# the value_rules=False import ("this project runs on other data").

MARK_LABEL = "Expected / Not expected mark(s)"
KEY_SETTING_LABEL = "schema key expectation setting(s)"


def _with_expectation_rules(project):
    """_with_history plus a key setting with declared values, two marks and a
    recorded run outcome (a failed location of _double)."""
    from scidb.provenance.expectation import mark_expectation, set_key_setting
    from scidb.provenance.outcomes import record_outcomes

    root, db = _with_history(project)
    set_key_setting(db, "session", "shared", ["1", "2"])
    mark_expectation(db, "BundleOut", False, "withdrew", subject="S02")
    mark_expectation(db, "BundleRaw", True, "recorded on paper", subject="S03", session="1")
    record_outcomes(db, "_double", ["BundleOut"], [{
        "metadata": {"subject": "S04", "session": "1"},
        "failure": {"reason": "ValueError: x", "no_data": False, "blame": "user_code", "probable": False},
    }])
    return root, db


def _key_setting(db, key):
    from scidb.provenance.expectation import read_key_settings

    return read_key_settings(db._duck).get(key)


def test_expectation_rules_and_outcomes_go_live_with_data(project, tmp_path):
    _with_expectation_rules(project)
    out = _export(project, tmp_path, options=ExportOptions(include_data=True))
    project[1].close()

    report = import_project(out, tmp_path / "copy")

    assert report.sections["history"]["live"] is True
    target = report_db(report)
    assert _count(target, "_expectation_mark") == 2
    assert _count(target, "_run_outcome") == 1
    setting = _key_setting(target, "session")
    assert setting["sharing"] == "shared" and setting["values"] == ["1", "2"]
    assert not any("NOT applied" in w for w in report.warnings), report.warnings
    target.close()


def test_expectation_rules_go_live_with_history_kept_as_files_but_outcomes_do_not(project, tmp_path):
    """Rules govern a re-run, so they are live; why a location failed is
    history, which without its data is only kept as files."""
    _with_expectation_rules(project)
    out = _export(project, tmp_path)
    project[1].close()

    report = import_project(out, tmp_path / "copy")

    hist = report.sections["history"]
    assert hist["live"] is False
    target = report_db(report)
    assert _count(target, "_expectation_mark") == 2
    assert _key_setting(target, "session")["values"] == ["1", "2"]
    assert _count(target, "_run_outcome") == 0
    assert (Path(hist["kept_at"]) / "_run_outcome.parquet").exists()
    assert "value_rules_left_out" not in hist
    target.close()


def test_an_export_without_history_names_the_expectation_rules(project, tmp_path):
    _with_expectation_rules(project)
    out = _export(project, tmp_path, options=ExportOptions(include_history=False))
    project[1].close()

    report = import_project(out, tmp_path / "copy")

    msgs = [w for w in report.warnings if "dataset rules NOT applied" in w]
    assert len(msgs) == 1, report.warnings
    assert f"2 {MARK_LABEL}" in msgs[0] and f"1 {KEY_SETTING_LABEL}" in msgs[0]
    assert "scidb mark" in msgs[0] and "scidb set-key" in msgs[0]  # how to put them back
    target = report_db(report)
    assert _count(target, "_expectation_mark") == 0
    target.close()


def test_declined_history_names_the_expectation_rules(project, tmp_path):
    _with_expectation_rules(project)
    out = _export(project, tmp_path)
    project[1].close()

    report = import_project(out, tmp_path / "copy", import_history=False)

    assert any("declined at import" in w and MARK_LABEL in w and KEY_SETTING_LABEL in w
               for w in report.warnings), report.warnings
    target = report_db(report)
    assert _count(target, "_expectation_mark") == 0
    target.close()


def test_expectation_rules_are_not_applied_into_another_schema(project, tmp_path):
    _with_expectation_rules(project)
    out = _export(project, tmp_path)
    project[1].close()

    report = import_project(out, tmp_path / "copy", schema_keys=["participant", "visit"],
                            key_map={"subject": "participant", "session": "visit"})

    hist = report.sections["history"]
    assert hist["intent_loaded"] == []
    assert any("another schema" in w and MARK_LABEL in w for w in report.warnings), report.warnings
    target = report_db(report)
    assert _count(target, "_expectation_mark") == 0
    assert _count(target, "_run_outcome") == 0
    assert (Path(hist["kept_at"]) / "_expectation_mark.parquet").exists()
    target.close()


def test_the_manifest_counts_the_rules_naming_values(project, tmp_path):
    _with_expectation_rules(project)
    out = _export(project, tmp_path)
    assert read_bundle(out).manifest["value_rule_rows"] == {
        "_expectation_mark": 2,
        "__scidb_schema_overrides": 1,
        "_schema_key_expectation": 1,
    }
    assert bundle.preview(out)["value_rule_rows"] == read_bundle(out).manifest["value_rule_rows"]


def test_other_data_keeps_the_key_rules_and_leaves_out_the_value_rules(project, tmp_path):
    """value_rules=False: a mark or exclusion at S02 / S03 would be about
    someone else's S02 / S03. Shared / per parent is about the key: kept."""
    _with_expectation_rules(project)
    out = _export(project, tmp_path)
    project[1].close()

    report = import_project(out, tmp_path / "copy", value_rules=False)

    hist = report.sections["history"]
    assert hist["value_rules_left_out"] == {
        "_expectation_mark": 2,
        "__scidb_schema_overrides": 1,
        "_schema_key_expectation": 1,
    }
    target = report_db(report)
    assert _count(target, "_expectation_mark") == 0
    assert _count(target, "__scidb_schema_overrides") == 0
    setting = _key_setting(target, "session")
    assert setting["sharing"] == "shared" and setting["values"] is None
    # Left out, never lost: the run-history files hold them verbatim.
    assert (Path(hist["kept_at"]) / "_expectation_mark.parquet").exists()
    msgs = [w for w in report.warnings if "runs on other data" in w]
    assert len(msgs) == 1, report.warnings
    assert f"2 {MARK_LABEL}" in msgs[0] and "1 schema exclusion(s)" in msgs[0]
    assert "shared / per parent kept" in msgs[0] and hist["kept_at"] in msgs[0]
    target.close()


def test_other_data_does_not_import_the_exporters_data(project, tmp_path):
    _with_expectation_rules(project)
    out = _export(project, tmp_path, options=ExportOptions(include_data=True))
    project[1].close()

    report = import_project(out, tmp_path / "copy", value_rules=False)

    hist = report.sections["history"]
    assert hist["live"] is False
    assert "runs on other data" in hist["data"]
    target = report_db(report)
    assert _count(target, "_record") == 0
    assert _count(target, "_expectation_mark") == 0
    target.close()


def test_every_intent_table_is_classified_for_other_data():
    """A new dataset-intent table must decide what in it names the
    exporter's values (bundle._value_free), or value_rules=False would
    carry it over unexamined."""
    assert set(bundle._value_free(SCHEMA)) == set(bundle.INTENT_TABLES)


def test_table_copy_keeps_and_clears_while_loading(tmp_path):
    from scidb import configure_database
    from scidb.store.database import clear_current_database

    a = configure_database(tmp_path / "a.duckdb", SCHEMA)
    a._duck.execute("CREATE TABLE t_rules (k VARCHAR, v VARCHAR[], note VARCHAR)")
    a._duck.execute("INSERT INTO t_rules VALUES ('x', ['1'], 'a'), (NULL, NULL, 'b'), (NULL, ['2'], 'c')")
    files = table_copy.dump(a._duck, ["t_rules"])
    a.close()

    b = configure_database(tmp_path / "b.duckdb", SCHEMA)
    try:
        out = table_copy.load(b._duck, files, keep={"t_rules": '"k" IS NULL'}, clear={"t_rules": ["v"]})
        assert out["left_out"] == {"t_rules": 1}
        assert out["cleared"] == {"t_rules": 1}  # of the KEPT rows, one had a v
        assert b._duck.fetchall("SELECT k, v, note FROM t_rules ORDER BY note") == [
            (None, None, "b"), (None, None, "c"),
        ]
    finally:
        b.close()
        clear_current_database()


def report_db(report):
    """The target database the default opener left current."""
    from scidb.store.database import get_database

    return get_database()


# ---------------------------------------------------------------------------
# Stage 8: what the import dialogs read first; the report as JSON
# ---------------------------------------------------------------------------


def test_preview_lists_schema_sections_and_path_inputs(project, tmp_path):
    out = _export_with_config(project, tmp_path)
    info = bundle.preview(out, providers=[EntitiesSection()])

    assert info["package"] == "gait"
    assert info["schema_keys"] == ["subject", "session"]
    assert info["has_history"] is True and info["has_data"] is False
    assert "code" in info["sections"] and info["sections"]["code"]["files"] == 1
    by_name = {p["name"]: p for p in info["path_inputs"]}
    assert by_name["RAW"] == {
        "name": "RAW", "templates": ["{subject}/{session}.csv"], "root_folders": ["{gait_data}"],
    }
    assert by_name["NOTES"]["root_folders"] == []
    json.dumps(info)  # the CLI prints it as JSON


def test_preview_writes_nothing_outside_a_temporary_folder(project, tmp_path):
    out = _export_with_config(project, tmp_path)
    before = sorted(p for p in tmp_path.rglob("*"))
    section = EntitiesSection()
    bundle.preview(out, providers=[section])
    assert sorted(p for p in tmp_path.rglob("*")) == before
    assert not section.ctx.root.exists()  # the temp root is gone
    assert section.ctx.db is None  # files phase: no database


def test_preview_without_providers_still_reads_the_manifest(project, tmp_path):
    out = _export(project, tmp_path)
    info = bundle.preview(out)
    assert info["path_inputs"] == []
    assert info["schema_keys"] == ["subject", "session"]


def test_the_import_report_is_json(project, tmp_path):
    out = _export_with_config(project, tmp_path)
    report = import_project(out, tmp_path / "copy", providers=[EntitiesSection()],
                            path_roots={"gait_data": "/mine/raw"})
    d = report.to_dict()
    assert json.loads(json.dumps(d)) == d
    assert d["root"] == str((tmp_path / "copy").resolve())
    # The folder is this computer's (machine.toml): the project file is as exported.
    assert d["sections"]["path_inputs"]["rewritten"] == []
    assert d["sections"]["path_inputs"]["roots"][0]["status"] == "set"
    report_db(report).close()


def test_import_into_a_new_folder_inside_another_project(project, tmp_path):
    """The target does not exist yet; its config lives INSIDE it, so the
    exporter-side project around it (here: the source project itself) does
    not make the import refuse (scifor.project.config.config_path_at)."""
    root, _ = project
    out = _export(project, tmp_path)
    report = import_project(out, root / "nested_copy")
    assert report.root == (root / "nested_copy").resolve()
    assert (root / "nested_copy" / "scistack.toml").is_file()
    report_db(report).close()


# ---------------------------------------------------------------------------
# Stage 10d: the wheelhouse and the recorded environment travel
# ---------------------------------------------------------------------------


def test_a_wheelhouse_travels_and_the_environment_is_kept(project, tmp_path, monkeypatch):
    from scidb.project import environment
    from scifor.project import names

    def fake_wheel(package, out_dir):
        if package == "brokenlib":
            raise RuntimeError("not installed as a distribution")
        path = Path(out_dir) / f"{package}-1.0-py3-none-any.whl"
        path.write_bytes(b"wheel bytes")
        return path

    monkeypatch.setattr(names, "library_packages", lambda: frozenset({"gaitlib", "brokenlib"}))
    monkeypatch.setattr(environment, "library_wheel", fake_wheel)
    out = _export(project, tmp_path, options=ExportOptions(include_wheelhouse=True))
    bundle_read = read_bundle(out)
    house = bundle_read.sections["wheelhouse"]
    assert house["gaitlib-1.0-py3-none-any.whl"] == b"wheel bytes"
    index = json.loads(house["wheelhouse.json"])
    assert index["missing"][0]["library"] == "brokenlib"

    report = import_project(out, tmp_path / "copy")
    target = imported_dir(tmp_path / "copy")
    assert (target / "wheelhouse" / "gaitlib-1.0-py3-none-any.whl").read_bytes() == b"wheel bytes"
    assert (target / "environment.json").is_file()
    assert report.sections["wheelhouse"]["wheels"] == ["gaitlib-1.0-py3-none-any.whl"]
    assert "missing_requirements" in report.sections["env"]
    report_db(report).close()


def test_without_the_option_there_is_no_wheelhouse(project, tmp_path):
    out = _export(project, tmp_path)
    assert "wheelhouse" not in read_bundle(out).sections
