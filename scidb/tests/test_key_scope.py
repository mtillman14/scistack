"""Key scopes: the schema key values a tab's steps run within
(scidb.store.key_scope; .claude/plan-tab-scope-and-conditional-keys.md stage 2).

The case: a ROM tab scoped to ``task = ROM``. Its loader's path names no task
and no record is at ``task = ROM`` yet; a 6MWT tab holds data beside it.
"""

from pathlib import Path

import numpy as np
import pytest
import scifor as _scifor

import scidb
from scidb import BaseVariable, configure_database, for_each
from scidb.store import key_scope as ks
from scidb.store.schema_keys_change import change_schema_keys

KEYS = ["subject", "session", "task", "trial", "group"]


class WalkRaw(BaseVariable):
    pass


class RomRaw(BaseVariable):
    pass


class RomParsed(BaseVariable):
    pass


def read_text(filepath):
    return Path(str(filepath)).read_text().strip()


def read_sheet(filepath):
    text = read_text(filepath)
    if text.startswith("no such"):
        raise ValueError(text)
    return text


def read_number(filepath):
    return np.array([2.0])


def shout(text):
    return str(text).upper()


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "scope.duckdb", KEYS)
    for subject in ("s1", "s2"):
        WalkRaw.save(np.array([1.0]), subject=subject, session="E01", task="6MWT", trial="1", db=database)
    yield database
    database.close()
    _scifor.set_schema([])


@pytest.fixture
def rom_files(tmp_path):
    """One spreadsheet per subject and session; s2 has none."""
    root = tmp_path / "data"
    (root / "s1_E01").mkdir(parents=True)
    (root / "s1_E01" / "rom.txt").write_text("knee")
    return _scifor.PathInput(str(root / "{subject}_{session}" / "rom.txt"), name="rom_sheet")


# -- the store ---------------------------------------------------------------


def test_a_scope_is_stored_per_tab_and_read_back(db, caplog):
    with caplog.at_level("INFO"):
        assert scidb.set_key_scope("pipe_rom", {"task": " ROM "}, db=db) == {"task": ["ROM"]}
    assert "[scope] pipe_rom: task = ROM (was: no scope); not in the database yet: ['task = ROM']" in caplog.text
    scidb.set_key_scope("pipe_walk", {"task": ["6MWT", "10MWT", "6MWT"]}, db=db)
    assert scidb.key_scope("pipe_walk", db=db) == {"task": ["6MWT", "10MWT"]}
    assert scidb.key_scope("pipe_other", db=db) == {}, "a tab with no scope has none"
    assert scidb.set_key_scope("pipe_rom", None, db=db) == {}, "cleared"
    assert list(ks.key_scopes(db)) == ["pipe_walk"]


def test_a_scope_on_something_that_is_not_a_schema_key_is_refused(db):
    with pytest.raises(scidb.KeyScopeRefused, match="Not schema keys: \\['joint'\\]"):
        scidb.set_key_scope("pipe_rom", {"joint": "Knee"}, db=db)


def test_a_key_rename_follows_and_a_deleted_key_leaves(tmp_path):
    _scifor.set_schema([])
    path = tmp_path / "rename.duckdb"
    database = configure_database(path, ["subject", "task", "spare"])
    scidb.set_key_scope("pipe_rom", {"task": "ROM", "spare": "x"}, db=database)
    change_schema_keys(database, ["subject", "activity"], renames={"task": "activity"})
    database = configure_database(path, ["subject", "activity"])
    assert scidb.key_scope("pipe_rom", db=database) == {"activity": ["ROM"]}
    database.close()
    _scifor.set_schema([])


# -- the rule ----------------------------------------------------------------


@pytest.mark.parametrize(
    "location, inside",
    [
        ({"subject": "s1", "task": "ROM"}, True),
        ({"subject": "s1", "task": "6MWT"}, False),
        ({"subject": "s1"}, True),  # names no task: a coarser record, broadcast
        ({"subject": "s1", "task": None}, True),
    ],
)
def test_a_location_is_inside_when_every_scoped_key_it_names_matches(db, location, inside):
    scope = {"task": ["ROM"]}
    assert ks.matches(location, scope) is inside
    sql, params = ks.sql_predicate(scope, "s")
    value = location.get("task")
    row = db._duck.fetchall(f"SELECT {sql} FROM (SELECT CAST(? AS VARCHAR) AS task) s", [*params, value])
    assert bool(row[0][0]) is inside, "the SQL form is the same rule"


# -- runs --------------------------------------------------------------------


def test_a_loader_whose_path_names_no_task_saves_under_the_scopes_task(db, rom_files, caplog):
    with caplog.at_level("INFO"), scidb.within_key_scope({"task": "ROM"}):
        for_each(read_text, {"filepath": rom_files}, [RomRaw], schema_keys=["subject", "session", "task"], db=db)
    saved = RomRaw.load(as_df=True, db=db)
    assert saved[["subject", "session", "task"]].values.tolist() == [["s1", "E01", "ROM"]], (
        "one file, one record, at the new task; no record invented for s2, none at 6MWT"
    )
    assert "[scope] within task = ROM" in caplog.text
    assert "PathInput discovery drives iteration directly: 1 combo(s)" in caplog.text


def test_without_a_scope_the_loader_leaves_the_task_blank(db, rom_files, caplog):
    """It used to save the ROM sheet under 6MWT, the only task the database had
    (the 2026-12-15 symptom), and one sit-to-stand file as the 15 trials of
    another task (2026-12-24). No file says the value, so nothing does."""
    with caplog.at_level("INFO"):
        for_each(
            read_text, {"filepath": rom_files}, [RomRaw],
            schema_keys=["subject", "session", "task", "trial"], db=db,
        )
    saved = RomRaw.load(as_df=True, db=db)
    assert saved[["subject", "session"]].values.tolist() == [["s1", "E01"]]
    for key in ("task", "trial"):
        assert key not in saved or saved[key].isna().all(), saved
    assert "'trial' is not in the path" in caplog.text


def test_a_loader_that_does_not_iterate_the_scoped_key_still_saves_it(db, rom_files, caplog):
    """WalkRaw's other records name the task, so a blank one beside them would
    be "not recorded" and the tab's next step would find nothing."""
    with caplog.at_level("INFO"), scidb.within_key_scope({"task": "ROM"}):
        for_each(read_number, {"filepath": rom_files}, [WalkRaw], schema_keys=["subject", "session"], db=db)
        for_each(shout, {"text": WalkRaw}, [RomParsed], schema_keys=["subject", "session", "task"], db=db)
    assert "'task' added from the scope" in caplog.text
    parsed = RomParsed.load(as_df=True, db=db)
    assert parsed[["subject", "session", "task"]].values.tolist() == [["s1", "E01", "ROM"]]


def test_a_per_subject_loader_on_a_task_tab_stays_per_subject(db, rom_files):
    """Demographics: no record of it names a task."""
    for _ in range(2):  # the second run sees its own records
        with scidb.within_key_scope({"task": "ROM"}):
            for_each(read_text, {"filepath": rom_files}, [RomRaw], schema_keys=["subject", "session"], db=db)
    saved = RomRaw.load(as_df=True, db=db)
    assert len(saved) == 1 and ("task" not in saved or saved["task"].isna().all()), saved


def test_a_path_that_names_no_key_still_runs_at_every_location(db, tmp_path):
    (tmp_path / "norms.txt").write_text("norms")
    norms = _scifor.PathInput(str(tmp_path / "norms.txt"), name="norms")
    table = for_each(read_text, {"filepath": norms}, [], save=False, schema_keys=["subject"], db=db)
    assert sorted(table["subject"]) == ["s1", "s2"]


def test_a_downstream_step_runs_only_inside_the_scope(db, rom_files):
    with scidb.within_key_scope({"task": "ROM"}):
        for_each(read_text, {"filepath": rom_files}, [RomRaw], schema_keys=["subject", "session", "task"], db=db)
        for_each(shout, {"text": RomRaw}, [RomParsed], schema_keys=["subject", "session", "task"], db=db)
    parsed = RomParsed.load(as_df=True, db=db)
    assert parsed[["subject", "task"]].values.tolist() == [["s1", "ROM"]]


def test_a_template_that_names_the_scoped_key_keeps_only_its_files(db, tmp_path):
    root = tmp_path / "bytask"
    for task in ("6MWT", "ROM"):
        (root / "s1" / task).mkdir(parents=True)
        (root / "s1" / task / "f.txt").write_text(task)
    files = _scifor.PathInput(str(root / "{subject}" / "{task}" / "f.txt"), name="by_task")
    with scidb.within_key_scope({"task": "ROM"}):
        table = for_each(read_text, {"filepath": files}, [], save=False, schema_keys=["subject", "task"], db=db)
    assert table["task"].tolist() == ["ROM"]


def test_a_path_input_pinned_outside_the_scope_runs_nothing_and_says_why(db, tmp_path, caplog):
    """The scope narrows, a PathInput never overrides it: files for another
    task are found and left out, with a warning naming both tasks."""
    for subject in ("s1", "s2"):
        (tmp_path / "bytask" / subject / "MVC").mkdir(parents=True)
        (tmp_path / "bytask" / subject / "MVC" / "f.txt").write_text("MVC")
    files = _scifor.PathInput(
        str(tmp_path / "bytask" / "{subject}" / "{task}" / "f.txt"), key_regex={"task": "MVC"}, name="mvc_files"
    )
    run = dict(save=False, schema_keys=["subject", "task"], db=db)
    with caplog.at_level("INFO"), scidb.within_key_scope({"task": "MMT"}):
        table = for_each(read_text, {"filepath": files}, [], **run)
    assert table is None or len(table) == 0
    warned = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any("found 2 file(s), all at task = MVC: none is inside this run's task = MMT" in m for m in warned), warned
    assert "found on disk" not in caplog.text, "the files were found: the count is of what runs"

    caplog.clear()
    with caplog.at_level("INFO"), scidb.within_key_scope({"task": ["MMT", "MVC"]}):
        table = for_each(read_text, {"filepath": files}, [], **run)
    assert table["task"].tolist() == ["MVC", "MVC"], "a scope that includes the task runs its files"
    assert "Nothing will run" not in caplog.text


def test_a_fixed_input_reads_outside_the_scope(db):
    """Normalizing 6MWT data by another task's record, from a 6MWT tab: the
    run stays inside the scope, the Fixed input reads the location it names."""
    WalkRaw.save(np.array([4.0]), subject="s1", session="E01", task="MMT", trial="1", db=db)
    inputs = {"x": WalkRaw, "ref": scidb.Fixed(WalkRaw, task="MMT", trial="1")}
    with scidb.within_key_scope({"task": "6MWT"}):
        table = for_each(
            lambda x, ref: float(np.ravel(x)[0] / np.ravel(ref)[0]), inputs, [], save=False, db=db,
            schema_keys=["subject", "session", "task", "trial"],
        )
    got = table[table["subject"] == "s1"]
    assert got["task"].tolist() == ["6MWT"] and got["result"].tolist() == [0.25]


def test_the_scope_narrows_the_calls_own_values_and_says_when_nothing_is_left(db, caplog):
    own = dict(subject=[], session=[], trial=[])
    with caplog.at_level("INFO"), scidb.within_key_scope({"task": ["6MWT", "ROM"]}):
        table = for_each(lambda x: x, {"x": WalkRaw}, [], save=False, db=db, task=["6MWT", "10MWT"], **own)
    assert set(table["task"]) == {"6MWT"}
    assert "'task': the call gives ['6MWT', '10MWT']; inside task = 6MWT, ROM that leaves ['6MWT']" in caplog.text
    with caplog.at_level("WARNING"), scidb.within_key_scope({"task": "ROM"}):
        table = for_each(lambda x: x, {"x": WalkRaw}, [], save=False, db=db, task=["6MWT"], **own)
    assert table is None or len(table) == 0
    assert "that leaves []: nothing to run" in caplog.text


def count_rows(x):
    return len(x)


def test_a_step_that_does_not_iterate_the_scoped_key_reads_only_the_scopes_rows(db, caplog):
    WalkRaw.save(np.array([2.0]), subject="s1", session="E01", task="10MWT", trial="1", db=db)
    with caplog.at_level("INFO"), scidb.within_key_scope({"task": "6MWT"}):
        table = for_each(count_rows, {"x": WalkRaw}, [], save=False, db=db, schema_keys=["subject"], as_table=True)
    assert dict(zip(table["subject"], table["result"])) == {"s1": 1, "s2": 1}, "the 10MWT row is not read"
    assert "this step does not iterate 'task': the rows it reads are narrowed to task = 6MWT" in caplog.text


# -- the scope as a locations= selection ----------------------------------------


def test_with_scope_narrows_a_selection_and_is_idempotent():
    from scifor.locations import LocationFilter

    scope = {"task": ["ROM", "ROM2"]}
    once = ks.with_scope({"include": [[["subject", "s1"]]], "exclude_levels": {"session": ["BL"]}}, scope)
    assert once.to_dict() == {
        "include": [[["task", "ROM"], ["subject", "s1"]], [["task", "ROM2"], ["subject", "s1"]]],
        "exclude_levels": {"session": ["BL"]},
    }
    assert ks.with_scope(once, scope) == once
    assert ks.with_scope(None, {}) is None, "no scope: the selection is untouched"
    assert ks.with_scope(None, scope).matches({"subject": "s9"}), "a combination naming no task is kept"
    assert not ks.with_scope(None, scope).matches({"task": "6MWT"})
    outside = ks.with_scope(LocationFilter.build(include=[[("task", "6MWT")]]), scope)
    assert not outside.matches({"task": "6MWT"}) and not outside.matches({"task": "ROM"})


# -- status ------------------------------------------------------------------


def test_a_steps_verdict_counts_only_locations_inside_the_scope(db, rom_files):
    from scidb.provenance.status import step_status

    keys = ["subject", "session", "task"]
    with scidb.within_key_scope({"task": "ROM"}):
        for_each(read_text, {"filepath": rom_files}, [RomRaw], schema_keys=keys, db=db)
        for_each(shout, {"text": RomRaw}, [RomParsed], schema_keys=keys, db=db)
        inside = step_status(db, "shout", ["RomParsed"])
    everywhere = step_status(db, "shout", ["RomParsed"])
    tasks = lambda v: {loc.location.get("task") for o in v.outputs for loc in o.locations}  # noqa: E731
    assert tasks(inside) == {"ROM"}
    assert "6MWT" in tasks(everywhere), "unscoped, the 6MWT locations are planned too (the 2938-missing symptom)"
    assert sum(o.counts["missing"] for o in inside.outputs) == 0


class TestAFileNotLoadedInsideAScope:
    """2026-12-27: PLT003's workbook failed to load in a tab scoped to a task
    its path does not name. The step view listed it as "task (all)", new, and
    called the step succeeded."""

    KEYS = ["subject", "session", "task"]

    @pytest.fixture
    def two_files(self, db, rom_files, tmp_path):
        from scidb.provenance.state import clear_discovery_cache

        bad = tmp_path / "data" / "s2_E01"
        bad.mkdir()
        (bad / "rom.txt").write_text("no such sheet")
        clear_discovery_cache()
        yield rom_files
        clear_discovery_cache()

    def _status(self, db, scope):
        from scidb.provenance.state import clear_discovery_cache
        from scidb.provenance.status import step_status

        clear_discovery_cache()
        with scidb.within_key_scope(scope):
            status = step_status(db, read_sheet, [RomRaw])
        (out,) = status.outputs
        return status, {tuple(x.location.get(k) for k in self.KEYS): x for x in out.locations}

    def test_a_failed_file_is_failed_at_the_scopes_task(self, db, two_files):
        with scidb.within_key_scope({"task": "ROM"}):
            for_each(read_sheet, {"filepath": two_files}, [RomRaw], schema_keys=self.KEYS, db=db)
        status, at = self._status(db, {"task": "ROM"})
        assert {k: x.state for k, x in at.items()} == {
            ("s1", "E01", "ROM"): "present", ("s2", "E01", "ROM"): "failed",
        }
        assert "no such sheet" in at["s2", "E01", "ROM"].error
        assert status.outputs[0].counts["failed"] == 1

    def test_a_file_never_tried_is_new_at_the_scopes_task(self, db, two_files, tmp_path):
        with scidb.within_key_scope({"task": "ROM"}):
            for_each(read_sheet, {"filepath": two_files}, [RomRaw], schema_keys=self.KEYS, db=db)
        (tmp_path / "data" / "s3_E01").mkdir()
        (tmp_path / "data" / "s3_E01" / "rom.txt").write_text("hip")
        _, at = self._status(db, {"task": "ROM"})
        assert at["s3", "E01", "ROM"].state == "new"
        assert all(task == "ROM" for _s, _e, task in at), "no row without a task"


class TestTheDataViewInsideAScope:
    """2026-12-23: a 6MWT tab's data view marked every other task's locations
    red. Its three kinds of column are built apart, so each is pinned."""

    def _cells(self, db, name, scope=None):
        from scidb.provenance.data_view import data_view

        with scidb.within_key_scope(scope):
            view = data_view(db, [name])
        (col,) = view["columns"]
        assert set(view["locations"]) == set(col["cells"])
        return {k: c["state"] for k, c in col["cells"].items()}, view

    def test_a_step_output(self, db, rom_files):
        keys = ["subject", "session", "task"]
        with scidb.within_key_scope({"task": "ROM"}):
            for_each(read_text, {"filepath": rom_files}, [RomRaw], schema_keys=keys, db=db)
            for_each(shout, {"text": RomRaw}, [RomParsed], schema_keys=keys, db=db)
        inside, view = self._cells(db, "RomParsed", {"task": "ROM"})
        assert inside and all("task=ROM" in k for k in inside)
        assert view["within_text"] == "task = ROM"
        everywhere, view = self._cells(db, "RomParsed")
        assert any("task=6MWT" in k for k in everywhere), "the false alarms, with no scope"
        assert view["within"] == {} and view["within_text"] == ""

    def test_a_raw_variable(self, db):
        WalkRaw.save(np.array([2.0]), subject="s1", session="E01", task="ROM", trial="1", db=db)
        inside, _ = self._cells(db, "WalkRaw", {"task": "6MWT"})
        assert inside and all("task=6MWT" in k for k in inside)
        assert "present" in inside.values()

    def test_data_another_function_or_a_hand_saved(self, db, rom_files):
        keys = ["subject", "session", "task"]
        with scidb.within_key_scope({"task": "ROM"}):
            for_each(read_text, {"filepath": rom_files}, [RomRaw], schema_keys=keys, db=db)
        RomRaw.save("by hand", subject="s1", session="E01", task="6MWT", db=db)
        inside, _ = self._cells(db, "RomRaw", {"task": "ROM"})
        assert inside and all("task=ROM" in k for k in inside)
        everywhere, _ = self._cells(db, "RomRaw")
        assert any("task=6MWT" in k and s == "present" for k, s in everywhere.items())


def test_types_without_data_reads_within_the_scope(db):
    """2026-12-21: a run within task=6MWT is refused before it starts when an
    input has no data there; a value the database does not hold yet is fine
    as a scope (no record is inside it, so every input is reported)."""
    from scidb import types_without_data

    assert types_without_data(["WalkRaw"], {"task": ["6MWT"]}, db) == []
    assert types_without_data(["WalkRaw"], {"task": ["ROM"]}, db) == ["WalkRaw"]
    assert types_without_data(["WalkRaw", "RomRaw"], None, db) == ["RomRaw"]
    assert types_without_data([], {"task": ["ROM"]}, db) == []


def test_types_without_data_counts_a_variable_saved_with_no_schema_keys(db):
    """A norms table has no location, so it is inside every scope; the step
    reading it was refused with "has no data" (caught before v0.4.72)."""
    RomRaw.save("norms", db=db)

    assert scidb.types_without_data(["RomRaw"], None, db) == []
    assert scidb.types_without_data(["RomRaw"], {"task": ["ROM"]}, db) == []


def test_types_without_data_reports_a_cleared_variable(db):
    """A clear keeps the ``_record`` rows, so reading those said "has data"."""
    from scidb.store.clear_data import clear_data

    assert scidb.types_without_data(["WalkRaw"], None, db) == []
    clear_data(db, "test")
    assert scidb.types_without_data(["WalkRaw"], None, db) == ["WalkRaw"]
