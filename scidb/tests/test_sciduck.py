"""scidb's SciDuck: schema ids, the variable list and groups.

``SciDuck`` moved here from sciduckdb (plan P3 stage 6, D4): its three
tables are declared in ``scidb.store.tables`` and created on a writable open
(connect -> ``tables.ensure_core`` -> schema validation). The codec and the
connection it builds on are sciduckdb's, tested there
(``sciduckdb/tests/test_codec_storage.py``).
"""

import json

import pytest

from scidb.store.sciduck import SciDuck

# Every test here runs under the append-only guard (plan D1, WP A2).
pytestmark = pytest.mark.usefixtures("append_only_guard")


@pytest.fixture
def duck():
    """A fresh in-memory SciDuck."""
    db = SciDuck(":memory:", dataset_schema=["subject", "session", "trial"])
    yield db
    db.close()


def register(duck: SciDuck, name: str) -> None:
    """A row in ``_variables``, as scidb's save writes one."""
    from scidb.store.record_store import record_variable_dtype

    record_variable_dtype(duck, name, json.dumps({"mode": "single_column"}))


# ---------------------------------------------------------------------------
# Initialization
# ---------------------------------------------------------------------------


class TestInit:
    """Test SciDuck initialization."""

    def test_creates_metadata_tables(self, duck):
        """Should create _schema, _variables, and _variable_groups tables."""
        tables = [
            row[0]
            for row in duck.fetchall(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main'"
            )
        ]
        assert "_schema" in tables
        assert "_variables" in tables
        assert "_variable_groups" in tables

    def test_stores_dataset_schema(self, duck):
        """Should store the dataset schema."""
        assert duck.dataset_schema == ["subject", "session", "trial"]

    def test_schema_mismatch_raises(self, tmp_path):
        """Reopening with different schema should raise ValueError."""
        db_path = tmp_path / "schema_test.duckdb"
        db1 = SciDuck(db_path, dataset_schema=["subject", "session"])
        # Populate _schema
        db1.batch_get_or_create_schema_ids(
            {("session", ("S01", "A")): {"subject": "S01", "session": "A"}}
        )
        db1.close()

        with pytest.raises(ValueError, match="Schema key mismatch"):
            SciDuck(db_path, dataset_schema=["subject", "trial"])

    def test_repr(self, duck):
        """Should return a readable repr."""
        r = repr(duck)
        assert "SciDuck" in r
        assert "variables=" in r

    def test_context_manager(self, tmp_path):
        """Should work as a context manager."""
        db_path = tmp_path / "ctx.duckdb"
        with SciDuck(db_path, dataset_schema=["subject"]) as db:
            register(db, "x")
        # Connection should be closed after exiting


# ---------------------------------------------------------------------------
# Groups
# ---------------------------------------------------------------------------


class TestGroups:
    """Test variable grouping functionality."""

    def test_add_to_group(self, duck):
        """Should add variables to a group."""
        register(duck, "var_a")
        register(duck, "var_b")

        duck.add_to_group("my_group", ["var_a", "var_b"])

        members = duck.get_group("my_group")
        assert "var_a" in members
        assert "var_b" in members

    def test_add_single_string(self, duck):
        """Should accept a single string instead of list."""
        duck.add_to_group("single", "var_x")
        members = duck.get_group("single")
        assert "var_x" in members

    def test_remove_from_group(self, duck):
        """Should remove variable from group."""
        duck.add_to_group("grp", ["var_a", "var_b"])
        duck.remove_from_group("grp", "var_a")

        members = duck.get_group("grp")
        assert "var_a" not in members
        assert "var_b" in members

    def test_list_groups(self, duck):
        """Should list all group names."""
        duck.add_to_group("group_1", "a")
        duck.add_to_group("group_2", "b")

        groups = duck.list_groups()
        assert "group_1" in groups
        assert "group_2" in groups

    def test_add_duplicate_is_idempotent(self, duck):
        """Adding same variable to same group twice should not duplicate."""
        duck.add_to_group("grp", "var_a")
        duck.add_to_group("grp", "var_a")

        members = duck.get_group("grp")
        assert members.count("var_a") == 1


# ---------------------------------------------------------------------------
# List / Inspect
# ---------------------------------------------------------------------------


class TestListInspect:
    """Test listing and inspection features."""

    def test_list_variables(self, duck):
        """Should list all variables with metadata."""
        register(duck, "alpha")
        register(duck, "beta")

        var_list = duck.list_variables()
        assert len(var_list) == 2
        names = list(var_list["variable_name"])
        assert "alpha" in names
        assert "beta" in names



# ---------------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------------


class TestPersistence:
    def test_variable_survives_reconnect(self, tmp_path):
        """Variable metadata should survive reconnection."""
        db_path = tmp_path / "persist_ver.duckdb"
        schema = ["subject"]

        db1 = SciDuck(db_path, dataset_schema=schema)
        register(db1, "registered")
        db1.close()

        db2 = SciDuck(db_path, dataset_schema=schema)
        names = list(db2.list_variables()["variable_name"])
        db2.close()

        assert names == ["registered"]


# ---------------------------------------------------------------------------
# Schema ids (non-contiguous keys)
# ---------------------------------------------------------------------------


@pytest.fixture
def wide_duck():
    """Provide a SciDuck with a wider schema for non-contiguous key tests."""
    db = SciDuck(
        ":memory:",
        dataset_schema=["subject", "intervention", "timepoint", "speed", "trial"],
    )
    yield db
    db.close()


def _speed_combo(subject, speed):
    keys = {"subject": subject, "intervention": "RMT30", "speed": speed}
    return (subject, "RMT30", speed), keys


class TestSchemaIds:
    """batch_get_or_create_schema_ids: the one owner of _schema rows."""

    def test_schema_row_has_nulls_for_skipped_keys(self, wide_duck):
        """Skipped schema keys should be NULL in _schema table."""
        wide_duck.batch_get_or_create_schema_ids(dict([_speed_combo("S01", "SSV")]))
        row = wide_duck.fetchdf("SELECT * FROM _schema WHERE speed IS NOT NULL")
        assert row["timepoint"].iloc[0] is None
        assert row["trial"].iloc[0] is None
        assert row["subject"].iloc[0] == "S01"
        assert row["intervention"].iloc[0] == "RMT30"
        assert row["speed"].iloc[0] == "SSV"

    def test_distinct_non_contiguous_locations_get_distinct_ids(self, wide_duck):
        ids = wide_duck.batch_get_or_create_schema_ids(
            dict([_speed_combo("S01", "SSV"), _speed_combo("S01", "FV")])
        )
        assert len(set(ids.values())) == 2
        schema_rows = wide_duck.fetchdf(
            "SELECT * FROM _schema WHERE speed IS NOT NULL"
        )
        assert set(schema_rows["speed"]) == {"SSV", "FV"}

    def test_second_batch_reuses_existing_and_allocates_new_without_collision(
        self, wide_duck
    ):
        """Regression: ids are allocated from MAX(schema_id)+1, so a later
        batch must reuse existing rows and never collide with them."""
        first = wide_duck.batch_get_or_create_schema_ids(
            dict([_speed_combo("S01", "SSV"), _speed_combo("S02", "SSV")])
        )
        second = wide_duck.batch_get_or_create_schema_ids(
            dict([_speed_combo("S01", "SSV"), _speed_combo("S02", "FV")])
        )
        assert second[("S01", "RMT30", "SSV")] == first[
            ("S01", "RMT30", "SSV")
        ]
        assert second[("S02", "RMT30", "FV")] not in first.values()

    def test_batch_then_single_schema_id_no_collision(self, wide_duck):
        """Regression: both paths allocate from MAX(schema_id)+1. The single
        path formerly used a DuckDB sequence, which could fall out of sync and
        hit a duplicate primary key on _schema."""
        batch_ids = wide_duck.batch_get_or_create_schema_ids(
            dict([_speed_combo("S01", "SSV"), _speed_combo("S01", "FV")])
        )
        _, new_keys = _speed_combo("S02", "FV")
        new_id = wide_duck.get_or_create_schema_id(new_keys)
        assert new_id not in batch_ids.values()
        key, existing_keys = _speed_combo("S01", "SSV")
        existing_id = wide_duck.get_or_create_schema_id(existing_keys)
        assert existing_id == batch_ids[key]

    def test_single_then_batch_schema_id_no_collision(self, wide_duck):
        key, keys = _speed_combo("S01", "SSV")
        id1 = wide_duck.get_or_create_schema_id(keys)
        batch_ids = wide_duck.batch_get_or_create_schema_ids(
            dict([_speed_combo("S01", "SSV"), _speed_combo("S01", "FV")])
        )
        assert batch_ids[key] == id1
        assert batch_ids[("S01", "RMT30", "FV")] != id1


def test_list_variables_if_open_returns_none_when_closed_without_error(
    tmp_path, caplog
):
    """The best-effort read checks and queries as one step: closed -> None,
    and no ERROR traceback (scistack.log 2026-10-19 15:08:27)."""
    import logging

    from scidb.store.sciduck import SciDuck

    db = SciDuck(str(tmp_path / "ifopen.duckdb"), dataset_schema=["subject"])
    assert db.list_variables_if_open() is not None
    db.close()
    caplog.set_level(logging.DEBUG)
    assert db.list_variables_if_open() is None
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    db.reopen()
    assert list(db.list_variables_if_open().columns) == list(
        db.list_variables().columns
    )
    db.close()




# ---------------------------------------------------------------------------
# A location is its key SET (2026-12-06, plan-order-free-keys.md stage B)
# ---------------------------------------------------------------------------


class TestKeySetLookup:
    def test_the_same_keys_in_another_order_name_one_location(self, wide_duck):
        a = wide_duck.get_or_create_schema_id({"subject": "S01", "speed": "SSV"})
        b = wide_duck.get_or_create_schema_id({"speed": "SSV", "subject": "S01"})
        assert a == b
        assert wide_duck.fetchall("SELECT COUNT(*) FROM _schema")[0][0] == 1

    def test_a_different_key_set_is_a_different_location(self, wide_duck):
        a = wide_duck.get_or_create_schema_id({"subject": "S01"})
        b = wide_duck.get_or_create_schema_id({"subject": "S01", "speed": "SSV"})
        assert a != b

    def test_batch_and_single_agree(self, wide_duck):
        one = wide_duck.get_or_create_schema_id({"subject": "S01", "speed": "SSV"})
        got = wide_duck.batch_get_or_create_schema_ids(
            {"x": {"speed": "SSV", "subject": "S01"}, "y": {"subject": "S02"}}
        )
        assert got["x"] == one
        assert got["y"] != one

    def test_no_schema_level_column(self, wide_duck):
        cols = [r[0] for r in wide_duck.fetchall(
            "SELECT column_name FROM information_schema.columns WHERE table_name = '_schema'"
        )]
        assert "schema_level" not in cols




# ---------------------------------------------------------------------------
# Location ids from the database's counter (plan-duckdb-owned-state.md B1)
# ---------------------------------------------------------------------------


def _schema_rows(duck):
    return duck.fetchall("SELECT * FROM _schema ORDER BY schema_id")


class TestOldProjectFilesRefused:
    """No migration in beta (plan D5): an old _schema is refused, not repaired."""

    @pytest.mark.parametrize(
        "ddl",
        [
            # before 2026-12-06: still carries schema_level
            "CREATE TABLE _schema (schema_id INTEGER PRIMARY KEY, "
            'schema_level VARCHAR NOT NULL, "subject" VARCHAR)',
            # before B1: schema_id not drawn from the counter
            'CREATE TABLE _schema (schema_id INTEGER PRIMARY KEY, "subject" VARCHAR)',
        ],
    )
    @pytest.mark.parametrize("read_only", [False, True])
    def test_old_schema_table_is_refused(self, tmp_path, caplog, ddl, read_only):
        import logging

        import duckdb
        from sciduckdb import OldTableShapeError

        path = tmp_path / "old.duckdb"
        con = duckdb.connect(str(path))
        con.execute(ddl)
        con.close()
        caplog.set_level(logging.ERROR)
        with pytest.raises(OldTableShapeError, match="_schema"):
            SciDuck(path, ["subject"], read_only=read_only)
        assert any("old-shape _schema" in r.getMessage() for r in caplog.records)
        # The refusal closed the connection: the file can be opened again.
        duckdb.connect(str(path)).close()


def _location_index_expressions(duck):
    from scidb.store import tables

    row = duck.fetchone(
        "SELECT expressions FROM duckdb_indexes() WHERE index_name = ?",
        [tables.SCHEMA_LOCATION_INDEX],
    )
    return str(row[0]).replace('"', "") if row else None


class TestSchemaIdAllocation:
    def test_no_extra_columns_and_index_built_from_declared_keys(self, wide_duck):
        cols = [r[0] for r in wide_duck.fetchall(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = '_schema' ORDER BY ordinal_position"
        )]
        assert cols == ["schema_id", *wide_duck.dataset_schema]
        exprs = _location_index_expressions(wide_duck)
        for key in wide_duck.dataset_schema:
            assert f"COALESCE({key}, chr(0))" in exprs

    def test_single_and_batch_agree_across_key_sets_and_spellings(self, wide_duck):
        one = wide_duck.get_or_create_schema_id({"subject": "S01", "trial": 1})
        got = wide_duck.batch_get_or_create_schema_ids(
            {
                "float": {"subject": "S01", "trial": 1.0},
                "text": {"trial": "1", "subject": "S01"},
                "coarse": {"subject": "S01"},
                "none": {},
            }
        )
        assert got["float"] == got["text"] == one
        assert len({got["coarse"], got["none"], one}) == 3
        assert wide_duck.get_or_create_schema_id({"subject": "S01"}) == got["coarse"]
        assert wide_duck.fetchone("SELECT COUNT(*) FROM _schema")[0] == 3

    def test_a_batch_naming_one_location_twice_gets_one_row(self, wide_duck):
        """Regression: the old batch path matched both spellings as missing
        and inserted the location twice."""
        got = wide_duck.batch_get_or_create_schema_ids(
            {"a": {"subject": "S01", "trial": 1.0}, "b": {"subject": "S01", "trial": "1"}}
        )
        assert got["a"] == got["b"]
        assert wide_duck.fetchone("SELECT COUNT(*) FROM _schema")[0] == 1

    def test_duplicate_location_with_blank_keys_gets_one_id(self, wide_duck):
        """Blank (NULL) keys: a plain UNIQUE would let a duplicate in."""
        first = wide_duck.get_or_create_schema_id({"subject": "S01"})
        again = wide_duck.batch_get_or_create_schema_ids({"x": {"subject": "S01"}})["x"]
        assert first == again
        assert len(_schema_rows(wide_duck)) == 1
        # The database itself refuses a second row for the location ...
        import duckdb

        with pytest.raises(duckdb.ConstraintException):
            wide_duck.execute('INSERT INTO _schema ("subject") VALUES (?)', ["S01"])
        # ... but an empty string is a value, not a blank.
        wide_duck.execute('INSERT INTO _schema ("subject", "trial") VALUES (?, ?)', ["S01", ""])
        assert len(_schema_rows(wide_duck)) == 2

    def test_ids_come_from_the_sequence(self, wide_duck):
        ids = wide_duck.batch_get_or_create_schema_ids(
            {i: {"subject": f"S{i}"} for i in range(5)}
        )
        assert sorted(ids.values()) == list(range(1, 6))
        nxt = wide_duck.fetchone("SELECT nextval('_schema_id_seq')")[0]
        assert nxt == 6
        new = wide_duck.get_or_create_schema_id({"subject": "S99"})
        assert new > nxt  # the counter's next value, gaps harmless

    def test_counter_behind_explicit_ids_catches_up(self, wide_duck, caplog):
        """A bundle load copies schema ids verbatim, leaving the counter
        behind them; a new location must still get a fresh id."""
        import logging

        wide_duck.execute(
            'INSERT INTO _schema (schema_id, "subject") VALUES (1, \'A\'), (2, \'B\'), (3, \'C\')'
        )
        caplog.set_level(logging.WARNING)
        got = wide_duck.batch_get_or_create_schema_ids(
            {"a": {"subject": "A"}, "d": {"subject": "D"}, "e": {"subject": "E"}}
        )
        assert got["a"] == 1
        assert got["d"] > 3 and got["e"] > 3 and got["d"] != got["e"]
        assert any("_schema_id_seq was behind" in r.getMessage() for r in caplog.records)
        assert wide_duck.fetchone("SELECT COUNT(*) FROM _schema")[0] == 5

    def test_interleaved_writers_never_duplicate_a_location(self, tmp_path):
        """Two connections in one process: one creates a location inside a
        transaction while the other creates the same one and commits first.
        The location index makes the later write fail loudly instead of
        leaving two rows (the old MAX + 1 path committed both)."""
        path = tmp_path / "two.duckdb"
        one = SciDuck(path, ["subject", "trial"])
        two = SciDuck(path, ["subject", "trial"])
        try:
            with pytest.raises(Exception):
                with one.transaction("interleave"):
                    one.get_or_create_schema_id({"subject": "S01"})
                    two.get_or_create_schema_id({"subject": "S01"})
            count = "SELECT COUNT(*) FROM _schema WHERE \"subject\" = 'S01'"
            assert two.fetchone(count)[0] <= 1
            a = one.get_or_create_schema_id({"subject": "S01"})
            b = two.get_or_create_schema_id({"subject": "S01"})
            assert a == b
            assert two.fetchone(count)[0] == 1
        finally:
            one.close()
            two.close()

    def test_threads_sharing_a_connection_agree(self, wide_duck):
        from concurrent.futures import ThreadPoolExecutor

        locations = [{"subject": f"S{i % 7}", "trial": str(i % 3)} for i in range(84)]
        with ThreadPoolExecutor(max_workers=8) as pool:
            ids = list(pool.map(wide_duck.get_or_create_schema_id, locations))
        by_loc = {}
        for loc, sid in zip(locations, ids):
            by_loc.setdefault((loc["subject"], loc["trial"]), set()).add(sid)
        assert all(len(s) == 1 for s in by_loc.values())
        assert wide_duck.fetchone("SELECT COUNT(*) FROM _schema")[0] == 21

    def test_key_change_re_creates_the_index_under_the_new_keys(self, tmp_path):
        """A schema-key change on a _schema holding locations: DuckDB refuses
        RENAME/DROP COLUMN while the location index exists, so the change
        drops it and re-creates it from the declaration (D15). An index left
        under the old keys would call two locations that differ only in an
        added key duplicates."""
        import scifor as _scifor

        from scidb import configure_database
        from scidb.store.schema_keys_change import change_schema_keys

        path = tmp_path / "keys.duckdb"
        _scifor.set_schema([])
        try:
            db = configure_database(path, ["subject", "old", "gone"])
            before = db._duck.get_or_create_schema_id({"subject": "S01", "old": "x"})
            change_schema_keys(
                db, ["subject", "new", "session"], renames={"old": "new"}, reason="test"
            )
            db = configure_database(path, ["subject", "new", "session"])
            duck = db._duck
            exprs = _location_index_expressions(duck)
            assert "COALESCE(session, chr(0))" in exprs and "old" not in exprs
            assert duck.get_or_create_schema_id({"subject": "S01", "new": "x"}) == before
            finer = duck.get_or_create_schema_id({"subject": "S01", "new": "x", "session": "A"})
            assert finer != before
            db.close()
        finally:
            _scifor.set_schema([])


class TestGroupsAppendOnly:
    """_variable_groups is a log (plan D1): the regression pair."""

    def test_remove_appends_a_tombstone_and_deletes_nothing(self, duck):
        duck.add_to_group("grp", ["var_a", "var_b"])
        duck.add_to_group("grp", "var_a")  # unchanged: skipped
        duck.remove_from_group("grp", "var_a")
        duck.remove_from_group("grp", "var_a")  # already gone: skipped
        assert duck.get_group("grp") == ["var_b"]
        log = duck.fetchall(
            "SELECT group_name, variable_name, removed FROM _variable_groups__log ORDER BY seq"
        )
        assert log == [
            ("grp", "var_a", False),
            ("grp", "var_b", False),
            ("grp", "var_a", True),
        ]

    def test_re_adding_after_remove_restores_membership(self, duck):
        duck.add_to_group("grp", "var_a")
        duck.remove_from_group("grp", "var_a")
        duck.add_to_group("grp", "var_a")
        assert duck.get_group("grp") == ["var_a"]
        assert duck.list_groups() == ["grp"]
