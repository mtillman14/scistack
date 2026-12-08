"""The schema-key kind caches and the registered-type cache follow the commit
revision, not a rollback hook (plan WP B4 / D14).

* a write that rolled back never moves the revision, so what it showed
  (a key's kind, a type's registration) is not remembered afterwards;
* a commit by someone else moves it, so the next load sees the new kind;
* a load reads the revision once, not once per restored value.
"""

import pytest

import scifor
from sciduckdb import commit_log
from scidb import BaseVariable, configure_database


class KindVar(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path):
    scifor.set_schema([])
    db = configure_database(tmp_path / "kinds.duckdb", ["subject", "trial"])
    for trial in (1, 2, 3):
        KindVar.save(float(trial), db=db, subject=1, trial=trial)
    yield db
    scifor.set_schema([])
    db.close()


def _revision(db):
    return commit_log.current_revision(db._duck)


def test_current_revision_follows_commits_only(db):
    before = _revision(db)
    assert before is not None
    with pytest.raises(RuntimeError):
        with db.transaction("doomed"):
            KindVar.save(9.0, db=db, subject=2, trial=4)
            raise RuntimeError("boom")
    assert _revision(db) == before
    KindVar.save(9.0, db=db, subject=2, trial=4)
    assert _revision(db) > before


def test_a_rolled_back_kind_change_is_not_visible_afterwards(db):
    assert db.schema_key_loads_as("trial") == "numbers"
    with pytest.raises(RuntimeError):
        with db.transaction("doomed"):
            KindVar.save(7.0, db=db, subject=1, trial="01")  # one padded value: strings
            # The writer sees its own uncommitted write.
            assert db.schema_key_loads_as("trial") == "strings"
            raise RuntimeError("boom")
    assert db.schema_key_loads_as("trial") == "numbers"
    assert db.restore_schema_value("trial", "2") == 2


def test_a_committed_kind_change_is_visible(db):
    assert db.schema_key_loads_as("trial") == "numbers"
    with db.transaction("kept"):
        KindVar.save(7.0, db=db, subject=1, trial="01")
        assert db.schema_key_loads_as("trial") == "strings"
    assert db.schema_key_loads_as("trial") == "strings"


def test_an_external_commit_that_changes_a_kind_is_seen(db):
    assert db.schema_key_loads_as("trial") == "numbers"  # cached
    # What another process's save does: new rows, committed, logged. This goes
    # through the connection, not the manager, so nothing here forgets caches.
    db._duck.get_or_create_schema_id({"subject": "9", "trial": "01"})
    assert db.schema_key_loads_as("trial") == "strings"


def test_a_load_reads_the_revision_once_not_per_value(db, monkeypatch):
    for trial in range(4, 60):
        KindVar.save(float(trial), db=db, subject=1, trial=trial)
    db.load_all_as_df(KindVar, {})  # fills the kind caches
    calls = []
    real = commit_log.current_revision
    monkeypatch.setattr(
        commit_log, "current_revision", lambda duck: calls.append(1) or real(duck)
    )
    df = db.load_all_as_df(KindVar, {})
    assert len(df) == 59
    assert len(calls) <= 1


def _new_type(name):
    """A variable class born after the database opened: configure_database
    registers the classes that exist then, outside any transaction."""
    return type(name, (BaseVariable,), {})


def test_a_type_registered_in_a_rolled_back_transaction_is_registered_again(db):
    KindTxVar = _new_type("KindTxVarRolledBack")
    with pytest.raises(RuntimeError):
        with db.transaction("doomed"):
            KindTxVar.save(1.0, db=db, subject=1, trial=1)
            assert KindTxVar.__name__ in db._unconfirmed_types
            raise RuntimeError("boom")
    # In memory the type is still known, unconfirmed...
    assert KindTxVar.__name__ in db._registered_types
    # ...the next save checks the table, finds no row and registers it again.
    KindTxVar.save(2.0, db=db, subject=1, trial=2)
    rows = db._duck.fetchall(f"SELECT COUNT(*) FROM _registered_types WHERE type_name = '{KindTxVar.__name__}'")
    assert rows[0][0] == 1
    assert KindTxVar.__name__ not in db._unconfirmed_types  # registered outside a transaction


def test_a_type_registered_in_a_committed_transaction_is_confirmed(db):
    KindTxVar = _new_type("KindTxVarCommitted")
    with db.transaction("kept"):
        KindTxVar.save(1.0, db=db, subject=1, trial=1)
        assert db._unconfirmed_types.get(KindTxVar.__name__) is not None
        KindTxVar.save(2.0, db=db, subject=1, trial=2)  # same transaction: still trusted
        assert KindTxVar.__name__ in db._unconfirmed_types
    KindTxVar.save(3.0, db=db, subject=1, trial=3)
    assert KindTxVar.__name__ not in db._unconfirmed_types
    rows = db._duck.fetchall(f"SELECT COUNT(*) FROM _registered_types WHERE type_name = '{KindTxVar.__name__}'")
    assert rows[0][0] == 1


# -- readers outside the load paths check the revision too -------------------
# upstream_provenance and the inspector's ambiguity labels restore schema
# values through the same cached kinds; they must notice another process's
# commit like a load does (plan D14).


def test_upstream_provenance_sees_an_external_kind_change(db):
    from scidb.provenance import query as provenance_query

    rid = db._duck.fetchall(
        "SELECT r.record_id FROM _record r JOIN _schema s ON r.schema_id = s.schema_id "
        "WHERE r.type = 'KindVar' AND s.trial = '2'"
    )[0][0]
    [node] = provenance_query.upstream_provenance(db, rid)
    assert node["schema"]["trial"] == 2  # numbers, and now cached
    db._duck.get_or_create_schema_id({"subject": "9", "trial": "01"})  # another process
    [node] = provenance_query.upstream_provenance(db, rid)
    assert node["schema"]["trial"] == "2"


def test_inspect_ambiguity_labels_see_an_external_kind_change(tmp_path):
    import datetime

    from scidb.inspect.api import Inspector
    from scidb.model.exceptions import AmbiguousVersionError

    scifor.set_schema([])
    db = configure_database(tmp_path / "when.duckdb", ["subject", "when"])
    try:
        for minute in (12, 13):
            KindVar.save(
                1.0, db=db, subject=1, when=datetime.datetime(2026, 7, 9, 15, minute)
            )
        insp = Inspector(db)
        with pytest.raises(AmbiguousVersionError) as first:
            insp.trace(KindVar, subject=1)
        assert "when=2026-07-09 15:12:00" in str(first.value)  # dates, now cached
        db._duck.get_or_create_schema_id({"subject": "9", "when": "not a date"})  # another process
        with pytest.raises(AmbiguousVersionError) as second:
            insp.trace(KindVar, subject=1)
        assert "when=2026-07-09T15:12:00" in str(second.value)  # strings
    finally:
        scifor.set_schema([])
        db.close()
