"""Why a run had zero combinations (scidb.provenance.narrowing).

The case: ``plot_smmi_norms`` on a tab scoped to ``task = bioimpedance``, a
task the database never had (2026-12-21). Both combinations were filtered out
and the only warning blamed the wiring.
"""

import numpy as np
import pytest
import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance.narrowing import explain_zero
from scidb.provenance.run_report import PROBLEM, run_report
from scidb.provenance.run_summary import run_summaries
from scidb.store import key_scope
from scidb.store.exclusions import exclude_schema

KEYS = ["subject", "session", "task"]


class NarRaw(BaseVariable):
    pass


class NarOther(BaseVariable):
    pass


class NarOut(BaseVariable):
    pass


def nar_double(x):
    return x * 2


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "nar.duckdb", KEYS)
    for subject in ("PLT003", "PLT005"):
        for task in ("ROM", "MMT"):
            NarRaw.save(np.array([1.0]), subject=subject, session="E01", task=task)
    yield database
    database.close()
    _scifor.set_schema([])


ALL = {"subject": [], "session": [], "task": []}


def _run(**kw):
    kw = {**ALL, **kw}
    return for_each(nar_double, {"x": NarRaw}, [NarOut], **kw)


def _latest(db):
    return run_summaries(db._duck, "nar_double")[0]


def _why(db) -> str:
    s = _latest(db)
    assert (s.total, s.verdict) == (0, "nothing_ran")
    return "\n".join(explain_zero(s.notes["narrowing"]))


def test_a_scope_value_the_database_lacks_is_named(db, caplog):
    with key_scope.within({"task": ["bioimpedance"]}), caplog.at_level("INFO"):
        _run()
    assert explain_zero(_latest(db).notes["narrowing"]) == [
        "Nothing ran: 0 combinations.",
        "Level: subject, session, task.",
        "subject: PLT003, PLT005 (from the database).",
        "session: E01 (from the database).",
        "task: bioimpedance (from the tab's scope). The database has no data at "
        "task = bioimpedance. It has ROM, MMT.",
        "2 combinations were built; none has any saved data (2 → 0).",
    ]
    # The console and the report show the same lines.
    assert "[narrowing] nar_double: Nothing ran: 0 combinations.\n- Level:" in caplog.text
    (item,) = [a for a in run_report(db, _latest(db).run_id).attention if a.kind == "zero_combinations"]
    assert item.severity == PROBLEM
    assert "- task: bioimpedance (from the tab's scope)." in item.text


def test_exclusions_that_remove_everything_are_named(db):
    exclude_schema(subject="PLT003", reason="withdrew", db=db)
    exclude_schema(subject="PLT005", reason="withdrew", db=db)
    _run()
    assert "Exclusions removed all of the 4 combinations left (4 → 0)." in _why(db)


def test_values_that_never_occur_together_are_listed(db):
    NarRaw.save(np.array([1.0]), subject="PLT009", session="E02", task="ROM")
    _run(subject=["PLT009"], session=["E01"])
    why = _why(db)
    assert "No single key is to blame" in why
    assert "subject=PLT009, session=E01, task=ROM" in why
    assert "The database has no data at" not in why


def test_an_input_with_no_rows_there_is_named(db):
    NarOther.save(1.0, subject="PLT003", session="E01", task="Grip")
    _run(task=["Grip"])
    why = _why(db)
    assert "The 1 combination left has no input data to run on (1 → 0)." in why
    assert "It reads NarRaw." in why


def test_a_path_that_matches_no_file_is_named(tmp_path):
    """An empty database, so only the files could supply the subjects."""
    _scifor.set_schema([])
    database = configure_database(tmp_path / "empty.duckdb", KEYS)
    try:
        path = _scifor.PathInput(str(tmp_path / "none" / "{subject}.txt"), name="sheet")
        for_each(nar_double, {"x": path}, [NarOut], subject=[])
        why = _why(database)
        assert "No file on disk matches the path template" in why
        assert "{subject}.txt" in why
    finally:
        database.close()
        _scifor.set_schema([])


def test_a_dry_run_says_why_too(db, caplog):
    with key_scope.within({"task": ["bioimpedance"]}), caplog.at_level("INFO"):
        _run(dry_run=True)
    assert "The database has no data at task = bioimpedance." in caplog.text
    assert run_summaries(db._duck, "nar_double") == []


def test_a_zero_nothing_accounts_for_is_a_warning(db, caplog):
    from scidb.provenance.narrowing import Narrowing, log_zero

    trail = Narrowing()
    trail.set_keys({"subject": ["1"]}, {"subject": "caller"})
    log_zero("f", trail.to_dict())
    (record,) = [r for r in caplog.records if "[narrowing]" in r.getMessage()]
    assert record.levelname == "WARNING"
    assert "No step SciStack records removed the combinations" in record.getMessage()


def test_a_normal_run_stores_no_trail_and_looks_nothing_up(db, monkeypatch):
    from scidb.provenance.narrowing import Narrowing

    monkeypatch.setattr(Narrowing, "find_missing", lambda *a: pytest.fail("looked up on a normal run"))
    _run()
    s = _latest(db)
    assert s.computed == 4
    assert "narrowing" not in s.notes
    _run()  # all up to date: not a zero run
    assert _latest(db).verdict == "ok"
    assert "narrowing" not in _latest(db).notes
