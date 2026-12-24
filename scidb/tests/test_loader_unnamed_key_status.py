"""A loader ticked for a key its path does not name: the run and the step's
status agree. The run leaves the key blank instead of borrowing another task's
values (2026-12-24, one sit-to-stand file saved as 15 trials), so the status
must not ask for the trials it no longer invents, and a re-run has nothing to do.
"""

from pathlib import Path

import pytest
import scifor as _scifor

import scidb
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance.status import step_status
from scidb.store.key_roles import set_key_roles


class Raw(BaseVariable):
    """Shared by the walking and the sit-to-stand tab, as FilteredEMG is."""


class Upper(BaseVariable):
    pass


def read_sts(filepath):
    return Path(str(filepath)).read_text()


def upper(text):
    return str(text).upper()


KEYS = ["subject", "session", "task", "trial"]


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "x.duckdb", KEYS)
    set_key_roles(database, planning=["subject", "session", "task"], ragged=["trial"])
    for trial in ("1", "2", "3"):  # uneven: s2 has no walking data at all
        Raw.save("walk", subject="s1", session="E01", task="6MWT", trial=trial, db=database)
    for subject in ("s1", "s2"):
        (tmp_path / "d" / subject).mkdir(parents=True)
        (tmp_path / "d" / subject / "E01.txt").write_text(subject)
    yield database
    database.close()
    _scifor.set_schema([])


@pytest.mark.parametrize("scope", [{"task": "STS"}, None])
def test_run_status_and_rerun_agree(db, tmp_path, scope, capsys):
    files = _scifor.PathInput(str(tmp_path / "d" / "{subject}" / "{session}.txt"), name="sts")

    def run():
        for_each(read_sts, {"filepath": files}, [Raw], schema_keys=KEYS, db=db)
        for_each(upper, {"text": Raw}, [Upper], schema_keys=KEYS, db=db)

    with scidb.within_key_scope(scope):
        run()
        run()
        verdicts = {
            f: step_status(db, f, [o]) for f, o in (("read_sts", "Raw"), ("upper", "Upper"))
        }
    for variable, walk in ((Raw, "walk"), (Upper, "WALK")):
        saved = variable.load(as_df=True, db=db)
        sts = saved[saved["data"] != walk]
        assert sorted(sts["subject"]) == ["s1", "s2"], saved
        assert sts["trial"].isna().all(), "no trial borrowed from the walking data"
        assert (sts["task"] == "STS").all() if scope else sts["task"].isna().all()
    assert not verdicts["upper"].needs_running, verdicts["upper"]
    if scope:
        assert not verdicts["read_sts"].needs_running, verdicts["read_sts"]
