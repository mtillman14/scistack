"""A dict-valued record must reach the next function as a dict.

A variable whose value is a dict is stored one DuckDB column per key
(sciduckdb ``multi_column`` mode) and loaded by ``for_each`` in the spread
layout, so a single record looks exactly like a one-row table by the time
scifor extracts it per combo.

Regression this pins (see .claude/plan-matlab-struct-and-iteration-26-09-02.md,
defect 3): the consuming function received a 1xN DataFrame, so every key
access returned a Series instead of the array that was saved. From MATLAB the
same path produced a 1xN table whose fields were 1x1 cells.

``DatabaseManager._load_record`` already rebuilds the dict for a single-record
``.load()``, and ``_load_as_df_via_iterator`` already keeps a ``nested`` dict
whole — only the batched spread path lost it.
"""

import numpy as np
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each

SCHEMA = ["subject", "trial"]


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "test_dict_roundtrip.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


class RawEmg(BaseVariable):
    """Records are dicts: one key per muscle."""


class Envelope(BaseVariable):
    pass


class PlainTable(BaseVariable):
    """Records are DataFrames — the shape that must NOT be converted."""


# ---------------------------------------------------------------------------
# The round-trip
# ---------------------------------------------------------------------------


def test_dict_record_arrives_as_a_dict(db):
    for subject in (1, 2):
        RawEmg.save(
            {"RHAM": np.array([1.0, 2.0]) * subject, "RVL": np.array([3.0])},
            subject=subject,
            trial=1,
        )

    received = []

    def summarize(emg):
        received.append(emg)
        return float(np.max(emg["RHAM"]))

    for_each(
        summarize,
        {"emg": RawEmg},
        [Envelope],
        subject=[1, 2],
        trial=[1],
        save=False,
    )

    assert len(received) == 2
    assert all(isinstance(r, dict) for r in received), [type(r) for r in received]
    assert all(sorted(r) == ["RHAM", "RVL"] for r in received)
    assert np.allclose(received[0]["RHAM"], [1.0, 2.0])
    assert np.allclose(received[1]["RHAM"], [2.0, 4.0])


def test_dataframe_record_is_still_a_frame(db):
    """The mark is per-storage-mode, not per-shape: a DataFrame-valued
    variable with several columns keeps its frame."""
    import pandas as pd

    PlainTable.save(pd.DataFrame({"a": [1.0], "b": [2.0]}), subject=1, trial=1)

    received = []
    for_each(
        lambda tbl: received.append(tbl) or 0.0,
        {"tbl": PlainTable},
        [Envelope],
        subject=[1],
        trial=[1],
        save=False,
    )

    assert len(received) == 1
    assert not isinstance(received[0], dict)


def test_as_table_still_delivers_the_frame(db):
    """``as_table`` is an explicit request for the spread columns."""
    RawEmg.save({"RHAM": np.array([1.0]), "RVL": np.array([2.0])}, subject=1, trial=1)

    received = []
    for_each(
        lambda emg: received.append(emg) or 0.0,
        {"emg": RawEmg},
        [Envelope],
        as_table=True,
        subject=[1],
        trial=[1],
        save=False,
    )

    assert not isinstance(received[0], dict)


def test_column_selection_still_selects_columns(db):
    """Spreading exists so ``Type("col")`` works; the mark must not undo it."""
    RawEmg.save({"RHAM": np.array([1.0]), "RVL": np.array([2.0])}, subject=1, trial=1)

    received = []
    for_each(
        lambda emg: received.append(emg) or 0.0,
        {"emg": RawEmg["RHAM"]},
        [Envelope],
        subject=[1],
        trial=[1],
        save=False,
    )

    assert not isinstance(received[0], dict)


def _run(fn, spec=RawEmg, outputs=(Envelope,), **options):
    for_each(fn, {"emg": spec}, list(outputs), subject=[1], **options)


def test_coarser_iteration_gives_a_list_of_dicts(db):
    """One call over several struct records gets all of them as dicts; only
    as_table and a column selection give anything else."""
    import pandas as pd

    for trial in (1, 2):
        RawEmg.save(
            {"RHAM": np.arange(trial + 1.0), "RVL": np.array([0.0])},
            subject=1,
            trial=trial,
        )
    received = []

    def keep(emg):
        received.append(emg)
        return 0.0

    _run(keep, save=False)
    _run(keep, save=False, as_table=True)
    _run(keep, RawEmg["RHAM"], save=False)

    records, table, column = received
    assert [type(r) for r in records] == [dict, dict]
    assert [r["RHAM"].tolist() for r in records] == [[0.0, 1.0], [0.0, 1.0, 2.0]]
    assert isinstance(table, pd.DataFrame) and "trial" in table.columns
    assert not (isinstance(column, list) and isinstance(column[0], dict))


def test_nested_dict_records_follow_the_same_rule(db):
    class NestedRec(BaseVariable):
        pass

    recs = [{"L": {"peak": float(t)}, "n": t} for t in (1, 2)]
    for t, rec in zip((1, 2), recs, strict=True):
        NestedRec.save(rec, subject=1, trial=t)
    received = []
    _run(lambda emg: received.append(emg) or 0.0, NestedRec, save=False)
    assert received == [recs]


def test_dict_record_saved_at_no_location_is_a_dict(db):
    RawEmg.save({"RHAM": 1.0, "RVL": 2.0})
    Envelope.save(1.0, subject=1, trial=1)
    received = []
    _run(lambda emg: received.append(emg) or 0.0, save=False)
    assert received == [{"RHAM": 1.0, "RVL": 2.0}]


def test_a_grown_set_of_records_reruns_with_all_of_them(db):
    """Five trials done, five added: the step runs with all ten. It is skipped
    only when none of the ten changed."""
    calls = []

    def count(emg):
        calls.append(len(emg))
        return float(len(emg))

    def save_trials(trials, value=0.0):
        for t in trials:
            RawEmg.save({"RHAM": t + value, "RVL": 0.0}, subject=1, trial=t)

    save_trials(range(1, 6))
    _run(count)
    _run(count)
    assert calls == [5]
    save_trials(range(6, 11))
    _run(count)
    _run(count)
    assert calls == [5, 10]
    save_trials([3], value=100.0)
    _run(count)
    _run(count)
    assert calls == [5, 10, 10]


def _two_trials():
    for trial in (1, 2):
        RawEmg.save({"RHAM": float(trial), "RVL": 0.0}, subject=1, trial=trial)


def test_whole_table_glue_columns_are_fields_of_each_dict(db):
    from scidb.run.glue import GlueSpec

    def glue_double(df):
        return df.assign(double=df["RHAM"] * 2)

    # A field named "data" must not be mistaken for a wrapper's .data.
    for trial in (1, 2):
        RawEmg.save({"RHAM": float(trial), "data": 0.0}, subject=1, trial=trial)
    received = []
    _run(
        lambda emg: received.append(emg) or 0.0,
        glue={"emg": GlueSpec(name="glue_double", fn=glue_double, whole_table=True)},
        save=False,
    )
    assert [r["double"] for r in received[0]] == [2.0, 4.0]
    assert set(received[0][0]) == {"RHAM", "data", "double"}


def test_per_iteration_glue_may_not_change_the_number_of_dicts(db, caplog):
    """A table's rows were protected from glue; its replacement, a list of
    dicts, must be too, or a glue could drop trials silently."""
    from scidb.run.glue import GlueSpec

    def glue_rename(records):
        return [{"ham": r["RHAM"]} for r in records]

    def glue_first(records):
        return records[:1]

    _two_trials()
    received = []

    def keep(emg):
        received.append(emg)
        return 0.0

    _run(keep, glue={"emg": GlueSpec(name="glue_rename", fn=glue_rename)}, save=False)
    assert received == [[{"ham": 1.0}, {"ham": 2.0}]]
    _run(keep, glue={"emg": GlueSpec(name="glue_first", fn=glue_first)}, save=False)
    assert len(received) == 1  # the function was never called
    assert "given 2 records and returned 1 record(s)" in caplog.text


# ---------------------------------------------------------------------------
# The accessor scidb uses to decide
# ---------------------------------------------------------------------------


def test_mapping_data_columns_reports_dict_keys(db):
    RawEmg.save({"RHAM": np.array([1.0]), "RVL": np.array([2.0])}, subject=1, trial=1)
    assert db.mapping_data_columns(RawEmg) == ["RHAM", "RVL"]


def test_mapping_data_columns_is_none_for_other_modes(db):
    import pandas as pd

    PlainTable.save(pd.DataFrame({"a": [1.0]}), subject=1, trial=1)
    Envelope.save(np.array([1.0, 2.0]), subject=1, trial=1)

    assert db.mapping_data_columns(PlainTable) is None
    assert db.mapping_data_columns(Envelope) is None


def test_mapping_data_columns_is_none_for_an_unknown_type(db):
    class NeverSaved(BaseVariable):
        pass

    assert db.mapping_data_columns(NeverSaved) is None
