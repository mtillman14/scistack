"""Every user-controllable Merge setting is identity: changing it makes a
new call (forward key) AND makes skip_computed recompute (recorded key).

Settings on the Merge: name, how, constituent order/types, a constituent's
column selection, Fixed and Variant pins. On the consuming argument:
as_table, distribute (run options). where= is told apart by the locations
it consumes (where-filter-system.md), so a filter that removes rows inside
a call recomputes; one that removes nothing is the same computation.
Audit 2026-12-03 (docs/claude/merge-node.md, "Identity audit").
"""

import pandas as pd
import pytest

import scifor as _scifor
from scidb import AcrossVariants, BaseVariable, Fixed, Merge, configure_database, for_each
from scidb import ColumnSelection
from scidb.model.variant import Variant
from scidb.run.foreach_config import ForEachConfig

SCHEMA = ["subject", "trial"]


class IdGait(BaseVariable):
    pass


class IdForce(BaseVariable):
    pass


class IdOther(BaseVariable):
    pass


class IdOut(BaseVariable):
    pass


def _fn(merged):
    return 1.0


def _base():
    return Merge(IdGait, IdForce, name="gf")


FORWARD_CHANGES = {
    "name": (lambda: Merge(IdGait, IdForce, name="other"), {}),
    "how": (lambda: Merge(IdGait, IdForce, name="gf", how="left"), {}),
    "order": (lambda: Merge(IdForce, IdGait, name="gf"), {}),
    "constituent": (lambda: Merge(IdGait, IdOther, name="gf"), {}),
    "third constituent": (lambda: Merge(IdGait, IdForce, IdOther, name="gf"), {}),
    "column selection": (lambda: Merge(IdGait["stride"], IdForce, name="gf"), {}),
    "Fixed": (lambda: Merge(Fixed(IdGait, trial="1"), IdForce, name="gf"), {}),
    "Variant": (lambda: Merge(Variant(IdGait, method="a"), IdForce, name="gf"), {}),
    "Fixed(Variant)": (
        lambda: Merge(Fixed(Variant(IdGait, method="a"), trial="1"), IdForce, name="gf"),
        {},
    ),
    "AcrossVariants": (lambda: Merge(AcrossVariants(IdGait), IdForce, name="gf"), {}),
    "excl_columns": (
        lambda: Merge(IdGait, ColumnSelection(IdForce, None, excl_columns=["force"]), name="gf"),
        {},
    ),
    "as_table": (_base, {"as_table": True}),
    "distribute": (_base, {"distribute": True}),
}


@pytest.mark.parametrize("label", list(FORWARD_CHANGES))
def test_each_setting_changes_the_call_id(label):
    make, kw = FORWARD_CHANGES[label]
    base = ForEachConfig(_fn, {"merged": _base()}).to_call_id()
    changed = ForEachConfig(_fn, {"merged": make()}, **kw).to_call_id()
    assert changed != base, f"{label} is not part of the Merge's identity"


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "merge_identity.duckdb", SCHEMA)
    for s in ("S01", "S02"):
        for t, force in (("1", 3.0), ("2", 9.0)):
            IdGait.save(pd.DataFrame({"stride": [1.0], "cad": [2.0]}), subject=s, trial=t)
            IdForce.save(pd.DataFrame({"force": [force]}), subject=s, trial=t)
    yield db
    _scifor.set_schema([])
    db.close()


def _run(merge, **kw) -> int:
    calls: list = []

    def fn(merged):
        calls.append(len(merged))
        return 1.0

    for_each(fn, {"merged": merge}, [IdOut], subject=["S01", "S02"],
             skip_computed=True, **kw)
    return len(calls)


RECORDED_CHANGES = {
    "how": (lambda: Merge(IdGait, IdForce, name="gf", how="inner"), {}),
    "name": (lambda: Merge(IdGait, IdForce, name="other"), {}),
    "order": (lambda: Merge(IdForce, IdGait, name="gf"), {}),
    "column selection": (lambda: Merge(IdGait["stride"], IdForce, name="gf"), {}),
    "Fixed": (lambda: Merge(Fixed(IdGait, trial="1"), IdForce, name="gf"), {}),
    "as_table": (_base, {"as_table": True}),
    "where= dropping rows": (_base, {"where": IdForce["force"] < 5}),
}


@pytest.mark.parametrize("label", list(RECORDED_CHANGES))
def test_each_setting_recomputes_instead_of_skipping(db, label):
    make, kw = RECORDED_CHANGES[label]
    assert _run(_base()) == 2
    assert _run(_base()) == 0, "an identical re-run must skip"
    assert _run(make(), **kw) == 2, f"changing {label} was skipped as up to date"
