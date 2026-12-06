"""THE planned-locations rule against docs/claude/planning-keys-cases.json.

The doc's worked examples are this data, so the doc and the code cannot
drift (docs/claude/planning-keys.md).
"""

import json
from pathlib import Path

import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database
from scidb.provenance import status as st
from scidb.store.database import clear_current_database
from scidb.store.key_roles import set_key_roles
from scifor.project import schema_order

CASES_FILE = Path(__file__).resolve().parents[2] / "docs" / "claude" / "planning-keys-cases.json"


class V(BaseVariable):
    pass


def _cases() -> list[dict]:
    return json.loads(CASES_FILE.read_text(encoding="utf-8"))["cases"]


def _locset(locations) -> set:
    return {frozenset(loc.items()) for loc in locations}


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    yield
    clear_current_database()
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.mark.parametrize("case", _cases(), ids=lambda c: f"{c['id']:02d}-{c['name']}")
def test_planned_locations_case(case, tmp_path):
    db = configure_database(tmp_path / "cases.duckdb", case["schema"])
    try:
        for i, rec in enumerate(case["records"]):
            V.save(float(i), **rec)
        set_key_roles(db, planning=case["roles"]["planning"], ragged=case["roles"]["ragged"])
        got = st.planned_locations(db, case["schema"])
        want = case["expect"]
        assert _locset(got) == _locset(want), (
            f"{case['why']}\n only planned: {_locset(got) - _locset(want)}\n"
            f" only expected: {_locset(want) - _locset(got)}"
        )
        assert len(got) == len(want), f"duplicates in {got}"
    finally:
        db.close()
