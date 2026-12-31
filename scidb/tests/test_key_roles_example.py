"""The picture the Schema Keys dialog draws beside the roles is what the rule
gives (``key_roles.EXAMPLE`` against ``status.planned_locations``)."""

import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database
from scidb.provenance import status as st
from scidb.store.database import clear_current_database
from scidb.store.key_roles import EXAMPLE, ROLES, set_key_roles
from scifor.project import schema_order


class KreV(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    db = configure_database(tmp_path / "example.duckdb", EXAMPLE["keys"])
    for place in EXAMPLE["places"]:
        for trial in place["saved"]:
            KreV.save(1.0, **dict(zip(EXAMPLE["keys"], [*place["at"], trial], strict=True)))
    yield db
    db.close()
    clear_current_database()
    _scifor.set_schema([])
    schema_order.clear_cache()


def test_every_role_has_a_picture():
    assert set(EXAMPLE["roles"]) == set(ROLES)


@pytest.mark.parametrize("role", ROLES)
def test_the_picture_is_what_the_rule_expects(db, role):
    drawn = EXAMPLE["roles"][role]
    if drawn["key"]:
        set_key_roles(db, **{role: [drawn["key"]]})
    saved = {(*p["at"], t) for p in EXAMPLE["places"] for t in p["saved"]}
    planned = {tuple(loc[k] for k in EXAMPLE["keys"]) for loc in st.planned_locations(db, EXAMPLE["keys"])}
    assert saved <= planned
    assert planned - saved == {tuple(m) for m in drawn["missing"]}
