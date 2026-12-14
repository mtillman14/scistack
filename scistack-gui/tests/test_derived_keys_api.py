"""The "Derived keys" dialog (the header's ⋯ menu): the three handlers over
``scidb.store.derived_keys`` (.claude/plan-derived-keys-and-group-by-
structure.md, A2). Every rule is scidb's; these check the wiring, what the
dialog is told, and that a refusal is a 400."""

from __future__ import annotations


def test_the_dialog_is_told_the_keys_the_schema_keys_and_their_levels(client, populated_db):
    r = client.get("/api/schema/derived-keys")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["keys"] == []
    assert body["schema_keys"] == ["subject", "session"]
    assert set(body["levels"]) == {"subject", "session"}
    assert all(isinstance(v, str) for values in body["levels"].values() for v in values)
    assert isinstance(body["column_sets"], list)
    for entry in body["column_sets"]:
        assert len(entry["columns"]) >= 2 and entry["variables"]


def test_keys_round_trip_through_the_api(client, populated_db):
    subjects = client.get("/api/schema/derived-keys").json()["levels"]["subject"]
    cohort = {s: ("young" if i % 2 == 0 else "old") for i, s in enumerate(subjects)}
    r = client.post("/api/schema/derived-keys", json={"name": "Cohort", "source": "subject", "levels": cohort})
    assert r.status_code == 200, r.text
    assert r.json()["keys"] == [{"name": "Cohort", "source": "subject", "levels": cohort}]

    muscle = {"LHAM": "HAM", "RHAM": "HAM"}
    r = client.post("/api/schema/derived-keys", json={"name": "Muscle", "source": None, "levels": muscle})
    assert r.status_code == 200, r.text
    assert [(k["name"], k["source"]) for k in r.json()["keys"]] == [("Cohort", "subject"), ("Muscle", None)]

    # Setting it again replaces the whole definition.
    r = client.post("/api/schema/derived-keys", json={"name": "Muscle", "levels": {"LHAM": "HAMS"}})
    assert {k["name"]: k["levels"] for k in r.json()["keys"]}["Muscle"] == {"LHAM": "HAMS"}

    r = client.post("/api/schema/derived-keys/delete", json={"name": "Cohort"})
    assert r.status_code == 200, r.text
    assert [k["name"] for k in r.json()["keys"]] == ["Muscle"]
    assert [k["name"] for k in client.get("/api/schema/derived-keys").json()["keys"]] == ["Muscle"]


def test_a_refused_key_is_a_400_naming_the_reason(client, populated_db):
    r = client.post("/api/schema/derived-keys", json={"name": "subject", "levels": {"a": "b"}})
    assert r.status_code == 400
    assert "is a schema key" in r.text
    r = client.post("/api/schema/derived-keys", json={"name": "Cohort", "source": "subject", "levels": {}})
    assert r.status_code == 400
    assert "at least one level" in r.text
    assert client.get("/api/schema/derived-keys").json()["keys"] == []


def test_a_named_comparison_is_stored_for_the_project_and_listed_apart(client, populated_db):
    """A comparison key (a named where=; plan-named-where-filters, stage 3):
    stored with its second key and the column to join, and listed under
    ``comparisons``, never under ``keys`` (what is in effect in every plot)."""
    ipsi = {
        "name": "IpsiContra", "source": "MuscleSide", "compare_with": "side",
        "levels": {"equal": "Ipsi", "differ": "Contra"}, "join": {"variable": "SegmentedEMG", "column": "side"},
    }
    client.post("/api/schema/derived-keys", json={"name": "MuscleSide", "source": None, "levels": {"LHAM": "L", "RHAM": "R"}})
    r = client.post("/api/schema/derived-keys", json=ipsi)
    assert r.status_code == 200, r.text
    body = r.json()
    assert [k["name"] for k in body["keys"]] == ["MuscleSide"]
    assert body["comparisons"] == [ipsi]

    # The plot library's rule about the two outcomes is said as a 400.
    r = client.post("/api/schema/derived-keys", json={**ipsi, "levels": {"equal": "X", "differ": "X"}})
    assert r.status_code == 400 and "nothing would be told apart" in r.text
    r = client.post("/api/schema/derived-keys", json={**ipsi, "levels": {"LHAM": "L"}})
    assert r.status_code == 400 and "equal and differ only" in r.text

    r = client.post("/api/schema/derived-keys/delete", json={"name": "IpsiContra"})
    assert r.status_code == 200 and r.json()["comparisons"] == []
