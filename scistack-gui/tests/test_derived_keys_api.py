"""The Derived keys window (the header's ⋯ menu, Plot Studio's button): the
three handlers over ``scidb.store.derived_keys``
(.claude/plan-derived-keys-window.md). Every rule is scidb's; these check the wiring, what the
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
    assert body["formula_keys"] == [{"name": "subject", "kind": "schema"}, {"name": "session", "kind": "schema"}]
    assert isinstance(body["column_sets"], list)
    for entry in body["column_sets"]:
        assert len(entry["columns"]) >= 2 and entry["variables"]


def test_keys_round_trip_through_the_api(client, populated_db):
    subjects = client.get("/api/schema/derived-keys").json()["levels"]["subject"]
    cohort = {s: ("young" if i % 2 == 0 else "old") for i, s in enumerate(subjects)}
    r = client.post("/api/schema/derived-keys", json={"kind": "typed", "name": "Cohort", "source": "subject", "levels": cohort})
    assert r.status_code == 200, r.text
    assert r.json()["keys"] == [{"name": "Cohort", "source": "subject", "levels": cohort, "kind": "typed", "values": ["young", "old"]}]

    muscle = {"LHAM": "HAM", "RHAM": "HAM"}
    r = client.post("/api/schema/derived-keys", json={"kind": "columns", "name": "Muscle", "levels": muscle})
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
    r = client.post("/api/schema/derived-keys", json={"kind": "typed", "name": "Cohort", "source": "subject", "levels": {}})
    assert r.status_code == 400
    assert "at least one level" in r.text
    assert client.get("/api/schema/derived-keys").json()["keys"] == []


def test_a_where_key_and_a_variable_key_round_trip_with_their_kind(client, populated_db):
    post = lambda body: client.post("/api/schema/derived-keys", json=body)  # noqa: E731
    assert post({"kind": "columns", "name": "MuscleSide", "levels": {"LHAM": "L", "RHAM": "R"}}).status_code == 200
    r = post({"kind": "variable", "variable": "SegmentedEMG", "column": "side", "variant": {"Code:load": "latest"}})
    assert r.status_code == 200, r.text
    r = post({"kind": "where", "name": "IpsiContra", "formula": "MuscleSide == side", "true": "Ipsi", "false": "Contra"})
    assert r.status_code == 200, r.text
    body = r.json()
    by_name = {k["name"]: k for k in body["keys"]}
    assert {name: k["kind"] for name, k in by_name.items()} == {
        "IpsiContra": "where", "MuscleSide": "columns", "side": "variable",
    }
    assert by_name["IpsiContra"]["formula"] == "MuscleSide == side"
    assert by_name["IpsiContra"]["levels"] == {"true": "Ipsi", "false": "Contra"}
    assert by_name["side"]["variable"] == {"variable": "SegmentedEMG", "column": "side", "variant": {"Code:load": "latest"}}
    # What a formula may use: the schema keys and the other kinds, no where key.
    assert [k for k in body["formula_keys"] if k["kind"] != "schema"] == [
        {"name": "MuscleSide", "kind": "columns"}, {"name": "side", "kind": "variable"},
    ]


def test_a_formula_that_cannot_be_read_is_a_400_naming_the_reason(client, populated_db):
    r = client.post("/api/schema/derived-keys", json={"kind": "where", "name": "W", "formula": "subject = session"})
    assert r.status_code == 400 and "is not a formula" in r.text
    r = client.post("/api/schema/derived-keys", json={"kind": "where", "name": "W", "formula": "subject == Nope"})
    assert r.status_code == 400 and "put text in quotes" in r.text
    r = client.post("/api/schema/derived-keys", json={"kind": "sideways", "name": "W"})
    assert r.status_code == 400 and "is not a kind of derived key" in r.text
    assert client.get("/api/schema/derived-keys").json()["keys"] == []


def test_a_rename_is_one_edit_and_a_refused_one_keeps_the_old_name(client, populated_db):
    post = lambda body: client.post("/api/schema/derived-keys", json=body)  # noqa: E731
    post({"kind": "columns", "name": "MuscleSide", "levels": {"LHAM": "L"}})
    r = post({"kind": "columns", "name": "Leg", "rename_from": "MuscleSide", "levels": {"LHAM": "L", "RHAM": "R"}})
    assert r.status_code == 200, r.text
    assert {k["name"]: k["levels"] for k in r.json()["keys"]} == {"Leg": {"LHAM": "L", "RHAM": "R"}}
    # Renamed AND refused (no level): nothing changes, the old name stands.
    r = post({"kind": "columns", "name": "Side", "rename_from": "Leg", "levels": {}})
    assert r.status_code == 400
    assert [k["name"] for k in client.get("/api/schema/derived-keys").json()["keys"]] == ["Leg"]


def test_a_variable_key_is_renamed_and_its_formula_follows(client, populated_db):
    """The window's Name box of a variable key (user, 2026-12-15)."""
    post = lambda body: client.post("/api/schema/derived-keys", json=body)  # noqa: E731
    post({"kind": "columns", "name": "MuscleSide", "levels": {"LHAM": "L", "RHAM": "R"}})
    side = {"kind": "variable", "variable": "SegmentedEMG", "column": "side", "variant": {"Code:load": "latest"}}
    assert post(side).status_code == 200
    post({"kind": "where", "name": "IpsiContra", "formula": "MuscleSide == side"})
    r = post({**side, "name": "cycle_side", "rename_from": "side"})
    assert r.status_code == 200, r.text
    by_name = {k["name"]: k for k in r.json()["keys"]}
    assert set(by_name) == {"IpsiContra", "MuscleSide", "cycle_side"}
    assert by_name["cycle_side"]["kind"] == "variable"
    assert by_name["cycle_side"]["variable"]["column"] == "side"
    assert by_name["IpsiContra"]["formula"] == "MuscleSide == cycle_side"
    # Picked again on the graph (a new variant): it keeps its name.
    r = post({**side, "name": "cycle_side", "variant": {}})
    assert [k["name"] for k in r.json()["keys"] if k["kind"] == "variable"] == ["cycle_side"]


def test_every_open_panel_is_told_when_the_keys_change(client, populated_db, monkeypatch):
    """The Derived keys window may be in the pipeline's webview and Plot
    Studio in a tab of its own: a key made in one never appeared in the
    other's "Not used" row (user, 2026-12-15). A refused edit tells no one."""
    from scistack_gui.runtime import ws_hub

    pushed: list[dict] = []
    monkeypatch.setattr(ws_hub, "push_message", pushed.append)
    post = lambda body: client.post("/api/schema/derived-keys", json=body)  # noqa: E731
    assert post({"kind": "columns", "name": "MuscleSide", "levels": {"LHAM": "L"}}).status_code == 200
    assert post({"kind": "where", "name": "Left", "formula": 'MuscleSide == "L"'}).status_code == 200
    assert pushed == [{"type": "derived_keys_changed"}] * 2
    assert post({"kind": "where", "name": "Bad", "formula": "nothing"}).status_code == 400
    assert client.post("/api/schema/derived-keys/delete", json={"name": "MuscleSide"}).status_code == 400
    assert len(pushed) == 2
    assert client.post("/api/schema/derived-keys/delete", json={"name": "Left"}).status_code == 200
    assert len(pushed) == 3


def test_a_key_a_formula_uses_is_not_deleted(client, populated_db):
    post = lambda body: client.post("/api/schema/derived-keys", json=body)  # noqa: E731
    post({"kind": "columns", "name": "MuscleSide", "levels": {"LHAM": "L"}})
    post({"kind": "where", "name": "Left", "formula": 'MuscleSide == "L"'})
    r = client.post("/api/schema/derived-keys/delete", json={"name": "MuscleSide"})
    assert r.status_code == 400 and "used by the formula of Left" in r.text
    assert client.post("/api/schema/derived-keys/delete", json={"name": "Left"}).status_code == 200
    r = client.post("/api/schema/derived-keys/delete", json={"name": "MuscleSide"})
    assert r.status_code == 200 and r.json()["keys"] == []


def test_a_key_that_can_no_longer_be_read_says_so_until_its_variant_is_replaced(client, populated_db):
    post = lambda body: client.post("/api/schema/derived-keys", json=body)  # noqa: E731
    stale = {"kind": "variable", "name": "side", "variable": "SegmentedEMG", "column": "side", "variant": {"Code:load": "v2"}}
    [key] = post(stale).json()["keys"]
    assert "code version v2 of load" in key["problem"]
    [key] = post({**stale, "variant": {}}).json()["keys"]
    assert "problem" not in key
