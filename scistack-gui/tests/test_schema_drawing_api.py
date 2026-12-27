"""The schema canvas's one save, ``save_schema_drawing``: the keys, then the
key chains, then the key roles (.claude/plan-schema-canvas-first.md). Every
rule is scidb's; these check the order of the three writes and that a
refusal leaves what it should."""

from __future__ import annotations

URL = "/api/project/schema-keys/drawing"


def _orders(client) -> dict:
    return {o["name"]: o for o in client.get("/api/schema/key-orders").json()["orders"]}


def _roles(client) -> dict:
    return client.post("/api/data-view", json={"part": "roles"}).json()["roles"]


def test_chains_and_roles_save_without_touching_the_keys(client, populated_db):
    r = client.post(URL, json={
        "chains": [{"name": "session=pre", "keys": ["subject", "session"], "scope": {"session": "pre"}}],
        "planning": ["subject"],
    })
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert body["change"] is None, "no key declaration was sent, so the keys were not changed"
    assert {o["name"] for o in body["orders"]} == {"default", "session=pre"}
    assert body["roles"] == {"subject": "planning", "session": "crossed"}
    assert _roles(client) == {"subject": "planning", "session": "crossed"}


def test_a_chain_no_longer_drawn_is_deleted_and_a_missing_one_is_skipped(client, populated_db):
    client.post(URL, json={
        "chains": [{"name": "pre", "keys": ["session", "subject"], "scope": {"session": "pre"}}],
    })
    r = client.post(URL, json={"remove": ["pre", "never stored"]})
    assert r.json()["ok"] is True, r.text
    assert set(_orders(client)) == {"default"}


def test_a_refused_chain_writes_no_chain_and_no_role(client, populated_db):
    r = client.post(URL, json={
        "chains": [
            {"name": "good", "keys": ["session"], "scope": {"session": "pre"}},
            {"name": "bad", "keys": ["nope"], "scope": {"session": "post"}},
        ],
        "planning": ["subject"],
    })
    body = r.json()
    assert body["ok"] is False
    assert "nope" in body["error"]
    assert set(_orders(client)) == {"default"}, "one transaction: the good chain is not stored either"
    assert _roles(client)["subject"] == "crossed", "roles come after the chains"


def test_a_refused_key_change_writes_nothing(client, populated_db):
    """`session` is named by records: deleting it is refused, and the chain
    and role sent with it are not written."""
    r = client.post(URL, json={
        "keys": ["subject"],
        "chains": [{"name": "s1", "keys": ["subject"], "scope": {"subject": "1"}}],
        "planning": ["subject"],
    })
    body = r.json()
    assert body["ok"] is False and body["change"] is None
    assert _orders(client)["default"]["keys"] == ["subject", "session"]
    assert set(_orders(client)) == {"default"}
    assert _roles(client)["subject"] == "crossed"


def test_a_new_key_is_added_then_used_by_a_chain_and_a_role(client, populated_db):
    """The chain and the role name a key the same save adds: the keys are
    written first, and the rest goes to the reopened database."""
    r = client.post(URL, json={
        "keys": ["subject", "session", "trial"],
        "chains": [{"name": "session=pre", "keys": ["subject", "session", "trial"], "scope": {"session": "pre"}}],
        "ragged": ["trial"],
    })
    body = r.json()
    assert body["ok"] is True, r.text
    assert body["change"]["new_keys"] == ["subject", "session", "trial"]
    assert body["change"]["added_keys"] == ["trial"]
    assert _orders(client)["session=pre"]["keys"] == ["subject", "session", "trial"]
    assert _roles(client) == {"subject": "crossed", "session": "crossed", "trial": "ragged"}


def test_used_keys_can_be_reordered_from_the_drawing(client, populated_db):
    r = client.post(URL, json={"keys": ["session", "subject"]})
    assert r.json()["ok"] is True, r.text
    assert _orders(client)["default"]["keys"] == ["session", "subject"]


def test_a_refusal_after_the_keys_changed_says_the_keys_changed(client, populated_db):
    r = client.post(URL, json={
        "keys": ["subject", "session", "trial"],
        "planning": ["subject", "session", "trial"],  # every key planning: refused by scidb
    })
    body = r.json()
    assert body["ok"] is False
    assert body["change"]["added_keys"] == ["trial"]
    assert "The schema keys were changed." in body["error"]
    assert _orders(client)["default"]["keys"] == ["subject", "session", "trial"]


def test_a_lane_with_no_value_saves_and_takes_the_data_already_there(client, populated_db):
    """A lane drawn after its data was loaded: nothing is asked, and every
    session whose records fit it is on it (.claude/plan-schema-lanes.md)."""
    keys = ["subject", "session"]
    r = client.post(URL, json={"chains": [{"name": "all", "keys": keys, "scope": {"session": []}}]})
    assert r.json()["ok"] is True, r.text
    on_lane = _orders(client)["all"]["scope"]["session"]
    assert on_lane, "the sessions with data"
    assert client.get("/api/schema/key-orders").json()["lane_key"] == "session"

    r = client.post(URL, json={"chains": [{"name": "deeper", "keys": ["session"], "scope": {"session": []}}]})
    assert _orders(client)["deeper"]["scope"] == {"session": []}, "no data fits it: it waits"
    assert _orders(client)["all"]["scope"]["session"] == on_lane


def test_the_proposal_names_the_keys_records_use(client, populated_db):
    r = client.post("/api/project/schema-keys/proposal", json={})
    assert r.status_code == 200, r.text
    assert r.json()["used_keys"] == ["subject", "session"]


def test_ragged_shared_is_saved_and_left_alone_when_not_sent(client, populated_db):
    def shared():
        return client.post("/api/data-view", json={"part": "roles"}).json()["ragged_shared"]

    assert shared() is True
    assert client.post(URL, json={"ragged": ["session"], "ragged_shared": False}).json()["ok"] is True
    assert shared() is False
    client.post(URL, json={"ragged": ["session"]})
    assert shared() is False
