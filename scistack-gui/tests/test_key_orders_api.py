"""The Schema Keys dialog's "Key orders" section: the three handlers over
``scidb.store.key_orders`` (.claude/plan-order-free-keys.md stage D). Every
rule is scidb's; these check the wiring and that a refusal is a 400."""

from __future__ import annotations


def test_orders_round_trip_through_the_api(client, populated_db):
    r = client.get("/api/schema/key-orders")
    assert r.status_code == 200, r.text
    assert r.json()["orders"] == [{"name": "default", "scope": None, "keys": ["subject", "session"]}]

    r = client.post(
        "/api/schema/key-orders",
        json={"name": "pre first", "keys": ["session"], "scope": {"session": "pre"}},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["keys"] == ["session", "subject"], "the rest follow in default order"
    assert {o["name"] for o in body["orders"]} == {"default", "pre first"}

    view = client.post("/api/data-view", json={"part": "view"}).json()
    pre = {
        loc: view["orders"][i]
        for loc, i in zip(view["locations"], view["location_orders"], strict=True)
        if "session=pre" in loc
    }
    assert pre and all(o == ["session", "subject"] for o in pre.values())

    r = client.post("/api/schema/key-orders/delete", json={"name": "pre first"})
    assert r.status_code == 200, r.text
    assert [o["name"] for o in r.json()["orders"]] == ["default"]


def test_a_refused_order_is_a_400_naming_the_reason(client, populated_db):
    r = client.post("/api/schema/key-orders", json={"name": "x", "keys": ["nope"]})
    assert r.status_code == 400
    assert "Not schema keys" in r.text
    r = client.post("/api/schema/key-orders/delete", json={"name": "default"})
    assert r.status_code == 400
    assert "cannot be deleted" in r.text
