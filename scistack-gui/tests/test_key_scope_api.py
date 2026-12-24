"""A hypothesis tab's key scope through the GUI's handlers (the rule and the
store are scidb's: ``scidb/tests/test_key_scope.py``).
Plan: .claude/plan-tab-scope-and-conditional-keys.md stage 2."""

import pytest
from scidb.store import key_scope

from scistack_gui.runtime.db import get_db
from scistack_gui.domain.tabs import within_tab
from scistack_gui.services import key_scope_service
from scistack_gui.stores import pipeline_store as ps


@pytest.fixture
def tab(client):
    return client.post("/api/hypotheses", json={"name": "ROM"}).json()["pipeline_id"]


def _tabs(client) -> dict:
    return client.get("/api/hypotheses").json()


def test_a_tab_has_no_scope_until_one_is_stated(client, tab):
    listed = {h["pipeline_id"]: h for h in _tabs(client)["hypotheses"]}
    assert listed[tab]["key_scope"] == {}
    assert key_scope_service.pipeline_values(get_db(), tab) == {}


def test_stating_a_scope_stores_it_on_the_tab_only(client, tab):
    r = client.put(f"/api/hypotheses/{tab}", json={"pipeline_id": tab, "key_scope": {"session": ["post"]}})
    assert r.status_code == 200, r.text
    body = _tabs(client)
    listed = {h["pipeline_id"]: h["key_scope"] for h in body["hypotheses"]}
    assert listed[tab] == {"session": ["post"]}
    assert listed["main"] == {}, "the root canvas is not scoped by a tab's statement"
    assert "post" in body["key_scope_choices"]["session"], "the values a key holds are offered"
    # Editing the question alone leaves the scope as it is.
    client.put(f"/api/hypotheses/{tab}", json={"pipeline_id": tab, "research_question": "Does ROM change?"})
    assert key_scope.key_scope(tab, get_db()) == {"session": ["post"]}
    # {} clears it.
    client.put(f"/api/hypotheses/{tab}", json={"pipeline_id": tab, "key_scope": {}})
    assert key_scope.key_scope(tab, get_db()) == {}


def test_a_value_the_database_does_not_hold_yet_is_accepted_and_offered(client, tab):
    client.put(f"/api/hypotheses/{tab}", json={"pipeline_id": tab, "key_scope": {"session": ["ROM"]}})
    assert "ROM" in _tabs(client)["key_scope_choices"]["session"]


def test_a_scope_on_something_that_is_not_a_schema_key_is_a_400_with_the_reason(client, tab):
    r = client.put(f"/api/hypotheses/{tab}", json={"pipeline_id": tab, "key_scope": {"joint": ["Knee"]}})
    assert r.status_code == 400
    assert "Not schema keys: ['joint']" in r.text


def test_a_node_is_in_the_scope_of_the_canvas_it_sits_on(client, tab):
    db = get_db()
    key_scope.set_key_scope(tab, {"session": ["post"]}, db)
    placed = f"fn__bandpass_filter__abc::{tab}"
    with key_scope_service.node_scope(db, placed) as values:
        assert values == {"session": ["post"]}
        assert key_scope.current() == {"session": ["post"]}
    assert key_scope.current() == {}, "left on exit"
    with key_scope_service.node_scope(db, "fn__bandpass_filter__abc") as values:
        assert values == {}, "a node on the root canvas is in no tab's scope"
    assert ps.list_hypotheses(db), "sanity: the tab exists"


def test_a_matlab_command_enters_the_scope_and_leaves_it():
    from scistack_gui.services.matlab_command_format import generate_matlab_command

    def command(scope):
        return generate_matlab_command(
            "loadRom", "/tmp/x.duckdb", ["subject", "task"], run_id="r1", key_scope=scope
        )

    scoped = command({"task": ["ROM"]})
    enter = """py.scidb.store.key_scope.set_ambient('{"task": ["ROM"]}');"""
    leave = "py.scidb.store.key_scope.set_ambient(py.None);"
    assert enter in scoped
    assert scoped.index(enter) < scoped.index("scidb.for_each(") < scoped.rindex(leave)
    assert scoped.count(leave) >= 2, "left on the success path and on the catch path"
    assert "key_scope" not in command(None), "a tab with no scope writes nothing"


def test_set_ambient_takes_the_json_a_matlab_command_passes():
    assert key_scope.set_ambient('{"task": ["ROM"]}') == {"task": ["ROM"]}
    assert key_scope.current() == {"task": ["ROM"]}
    assert key_scope.set_ambient(None) == {}
    assert key_scope.current() == {}


def test_an_exported_python_script_runs_its_steps_inside_the_scope(client):
    from scistack_gui.services.code_export_service import export_pipeline_to_code

    db = get_db()
    plain = export_pipeline_to_code(db, "main")["script"]
    assert "within_key_scope" not in plain
    key_scope.set_key_scope("main", {"session": ["post"]}, db)
    script = export_pipeline_to_code(db, "main")["script"]
    assert "with scidb.within_key_scope({'session': ['post']}):\n" in script
    assert "\n    for_each(bandpass_filter, " in script, "the steps are inside the block"
    compile(script, "exported.py", "exec")


def test_a_scoped_tabs_step_is_offered_only_its_chains_keys(client, tab):
    """Stage 3: the scoped key order of `session = post` is that group's chain."""
    from scidb import set_key_order

    from scistack_gui.services.execution_service import node_schema_level

    db = get_db()
    placed = f"fn__bandpass_filter__abc::{tab}"
    before = node_schema_level(db, placed, "bandpass_filter")
    assert set(before["offered"]) == {"subject", "session"}
    key_scope.set_key_scope(tab, {"session": ["post"]}, db)
    set_key_order("post only", ["session"], scope={"session": "post"}, db=db)
    after = node_schema_level(db, placed, "bandpass_filter")
    assert "session" in after["offered"]
    assert set(after["offered"]) <= set(before["offered"])
    # The same node on the root canvas is not scoped.
    assert set(node_schema_level(db, "fn__bandpass_filter__abc", "bandpass_filter")["offered"]) == {"subject", "session"}


def test_a_key_order_scope_takes_several_values(client):
    r = client.post(
        "/api/schema/key-orders",
        json={"name": "both", "keys": ["session", "subject"], "scope": {"session": ["pre", "post"]}},
    )
    assert r.status_code == 200, r.text
    stored = {o["name"]: o["scope"] for o in r.json()["orders"]}
    assert stored["both"] == {"session": ["pre", "post"]}


def test_a_derived_key_named_like_a_proposed_schema_key_is_offered_for_rename(client):
    """The Schema Keys dialog's "Rename the derived key…": one call renames
    it, and the reply says what still conflicts."""
    from scidb import derived_keys, set_derived_key

    db = get_db()
    set_derived_key("Joint", {"pre": "early", "post": "late"}, source="session", db=db)
    r = client.post("/api/schema/name-conflicts", json={"proposed": ["joint", "movement"]})
    assert r.status_code == 200, r.text
    assert r.json()["derived"] == [{"name": "Joint", "schema_key": "joint", "proposed": True}]
    assert client.post("/api/schema/name-conflicts", json={}).json()["derived"] == []

    # A name that is itself taken is refused with scidb's sentence.
    bad = client.post(
        "/api/schema/derived-keys/rename", json={"name": "Joint", "new_name": "subject", "proposed": ["joint"]}
    )
    assert bad.status_code == 400
    assert "schema key" in bad.text

    ok = client.post(
        "/api/schema/derived-keys/rename", json={"name": "Joint", "new_name": "xsens_joint", "proposed": ["joint"]}
    )
    assert ok.status_code == 200, ok.text
    assert ok.json()["derived"] == []
    assert [e["name"] for e in derived_keys(db)] == ["xsens_joint"]


def test_a_canvas_save_is_all_or_nothing(client):
    url = "/api/project/schema-keys/drawing"
    keep = {"name": "pre", "keys": ["session", "subject"], "scope": {"session": "pre"}}
    assert client.post("/api/schema/key-orders", json=keep).status_code == 200
    before = client.get("/api/schema/key-orders").json()["orders"]

    # The second order names a key that does not exist: the delete and the
    # first order must not stay written.
    bad = client.post(url, json={
        "remove": ["pre"],
        "chains": [
            {"name": "post", "keys": ["session"], "scope": {"session": "post"}},
            {"name": "broken", "keys": ["nope"], "scope": {"session": "x"}},
        ],
    })
    assert bad.json()["ok"] is False, bad.text
    assert client.get("/api/schema/key-orders").json()["orders"] == before

    ok = client.post(url, json={
        "remove": ["pre"],
        "chains": [{"name": "post", "keys": ["session"], "scope": {"session": "post"}}],
    })
    assert ok.json()["ok"] is True, ok.text
    names = [o["name"] for o in ok.json()["orders"]]
    assert "post" in names and "pre" not in names


def test_the_data_view_shows_only_the_asking_tabs_locations(client, tab):
    """2026-12-23: SegmentedEMG opened from the 6MWT tab (Within task=6MWT)
    had a red row for each of the Grip, MMT, Pinch and ROM tasks."""
    key_scope.set_key_scope(tab, {"session": ["post"]}, get_db())
    body = {"part": "view", "variables": ["RawSignal", "FilteredSignal"], "_tab": tab}
    seen = client.post("/api/data-view", json=body).json()
    assert set(seen["locations"]) == {"subject=1|session=post", "subject=2|session=post"}
    assert seen["within"] == {"session": ["post"]} and seen["within_text"] == "session = post"
    every = client.post("/api/data-view", json={**body, "everything": True}).json()
    assert len(every["locations"]) == 4 and every["within"] == {}
    other = client.post("/api/data-view", json={**body, "_tab": "main"}).json()
    assert len(other["locations"]) == 4, "a tab with no scope shows every location"


class TestASubmoduleRunsWithinItsTab:
    """2026-12-21: loadDelsysEMGOneFile sat in preprocess_emg, inside
    segment_emg_joint_angles, on the 6MWT tab (Within task=6MWT). The run read
    the scope of its own canvas, which states none, and ran every task."""

    def _nested(self, db, tab_scopes):
        tabs = []
        for name, scope in tab_scopes:
            tab = ps.create_hypothesis(db, name)
            key_scope.set_key_scope(tab, scope, db)
            tabs.append(tab)
        outer = ps.create_pipeline(db, "segment_emg_joint_angles")
        inner = ps.create_pipeline(db, "preprocess_emg")
        ps.add_pipeline_use(db, outer, inner)
        for tab in tabs:
            ps.add_pipeline_use(db, tab, outer)
        return tabs, f"fn__loadDelsysEMGOneFile__abc::{inner}"

    def test_a_step_two_submodules_deep_takes_the_tabs_scope(self, client):
        db = get_db()
        _tabs, node = self._nested(db, [("6MWT", {"session": ["6MWT"]})])
        assert key_scope_service.node_values(db, node) == {"session": ["6MWT"]}
        with key_scope_service.node_scope(db, node) as values:
            assert values == {"session": ["6MWT"]}

    def test_two_tabs_the_one_opened_from_wins(self, client):
        """D1: placed on two tabs with different scopes."""
        db = get_db()
        (six, rom), node = self._nested(
            db, [("6MWT", {"session": ["6MWT"]}), ("ROM", {"session": ["ROM"]})]
        )
        with within_tab(six):
            assert key_scope_service.node_values(db, node) == {"session": ["6MWT"]}
        with within_tab(rom):
            assert key_scope_service.node_values(db, node) == {"session": ["ROM"]}
        assert key_scope_service.node_values(db, node) == {}, "no tab named: they disagree"

    def test_a_scope_on_the_submodule_itself_wins(self, client):
        db = get_db()
        _tabs, node = self._nested(db, [("6MWT", {"session": ["6MWT"]})])
        inner = node.split("::")[1]
        key_scope.set_key_scope(inner, {"session": ["pre"]}, db)
        assert key_scope_service.node_values(db, node) == {"session": ["pre"]}
        assert key_scope_service.pipeline_values(db, inner) == {"session": ["pre"]}

    def test_a_run_of_the_whole_submodule_takes_the_tabs_scope_too(self, client):
        """2026-12-23: preprocess_emg run from 5x STS (task=STS) read only its
        own canvas, which states none, and filed STS data under task=6MWT."""
        db = get_db()
        (six, sts), node = self._nested(
            db, [("6MWT", {"session": ["6MWT"]}), ("5x STS", {"session": ["STS"]})]
        )
        inner = node.split("::")[1]
        for tab, value in ((six, "6MWT"), (sts, "STS")):
            with within_tab(tab):
                assert key_scope_service.pipeline_values(db, inner) == {"session": [value]}
                with key_scope_service.pipeline_scope(db, inner):
                    assert key_scope.current() == {"session": [value]}
