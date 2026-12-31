"""A submodule on two tabs: each tab connects its ports its own way.

User decision 2026-12-23 (.claude/plan-submodule-wiring-per-tab.md): connecting
``emgPath_STS`` to ``preprocess_emg`` on the 5x STS tab was refused because the
6MWT tab fed that port from ``emgPath_6MWT``. Uneven on purpose: 6MWT holds the
submodule inside another one, STS holds it directly, and the two tabs' files
cover different subjects.
"""

from __future__ import annotations

import pytest

from scistack_gui.domain.edge_view import effective_edges
from scistack_gui.domain.tabs import within_tab
from scistack_gui.runtime.db import get_db
from scistack_gui.services.execution_service import (
    derive_target_for_node,
    no_target_reason,
    plan_pipeline,
    run_pipeline,
)
from scistack_gui.stores import pipeline_store as ps

STS, WALK = "sts", "walk"


def _place(client, node_id, node_type, label, pipeline_id):
    r = client.put(
        f"/api/layout/{node_id}",
        json={"x": 0, "y": 0, "node_type": node_type, "label": label, "pipeline_id": pipeline_id},
    )
    assert r.status_code == 200, r.text


def _edge(client, edge_id, source, target, **handles):
    return client.put(f"/api/edges/{edge_id}", json={"source": source, "target": target, **handles})


def _ok(response):
    assert response.status_code == 200, response.text
    return response


def _use(client, parent, child):
    return _ok(client.post(f"/api/pipelines/{parent}/uses", json={"child_pipeline_id": child})).json()["use_id"]


def load_emg(path):
    """Loader inside the shared submodule."""
    import pandas as pd

    return float(pd.read_csv(path)["value"].iloc[0])


@pytest.fixture
def two_tabs(client, tmp_path, monkeypatch):
    """main -> [segment -> [preprocess]] fed by walk; sts -> [preprocess],
    connected to nothing yet."""
    from scidb import BaseVariable, PathInput
    from scistack_gui.project import registry

    class LoadedEMG(BaseVariable):
        pass

    monkeypatch.setitem(registry._functions, "load_emg", load_emg)
    for name, subjects in ((WALK, (1, 2)), (STS, (3,))):
        for s in subjects:
            folder = tmp_path / name
            folder.mkdir(exist_ok=True)
            (folder / f"{s}_pre.csv").write_text(f"value\n{s}\n")
        monkeypatch.setitem(
            registry._path_inputs, name,
            PathInput("{subject}_{session}.csv", root_folder=str(tmp_path / name), name=name),
        )
    new = lambda name: client.post("/api/pipelines", json={"name": name}).json()["pipeline_id"]
    pre, seg = new("preprocess"), new("segment")
    sts = client.post("/api/hypotheses", json={"name": "5x STS"}).json()["pipeline_id"]
    _place(client, "p_in", "inputPortNode", "path", pre)
    _place(client, "loader", "functionNode", "load_emg", pre)
    _place(client, "loaded", "variableNode", "LoadedEMG", pre)
    _ok(_edge(client, "i1", "p_in", "loader", target_handle="in__path"))
    _ok(_edge(client, "i2", "loader", "loaded"))
    _place(client, "seg_in", "inputPortNode", "outer", seg)
    u_nested = _use(client, seg, pre)
    _ok(_edge(client, "n1", "seg_in", u_nested, target_handle="in__path"))
    u_seg = _use(client, "main", seg)
    u_sts = _use(client, sts, pre)
    _place(client, f"pathInput__{WALK}", "pathInputNode", WALK, "main")
    _place(client, f"pathInput__{STS}", "pathInputNode", STS, sts)
    _ok(_edge(client, "o_walk", f"pathInput__{WALK}", u_seg, target_handle="in__outer"))
    return {"pre": pre, "seg": seg, "sts": sts, "u_sts": u_sts}


def _connect_sts(client, t):
    return _edge(client, "o_sts", f"pathInput__{STS}", t["u_sts"], target_handle="in__path")


def _loader():
    return next(
        nid for nid, m in ps.get_manual_nodes(get_db()).items() if m.get("label") == "load_emg"
    )


def _reads(tab) -> list:
    with within_tab(tab):
        targets = derive_target_for_node(get_db(), _loader())
    return [t["bindings"]["path"]["ref"] for t in targets]


def _run(canvas):
    """``mode="all"`` runs a tab's own steps and what they need; the loader is
    needed by nothing here, so it is the target."""
    return run_pipeline(get_db(), canvas, mode="until", target="load_emg")


def _graph(client, canvas, tab=None):
    headers = {"X-SciStack-Tab": tab} if tab else {}
    return _ok(client.get("/api/pipeline", params={"pipeline_id": canvas}, headers=headers)).json()


def _placement(client, canvas):
    return next(n["data"] for n in _graph(client, canvas)["nodes"] if n["type"] == "pipelineNode")


def _step(client, t, tab=None):
    nodes = _graph(client, t["pre"], tab)["nodes"]
    return next(n["data"] for n in nodes if n["type"] == "functionNode")


class TestEachTabConnectsItsOwn:
    def test_the_other_tab_may_connect_another_input(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))

    def test_a_step_reads_only_its_tabs_input(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))
        assert _reads("main") == [WALK]
        assert _reads(two_tabs["sts"]) == [STS]

    def test_the_canvas_of_each_tab_is_wired_for_it(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))
        for canvas, want in (("main", WALK), (two_tabs["sts"], STS)):
            view = effective_edges(get_db(), canvas, caller="test")
            fed = {e["source"] for e in view.wiring_list if e["target"] == "loader"}
            assert fed == {f"pathInput__{want}"}
        everywhere = effective_edges(get_db(), None, caller="test").wiring_list
        assert len([e for e in everywhere if e["target"] == "loader"]) == 2

    def test_nothing_connected_here_is_open_here_only(self, client, two_tabs):
        assert _reads(two_tabs["sts"]) == []
        assert _reads("main") == [WALK]

    def test_removing_one_tabs_line_leaves_the_other(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))
        _ok(client.delete("/api/edges/o_sts"))
        assert _reads(two_tabs["sts"]) == []
        assert _reads("main") == [WALK]

    def test_no_tab_named_and_they_differ_is_refused_by_name(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))
        assert _reads(None) == []
        reason = no_target_reason(get_db(), _loader())
        assert "5x STS" in reason and STS in reason and WALK in reason

    def test_no_tab_named_and_one_connection_runs(self, client, two_tabs):
        assert _reads(None) == [WALK]

    def test_two_ports_that_differ_are_never_crossed(self, client, two_tabs):
        from scidb import PathInput
        from scistack_gui.project import registry

        def load_emg(path, cfg):
            return 1.0

        t = two_tabs
        registry._functions["load_emg"] = load_emg  # restored by the fixture
        _place(client, "p_cfg", "inputPortNode", "cfg", t["pre"])
        _ok(_edge(client, "i3", "p_cfg", "loader", target_handle="in__cfg"))
        uses = {u["parent_pipeline_id"]: u["use_id"] for u in ps.get_pipeline_uses(get_db())
                if u["child_pipeline_id"] == t["pre"]}
        for name, canvas in (("cfg_walk", t["seg"]), ("cfg_sts", t["sts"])):
            registry._path_inputs[name] = PathInput("{subject}.json", name=name)
            _place(client, f"pathInput__{name}", "pathInputNode", name, canvas)
            _ok(_edge(client, f"e_{name}", f"pathInput__{name}", uses[canvas], target_handle="in__cfg"))
        _ok(_connect_sts(client, t))
        for tab, want in (("main", (WALK, "cfg_walk")), (t["sts"], (STS, "cfg_sts"))):
            with within_tab(tab):
                (target,) = derive_target_for_node(get_db(), _loader())
            assert (target["bindings"]["path"]["ref"], target["bindings"]["cfg"]["ref"]) == want


class TestSameTab:
    def test_two_placements_on_one_tab_still_match(self, client, two_tabs):
        second = _use(client, two_tabs["sts"], two_tabs["pre"])
        _ok(_connect_sts(client, two_tabs))
        _place(client, "pathInput__other", "pathInputNode", "other", two_tabs["sts"])
        r = _edge(client, "o2", "pathInput__other", second, target_handle="in__path")
        assert r.status_code == 400 and "same tab" in r.text
        _ok(_edge(client, "o3", f"pathInput__{STS}", second, target_handle="in__path"))

    def test_a_difference_through_an_outer_submodule_is_seen(self, client, two_tabs):
        """main holds it nested, fed by walk; a direct placement on main must
        be fed by walk too, and may be."""
        direct = _use(client, "main", two_tabs["pre"])
        _place(client, "pathInput__other", "pathInputNode", "other", "main")
        r = _edge(client, "o2", "pathInput__other", direct, target_handle="in__path")
        assert r.status_code == 400
        _ok(_edge(client, "o3", f"pathInput__{WALK}", direct, target_handle="in__path"))


class TestRunsAndColours:
    def _saved(self) -> set:
        """The subjects LoadedEMG holds."""
        db = get_db()
        return {
            str(row[0]) for row in db._duck.fetchall(
                "SELECT DISTINCT s.subject FROM _record r JOIN _schema s "
                "ON s.schema_id = r.schema_id WHERE r.type = 'LoadedEMG'"
            )
        }

    def test_nothing_connected_is_not_green_from_the_other_tabs_results(self, client, two_tabs):
        """2026-12-23 11:49:32: preprocess_emg green on 5x STS, unconnected."""
        assert _run("main")["ok"]
        assert _placement(client, "main")["run_state"] == "green"
        sts = _placement(client, two_tabs["sts"])
        assert sts["run_state"] == "red"
        assert sts["open_ports"]["inputs"] == ["path"]

    def test_run_one_tab_then_the_other(self, client, two_tabs):
        t = two_tabs
        db = get_db()
        _run("main")
        assert self._saved() == {"1", "2"}
        _ok(_connect_sts(client, t))
        assert _placement(client, "main")["run_state"] == "green"
        assert _placement(client, t["sts"])["run_state"] == "red"
        before = _step(client, t, "main")

        _run(t["sts"])
        assert self._saved() == {"1", "2", "3"}
        assert _placement(client, t["sts"])["run_state"] == "green"
        # The newest run was 5x STS's; 6MWT is drawn as before and skips.
        assert _placement(client, "main")["run_state"] == "green"
        after = _step(client, t, "main")
        for key in ("run_state", "output_types", "input_ports"):
            assert after.get(key) == before.get(key), key
        runs = db._duck.fetchall("SELECT COUNT(*) FROM _invocation")[0][0]
        _run("main")
        _run(t["sts"])
        assert db._duck.fetchall("SELECT COUNT(*) FROM _invocation")[0][0] == runs

    def test_still_one_step_after_both_ran(self, client, two_tabs):
        t = two_tabs
        _ok(_connect_sts(client, t))
        _run("main")
        _run(t["sts"])
        for tab in ("main", t["sts"]):
            steps = [n for n in _graph(client, t["pre"], tab)["nodes"] if n["type"] == "functionNode"]
            assert len(steps) == 1
        assert _reads("main") == [WALK] and _reads(t["sts"]) == [STS]

    def test_opened_with_no_tab_has_no_colour(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))
        _run("main")
        assert "run_state" not in _step(client, two_tabs)
        assert _step(client, two_tabs, "main")["run_state"] == "green"
        assert _step(client, two_tabs, two_tabs["sts"])["run_state"] == "red"

    def test_the_submodules_own_run_without_a_tab_is_refused(self, client, two_tabs):
        from scistack_gui.domain.parameter_values import ParameterValueError

        _ok(_connect_sts(client, two_tabs))
        with pytest.raises(ParameterValueError, match="Open the submodule from the tab"):
            _run(two_tabs["pre"])
        with within_tab(two_tabs["sts"]):
            _run(two_tabs["pre"])
        assert self._saved() == {"3"}

    def test_the_submodules_own_run_is_within_its_tabs_scope(self, client, two_tabs):
        """2026-12-23 13:59: the box's Run on 5x STS (task=STS) ran task=6MWT.
        The STS tab's scope is a session no file has, so nothing may be saved."""
        from scidb.store import key_scope

        _ok(_connect_sts(client, two_tabs))
        key_scope.set_key_scope(two_tabs["sts"], {"session": ["STS"]}, get_db())
        with within_tab(two_tabs["sts"]):
            _run(two_tabs["pre"])
        assert self._saved() == set()
        key_scope.set_key_scope(two_tabs["sts"], {"session": ["pre"]}, get_db())
        with within_tab(two_tabs["sts"]):
            _run(two_tabs["pre"])
        assert self._saved() == {"3"}

    def test_the_plan_of_each_tab(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))
        for tab in ("main", two_tabs["sts"]):
            entry = next(e for e in plan_pipeline(get_db(), tab) if e["step"] == "load_emg")
            assert not entry.get("skip_reason"), entry


def test_a_run_thread_keeps_the_tab(client):
    import threading

    from scistack_gui.domain.tabs import current_tab
    from scistack_gui.services.run_service import _start_run_thread

    seen, done = [], threading.Event()

    def body():
        seen.append(current_tab())
        done.set()

    with within_tab("sts"):
        _start_run_thread("r1", body, db=None)
    assert done.wait(10) and seen == ["sts"]


# ---------------------------------------------------------------------------
# Level, locations and filters are each tab's own
# (.claude/plan-per-tab-step-settings.md, stage 4)
# ---------------------------------------------------------------------------

SETTINGS = {
    "schemaLevel": ["subject"],
    "schemaSelection": [{"subject": "3"}],
    "whereFilters": [{"kind": "test"}],
}


def _config(tab, node_id="loader"):
    with within_tab(tab):
        return ps.get_node_config(get_db(), node_id)


def _set(tab, config, node_id="loader"):
    with within_tab(tab):
        ps.update_node_config(get_db(), node_id, config)


def _panel(tab, stated=None):
    from scistack_gui.services.execution_service import node_schema_level

    with within_tab(tab):
        return node_schema_level(get_db(), "loader", "load_emg", stated)


class TestEachTabHasItsOwnSettings:
    @pytest.mark.parametrize("key", sorted(SETTINGS))
    def test_a_setting_made_on_one_tab_is_not_on_the_other(self, two_tabs, key):
        _set(two_tabs["sts"], {key: SETTINGS[key]})
        assert _config(two_tabs["sts"])[key] == SETTINGS[key]
        assert key not in _config("main")
        _set("main", {key: []})
        assert _config(two_tabs["sts"])[key] == SETTINGS[key]

    def test_run_options_stay_shared(self, two_tabs):
        _set(two_tabs["sts"], {"runOptions": {"as_table": True}})
        assert _config("main")["runOptions"] == {"as_table": True}

    def test_with_no_tab_named_they_read_unset_and_cannot_be_set(self, two_tabs):
        from scistack_gui.stores.intent_store import TabNotNamed

        _set(two_tabs["sts"], SETTINGS)
        assert not set(SETTINGS) & set(_config(None))
        with pytest.raises(TabNotNamed, match="Open the submodule from the tab"):
            _set(None, {"schemaLevel": ["subject"]})
        # The panel sends every setting on each save: another one still saves.
        _set(None, {"runOptions": {"as_table": True}, "schemaLevel": None, "whereFilters": []})
        assert _config(None)["runOptions"] == {"as_table": True}
        assert _config(two_tabs["sts"])["schemaLevel"] == ["subject"]

    def test_the_panel_names_the_tab(self, client, two_tabs):
        _ok(_connect_sts(client, two_tabs))
        assert _panel(two_tabs["sts"])["settings_tab"] == {"name": "5x STS"}
        assert _panel(None)["settings_tab"] == {"name": None}

    def test_a_submodule_on_one_tab_names_none(self, client, two_tabs):
        _ok(client.delete(f"/api/pipeline-uses/{two_tabs['u_sts']}"))
        assert _panel("main")["settings_tab"] is None

    def test_settings_from_before_are_not_used(self, two_tabs):
        """D1: a statement on the submodule itself names no tab."""
        from scidb.provenance.intent import ASPECT_SCHEMA_LOCATION, SUBJECT_CALL_SITE, Statement
        from scistack_gui.stores import intent_store

        intent_store.put_statements(get_db(), [Statement(
            subject_kind=SUBJECT_CALL_SITE, subject_ref="loader", aspect=ASPECT_SCHEMA_LOCATION,
            value=SETTINGS, scope=two_tabs["pre"],
        )])
        for tab in ("main", two_tabs["sts"], None):
            assert not set(SETTINGS) & set(_config(tab)), tab

    def test_which_locations_a_step_selects_is_the_tabs(self, client, two_tabs):
        from scistack_gui.services.canvas_facts_service import CanvasFacts

        _ok(_connect_sts(client, two_tabs))
        _set(two_tabs["sts"], {"schemaSelection": [{"subject": "3"}]})
        facts = lambda tab: CanvasFacts(get_db()).on(tab).get("makers", {})
        assert facts("main") == {}
        assert facts(two_tabs["sts"])["LoadedEMG"][0]["locations"] == [{"subject": "3"}]


class TestAClosedTabStillHoldsItsSubmodules:
    def test_closing_changes_no_tab_question(self, client, two_tabs):
        from scistack_gui.domain.tabs import tab_for, tabs_placing

        db, pre, sts = get_db(), two_tabs["pre"], two_tabs["sts"]
        ps.set_open(db, sts, False)
        assert tabs_placing(db, pre) == {"main", sts}
        assert tab_for(db, pre) is None, "two tabs hold it and none was named"
        with within_tab(sts):
            assert tab_for(db, pre) == sts


class TestSettingsFollowTheTab:
    def test_a_submodule_set_up_before_it_is_placed_keeps_its_settings(self, client):
        new = lambda n: client.post("/api/pipelines", json={"name": n}).json()["pipeline_id"]
        inner, outer = new("inner"), new("outer")
        _place(client, "loader", "functionNode", "load_emg", inner)
        _set(None, SETTINGS)
        _use(client, outer, inner)
        assert _config(None)["schemaLevel"] == ["subject"]
        _use(client, "main", outer)
        assert _config("main")["schemaLevel"] == ["subject"]
        other = client.post("/api/hypotheses", json={"name": "other"}).json()["pipeline_id"]
        _use(client, other, outer)
        assert "schemaLevel" not in _config(other), "a further tab starts automatic"
        assert _config("main")["schemaLevel"] == ["subject"]

    def test_duplicating_a_tab_copies_its_settings(self, client, two_tabs):
        from scistack_gui.services.scope_service import duplicate_hypothesis

        _set(two_tabs["sts"], SETTINGS)
        copy = duplicate_hypothesis(two_tabs["sts"], "copy")["pipeline_id"]
        assert _config(copy)["schemaLevel"] == ["subject"]
        _set(copy, {"schemaLevel": ["session"]})
        assert _config(two_tabs["sts"])["schemaLevel"] == ["subject"]
        assert "schemaLevel" not in _config("main")

    def test_making_one_placement_independent_keeps_that_tabs_settings(self, client, two_tabs):
        from scistack_gui.services.scope_service import duplicate_placement

        _set(two_tabs["sts"], SETTINGS)
        _set("main", {"schemaLevel": ["session"]})
        new = duplicate_placement(two_tabs["u_sts"], "own")["pipeline_id"]
        node = next(i for i, m in ps.get_manual_nodes(get_db(), new).items() if m["label"] == "load_emg")
        assert _config(two_tabs["sts"], node)["schemaLevel"] == ["subject"]
        assert _config("main")["schemaLevel"] == ["session"]

    def test_a_step_extracted_to_a_submodule_keeps_its_settings(self, client):
        from scistack_gui.services.scope_service import extract_to_submodule

        _place(client, "a", "variableNode", "RawA", "main")
        _place(client, "step", "functionNode", "load_emg", "main")
        _place(client, "b", "variableNode", "OutB", "main")
        _edge(client, "e1", "a", "step", target_handle="in__path")
        _edge(client, "e2", "step", "b")
        _set("main", SETTINGS, "step")
        new = extract_to_submodule("main", ["step"], "sub")["pipeline_id"]
        node = next(i for i, m in ps.get_manual_nodes(get_db(), new).items() if m["label"] == "load_emg")
        assert _config("main", node)["schemaLevel"] == ["subject"]

    def test_an_export_carries_each_tabs_settings(self, two_tabs):
        from scistack_gui.services import canvas_snapshot

        db = get_db()
        _set(two_tabs["sts"], SETTINGS)
        _set("main", {"schemaLevel": ["session"]})
        pids = [p["pipeline_id"] for p in ps.list_pipelines(db)]
        snap = canvas_snapshot.CanvasSnapshot.from_dict(canvas_snapshot.capture(db, pids).to_dict())
        there = {p: ps.create_pipeline(db, f"copy of {p}") for p in pids}
        ids = canvas_snapshot.apply(db, snap, there)
        assert _config(there[two_tabs["sts"]], ids["loader"])["schemaLevel"] == ["subject"]
        assert _config(there["main"], ids["loader"])["schemaLevel"] == ["session"]


class TestLevelsOfAChainThatHasNotRun:
    """Every level of a run is chosen before its first step runs."""

    @pytest.fixture
    def chain(self, client, two_tabs, monkeypatch):
        from scidb import BaseVariable
        from scistack_gui.project import registry

        class RenamedEMG(BaseVariable):
            pass

        def rename_emg(emg):
            return emg

        monkeypatch.setitem(registry._functions, "rename_emg", rename_emg)
        _place(client, "rename", "functionNode", "rename_emg", two_tabs["pre"])
        _place(client, "renamed", "variableNode", "RenamedEMG", two_tabs["pre"])
        _ok(_edge(client, "i3", "loaded", "rename", target_handle="in__emg"))
        _ok(_edge(client, "i4", "rename", "renamed"))
        _ok(_connect_sts(client, two_tabs))
        return two_tabs

    def _level(self, tab):
        from scistack_gui.services.execution_service import node_schema_level

        with within_tab(tab):
            return node_schema_level(get_db(), "rename", "rename_emg")["keys"]

    def test_it_is_the_level_planned_for_the_step_before(self, chain, caplog):
        with caplog.at_level("INFO"):
            assert self._level(chain["sts"]) == ["subject", "session"]
        assert "level planned from load_emg" in caplog.text
        _set(chain["sts"], {"schemaLevel": ["subject"]})
        assert self._level(chain["sts"]) == ["subject"]
        assert self._level("main") == ["subject", "session"], "the other tab's plan is its own"

    def test_a_distribute_target_is_part_of_the_plan(self, chain):
        _set(chain["sts"], {"schemaLevel": ["subject"], "runOptions": {"distribute": "session"}})
        assert self._level(chain["sts"]) == ["subject", "session"]

    def test_a_cycle_ends(self, client, chain):
        _edge(client, "i5", "renamed", "loader", target_handle="in__path")
        assert isinstance(self._level(chain["sts"]), list)
