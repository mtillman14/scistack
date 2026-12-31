""""Show origin" on a variable node: which step makes it, and how to get there
(services/origin_service.py). The project is test_submodule_tabs': one
submodule on two tabs, inside another one on the first."""

from __future__ import annotations

from scistack_gui.domain.tabs import within_tab
from scistack_gui.services.origin_service import variable_origins
from test_submodule_tabs import _edge, _ok, _place, two_tabs  # noqa: F401 (two_tabs is a fixture)


def _where(variable: str, tab: str | None = None) -> list[tuple[str, str]]:
    with within_tab(tab):
        found = variable_origins(variable)["origins"]
    return [(" > ".join(c["name"] for c in o["path"]), o["function"]) for o in found]


def test_a_step_in_a_submodule_is_reached_through_its_placements(client, two_tabs):  # noqa: F811
    with within_tab(two_tabs["sts"]):
        (origin,) = variable_origins("LoadedEMG")["origins"]
    assert origin["node_id"] == "loader"
    assert [c["pipeline_id"] for c in origin["path"]] == [two_tabs["sts"], two_tabs["pre"]]
    assert [c["use_id"] for c in origin["path"]] == [None, two_tabs["u_sts"]]


def test_the_asking_tab_answers_alone_when_it_holds_the_step(client, two_tabs):  # noqa: F811
    assert _where("LoadedEMG", "main") == [("main > segment > preprocess", "load_emg")]


def test_another_tab_is_offered_every_tab_that_holds_it(client, two_tabs):  # noqa: F811
    third = client.post("/api/hypotheses", json={"name": "ROM"}).json()["pipeline_id"]
    assert _where("LoadedEMG", third) == [
        ("5x STS > preprocess", "load_emg"), ("main > segment > preprocess", "load_emg"),
    ]


def test_a_closed_pipeline_still_counts(client, two_tabs):  # noqa: F811
    third = client.post("/api/hypotheses", json={"name": "ROM"}).json()["pipeline_id"]
    _ok(client.post(f"/api/hypotheses/{two_tabs['sts']}/open", json={"open": False}))
    assert ("5x STS > preprocess", "load_emg") in _where("LoadedEMG", third)


def test_a_removed_step_is_not_an_origin(client, two_tabs):  # noqa: F811
    _ok(client.delete("/api/layout/loader"))
    with within_tab("main"):
        found = variable_origins("LoadedEMG")
    assert found["origins"] == []
    assert "No step in any pipeline makes LoadedEMG" in found["text"]


def test_made_in_a_submodule_placed_nowhere_says_so(client, two_tabs):  # noqa: F811
    loose = client.post("/api/pipelines", json={"name": "loose"}).json()["pipeline_id"]
    _place(client, "maker", "functionNode", "load_emg", loose)
    _place(client, "made", "variableNode", "Lonely", loose)
    _ok(_edge(client, "m1", "maker", "made"))
    found = variable_origins("Lonely")
    assert found["origins"] == []
    assert found["text"] == "Lonely is made by load_emg in the submodule loose, which is not placed on any pipeline."


def test_the_call(client, two_tabs):  # noqa: F811
    reply = _ok(client.get("/api/variables/LoadedEMG/origins")).json()
    assert {o["function"] for o in reply["origins"]} == {"load_emg"}
