"""The VS Code left panel's reads: ``list_runs`` (Runs tab) and
``list_data_tables`` (Data tab), services/side_panel_service.py.

The facts are scidb's (scidb/tests/test_run_summary_non_default.py for the
non-default rule); these tests pin that both handlers reach them, over HTTP,
in the shape the panel reads.
"""


def test_list_runs_has_the_fixture_run(client):
    r = client.get("/api/runs")
    assert r.status_code == 200, r.text
    runs = r.json()["runs"]
    (run,) = [x for x in runs if x["function_name"] == "bandpass_filter"]
    assert run["verdict"] == "ok"
    assert run["status_line"] == "4 combinations: 4 computed."
    # The fixture names subject=[1, 2] and session=["pre", "post"] explicitly
    # (scidb's rule shows a key restricted to listed values; [] would be
    # "every value"), and low_hz has no default in bandpass_filter's
    # signature, so it shows too.
    assert run["non_default"] == ["subject=[1, 2]", "session=[pre, post]", "low_hz=20"]
    assert run["started_at"]


def test_list_runs_newest_first_and_limited(client):
    runs = client.get("/api/runs").json()["runs"]
    times = [x["started_at"] for x in runs]
    assert times == sorted(times, reverse=True)
    assert len(client.get("/api/runs", params={"limit": 1}).json()["runs"]) == 1


def test_list_runs_shows_running_and_crashed_runs(client, populated_db):
    """A run with a started row and no ended row (scidb run_lifecycle) is
    listed with its state as the verdict: running while its process lives,
    crashed once it is gone. No recorded run is lost."""
    import os
    import subprocess
    import sys

    from scidb.provenance.run_lifecycle import record_started

    duck = populated_db._duck
    record_started(duck, "live-run", "bandpass_filter", language="python")
    # A process id that has certainly exited: a child that already ended.
    gone = subprocess.run(
        [sys.executable, "-c", "import os; print(os.getpid())"],
        capture_output=True, text=True, check=True,
    )
    dead_pid = int(gone.stdout.strip())
    duck.execute(
        "INSERT INTO _run_event (run_id, event, status, function_name, language, pid, host, written_at) "
        "SELECT 'dead-run', 'started', NULL, 'bandpass_filter', 'python', ?, host, written_at "
        "FROM _run_event WHERE run_id = 'live-run'",
        [dead_pid],
    )

    runs = {r["run_id"]: r for r in client.get("/api/runs").json()["runs"]}
    assert runs["live-run"]["verdict"] == "running"
    assert str(os.getpid()) in runs["live-run"]["status_line"]
    assert runs["dead-run"]["verdict"] == "crashed"
    assert "crashed or was killed" in runs["dead-run"]["status_line"]
    assert any(r["verdict"] == "ok" for r in runs.values())


def test_list_data_tables_has_every_variable(client):
    r = client.get("/api/data-tables")
    assert r.status_code == 200, r.text
    tables = {t["name"]: t for t in r.json()["tables"]}
    assert {"RawSignal", "FilteredSignal"} <= set(tables)
    assert tables["FilteredSignal"]["record_count"] == 4
    # The card shows current first, total only when they differ.
    assert tables["FilteredSignal"]["current_record_count"] == 4
    assert tables["FilteredSignal"]["last_saved"]
    assert tables["FilteredSignal"]["variant_count"] >= 1


def test_root_graph_members_include_submodule_contents(client):
    """The left panel's "this pipeline only" and its Data colours read the
    root graph's ``pipeline_members`` (scope_service.pipeline_members):
    the root canvas plus every submodule placed on it, at any depth. A
    variable inside a placed submodule is a member, with its outdated count;
    one on a pipeline nobody placed is not. Regression: a submodule's
    variables showed "not in pipeline" in the Data tab."""
    loading = client.post("/api/pipelines", json={"name": "loading"}).json()["pipeline_id"]
    inner = client.post("/api/pipelines", json={"name": "inner"}).json()["pipeline_id"]
    other = client.post("/api/pipelines", json={"name": "other"}).json()["pipeline_id"]
    assert client.post("/api/pipelines/main/uses", json={"child_pipeline_id": loading}).status_code == 200
    # Nested: main -> loading -> inner.
    assert client.post(f"/api/pipelines/{loading}/uses", json={"child_pipeline_id": inner}).status_code == 200
    # A position in a scope is the membership record of a history node.
    client.put("/api/layout/var__FilteredSignal", json={"x": 0, "y": 0, "pipeline_id": inner})
    fn_id = next(
        n["id"] for n in client.get("/api/pipeline").json()["nodes"]
        if n["type"] == "functionNode" and n["data"].get("label") == "bandpass_filter"
    )
    client.put(f"/api/layout/{fn_id}", json={"x": 0, "y": 0, "pipeline_id": loading})
    client.put("/api/layout/var__RawSignal", json={"x": 0, "y": 0, "pipeline_id": other})

    root = client.get("/api/pipeline").json()
    root_labels = {n["data"].get("label") for n in root["nodes"]}
    assert "FilteredSignal" not in root_labels, "drawn on the nested canvas, not root"
    members = root["pipeline_members"]
    assert members["variables"] == {"FilteredSignal": 0}
    assert members["functions"] == ["bandpass_filter"]

    # The unplaced pipeline's own graph names only what it holds.
    assert client.get("/api/pipeline", params={"pipeline_id": other}).json()[
        "pipeline_members"
    ]["variables"] == {"RawSignal": 0}
