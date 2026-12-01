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
    # low_hz has no default in bandpass_filter's signature, so it shows.
    assert run["non_default"] == ["low_hz=20"]
    assert run["started_at"]


def test_list_runs_newest_first_and_limited(client):
    runs = client.get("/api/runs").json()["runs"]
    times = [x["started_at"] for x in runs]
    assert times == sorted(times, reverse=True)
    assert len(client.get("/api/runs", params={"limit": 1}).json()["runs"]) == 1


def test_list_data_tables_has_every_variable(client):
    r = client.get("/api/data-tables")
    assert r.status_code == 200, r.text
    tables = {t["name"]: t for t in r.json()["tables"]}
    assert {"RawSignal", "FilteredSignal"} <= set(tables)
    assert tables["FilteredSignal"]["record_count"] == 4
    assert tables["FilteredSignal"]["last_saved"]
    assert tables["FilteredSignal"]["variant_count"] >= 1
