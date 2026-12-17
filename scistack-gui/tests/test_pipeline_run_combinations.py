"""A pipeline run and a node's own Run button run the same combinations.

Until 2026-12-17 the pipeline compile passed every key's full value list.
scidb reads explicit values as the caller's intent, so it checked and ran the
whole Cartesian product: ``parse_df_rom``, whose input had 52 rows, spent a
minute checking 7378 combinations before anything ran.
"""

import numpy as np
import pytest
from conftest import RawSignal
from scistack_gui.runtime.db import get_db
from scistack_gui.services import run_service
from scistack_gui.services.execution_service import run_pipeline


@pytest.fixture
def uneven(client):
    """Two new locations, (3, pre) and (4, follow): 6 combinations exist of
    the 12 the keys' values could make, and 4 of those 6 are up to date."""
    RawSignal.save(np.arange(10.0), subject=3, session="pre")
    RawSignal.save(np.arange(10.0), subject=4, session="follow")
    return get_db()


def _step(result):
    (entry,) = [e for e in result["report"] if e["step"] == "bandpass_filter"]
    return {k: entry[k] for k in ("total", "completed", "failed", "no_data")}


def test_a_pipeline_run_runs_only_combinations_that_exist(uneven):
    result = run_pipeline(uneven, "main", mode="all")
    assert _step(result) == {"total": 2, "completed": 2, "failed": 0, "no_data": 0}


def test_the_node_run_leaves_the_pipeline_run_nothing_to_do(uneven, bp_node_id, monkeypatch):
    emitted: list[dict] = []
    monkeypatch.setattr(run_service, "push_message", emitted.append)
    monkeypatch.setattr(run_service, "enter_project_root", lambda: None)

    run_service._run_in_thread("node", "bandpass_filter", [], uneven, node_id=bp_node_id)
    (done,) = [m for m in emitted if m.get("type") == "run_done"]
    assert (done["completed_combos"], done["no_data_combos"]) == (2, 0), done

    result = run_pipeline(uneven, "main", mode="all")
    assert _step(result) == {"total": 0, "completed": 0, "failed": 0, "no_data": 0}


def test_cancel_stops_a_pipeline_run(uneven, monkeypatch):
    """The Cancel button, not Force: pressed as soon as the run announces itself."""
    emitted: list[dict] = []

    def push(message):
        emitted.append(message)
        if message.get("type") == "run_output" and "Running pipeline" in message["text"]:
            assert run_service.cancel_run("cancelled")["ok"]

    monkeypatch.setattr(run_service, "push_message", push)
    monkeypatch.setattr(run_service, "enter_project_root", lambda: None)

    run_service._run_pipeline_in_thread("cancelled", "main", "all", "", True, uneven)

    (done,) = [m for m in emitted if m.get("type") == "run_done"]
    assert done["cancelled"] is True and done["force_cancelled"] is False
    assert done["completed_combos"] == 0
