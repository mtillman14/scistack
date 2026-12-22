"""The GUI-against-database check must FAIL when a view is wrong."""

import copy
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import check_gui_against_db as chk  # noqa: E402

RAW = {"r1": {"subject": "1", "trial": "1"}, "r2": {"subject": "1", "trial": "2"}}


def _leaf(trial, state="green", record_id=None):
    return {"path": [["subject", "1"], ["trial", trial]], "state": state, "record_id": record_id, "children": []}


@pytest.fixture
def column():
    return {
        "resolved": True, "counted": 2, "counts": {},
        "cells": {"subject=1|trial=1": {"record_ids": ["r1"]}, "subject=1|trial=2": {"record_ids": ["r2"]}},
    }


@pytest.fixture
def tree():
    return {"total": 2, "roots": [{"children": [_leaf("1"), _leaf("2")]}]}


def test_views_that_agree(column, tree):
    assert chk.compare_data_view("V", RAW, column) == []
    assert chk.compare_picker("V", RAW, column, tree) == []
    assert chk.compare_node("main", {"label": "V", "total_records": 2, "run_state": "green"}, RAW, column) == []


def test_an_older_result_at_a_shown_place_is_history(column):
    assert chk.compare_data_view("V", {**RAW, "old": dict(RAW["r1"])}, column) == []


def test_data_view_errors(column):
    lost = copy.deepcopy(column)
    del lost["cells"]["subject=1|trial=2"]
    assert "is not in the Data view" in chk.compare_data_view("V", RAW, lost)[0]
    ghost = copy.deepcopy(column)
    ghost["cells"]["subject=1|trial=3"] = {"record_ids": ["r3"]}
    assert "not in the database" in chk.compare_data_view("V", RAW, ghost)[0]
    moved = {**column, "cells": {"subject=1|trial=2": {"record_ids": ["r1"]}, "subject=1|trial=1": {"record_ids": ["r2"]}}}
    assert len([p for p in chk.compare_data_view("V", RAW, moved) if "but shown at" in p]) == 2


def test_picker_errors(column, tree):
    lost = {"total": 2, "roots": [{"children": [_leaf("1"), _leaf("2", "red")]}]}
    assert "is not in the location picker" in chk.compare_picker("V", RAW, column, lost)[0]
    ghost = {"total": 3, "roots": [{"children": [*tree["roots"][0]["children"], _leaf("3")]}]}
    found = chk.compare_picker("V", RAW, column, ghost)
    assert "where none is saved" in found[0] and "counts 3 location(s)" in found[1]


def test_canvas_errors(column):
    node = {"label": "V", "total_records": 5, "run_state": "green"}
    found = chk.compare_node("main", node, RAW, {**column, "counts": {"not_run": 3}})
    assert "shows 5 record(s)" in found[0] and "green, but" in found[1]
