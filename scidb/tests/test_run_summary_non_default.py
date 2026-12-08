"""Which settings a run card shows: ``run_summary.non_default_settings``.

The GUI left panel's Runs tab shows each stored run's ``non_default``
list and nothing else about its options, so the rule lives here, in scidb,
and is stored with the run (``_run_summary.settings["non_default"]``).
"""

import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance.run_summary import RunRecorder, non_default_settings, run_summaries
from scifor.project import schema_order

SCHEMA = ["subject", "trial"]


class NdRaw(BaseVariable):
    pass


class NdOut(BaseVariable):
    pass


def nd_scale(signal, factor=2.0):
    return signal * factor


def nd_no_default(signal, factor):
    return signal * factor


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    yield
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "nd.duckdb", SCHEMA)
    NdRaw.save(1.0, subject="S01", trial="1")
    NdRaw.save(2.0, subject="S02", trial="1")
    yield database
    database.close()


def _latest(db):
    runs = run_summaries(db._duck, limit=1)
    assert runs, "no run was recorded"
    return runs[0].settings.get("non_default")


class TestRule:
    def test_defaults_show_nothing(self):
        assert non_default_settings({"distribute": False, "on_error": "continue", "where": None}) == []

    def test_a_changed_option_shows(self):
        assert non_default_settings({"distribute": True, "on_error": "stop"}) == [
            "distribute=true",
            "on_error=stop",
        ]

    def test_unshown_plumbing_options_never_show(self):
        assert non_default_settings({"step": "filter", "project_root": "/x", "dry_run": True}) == []

    def test_level_shows_only_when_not_the_whole_schema(self):
        whole = non_default_settings({}, iterated={"subject": [], "trial": []}, dataset_keys=SCHEMA)
        part = non_default_settings({}, iterated={"subject": []}, dataset_keys=SCHEMA)
        one = non_default_settings({}, iterated={}, dataset_keys=SCHEMA)
        assert whole == []
        assert part == ["level=subject"]
        assert one == ["level=(one call)"]

    def test_level_order_is_ignored(self):
        assert non_default_settings({}, iterated={"trial": [], "subject": []}, dataset_keys=SCHEMA) == []

    def test_explicit_values_show(self):
        out = non_default_settings({}, iterated={"subject": ["S01"], "trial": []}, dataset_keys=SCHEMA)
        assert out == ["subject=[S01]"]

    def test_constant_equal_to_its_default_is_hidden(self):
        assert non_default_settings({}, fn=nd_scale, constants={"factor": 2.0}) == []

    def test_constant_differing_from_its_default_shows(self):
        assert non_default_settings({}, fn=nd_scale, constants={"factor": 3.0}) == ["factor=3.0"]

    def test_constant_without_a_default_shows(self):
        assert non_default_settings({}, fn=nd_no_default, constants={"factor": 2.0}) == ["factor=2.0"]

    def test_no_function_shows_every_constant(self):
        # A MATLAB function has no Python signature to compare with.
        assert non_default_settings({}, fn=None, constants={"factor": 2.0}) == ["factor=2.0"]

    def test_long_values_are_cut(self):
        (item,) = non_default_settings({"where": "x" * 500})
        assert len(item) < 100 and item.endswith("…")

    def test_recorder_without_a_list_applies_the_same_rule(self):
        # The MATLAB bridge passes only the options it knows.
        # skip_computed's default is True (foreach_call.SKIP_COMPUTED_DEFAULT),
        # so True is not shown and False is.
        rec = RunRecorder("f", on_error=None, skip_computed=True, save=False)
        assert rec.settings["non_default"] == ["save=false"]
        rec = RunRecorder("f", on_error=None, skip_computed=False, save=True)
        assert rec.settings["non_default"] == ["skip_computed=false"]


class TestStoredWithTheRun:
    def test_plain_run_stores_an_empty_list(self, db):
        for_each(nd_scale, {"signal": NdRaw}, [NdOut], subject=[], trial=[])
        assert _latest(db) == []

    def test_distribute_and_constant_are_stored(self, db):
        for_each(
            nd_scale, {"signal": NdRaw, "factor": 5.0}, [NdOut],
            subject=[], trial=[], on_error="stop",
        )
        assert _latest(db) == ["on_error=stop", "factor=5.0"]

    @pytest.mark.parametrize("skip_computed", [True, False])
    def test_restricted_keys_are_stored_whatever_skip_computed(self, db, skip_computed):
        # Regression: the dataset keys were read off a database resolved only
        # for skip_computed=True, so a forced re-run lost `subject=[...]`.
        for_each(
            nd_scale, {"signal": NdRaw}, [NdOut],
            subject=["S01"], trial=[], skip_computed=skip_computed,
        )
        stored = _latest(db)
        assert "subject=[S01]" in stored
        assert ("skip_computed=false" in stored) is (not skip_computed)

    def test_partial_level_is_stored(self, db):
        for_each(nd_scale, {"signal": NdRaw}, [NdOut], schema_keys=["subject"])
        assert "level=subject" in _latest(db)

    def test_to_dict_carries_it(self, db):
        for_each(nd_scale, {"signal": NdRaw, "factor": 5.0}, [NdOut], subject=[], trial=[])
        (run,) = run_summaries(db._duck, limit=1)
        assert run.to_dict()["non_default"] == ["factor=5.0"]
