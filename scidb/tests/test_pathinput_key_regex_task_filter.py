"""Several PathInputs, each pinned to one task, feed ONE function and ONE variable.

The user's setup: schema [subject, task, trial], data laid out
``{subject}/{task}/{trial}.mat`` with tasks 10MWT and 6MWT, not every subject
having every task. Each task gets its own named PathInput sharing one template,
told apart only by ``key_regex={"task": "<task>"}``. Both PathInputs feed the
SAME loader function, saving to the SAME output variable, so 10MWT and 6MWT
data can be compared side by side.

What this pins:

- ``key_regex`` restricts discovery to one task AND keeps ``task`` in every
  discovered location (unlike a literal ``10MWT/`` segment, which drops it).
- Both runs save into one variable without overwriting each other: the
  locations differ by ``task``.
- The canvas status (``check_node_state``) for the shared loader counts only
  the files each PathInput claims: a task's files on disk that no PathInput
  claims are not "missing", and a subject without a 6MWT folder is not
  "missing" 6MWT data. ``pathinput_configs`` rebuilds one PathInput per
  distinct stored spec, and ``from_spec`` keeps ``key_regex``; dropping either
  would turn this red.
- Negative control: an UNPINNED ``{task}`` PathInput run on 10MWT only does
  read red for the 6MWT files — that is the behaviour ``key_regex`` opts out
  of, so the green results above are really owed to it.
"""

import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each

SCHEMA = ["subject", "task", "trial"]
TEMPLATE = "{subject}/{task}/{trial}.mat"


class EMG(BaseVariable):
    pass


def load_emg(filepath):
    """Reads the file's numeric content, so each saved value proves which
    file was loaded."""
    from pathlib import Path

    return float(Path(str(filepath)).read_text().strip())


# (subject, task, trial) -> file content. S2 has no 6MWT folder at all.
FILES = {
    ("S1", "10MWT", "1"): "1.1",
    ("S1", "10MWT", "2"): "1.2",
    ("S1", "6MWT", "1"): "6.1",
    ("S2", "10MWT", "1"): "2.1",
}


@pytest.fixture
def task_tree(tmp_path):
    root = tmp_path / "data"
    for (subject, task, trial), content in FILES.items():
        d = root / subject / task
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{trial}.mat").write_text(content)
    return root


@pytest.fixture
def db(tmp_path):
    from scidb.provenance.state import clear_discovery_cache

    _scifor.set_schema([])
    clear_discovery_cache()
    database = configure_database(tmp_path / "task_filter.duckdb", SCHEMA)
    yield database
    _scifor.set_schema([])
    clear_discovery_cache()
    database.close()


def _pinned(root, task):
    return _scifor.PathInput(
        TEMPLATE,
        root_folder=str(root),
        key_regex={"task": task},
        name=f"emg_{task}",
    )


def _run(pi):
    from scidb.provenance.state import clear_discovery_cache

    # Discovery-driven: every template key empty, so the disk decides.
    for_each(load_emg, {"filepath": pi}, [EMG], subject=[], task=[], trial=[])
    clear_discovery_cache()  # the canvas check must see this run, not a cached walk


def _saved(db):
    """{(subject, task, trial): value} for every saved EMG record."""
    out = {}
    for var in EMG.load():
        loc = var.metadata
        out[(str(loc["subject"]), str(loc["task"]), str(loc["trial"]))] = float(var.data)
    return out


class TestDiscoveryIsPinned:
    def test_each_pathinput_discovers_only_its_task_with_task_filled(self, task_tree):
        ten = sorted(
            (c["subject"], c["task"], c["trial"]) for c in _pinned(task_tree, "10MWT").discover()
        )
        six = sorted(
            (c["subject"], c["task"], c["trial"]) for c in _pinned(task_tree, "6MWT").discover()
        )
        assert ten == [("S1", "10MWT", "1"), ("S1", "10MWT", "2"), ("S2", "10MWT", "1")]
        assert six == [("S1", "6MWT", "1")]

    def test_key_regex_survives_the_stored_spec(self, task_tree):
        # The canvas rebuilds the PathInput from its stored spec; losing
        # key_regex there would make the gate expect every task.
        pi = _pinned(task_tree, "10MWT")
        rebuilt = _scifor.PathInput.from_spec(pi.to_spec())
        assert rebuilt.key_regex == {"task": "10MWT"}
        assert rebuilt.discover() == pi.discover()


class TestOneFunctionOneVariable:
    def test_both_tasks_save_side_by_side(self, db, task_tree):
        _run(_pinned(task_tree, "10MWT"))
        _run(_pinned(task_tree, "6MWT"))

        saved = _saved(db)
        assert saved == {key: float(v) for key, v in FILES.items()}
        assert sorted(db.distinct_schema_values("task")) == ["10MWT", "6MWT"]

    def test_second_task_run_does_not_overwrite_first(self, db, task_tree):
        _run(_pinned(task_tree, "10MWT"))
        before = {k: v for k, v in _saved(db).items() if k[1] == "10MWT"}
        _run(_pinned(task_tree, "6MWT"))
        after = {k: v for k, v in _saved(db).items() if k[1] == "10MWT"}
        assert after == before


class TestCanvasStatusCountsOnlyClaimedFiles:
    def test_green_after_only_10mwt_ran(self, db, task_tree):
        """6MWT files sit on disk, but no PathInput this loader ran with
        claims them, so they are not missing."""
        from scidb.provenance.state import check_node_state

        _run(_pinned(task_tree, "10MWT"))
        result = check_node_state(load_emg, [EMG], db=db)
        assert result["counts"] == {"up_to_date": 3, "stale": 0, "missing": 0}
        assert result["state"] == "green"

    def test_green_after_both_tasks_ran(self, db, task_tree):
        """S2 has no 6MWT folder: not missing data, just not on disk."""
        from scidb.provenance.state import check_node_state

        _run(_pinned(task_tree, "10MWT"))
        _run(_pinned(task_tree, "6MWT"))
        result = check_node_state(load_emg, [EMG], db=db)
        assert result["counts"] == {"up_to_date": 4, "stale": 0, "missing": 0}
        assert result["state"] == "green"

    def test_one_config_per_pinned_pathinput(self, db, task_tree):
        from scidb.provenance.locations import pathinput_configs

        _run(_pinned(task_tree, "10MWT"))
        _run(_pinned(task_tree, "6MWT"))
        configs = pathinput_configs(db._duck, "load_emg")
        pinned = sorted(inputs["filepath"].key_regex["task"] for inputs, _c in configs)
        assert pinned == ["10MWT", "6MWT"]

    def test_unpinned_template_reads_red_for_other_task(self, db, task_tree):
        """Negative control: without key_regex the loader's PathInput claims
        every task folder, so running 10MWT only leaves the 6MWT file missing.
        This is the behaviour key_regex exists to opt out of."""
        from scidb.provenance.state import check_node_state, clear_discovery_cache

        unpinned = _scifor.PathInput(TEMPLATE, root_folder=str(task_tree), name="emg_any")
        for_each(load_emg, {"filepath": unpinned}, [EMG], subject=[], task=["10MWT"], trial=[])
        clear_discovery_cache()
        result = check_node_state(load_emg, [EMG], db=db)
        assert result["counts"]["missing"] == 1
        assert result["state"] == "red"
