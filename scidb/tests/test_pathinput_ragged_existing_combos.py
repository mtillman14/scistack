"""A PathInput beside a database variable runs only the combinations that exist.

Diagnosed 2026-12-08 (scistack-debug.log, filterDelsys): a subject/session
config file (``configs/config_{subject}_{session}.json``) next to trial-level
EMG, every key passed as ``[]``. The template cannot name task or trial, so
PathInput discovery does not drive iteration, and ``_existing_combos`` skipped
its database filter whenever any PathInput was present. The run fell back to
the Cartesian product: 2 subjects x 11 trials = 22 combos for 14 real trials,
and the 8 that never existed were recorded as "no data" and shown in the run
report.

Pinned here:

* the ragged case runs the 14 existing combinations, and records no "no data";
* a missing config still FAILS at its real locations (it is not filtered away);
* a PathInput-only loader is not filtered (it creates new locations);
* the skip reason is logged, naming why the filter did not apply.
"""

import json
import logging

import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scifor import PathInput

SCHEMA = ["subject", "session", "task", "trial"]
TRIALS = {"PLT003": [str(t) for t in range(1, 12)], "PLT005": ["1", "2", "3"]}


class RaggedEMG(BaseVariable):
    pass


class FilteredRaggedEMG(BaseVariable):
    pass


class LoadedCfg(BaseVariable):
    pass


def _gain(path):
    with open(path) as f:
        return json.load(f)["gain"]


def scale(emg, config):
    return float(emg) * _gain(config)


def load_cfg(config):
    return float(_gain(config))


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "ragged.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


def _save_emg(db):
    for subject, trials in TRIALS.items():
        for trial in trials:
            RaggedEMG.save(1.0, db=db, subject=subject, session="E01", task="6MWT", trial=trial)


def _write_cfgs(root, subjects=("PLT003", "PLT005")):
    cfg_dir = root / "configs"
    cfg_dir.mkdir(exist_ok=True)
    for subject in subjects:
        (cfg_dir / f"config_{subject}_E01.json").write_text(json.dumps({"gain": 2}))


def _cfg(root):
    return PathInput("configs/config_{subject}_{session}.json", root_folder=str(root), name="runConfig")


def _outcomes(db) -> dict:
    rows = db._duck.fetchall("SELECT outcome, count(*) FROM _run_outcome GROUP BY outcome")
    return dict(rows)


def _run(db, root, **kw):
    return for_each(
        scale,
        inputs={"emg": RaggedEMG, "config": _cfg(root)},
        outputs=[FilteredRaggedEMG],
        db=db,
        subject=[],
        session=[],
        task=[],
        trial=[],
        **kw,
    )


def test_runs_only_the_existing_trials(db, tmp_path, caplog):
    _save_emg(db)
    _write_cfgs(tmp_path)
    with caplog.at_level(logging.INFO, logger="scidb"):
        result = _run(db, tmp_path)

    assert len(result) == 14
    pairs = set(zip(result["subject"], result["trial"]))
    assert ("PLT005", "4") not in pairs
    assert "no_data" not in _outcomes(db), _outcomes(db)
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "filtered 8 non-existent schema combinations (from 22 to 14)" in text


def test_a_missing_config_still_fails_at_real_trials(db, tmp_path):
    """The filter removes trials that never existed, never a real failure."""
    _save_emg(db)
    _write_cfgs(tmp_path, subjects=("PLT003",))
    _run(db, tmp_path)

    outcomes = _outcomes(db)
    assert outcomes.get("failed") == 3, outcomes
    assert "no_data" not in outcomes, outcomes


def test_a_pathinput_only_loader_is_not_filtered(db, tmp_path, caplog):
    """Only PathInputs and constants: a loader creates locations the database
    does not have yet, so the existing-combinations filter must not apply."""
    _save_emg(db)  # gives the database subject/session values
    _write_cfgs(tmp_path)
    with caplog.at_level(logging.DEBUG, logger="scidb"):
        for_each(
            load_cfg,
            inputs={"config": _cfg(tmp_path)},
            outputs=[LoadedCfg],
            db=db,
            subject=[],
            session=[],
        )
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "[locations] no existing-combinations filter" in text
    assert "only PathInputs and constants" in text or "PathInput discovery drives iteration" in text
