"""A PathInput loader's node state after its data was cleared or deleted.

Regression for loadXSENSOneFile, 2026-12-08: files are zero-padded
(``6mwt-001.xlsx``). An early run saved RawXSENS at trial "001" (key not yet
numeric); later runs, with ``trial`` declared numeric, save at "1". After a
clear and a full re-run the node stayed red: "14 expected invocation(s) not
present, e.g. at trial '001'".

Cause: the loader's expected set (``realized_inputless_invocations``) read every
location it had EVER written, data or not, while "present"
(``present_invocation_schema_pairs``) counts only records with data. The clear
keeps lineage, so the "001" outputs stayed expected but could never be present
again. Both now apply the one rule, ``deleted_records.has_data_sql``.
"""

from __future__ import annotations

import pytest
import scifor as _scifor
from scidb.provenance.state import check_node_state, clear_discovery_cache
from scidb.store.clear_data import clear_data

from scidb import BaseVariable, configure_database, for_each


class LoadedTrial(BaseVariable):
    pass


def load_trial(filepath):
    from pathlib import Path

    return float(Path(str(filepath)).read_text().strip())


@pytest.fixture
def padded_tree(tmp_path):
    d = tmp_path / "data" / "1"
    d.mkdir(parents=True)
    (d / "6MWT-001.mat").write_text("1.5")
    (d / "6MWT-002.mat").write_text("2.5")
    return tmp_path / "data"


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(
        tmp_path / "cleared_loader.duckdb",
        ["subject", "trial"],
        schema_key_types={"trial": "string"},
    )
    yield db
    _scifor.set_schema([])
    db.close()


def _run(padded_tree):
    clear_discovery_cache()
    pi = _scifor.PathInput(
        "{subject}/6MWT-{trial}.mat",
        root_folder=str(padded_tree),
        name="{subject}/6MWT-{trial}.mat",
    )
    for_each(load_trial, {"filepath": pi}, [LoadedTrial], subject=[], trial=[])


def _state(db):
    clear_discovery_cache()
    return check_node_state(load_trial, [LoadedTrial], db=db)


def _respell_trial_numeric(db, padded_tree):
    """Run once with trial as a string ("001"), then declare it numeric and run
    again ("1"): the loader has now written both spellings."""
    _run(padded_tree)
    db.set_schema_key_type("trial", "numeric", confirm_respelling=True)
    _run(padded_tree)


def test_green_after_clear_and_rerun_with_an_old_spelling(db, padded_tree):
    _respell_trial_numeric(db, padded_tree)
    clear_data(db, "debugging")
    _run(padded_tree)

    result = _state(db)
    missing = [c["schema_combo"] for c in result["combos"] if c["state"] == "missing"]
    assert missing == []
    assert result["counts"] == {"up_to_date": 2, "stale": 0, "missing": 0}
    assert result["state"] == "green"


def test_red_after_clear_before_rerun(db, padded_tree):
    _respell_trial_numeric(db, padded_tree)
    clear_data(db, "debugging")

    result = _state(db)
    assert result["state"] == "red"
    assert result["counts"]["up_to_date"] == 0
    # Discovery still names every file on disk as not loaded.
    assert sorted(
        c["schema_combo"]["trial"] for c in result["combos"] if c["state"] == "missing"
    ) == ["1", "2"]


def test_a_deleted_output_whose_file_exists_is_missing(db, padded_tree):
    from scidb.store.variant_delete import delete_variant

    db.set_schema_key_type("trial", "numeric", confirm_respelling=True)
    _run(padded_tree)
    assert _state(db)["state"] == "green"

    delete_variant(db, [{"location": {"subject": "1", "trial": "1"}}], "bad file")

    result = _state(db)
    assert result["state"] == "red"
    assert [
        c["schema_combo"]["trial"] for c in result["combos"] if c["state"] == "missing"
    ] == ["1"]


def test_a_cleared_variant_is_history_only_until_it_runs_again(db, padded_tree):
    """2026-12-17: after a clear the canvas still drew a chip per old run
    (pandas.read_excel, "sheet_name=ROM" twice). A variant's lineage survives a
    clear; ``live_record_count`` says none of it is in the live database."""
    db.set_schema_key_type("trial", "numeric", confirm_respelling=True)
    _run(padded_tree)
    [variant] = db.list_pipeline_variants()
    assert variant["live_record_count"] == variant["record_count"] == 2

    clear_data(db, "start over")
    assert db.list_pipeline_variants() == [], "the live database has no variants"
    assert db.get_aggregated_variants()["functions"] == {}
    [variant] = db.list_pipeline_variants(include_history=True)
    assert variant["record_count"] == 2, "history is kept"
    assert variant["live_record_count"] == 0
    [row] = db.get_aggregated_variants(include_history=True)["functions"][
        ("load_trial", variant["call_id"])
    ]["variants"]
    assert row["live_record_count"] == 0

    _run(padded_tree)
    [variant] = db.list_pipeline_variants()
    assert variant["live_record_count"] == 2


def test_a_variant_with_one_output_deleted_is_still_live(db, padded_tree):
    """A variant delete at one location leaves the variant live at the other."""
    from scidb.store.variant_delete import delete_variant

    db.set_schema_key_type("trial", "numeric", confirm_respelling=True)
    _run(padded_tree)
    delete_variant(db, [{"location": {"subject": "1", "trial": "1"}}], "bad file")
    [variant] = db.list_pipeline_variants()
    assert (variant["record_count"], variant["live_record_count"]) == (2, 1)

    delete_variant(db, [{"location": {"subject": "1", "trial": "2"}}], "bad file")
    assert db.list_pipeline_variants() == []
    [variant] = db.list_pipeline_variants(include_history=True)
    assert (variant["record_count"], variant["live_record_count"]) == (2, 0)


def test_counts_after_a_clear_are_live(db, padded_tree):
    """`scidb status` and the canvas aggregate count what the database holds
    now; everything ever recorded stays beside it (live-vs-history.md)."""
    from scidb.inspect import render

    db.set_schema_key_type("trial", "numeric", confirm_respelling=True)
    _run(padded_tree)
    assert db.get_aggregated_variants()["variables"]["LoadedTrial"]["record_count"] == 2
    assert db.inspect.overview().n_current_records == 2

    clear_data(db, "start over")
    overview = db.inspect.overview()
    assert (overview.n_current_records, overview.n_records) == (0, 2)
    assert "records           0 current, 2 recorded" in render.render_overview(overview)
    variables = db.get_aggregated_variants(include_history=True)["variables"]
    assert variables["LoadedTrial"]["record_count"] == 0


# ---------------------------------------------------------------------------
# One loader function, two call sites
# ---------------------------------------------------------------------------
# Regression, scistack-debug.log 2026-12-18: `pandas.read_excel` was a node per
# sheet of one workbook. After a clear, only the ROM node was re-run; it stayed
# red ("52 up to date, 6 missing") because the discovery gate summed the files
# of EVERY read_excel call site and charged them to each one. Its downstream
# nodes went red with it. The gate now asks about the call site it was given.


class SheetA(BaseVariable):
    pass


class SheetB(BaseVariable):
    pass


def load_sheet(filepath, sheet):
    from pathlib import Path

    return float(Path(str(filepath)).read_text().strip())


def _run_sheet(padded_tree, sheet, output):
    clear_discovery_cache()
    pi = _scifor.PathInput(
        "{subject}/6MWT-{trial}.mat",
        root_folder=str(padded_tree),
        name="{subject}/6MWT-{trial}.mat",
    )
    for_each(
        load_sheet, {"filepath": pi, "sheet": sheet}, [output], subject=[], trial=[]
    )


def _sheet_call_ids(db):
    """``{sheet: call_id}`` from history (the one backward mapping)."""
    from scidb.provenance import query as provenance_query

    out = {}
    for variant in provenance_query.pipeline_variants(db._duck, include_history=True):
        if variant["function_name"] == "load_sheet":
            out[variant["constants"]["sheet"]] = variant["call_id"]
    return out


def _sheet_state(db, call_id, output):
    clear_discovery_cache()
    return check_node_state(load_sheet, [output], db=db, call_id=call_id)


def test_a_call_site_is_not_charged_for_another_call_sites_unloaded_files(
    db, padded_tree
):
    _run_sheet(padded_tree, "A", SheetA)
    _run_sheet(padded_tree, "B", SheetB)
    call_ids = _sheet_call_ids(db)
    assert len(set(call_ids.values())) == 2

    clear_data(db, "debugging")
    _run_sheet(padded_tree, "A", SheetA)

    ran = _sheet_state(db, call_ids["A"], SheetA)
    assert ran["counts"] == {"up_to_date": 2, "stale": 0, "missing": 0}
    assert ran["state"] == "green"

    # The call site that was NOT re-run still owes its own two files.
    not_ran = _sheet_state(db, call_ids["B"], SheetB)
    assert not_ran["state"] == "red"
    assert not_ran["counts"] == {"up_to_date": 0, "stale": 0, "missing": 2}

    # Asked about the function as a whole (no call site), the shortfall is the
    # union, as before.
    clear_discovery_cache()
    whole = check_node_state(load_sheet, [SheetA, SheetB], db=db)
    assert whole["state"] == "red"
    assert whole["counts"]["missing"] == 2


def test_pathinput_configs_keeps_only_the_call_sites_own(db, padded_tree):
    from scidb.provenance.locations import pathinput_configs

    _run_sheet(padded_tree, "A", SheetA)
    _run_sheet(padded_tree, "B", SheetB)
    call_ids = _sheet_call_ids(db)

    assert len(pathinput_configs(db._duck, "load_sheet")) == 2
    (inputs, constants), = pathinput_configs(
        db._duck, "load_sheet", call_id=call_ids["B"]
    )
    assert constants == {"sheet": "B"}
    assert pathinput_configs(db._duck, "load_sheet", call_id="0" * 16) == []
