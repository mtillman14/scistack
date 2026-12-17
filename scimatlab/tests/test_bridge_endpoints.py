"""Tests for endpoint (plot_/stat_) support on the MATLAB-driven bridge.

Runs entirely in Python without MATLAB: the "MATLAB loop" is simulated by
iterating prepare's full_combos and building the result DataFrames MATLAB's
+scifor/for_each.m would produce, then calling for_each_save.

Covers the D7 contracts that pytest can reach:
- _endpoint_policy parity between the Python path and the bridge
- normalize_stat_result byte-equality with the Python stat_ wrapper
- path_output / across_variants spec reconstruction
- resolved_path_outputs alignment with full_combos (variant placeholders)
- collision-guard propagation through prepare
- draft (save=False) through for_each_save
- a stale finalized argument is refused at the bridge
- __vsig_* combo-key sanitization at the MATLAB boundary
"""

import json as _json
import sys
from pathlib import Path

_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(_root / "src"))
sys.path.insert(0, str(_root / "canonical-hash" / "src"))
sys.path.insert(0, str(_root / "sciduckdb" / "src"))
sys.path.insert(0, str(_root / "scimatlab" / "src"))

import numpy as np
import pandas as pd
import pytest
from scidb.store.database import configure_database
from scidb.run.foreach import (
    _endpoint_policy,
    normalize_stat_payload,
)
from scidb.run.foreach import (
    for_each as scidb_for_each,
)
from scimatlab.bridge.wire import _reconstruct_input_for_keys
from scimatlab.bridge import (
    for_each_prepare,
    for_each_save,
    normalize_stat_result,
    register_matlab_variable,
)


@pytest.fixture
def db(tmp_path):
    import scifor as _scifor

    _scifor.set_schema([])
    db = configure_database(tmp_path / "endpoints.duckdb", ["subject", "session"])
    yield db
    _scifor.set_schema([])
    db.close()


def bandpass(signal, low_hz):
    return signal * low_hz


def _var_spec(type_name):
    return {"kind": "var_type", "type_name": type_name}


def _po_spec(template):
    return {"kind": "path_output", "template": template, "name": "out"}


# ---------------------------------------------------------------------------
# 1. _endpoint_policy parity (the single source of truth both paths call)
# ---------------------------------------------------------------------------


class TestEndpointPolicy:
    def test_kinds_and_path_param(self):
        from scifor import PathOutput

        inputs = {"df": object(), "filename": PathOutput("r_{subject}.pdf", name="out")}

        assert _endpoint_policy("stat_x", inputs, False, None) == ("stat", "filename", True)
        assert _endpoint_policy("stat_x", inputs, True, False) == ("stat", "filename", False)
        assert _endpoint_policy("plot_x", inputs, True, None) == ("plot", "filename", None)
        assert _endpoint_policy("process", inputs, False, None) == (None, None, None)

    def test_a_stat_function_gets_no_default_path(self):
        assert _endpoint_policy("stat_x", {"df": object()}, False, None)[1] is None

    def test_stale_finalized_argument_is_refused(self, db):
        with pytest.raises(TypeError, match="no longer takes finalized="):
            for_each_prepare(
                "stat_summary",
                "hash0",
                {},
                [],
                {"finalized": [True]},
                db=db,
            )


# ---------------------------------------------------------------------------
# 2. normalize_stat_result: byte-identity across languages
# ---------------------------------------------------------------------------


class TestNormalizeStatResult:
    def test_matches_python_wrapper_output(self):
        result = {
            "p_value": 0.04,
            "n": np.int64(10),
            "date": "2026-07-07 09:00:00",
            "nested": {"alpha": np.float64(0.05)},
        }
        py_payload = normalize_stat_payload(dict(result), "/tmp/r.pdf")
        # MATLAB path: jsonencode-style string with DIFFERENT key order and
        # already-native types — must canonicalize to the same bytes.
        matlab_json = _json.dumps(
            {
                "nested": {"alpha": 0.05},
                "n": 10,
                "date": "2026-07-07 09:00:00",
                "p_value": 0.04,
            }
        )
        bridge_payload = normalize_stat_result(matlab_json, "/tmp/r.pdf")
        assert bridge_payload == py_payload
        parsed = _json.loads(bridge_payload)
        assert "date" not in parsed
        assert parsed["report_path"] == "/tmp/r.pdf"

    def test_draft_has_no_report_path(self):
        payload = normalize_stat_result('{"p": 0.5}', "")
        assert _json.loads(payload) == {"p": 0.5}

    def test_invalid_json_raises(self):
        with pytest.raises(TypeError, match="not valid JSON"):
            normalize_stat_result("not json", "")


# ---------------------------------------------------------------------------
# 3. Spec reconstruction
# ---------------------------------------------------------------------------


class TestSpecReconstruction:
    def test_path_output_kind(self):
        from scifor import PathOutput

        po = _reconstruct_input_for_keys(_po_spec("plots/{subject}_{low_hz}.png"))
        assert isinstance(po, PathOutput)
        assert str(po.template) == "plots/{subject}_{low_hz}.png"

    def test_path_output_file_types(self):
        spec = {**_po_spec("plots/{subject}.png"), "formats": ["eps", "png"]}
        po = _reconstruct_input_for_keys(spec)
        assert po.formats == ("png", "eps")

    def test_across_variants_kind(self, db):
        from scidb.model.across_variants import AcrossVariants

        register_matlab_variable("Filtered_EP")
        av = _reconstruct_input_for_keys(
            {"kind": "across_variants", "inner": _var_spec("Filtered_EP")}
        )
        assert isinstance(av, AcrossVariants)


# ---------------------------------------------------------------------------
# 4. Prepare: resolved paths per variant group + guard + sanitization
# ---------------------------------------------------------------------------


class TestPrepareEndpoints:
    def _seed_two_groups(self, db):
        RawSignal = register_matlab_variable("RawSignal_EP")
        Filtered = register_matlab_variable("Filtered_EP")
        register_matlab_variable("StatOut_EP")  # output types must be
        register_matlab_variable("PlotOut_EP")  # registered for prepare
        for subj in ["S01"]:
            for sess in ["1", "2"]:
                db.save_variable(RawSignal, 1.0, subject=subj, session=sess)
        for low_hz in [20, 30]:
            scidb_for_each(
                bandpass,
                {"signal": RawSignal, "low_hz": low_hz},
                [Filtered],
                subject=["S01"],
                session=["1", "2"],
                db=db,
            )
        return RawSignal, Filtered

    def test_resolved_paths_aligned_and_distinct_per_group(self, db, tmp_path):
        self._seed_two_groups(db)
        prep = for_each_prepare(
            "stat_summary",
            "hash0",
            {
                "df": _var_spec("Filtered_EP"),
                "filename": _po_spec(str(tmp_path / "r_{low_hz}.pdf")),
            },
            ["StatOut_EP"],
            {"subject": ["S01"]},
            db=db,
        )
        combos = list(prep["full_combos"])
        paths = list(prep["resolved_path_outputs"]["filename"])
        assert len(paths) == len(combos) == 2
        assert sorted(p.rsplit("/", 1)[-1] for p in paths) == ["r_20.pdf", "r_30.pdf"]
        # Injected placeholder keys must NOT cross as combo keys. What does
        # cross is the combo's handle into `row_selection`, SANITIZED (MATLAB
        # fields can't start with _), and the selection itself names the
        # records each group reads — the per-input `x__vsig_*` discriminator
        # columns are gone (2026-09-20).
        selection = list(prep["row_selection"])
        assert len(selection) == len(combos)
        for i, combo in enumerate(combos):
            assert "low_hz" not in combo
            assert not any(str(k).startswith("x__vsig_") for k in combo)
            assert combo[prep["combo_key"]] == i
            assert selection[i]["df"], "each group's selection names its records"
        assert {tuple(s["df"]) for s in selection} and len(
            {tuple(s["df"]) for s in selection}
        ) == 2, "two variant groups, two different record sets"
        assert prep["record_id_column"] == "x__record_id"
        assert prep["endpoint_kind"] == "stat"
        assert prep["path_param"] == "filename"
        assert prep["as_table_effective"] is True
        # Free the cache.
        for_each_save(prep["handle"], [], save=False)

    def test_collision_guard_propagates_through_prepare(self, db, tmp_path):
        self._seed_two_groups(db)
        with pytest.raises(ValueError, match="low_hz"):
            for_each_prepare(
                "stat_summary",
                "hash0",
                {
                    "df": _var_spec("Filtered_EP"),
                    "filename": _po_spec(str(tmp_path / "r_{subject}.pdf")),
                },
                ["StatOut_EP"],
                {"subject": ["S01"]},
                db=db,
            )

    def _prepare_plot(self, db, inputs, iterables):
        register_matlab_variable("PlotOut_EP")
        prep = for_each_prepare("plot_sig", "hash0", inputs, ["PlotOut_EP"], iterables, db=db)
        for_each_save(prep["handle"], [], save=False)  # free the cache
        return prep

    def test_a_plot_with_no_path_gets_the_default_one(self, db):
        self._seed_two_groups(db)
        prep = self._prepare_plot(
            db, {"signal": _var_spec("RawSignal_EP")}, {"subject": ["S01"], "session": ["1", "2"]}
        )
        assert prep["path_param"] == "figure_path"
        assert prep["path_is_for_saving_only"] is True  # MATLAB leaves it out of the call
        paths = [str(p).replace("\\", "/") for p in prep["resolved_path_outputs"]["figure_path"]]
        assert [p.split("plots/", 1)[1] for p in paths] == [
            "sig/RawSignal_EP_S01_1.png", "sig/RawSignal_EP_S01_2.png"
        ]

    def test_the_other_file_types_are_matlabs_to_export(self, db):
        self._seed_two_groups(db)
        stated = {**_po_spec("{subject}.pdf"), "formats": ["png", "svg", "eps"]}
        prep = self._prepare_plot(
            db, {"signal": _var_spec("RawSignal_EP"), "figure_path": stated}, {"subject": ["S01"]}
        )
        assert [Path(str(p)).name for p in prep["resolved_path_outputs"]["figure_path"]] == ["S01.png"]
        assert prep["more_figure_formats"] == ["svg", "eps"]

    def test_auto_names_each_variant_group(self, db):
        self._seed_two_groups(db)
        prep = self._prepare_plot(db, {"signal": _var_spec("Filtered_EP")}, {"subject": ["S01"]})
        names = sorted(Path(str(p)).name for p in prep["resolved_path_outputs"]["figure_path"])
        assert len(set(names)) == 2, names
        assert all(n.startswith("Filtered_EP_S01_") for n in names), names

    def test_a_path_the_function_takes_is_passed_to_it(self, db, tmp_path):
        self._seed_two_groups(db)
        prep = self._prepare_plot(
            db,
            {"signal": _var_spec("RawSignal_EP"), "filename": _po_spec(str(tmp_path / "{subject}_{session}.png"))},
            {"subject": ["S01"], "session": ["1"]},
        )
        assert prep["path_param"] == "filename"
        assert prep["path_is_for_saving_only"] is False
        assert list(prep["resolved_path_outputs"]) == ["filename"]


# ---------------------------------------------------------------------------
# 5. Draft suppression through the save phase (simulated MATLAB loop)
# ---------------------------------------------------------------------------


class TestDraftThroughBridge:
    def _run_stat_cycle(self, db, save):
        RawSignal = register_matlab_variable("RawSignal_EP2")
        StatOut = register_matlab_variable("StatOut_EP2")
        db.save_variable(RawSignal, 1.0, subject="S01", session="1")
        db.save_variable(RawSignal, 2.0, subject="S01", session="2")

        prep = for_each_prepare(
            "stat_summary",
            "hash0",
            {"df": _var_spec("RawSignal_EP2")},
            ["StatOut_EP2"],
            {"subject": ["S01"]},
            db=db,
            save=save,
        )
        combos = list(prep["full_combos"])
        assert len(combos) == 1

        # Simulate the MATLAB loop + stat wrapper: normalize like
        # stat_endpoint_call does, then build the result table MATLAB
        # would hand back (metadata cols incl. sanitized vsig + output col).
        payload = normalize_stat_result('{"n": 2}', "")
        row = dict(combos[0].items())
        row["StatOut_EP2"] = payload
        result_df = pd.DataFrame([row])
        result = for_each_save(prep["handle"], [result_df], save=save)
        return db, StatOut, result

    def test_draft_suppresses_save(self, db):
        db, StatOut, result = self._run_stat_cycle(db, save=False)
        assert result is not None and len(result) == 1
        assert db.list_versions(StatOut) == []

    def test_save_records(self, db):
        db, StatOut, result = self._run_stat_cycle(db, save=True)
        assert len(db.list_versions(StatOut)) == 1
        rec = next(db.load(StatOut, {"subject": "S01"}, version_id="latest"))
        assert _json.loads(rec.data) == {"n": 2}


# ---------------------------------------------------------------------------
# Figure hooks do not reach MATLAB figures: said, not silent
# ---------------------------------------------------------------------------


def test_a_matlab_plot_step_says_the_figure_hooks_skip_it(db, tmp_path, monkeypatch):
    """A project-wide branding hook finishes matplotlib figures only; a MATLAB
    ``plot_`` figure is saved in MATLAB. Preparing its run logs that once,
    naming the function and the hooks (scidb.figure_hooks.note_skipped_language)."""
    from scifor.project import config_file
    from scifor.project.root import set_project_root
    from scistacklog import Log

    from scidb import figure_hooks

    (tmp_path / "scistack.toml").write_text(
        '[[figure_hooks]]\nfunction = "apply_branding"\n', encoding="utf-8"
    )
    set_project_root(tmp_path)
    config_file._forget_cached_reads()
    figure_hooks._SKIP_NOTED.discard("plot_sig_hooked")
    warned: list[str] = []
    real_warn = Log.warn
    monkeypatch.setattr(
        Log, "warn",
        lambda msg, *args, **kw: (warned.append(msg % args if args else msg), real_warn(msg, *args, **kw))[1],
    )
    register_matlab_variable("RawSignal_HK")
    register_matlab_variable("PlotOut_HK")
    try:
        for _ in range(2):  # a second run does not repeat the note
            prep = for_each_prepare(
                "plot_sig_hooked",
                "hash0",
                {
                    "signal": _var_spec("RawSignal_HK"),
                    "filename": _po_spec(str(tmp_path / "{subject}.png")),
                },
                ["PlotOut_HK"],
                {"subject": ["S01"], "session": ["1"]},
                db=db,
            )
            for_each_save(prep["handle"], [], save=False)
    finally:
        set_project_root(None)
        config_file._forget_cached_reads()
    notes = [w for w in warned if "figure hooks" in w]
    assert len(notes) == 1, warned
    assert "plot_sig_hooked" in notes[0] and "MATLAB" in notes[0] and "apply_branding" in notes[0]


def test_no_note_without_figure_hooks(db, tmp_path):
    from scifor.project import config_file
    from scifor.project.root import set_project_root

    from scidb import figure_hooks

    (tmp_path / "scistack.toml").write_text("modules = []\n", encoding="utf-8")
    set_project_root(tmp_path)
    config_file._forget_cached_reads()
    try:
        assert figure_hooks.note_skipped_language("plot_unhooked", "MATLAB") is False
    finally:
        set_project_root(None)
        config_file._forget_cached_reads()
