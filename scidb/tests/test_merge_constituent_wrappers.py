"""Merge constituent wrappers through scidb (.claude/plan-merge-constituent-wrappers.md
stage 0): excl_columns honoured on every path, Fixed(Variant(...)) keys are
stable, and AcrossVariants pools inside a Merge.
"""

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import (
    AcrossVariants,
    BaseVariable,
    ColumnSelection,
    Fixed,
    Merge,
    configure_database,
    for_each,
)
from scidb.model.variant import Variant

SCHEMA = ["subject", "trial"]


class WrGait(BaseVariable):
    pass


class WrForce(BaseVariable):
    pass


class WrOut(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "merge_wrappers.duckdb", SCHEMA)
    for s in ("S01", "S02"):
        for t in ("1", "2"):
            WrGait.save(
                pd.DataFrame({"stride": [float(t)], "cadence": [5.0]}), subject=s, trial=t
            )
            WrForce.save(
                pd.DataFrame({"force": [10.0 * float(t)], "cadence": [7.0]}),
                subject=s,
                trial=t,
            )
    yield db
    _scifor.set_schema([])
    db.close()


def _force_minus_cadence():
    return ColumnSelection(WrForce, None, excl_columns=["cadence"])


def test_excl_reaches_the_function(db):
    """Before 2026-12-03 for_each ignored excl inside a Merge, so 'cadence'
    came from both constituents and the join raised a clash."""
    got: list = []

    def fn(merged):
        got.append(merged.copy())
        return 1.0

    for_each(
        fn,
        {"merged": Merge(WrGait, _force_minus_cadence(), name="gf")},
        [WrOut],
        subject=["S01", "S02"],
        as_table=["merged"],
    )
    assert len(got) == 2, f"expected one call per subject, got {len(got)}"
    for df in got:
        assert sorted(df.columns) == ["cadence", "force", "stride", "subject", "trial"] or (
            sorted(df.columns) == ["cadence", "force", "stride", "trial"]
        ), list(df.columns)
        assert (df["cadence"] == 5.0).all(), "cadence must come from WrGait only"


def test_export_applies_excl_like_for_each(db, tmp_path):
    out = tmp_path / "gf.csv"
    Merge(WrGait, _force_minus_cadence(), name="gf").to_csv(str(out))
    df = pd.read_csv(out)
    assert sorted(df.columns) == ["cadence", "force", "stride", "subject", "trial"]
    assert (df["cadence"] == 5.0).all()


def test_per_combo_loader_applies_excl():
    """The PerComboLoaderMerge path (a constituent loaded by its own .load())."""
    from scidb.run.foreach_common import _resolve_per_combo_merge
    from scidb.run.per_combo import PerComboLoaderMerge

    class _Loaded:
        def __init__(self, data):
            self.data = data

    class MockA:
        @classmethod
        def load(cls, **kw):
            return _Loaded(pd.DataFrame({"x": [1.0], "shared": [2.0]}))

    class MockB:
        @classmethod
        def load(cls, **kw):
            return _Loaded(pd.DataFrame({"y": [3.0], "shared": [4.0]}))

    merge = Merge(MockA, ColumnSelection(MockB, None, excl_columns=["shared"]), name="ab")
    out = _resolve_per_combo_merge(PerComboLoaderMerge(merge), {"subject": "S01"}, SCHEMA)
    assert list(out.columns) == ["x", "shared", "y"]
    assert out["shared"].tolist() == [2.0]


def test_nested_fixed_variant_key_is_stable():
    """Fixed.to_key used repr() for an inner Variant: an object address, so
    the identity changed on every construction."""
    a = Fixed(Variant(WrGait, method="a"), trial="1").to_key()
    b = Fixed(Variant(WrGait, method="a"), trial="1").to_key()
    assert a == b == "Fixed(Variant(WrGait, method='a'), trial='1')"
    m1 = Merge(Fixed(Variant(WrGait, method="a"), trial="1"), WrForce, name="m").to_key()
    m2 = Merge(Fixed(Variant(WrGait, method="a"), trial="1"), WrForce, name="m").to_key()
    assert m1 == m2


# ---------------------------------------------------------------------------
# Variant groups inside a Merge (.claude/plan-merge-variant-groups.md):
# one group -> unchanged; several + AcrossVariants -> pooled with the
# branch_param column; several unwrapped -> that combination fails.
# ---------------------------------------------------------------------------


class AvRaw(BaseVariable):
    pass


class AvFiltered(BaseVariable):
    pass


class AvCovar(BaseVariable):
    pass


class AvOut(BaseVariable):
    pass


def bandpass(signal, low_hz):
    return signal * low_hz


@pytest.fixture
def variant_db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "merge_av.duckdb", SCHEMA)
    for s in ("S01", "S02"):
        AvCovar.save(pd.DataFrame({"age": [30.0 if s == "S01" else 40.0]}), subject=s)
        for t in ("1", "2"):
            AvRaw.save(np.float64(1.0), subject=s, trial=t)
    for low_hz in (20, 30):
        for_each(
            bandpass,
            {"signal": AvRaw, "low_hz": low_hz},
            [AvFiltered],
            subject=["S01", "S02"],
            trial=["1", "2"],
        )
    yield db
    _scifor.set_schema([])
    db.close()


def _run(merge, **levels):
    """(frames each call received, the run's result) for a Merge input."""
    got: list = []

    def fn(merged):
        got.append(merged.copy())
        return 1.0

    levels = levels or {"subject": ["S01", "S02"]}
    result = for_each(fn, {"merged": merge}, [AvOut], save=False, **levels)
    return got, result


def _failures(caplog) -> str:
    return "\n".join(r.getMessage() for r in caplog.records)


def test_unwrapped_variants_fail_each_combination(variant_db, caplog):
    got, _ = _run(Merge(AvFiltered, AvCovar, name="gf"))
    assert got == [], "an ambiguous constituent must not reach the function"
    text = _failures(caplog)
    assert "AvFiltered" in text and "2 variants" in text, text[-2000:]
    assert "bandpass.low_hz=20" in text and "bandpass.low_hz=30" in text
    assert "AcrossVariants" in text and "Variant(" in text and "Make current" in text


def test_full_iteration_fails_the_same_way(variant_db, caplog):
    got, _ = _run(Merge(AvFiltered, AvCovar, name="gf"),
                  subject=["S01", "S02"], trial=["1", "2"])
    assert got == []
    assert "2 variants" in _failures(caplog)


def test_fixed_constituent_fails_the_same_way(variant_db, caplog):
    """Fixed strips __branch_params on load; the check reads record ids."""
    got, _ = _run(Merge(Fixed(AvFiltered, trial="1"), AvCovar, name="gf"))
    assert got == []
    assert "2 variants" in _failures(caplog)


def test_across_variants_pools_with_the_branch_param_column(variant_db):
    got, _ = _run(Merge(AcrossVariants(AvFiltered), AvCovar, name="pooled"))
    assert len(got) == 2, f"pooled: one call per subject, got {len(got)}"
    for df in got:
        assert "bandpass.low_hz" in df.columns, list(df.columns)
        assert sorted(set(df["bandpass.low_hz"])) == [20, 30]
        assert len(df) == 4, "2 trials x 2 variants"
        for low_hz, value in zip(df["bandpass.low_hz"], df["AvFiltered"]):
            assert value == float(low_hz), "each row's column names its own variant"


def test_a_variant_pin_runs(variant_db):
    got, _ = _run(Merge(Variant(AvFiltered, low_hz=20), AvCovar, name="pinned"))
    assert len(got) == 2
    for df in got:
        assert len(df) == 2 and set(df["AvFiltered"]) == {20.0}


def test_a_make_current_pin_runs(variant_db):
    from scidb.store.variant_pins import pin_variant

    pin_variant(variant_db, AvFiltered, {"bandpass.low_hz": 30}, "the good one")
    got, _ = _run(Merge(AvFiltered, AvCovar, name="current"))
    assert len(got) == 2
    for df in got:
        assert len(df) == 2 and set(df["AvFiltered"]) == {30.0}
