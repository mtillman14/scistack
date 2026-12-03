"""A Merge constituent as data (scidb.model.merge): spec <-> key round trip
for every shape a spec can describe; None for the ones it cannot.
.claude/plan-merge-constituent-wrappers.md stage 1."""

import pytest

from scidb import AcrossVariants, BaseVariable, ColumnSelection, Fixed, Merge
from scidb.model.merge import (
    constituent_from_spec,
    constituent_key,
    constituent_spec_from_key,
    name_stub,
)
from scidb.model.variant import Variant


class SpGait(BaseVariable):
    pass


class SpForce(BaseVariable):
    pass


SHAPES = {
    "bare": lambda: SpGait,
    "one column": lambda: SpGait["stride"],
    "two columns": lambda: SpGait[["a", "b"]],
    "excl only": lambda: ColumnSelection(SpGait, None, excl_columns=["c"]),
    "columns and excl": lambda: ColumnSelection(SpGait, ["a", "c"], excl_columns=["c"]),
    "Fixed": lambda: Fixed(SpGait, session="BL"),
    "Fixed two keys": lambda: Fixed(SpGait, session="BL", trial=2),
    "Fixed empty": lambda: Fixed(SpGait),
    "Fixed(selection)": lambda: Fixed(SpGait["stride"], session="BL"),
    "Variant": lambda: Variant(SpGait, method="a"),
    "Variant dotted": lambda: Variant(SpGait, **{"bandpass.low_hz": 20}),
    "Variant(selection)": lambda: Variant(SpGait["x"], method="a"),
    "Fixed(Variant)": lambda: Fixed(Variant(SpGait, method="a"), trial="1"),
    "Variant(Fixed)": lambda: Variant(Fixed(SpGait, trial="1"), method="a"),
    "AcrossVariants": lambda: AcrossVariants(SpGait),
    "AcrossVariants(Variant)": lambda: AcrossVariants(Variant(SpGait, m=1)),
    "AcrossVariants(Fixed) comma in value": lambda: AcrossVariants(Fixed(SpGait, s="x, y)")),
}


def _key(obj):
    return obj.to_key() if hasattr(obj, "to_key") else obj.__name__


@pytest.mark.parametrize("label", list(SHAPES))
def test_round_trip(label):
    key = _key(SHAPES[label]())
    spec = constituent_spec_from_key(key)
    assert spec is not None, key
    assert spec["type"] == "SpGait"
    assert constituent_key(spec) == key


@pytest.mark.parametrize(
    "key", ["SpGait[['a'], iterate=True]", "DataFrame['x']", "<lambda>", "Fixed(SpGait, 1)"]
)
def test_unrepresentable_shapes_are_none(key):
    assert constituent_spec_from_key(key) is None


def test_a_merge_key_rebuilt_from_specs_is_the_code_key():
    code = Merge(Fixed(SpGait["stride"], session="BL"), Variant(SpForce, m="a"),
                 name="gf", how="left")
    from scidb.provenance.graph import parse_merge_spec

    parsed = parse_merge_spec(code.to_key())
    objs = [constituent_from_spec(s, name_stub) for s in parsed["constituents"]]
    assert Merge(*objs, name="gf", how="left").to_key() == code.to_key()


def test_across_variants_around_a_selection_is_refused():
    with pytest.raises(TypeError, match="ColumnSelection"):
        constituent_from_spec(
            {"type": "SpGait", "columns": ["a"], "wrappers": [{"kind": "across_variants"}]},
            name_stub,
        )
