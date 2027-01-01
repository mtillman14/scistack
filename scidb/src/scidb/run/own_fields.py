"""Struct inputs whose records differ in their fields, inside a for_each run.

    RawEMG    PLT003: RVL, LVL, RHAM      PLT004: RGM, LGM, RHAM

The loaded frame has a column per field of ANY record, blank where a record has
no such field, plus the hidden ``__fields`` column (``sciduckdb.own_fields``).
What a function gets:

* the variable itself: each record's own fields only. The record is folded into
  one cell holding the whole struct, the way a nested struct already arrives,
  so both loops deliver it as they are.
* selected fields (``RawEMG["RVL"]``): a record without every one of them is
  left out. A call left with no record is "no data" (user decision 2026-12-31).
* ``as_table``: the frame, blanks included.

``for_columns`` needs nothing here: a column blank in every row of a call is
already "no data" (``scifor.missing.frame_has_no_data``).

The hidden column is taken off right after the load (:func:`take`), so nothing
between, glue included, sees it; rows are matched back by record id. Leaving
records out waits until the calls and their lineage are decided, as for
``scidb.Keep`` (:mod:`scidb.run.keep_input`).
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sciduckdb import OWN_FIELDS_COLUMN, only_own, take_own_fields

from scidb.model.log import Log
from scidb.run.bindings import RECORD_ID_COLUMN
from scidb.run.keep_input import _holder, _selection


def _selected(loaded: Any) -> "list[str]":
    """The fields a column selection NAMES; [] for none, for "all columns",
    and for ``for_columns``."""
    chosen = _selection(loaded)
    if chosen is None or chosen.iterate:
        return []
    left_out = set(chosen.excl_columns or [])
    return [c for c in chosen.columns or [] if c not in left_out]


def missing_text(type_name: str, fields: "list[str]") -> str:
    return f"{type_name} has no field {', '.join(fields)} here."


def take(loaded_inputs: dict) -> "dict[str, dict[str, tuple[str, ...]]]":
    """Remove the hidden column from every loaded frame, in place.
    ``{param: {record id: its own fields}}`` of the inputs that had it."""
    out = {}
    for param, loaded in loaded_inputs.items():
        _owner, frame = _holder(loaded)
        if not isinstance(frame, pd.DataFrame) or OWN_FIELDS_COLUMN not in frame.columns:
            continue
        rids = frame[RECORD_ID_COLUMN].astype(str).tolist()
        out[param] = dict(zip(rids, take_own_fields(frame), strict=True))
    return out


def drop_without_selected(loaded: Any, context: str) -> Any:
    """A Merge constituent, still holding its hidden column: the records
    without every selected field are left out."""
    wanted = _selected(loaded)
    owner, frame = _holder(loaded)
    if not wanted or owner is None or OWN_FIELDS_COLUMN not in frame.columns:
        return loaded
    has = np.array([set(wanted) <= set(f) for f in frame[OWN_FIELDS_COLUMN]], dtype=bool)
    if not has.all():
        owner.data = frame[has].reset_index(drop=True)
        Log.info(f"[own_fields] {context}: {int((~has).sum())} record(s) without {wanted} left out")
    return loaded


def apply(
    fn_name: str,
    loaded_inputs: dict,
    own: "dict[str, dict[str, tuple[str, ...]]]",
    mapping_inputs: "dict[str, list[str]]",
    as_table: "bool | list[str] | None",
    type_names: "dict[str, str]",
) -> "dict[str, str]":
    """Deliver each input in *own* by the rules above; *loaded_inputs* and
    *mapping_inputs* are changed in place. Returns ``{param: why}`` of the
    inputs a call may be left with no record of."""
    reasons: dict[str, str] = {}
    for param, fields_of in own.items():
        owner, frame = _holder(loaded_inputs[param])
        if frame.empty:
            continue
        known = tuple(dict.fromkeys(f for fs in fields_of.values() for f in fs))
        fields = [fields_of.get(str(r), known) for r in frame[RECORD_ID_COLUMN]]
        name = type_names.get(param) or param
        wanted = _selected(loaded_inputs[param])
        if wanted:
            has = np.array([set(wanted) <= set(f) for f in fields], dtype=bool)
            if has.all():
                continue
            frame = frame[has].copy()
            reasons[param] = missing_text(name, wanted)
            Log.info(
                f"[own_fields] {fn_name}.{param}: {int((~has).sum())} of {len(has)} row(s) are "
                f"records of {name} without every selected field {wanted}; they are left out"
            )
        elif param in mapping_inputs and not (as_table is True or param in (as_table or ())):
            columns = [c for c in mapping_inputs[param] if c in frame.columns]
            # A field glue added belongs to every record.
            added = tuple(c for c in columns if c not in known)
            cells = {c: frame[c].tolist() for c in columns}
            records = [
                only_own({c: cells[c][i] for c in columns}, (*f, *added))
                for i, f in enumerate(fields)
            ]
            frame = frame.drop(columns=columns)
            frame[name] = pd.Series(records, index=frame.index, dtype=object)
            mapping_inputs[param] = [name]
            Log.info(
                f"[own_fields] {fn_name}.{param}: records of {name} differ in their fields "
                f"({len(set(fields))} different set(s)); each arrives with its own fields only"
            )
        else:
            continue
        if owner is None:
            loaded_inputs[param] = frame
        else:
            owner.data = frame
    return reasons
