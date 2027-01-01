"""A derived-key filter (``scidb.Keep``) applied to a run's loaded inputs.

    structVector: keep joint_laterality = Ipsi        (joint_side == side)

    record            LHIP      RHIP
    cycle 1, side L   [101]     NaN x 101
    cycle 2, side R   NaN x 101 [101]

* A field whose key value is another one, or which has none, is blanked:
  ``NaN`` at the same size, ``None`` where that cannot be (text). Names stay,
  so records still stack.
* A record with no field left is dropped from the frame; a call left with no
  record does not run (:data:`NOTHING_KEPT`).

Applied ONCE per run, to the whole loaded frame, after the bindings are built
(``foreach_prepare``): the records a call read are its lineage whatever the
filter kept, so the skip check and the status need no filter of their own (the
filter is on the edge: ``intent.selector_json``). A MATLAB run gets the frames
from prepare, so this is its implementation too.

A key is evaluated on the distinct (key values of a location) x (key values of
a column name), never on the data, so its cost does not grow with the vectors.
What level a definition gives a row is ``scifor.derived``'s.

Log lines start with ``[derived_keys]``.
"""

from __future__ import annotations

import time
from typing import Any

import numpy as np
import pandas as pd
from scifor import ColumnSelection, Fixed
from scifor.derived import compared_levels, mapped_levels, where_key

from scidb.model.input_spec import find_wrapper, type_name
from scidb.model.keep import Keep
from scidb.model.log import Log
from scidb.run.bindings import RECORD_ID_COLUMN
from scidb.store.derived_keys import DerivedKeyRefused, definition_text
from scidb.store.unrecorded import is_unrecorded

#: Why a call with no record left does not run.
NOTHING_KEPT = "No record here has the derived-key value this input keeps."


def _listed(names) -> str:
    names = [str(n) for n in names]
    return ", ".join(names[:8]) + (f" and {len(names) - 8} more" if len(names) > 8 else "")


def _refused(message: str) -> DerivedKeyRefused:
    Log.warn(f"[derived_keys] refused: {message}")
    return DerivedKeyRefused(message)


# --- the loaded frame inside its wrappers ------------------------------------


def _holder(loaded: Any) -> "tuple[Any, Any]":
    """``(wrapper or None, frame)`` of a loaded input."""
    owner = None
    while isinstance(loaded, (Fixed, ColumnSelection)):
        owner, loaded = loaded, loaded.data
    return owner, loaded


def _selection(loaded: Any) -> "ColumnSelection | None":
    while isinstance(loaded, Fixed):
        loaded = loaded.data
    return loaded if isinstance(loaded, ColumnSelection) else None


def _holds_dicts(frame: pd.DataFrame, columns: list) -> bool:
    """A record kept whole: one column whose cells are dicts (a nested struct)."""
    return len(columns) == 1 and len(frame) > 0 and all(isinstance(v, dict) for v in frame[columns[0]])


def fields_of(inputs: dict, loaded_inputs: dict, schema_keys) -> "dict[str, list[str]]":
    """``{param: [data column, ...]}`` of the inputs a ``Keep`` filters: every
    column a filter may blank. A column selection's columns only."""
    out = {}
    for param, spec in inputs.items():
        if find_wrapper(spec, Keep) is None:
            continue
        loaded = loaded_inputs.get(param)
        _owner, frame = _holder(loaded)
        if not isinstance(frame, pd.DataFrame) or type_name(spec) is None:
            raise _refused(
                f"input '{param}': Keep filters a variable's saved data, and this input "
                f"({type(loaded).__name__}) is not loaded as a table."
            )
        keys = set(schema_keys)
        columns = [c for c in frame.columns if c not in keys and not str(c).startswith("__")]
        chosen = _selection(loaded)
        if chosen is not None:
            wanted = list(chosen.columns or []) or columns
            left_out = set(chosen.excl_columns or [])
            columns = [c for c in columns if c in wanted and c not in left_out]
        out[param] = columns
    return out


# --- what each key says ------------------------------------------------------


def _flat(definitions: dict) -> dict:
    """``{key: definition}`` of the filter's keys and every key they read."""
    out: dict = {}
    for key, definition in definitions.items():
        out[key] = definition
        out.update(_flat(definition.get("reads") or {}))
    return out


def _reads(definition: dict) -> list[str]:
    if definition.get("where"):
        where = definition["where"]
        return [where["left"], *([] if where["literal"] else [where["right"]])]
    return [definition["source"]] if definition.get("source") is not None else []


def _is_column_key(definition: dict) -> bool:
    return not definition.get("where") and not definition.get("variable") and definition.get("source") is None


def _leaves(keys, known: dict) -> list[str]:
    """The keys the filter comes down to: column-name keys, categorical
    variables, and names that are no derived key (schema keys)."""
    out: dict[str, None] = {}

    def walk(key: str, path: tuple) -> None:
        if key in path:
            raise _refused(f"the derived key {key} is defined by itself ({' -> '.join([*path, key])}).")
        reads = _reads(known[key]) if key in known else []
        if not reads:
            out[key] = None
        for read in reads:
            walk(read, (*path, key))

    for key in keys:
        walk(key, ())
    return list(out)


def _text(value: Any) -> "str | None":
    if isinstance(value, (np.ndarray, list, tuple)):
        flat = np.asarray(value, dtype=object).ravel()
        value = flat[0] if flat.size == 1 else (None if flat.size == 0 else value)
    return None if is_unrecorded(value) else str(value)


def _recorded_values(key: str, held: dict, frame: pd.DataFrame, param: str, db) -> pd.Series:
    """The categorical variable's value at each row of *frame*, by location."""
    from scidb.inspect.preview import _variable_class
    from scidb.model.variant import normalize_selection
    from scidb.run.foreach_load import _drop_unpopulated_schema_columns
    from scidb.run.foreach_stamping import _load_var_type_as_spread

    name, column = held["variable"], held.get("column")
    started = time.perf_counter()
    recorded = _load_var_type_as_spread(
        _variable_class(name), db, None,
        branch_params_filter=normalize_selection(held.get("variant")) or None, use_default=True,
    )
    if recorded.empty:
        raise _refused(f"input '{param}': {key} is the variable {name}, which has no data.")
    schema = list(db.dataset_schema_keys)
    recorded = _drop_unpopulated_schema_columns(recorded, set(schema), context=f"derived key {key}")
    on = [k for k in schema if k in recorded.columns]
    columns = [c for c in recorded.columns if c not in schema and not str(c).startswith("__")]
    if column is None:
        if len(columns) != 1:
            raise _refused(f"{key}: {name} has several columns ({_listed(columns)}); the key names none of them.")
        column = columns[0]
    if column not in columns:
        raise _refused(f"{key}: {name} has no column {column}. Columns: {_listed(columns)}.")
    extra = [k for k in on if k not in frame.columns or frame[k].isna().all()]
    if extra:
        raise _refused(
            f"input '{param}': {key} is recorded per {', '.join(on)}, and this input is not "
            f"saved per {', '.join(extra)}, so its records have no single {key}."
        )
    held_at: dict[tuple, set] = {}
    for where, value in zip(
        recorded[on].astype(str).itertuples(index=False, name=None), recorded[column].map(_text), strict=True
    ):
        if value is not None:
            held_at.setdefault(where, set()).add(value)
    at = list(frame[on].astype(str).itertuples(index=False, name=None))
    clash = next((w for w in at if len(held_at.get(w, ())) > 1), None)
    if clash is not None:
        place = ", ".join(f"{k}={v}" for k, v in zip(on, clash, strict=True)) or "the whole dataset"
        raise _refused(
            f"input '{param}': {key} has more than one value at {place} "
            f"({_listed(sorted(held_at[clash]))}). Choose the variant of {name} in the key's definition."
        )
    Log.info(
        f"[derived_keys] {key}: {name}{f'.{column}' if column else ''} read at {len(held_at)} "
        f"location(s) per {', '.join(on) or 'dataset'} in {time.perf_counter() - started:.3f}s"
    )
    values = pd.Series([next(iter(held_at.get(w, ())), None) for w in at], index=frame.index, dtype=object)
    values.attrs["all"] = sorted(set().union(*held_at.values())) if held_at else []
    return values


def _codes(table: pd.DataFrame) -> "tuple[np.ndarray, pd.DataFrame]":
    """Which distinct row each row of *table* is, and the distinct rows."""
    if not len(table.columns):
        return np.zeros(len(table), dtype=int), pd.DataFrame(index=range(1))
    codes = table.groupby(list(table.columns), dropna=False, sort=False).ngroup().to_numpy()
    _, first = np.unique(codes, return_index=True)
    return codes, table.iloc[first].reset_index(drop=True)


def _matches(keep: Keep, frame: pd.DataFrame, fields: list[str], param: str, db) -> np.ndarray:
    """``[row, field]``: whether every key has its wanted value there."""
    known = _flat(keep.definitions or {})
    by_field, by_row = pd.DataFrame(index=range(len(fields))), pd.DataFrame(index=frame.index)
    names = pd.Series(fields, dtype=object)
    unnamed: dict[str, list[str]] = {}
    for leaf in _leaves(keep.keys, known):
        definition = known.get(leaf)
        if definition is None:
            if leaf not in db.dataset_schema_keys:
                raise _refused(f"input '{param}': the filter reads {leaf}, which is no schema key and no derived key.")
            if leaf not in frame.columns or frame[leaf].isna().all():
                raise _refused(f"input '{param}': the filter reads {leaf}, and this input is not saved per {leaf}.")
            by_row[leaf] = frame[leaf].map(_text)
        elif _is_column_key(definition):
            levels = mapped_levels(names, definition["levels"])
            if levels.isna().all():
                raise _refused(
                    f"input '{param}': {leaf} is read from the column names {_listed(definition['levels'])}, "
                    f"and this input has none of them (it has {_listed(fields)})."
                )
            by_field[leaf] = levels.to_numpy()
            if levels.isna().any():
                unnamed[leaf] = list(names[levels.isna()])
        else:
            values = _recorded_values(leaf, definition["variable"], frame, param, db)
            if leaf in keep.keys and keep.keys[leaf] not in values.attrs["all"]:
                raise _refused(
                    f"input '{param}': {leaf} is never {keep.keys[leaf]!r}. "
                    f"Its values: {_listed(values.attrs['all'])}."
                )
            by_row[leaf] = values
            absent = int(values.isna().sum())
            if absent:
                Log.warn(
                    f"[derived_keys] input '{param}': {absent} of {len(frame)} row(s) have no "
                    f"recorded {leaf}, so the filter keeps nothing of them"
                )
    for leaf, columns in unnamed.items():
        Log.warn(
            f"[derived_keys] input '{param}': {leaf} does not name {_listed(columns)}, "
            f"so the filter blanks {'it' if len(columns) == 1 else 'them'}"
        )
    row_codes, rows = _codes(by_row)
    field_codes, columns = _codes(by_field)
    grid = rows.merge(columns, how="cross")

    def fill(key: str) -> None:
        if key in grid.columns:
            return
        definition = known[key]
        for read in _reads(definition):
            fill(read)
        if definition.get("where"):
            grid[key] = compared_levels(grid, where_key(definition["where"], definition["levels"]))[0]
        else:
            source = grid[definition["source"]]
            grid[key] = mapped_levels(source, definition["levels"]).where(source.notna())

    match = np.ones(len(grid), dtype=bool)
    for key, value in keep.keys.items():
        fill(key)
        match &= (grid[key].astype(object) == value).to_numpy(dtype=bool)
    return match.reshape(len(rows), len(columns))[np.ix_(row_codes, field_codes)]


# --- blanking ----------------------------------------------------------------


def blank_like(value: Any) -> Any:
    """What a value the filter leaves out becomes: ``NaN`` at the same size
    for numbers and logicals (as floats, which can hold it), ``NaT`` for
    times, ``None`` for anything else."""
    if value is None:
        return None
    if isinstance(value, (np.ndarray, list, tuple)):
        array = np.asarray(value) if not isinstance(value, np.ndarray) else value
        if array.dtype.kind in "biuf":
            blank = np.full(array.shape, np.nan, dtype=array.dtype if array.dtype.kind == "f" else float)
        elif array.dtype.kind == "c":
            blank = np.full(array.shape, complex(np.nan, np.nan))
        elif array.dtype.kind in "mM":
            blank = np.full(array.shape, np.array("NaT", dtype=array.dtype))
        elif array.dtype == object and array.size and all(
            isinstance(v, (np.ndarray, list, tuple, int, float, np.number, np.bool_)) for v in array.ravel()
        ):
            # Vectors of vectors, as the database returns a matrix.
            blank = np.empty(array.shape, dtype=object)
            for at in np.ndindex(array.shape):
                blank[at] = blank_like(array[at])
        else:
            return None
        return blank.tolist() if isinstance(value, (list, tuple)) else blank
    if isinstance(value, (bool, int, float, np.number, np.bool_)):
        return float("nan")
    if isinstance(value, (pd.Timestamp, pd.Timedelta, np.datetime64, np.timedelta64)):
        return pd.NaT
    return None


def _blanked(column: pd.Series, keep: np.ndarray) -> pd.Series:
    """*column* with the cells where *keep* is False blanked."""
    if keep.all():
        return column
    if pd.api.types.is_bool_dtype(column.dtype) or pd.api.types.is_integer_dtype(column.dtype):
        column = column.astype(float)
    if pd.api.types.is_numeric_dtype(column.dtype) or pd.api.types.is_datetime64_any_dtype(column.dtype):
        return column.where(keep)
    out = pd.Series(index=column.index, dtype=object, name=column.name)
    for i, (value, kept) in enumerate(zip(column, keep, strict=True)):
        out.iat[i] = value if kept else blank_like(value)
    return out


def filter_frame(keep: Keep, frame: pd.DataFrame, columns: list[str], context: str, db, own=None):
    """``(kept frame, field names, [kept row, field] mask)``: *frame* with the
    fields *keep* leaves out blanked and the rows with nothing left dropped.
    A copy. What a run does, and what the data preview shows. ``own``:
    ``{record id: its own fields}`` (scidb.run.own_fields); a field a record
    does not have keeps no record."""
    whole = columns[0] if _holds_dicts(frame, columns) else None
    names = list(dict.fromkeys(k for cell in frame[whole] for k in cell)) if whole else [str(c) for c in columns]
    match = _matches(keep, frame, names, context, db)
    if own:
        match = match & np.array(
            [[n in own.get(str(r), ()) for n in names] for r in frame[RECORD_ID_COLUMN]], dtype=bool
        ).reshape(match.shape)
    left = match.any(axis=1)
    kept = frame[left].copy()
    match = match[left]
    if whole is not None:
        at = {name: i for i, name in enumerate(names)}
        cells = [
            {k: v if row[at[k]] else blank_like(v) for k, v in cell.items()}
            for cell, row in zip(kept[whole], match, strict=True)
        ]
        kept[whole] = pd.Series(cells, index=kept.index, dtype=object)
    else:
        for i, column in enumerate(columns):
            kept[column] = _blanked(kept[column], match[:, i])
    return kept, names, match


def apply_keeps(
    fn_name: str, inputs: dict, loaded_inputs: dict, fields: "dict[str, list[str]]", db,
    own_fields: "dict[str, dict] | None" = None,
) -> None:
    """Filter each input in *fields* (:func:`fields_of`) in *loaded_inputs*,
    in place. The frames themselves are replaced, not changed."""
    for param, columns in fields.items():
        keep = find_wrapper(inputs[param], Keep)
        owner, frame = _holder(loaded_inputs[param])
        if frame.empty:
            continue
        started = time.perf_counter()
        kept, names, match = filter_frame(
            keep, frame, columns, f"{fn_name}.{param}", db, (own_fields or {}).get(param)
        )
        if owner is None:
            loaded_inputs[param] = kept
        else:
            owner.data = kept
        _report(fn_name, param, keep, frame, kept, names, match, time.perf_counter() - started)


def _report(fn_name, param, keep: Keep, before, after, names, match, elapsed: float) -> None:
    def records(frame) -> int:
        return frame[RECORD_ID_COLUMN].nunique() if RECORD_ID_COLUMN in frame.columns else len(frame)

    formulas = "; ".join(definition_text(d) for d in (keep.definitions or {}).values())
    total, left = records(before), records(after)
    Log.info(
        f"[derived_keys] {fn_name}.{param}: keep {keep.text} ({formulas}): {total} record(s) x "
        f"{len(names)} field(s): {int(match.sum())} value(s) kept, {int((~match).sum())} blanked, "
        f"{total - left} record(s) left out, in {elapsed:.3f}s"
    )
    per_field = {name: int(n) for name, n in zip(names, match.sum(axis=0), strict=True)}
    Log.debug(f"[derived_keys] {fn_name}.{param}: rows kept per field: {per_field}")
    empty = [name for name, n in per_field.items() if n == 0]
    if not left:
        Log.warn(f"[derived_keys] {fn_name}.{param}: nothing has {keep.text}; no call will run")
    elif empty:
        Log.warn(f"[derived_keys] {fn_name}.{param}: {_listed(empty)} blank in every record: nothing there has {keep.text}")
