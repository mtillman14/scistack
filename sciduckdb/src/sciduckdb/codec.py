"""The codec: Python values to queryable DuckDB columns and back.

Pure functions, no connection. ``infer_data_columns`` picks a DuckDB type per
column and records restore metadata; ``value_to_storage_row`` /
``dataframe_to_storage_rows`` / ``bulk_df_to_storage_rows`` encode;
``storage_to_python*`` / ``restore_types`` decode. Datetimes
have their own owner (``sciduckdb.datetimes``).
"""

import datetime
import json
import logging
import time
from typing import Any

import numpy as np
import pandas as pd
from scicanonicalhash import datetime_key_text, is_missing_datetime

from .datetimes import (
    DATETIME_PTYPE,
    INSTANT_TYPE,
    column_unit,
    datetime_meta,
    datetime_series_to_storage,
    datetime_to_storage,
    is_datetime_meta,
    storage_column_names,
    storage_column_types,
    tz_column_name,
)
from .own_fields import has_own_fields

logger = logging.getLogger("sciduck")


def schema_str(value):
    """The ONE spelling a schema key value gets in the database (a VARCHAR).

    A whole-number float is spelled as an int: ``str(1.0)`` is ``"1.0"`` but
    ``str(1)`` is ``"1"``, MATLAB sends every number as a double, and queries
    would otherwise miss. A date or datetime is spelled by
    ``scicanonicalhash.datetime_key_text``, so every type holding one value
    gets one address and a loaded value re-saves at the same one.
    """
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = datetime_key_text(value)
    if text is not None:
        return text
    return _trimmed_key_value(str(value))


#: Key values already reported as trimmed (one WARN each, not one per query).
_TRIMMED_REPORTED: set = set()


def _trimmed_key_value(text: str) -> str:
    """*text* without surrounding whitespace: ``" Hip"`` and ``"Hip"`` are
    one key value (user, 2026-12-15). Here, inside :func:`schema_str`, so a
    save and a query spell it alike. A value that is ONLY whitespace is left
    as it is (trimming it would make it the empty value)."""
    trimmed = text.strip()
    if trimmed == text or not trimmed:
        return text
    if text not in _TRIMMED_REPORTED and len(_TRIMMED_REPORTED) < 200:
        _TRIMMED_REPORTED.add(text)
        logger.warning(
            "[whitespace] schema key value %r has surrounding whitespace: stored and "
            "queried as %r. A record saved before 2026-12-15 under the untrimmed "
            "spelling is not found by it; save it again.", text, trimmed,
        )
    return trimmed


def trimmed_names(names) -> "tuple[dict, list[tuple[str, str]]]":
    """Surrounding whitespace taken off column (or dict key) *names*: THE
    rule, read by every save (``scidb`` ``save_batch``) and by whoever warns
    about stored names (``differing_by_whitespace``).

    Returns ``(renames, kept)``: ``renames`` maps each name that changes to
    its trimmed spelling; ``kept`` lists ``(name, trimmed)`` for each name
    left AS IT IS because trimming it would collide with another column
    (``" ROM - Left"`` beside ``"ROM - Left"`` in one table: two columns
    cannot become one) or leave nothing. Non-string names are never touched.
    """
    names = list(names)
    taken = {n for n in names if not isinstance(n, str) or n.strip() == n}
    renames: dict = {}
    kept: list = []
    for name in names:
        if not isinstance(name, str):
            continue
        trimmed = name.strip()
        if trimmed == name:
            continue
        if not trimmed or trimmed in taken:
            kept.append((name, trimmed))
            continue
        taken.add(trimmed)
        renames[name] = trimmed
    return renames, kept


def differing_by_whitespace(names) -> "list[list[str]]":
    """Groups of *names* that are the same once surrounding whitespace is
    taken off (``[["ROM - Left", " ROM - Left"]]``): what a reader of stored
    names warns about. Empty when every name is distinct after trimming."""
    groups: dict = {}
    for name in names:
        if isinstance(name, str):
            groups.setdefault(name.strip(), []).append(name)
    return [found for found in groups.values() if len(set(found)) > 1]


# ---------------------------------------------------------------------------
# Type mapping helpers
# ---------------------------------------------------------------------------


def _numpy_dtype_to_duckdb(dtype: np.dtype) -> str:
    """Map a numpy scalar dtype to a DuckDB type string."""
    kind = dtype.kind
    size = dtype.itemsize
    if kind == "f":
        return "FLOAT" if size <= 4 else "DOUBLE"
    if kind in ("i", "u"):
        mapping = {1: "TINYINT", 2: "SMALLINT", 4: "INTEGER", 8: "BIGINT"}
        base = mapping.get(size, "BIGINT")
        if kind == "u":
            return "U" + base
        return base
    if kind == "b":
        return "BOOLEAN"
    if kind in ("U", "S", "O"):
        return "VARCHAR"
    if kind == "M":
        return "TIMESTAMP"
    if kind == "m":
        return "INTERVAL"
    return "VARCHAR"


def _infer_duckdb_type(value: Any) -> tuple[str, dict]:
    """
    Infer the DuckDB column type and a metadata dict for round-trip
    restoration from a single Python/numpy value.

    Returns (duckdb_type_str, metadata_dict).
    """
    meta: dict = {}

    # --- numpy arrays ---
    if isinstance(value, np.ndarray):
        base = _numpy_dtype_to_duckdb(value.dtype)
        meta["python_type"] = "ndarray"
        meta["numpy_dtype"] = str(value.dtype)
        meta["ndim"] = value.ndim
        meta["shape_hint"] = list(value.shape)
        if value.ndim == 1:
            return f"{base}[]", meta
        if value.ndim == 2:
            meta["shape_hint"] = [None, value.shape[1]]  # rows vary, cols fixed
            return f"{base}[][]", meta
        # 3-D+ : store as JSON
        meta["python_type"] = "ndarray_json"
        return "VARCHAR", meta

    # --- Python scalars ---
    if isinstance(value, bool):
        meta["python_type"] = "bool"
        return "BOOLEAN", meta
    if isinstance(value, int):
        meta["python_type"] = "int"
        return "BIGINT", meta
    if isinstance(value, float):
        meta["python_type"] = "float"
        return "DOUBLE", meta
    if isinstance(value, str):
        meta["python_type"] = "str"
        return "VARCHAR", meta

    # --- Python lists ---
    if isinstance(value, list):
        meta["python_type"] = "list"
        if len(value) > 0:
            inner = value[0]
            # Check for homogeneous list
            if isinstance(inner, list):
                if not all(isinstance(v, list) for v in value):
                    raise TypeError(
                        "Heterogeneous lists are not supported. "
                        "All elements must be the same type."
                    )
                meta["nested"] = True
                return "DOUBLE[][]", meta
            if isinstance(inner, np.ndarray):
                if not all(isinstance(v, np.ndarray) for v in value):
                    raise TypeError(
                        "Heterogeneous lists are not supported. "
                        "All elements must be the same type."
                    )
                meta["nested"] = True
                meta["contains_ndarray"] = True
                meta["ndarray_dtype"] = str(inner.dtype)
                return "DOUBLE[][]", meta
            if isinstance(inner, (int, float)):
                if not all(isinstance(v, (int, float)) for v in value):
                    raise TypeError(
                        "Heterogeneous lists are not supported. "
                        "All elements must be the same type."
                    )
                return "DOUBLE[]", meta
            if isinstance(inner, str):
                if not all(isinstance(v, str) for v in value):
                    raise TypeError(
                        "Heterogeneous lists are not supported. "
                        "All elements must be the same type."
                    )
                return "VARCHAR[]", meta
        return "VARCHAR[]", meta

    # --- dict → JSON ---
    if isinstance(value, dict):
        meta["python_type"] = "dict"
        # Track ndarray values for restoration
        ndarray_keys = {}
        for k, v in value.items():
            if isinstance(v, np.ndarray):
                ndarray_keys[k] = {
                    "dtype": str(v.dtype),
                    "shape": list(v.shape),
                }
        if ndarray_keys:
            meta["ndarray_keys"] = ndarray_keys
        return "JSON", meta

    # --- datetime (pd.NaT and np.datetime64 included) ---
    # TIMESTAMP_NS holding UTC, plus the <col>__tz companion added by
    # storage_column_types — owner sciduckdb.datetimes.
    if isinstance(value, (datetime.datetime, pd.Timestamp, np.datetime64)):
        return INSTANT_TYPE, datetime_meta()
    if isinstance(value, datetime.date):
        meta["python_type"] = "date"
        return "DATE", meta
    if isinstance(value, (datetime.timedelta, pd.Timedelta)):
        meta["python_type"] = "INTERVAL"
        return "INTERVAL", meta

    # --- pandas categorical (shouldn't normally arrive here, but handle) ---
    if isinstance(value, pd.Categorical):
        meta["python_type"] = "categorical"
        return "VARCHAR", meta

    # --- fallback: JSON-serialize ---
    meta["python_type"] = "json_fallback"
    return "VARCHAR", meta


def _convert_for_json(value: Any) -> Any:
    """Recursively convert ndarrays/DataFrames to lists for JSON serialization."""
    if isinstance(value, pd.DataFrame):
        return _convert_for_json(value.to_dict("list"))
    if isinstance(value, pd.Series):
        return value.tolist()
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, dict):
        return {k: _convert_for_json(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_convert_for_json(v) for v in value]
    return value


def _str_to_storage(value: Any) -> Any:
    """The stored form of one cell of a VARCHAR column — the one owner.

    Empty (None / NaN / pd.NA / NaT) -> NULL, so a blank never becomes the
    text 'nan'. A non-string (a number arriving in a text column, or a
    batch mixing numbers and strings) -> its text, integral floats without
    '.0' (``schema_str``: 123.0 -> "123", as a CSV wrote it).
    """
    if isinstance(value, np.generic):
        value = value.item()
    if _is_missing_cell(value):
        return None
    if isinstance(value, str):
        return value
    return schema_str(value)


def _python_to_storage(value: Any, meta: dict) -> Any:
    """Convert a Python value to its DuckDB-storable form."""
    ptype = meta.get("python_type", "")

    # infer_data_columns unwraps length-1 arrays to scalars when it picks the
    # column type, e.g. {"x": np.array([1.0])} -> DOUBLE column with
    # python_type="float". Mirror that unwrap here so the stored value is a
    # scalar matching the column; otherwise the row carries a DOUBLE[] into a
    # DOUBLE column and DuckDB rejects the cast (DOUBLE[] -> DOUBLE).
    if ptype in ("float", "int", "bool", "str"):
        if isinstance(value, np.ndarray) and value.size == 1:
            value = value.item()
        elif isinstance(value, np.generic):
            value = value.item()
        if ptype in ("int", "bool") and _is_missing_cell(value):
            return None  # NaN has no place in a BIGINT / BOOLEAN column

    if ptype == "str":
        return _str_to_storage(value)

    if ptype == "ndarray":
        return _vector_cell_to_storage(value, meta.get("ndim", 1))

    if ptype == "ndarray_json":
        return json.dumps(value.tolist())

    if ptype == "dict":
        return json.dumps(_convert_for_json(value))

    if ptype == "json_fallback":
        return json.dumps(_convert_for_json(value))

    if ptype == "list":
        # Convert ndarrays within list to nested lists
        if meta.get("contains_ndarray"):
            return [v.tolist() if isinstance(v, np.ndarray) else v for v in value]
        return value  # DuckDB handles native lists

    return value


def array_from_storage(value: Any, dtype: np.dtype) -> np.ndarray:
    """``np.asarray`` for a stored list value that may carry NULL elements.

    DuckDB hands a LIST holding NULL elements back as a ``numpy.ma.MaskedArray``.
    ``np.asarray`` on that DROPS the mask and exposes DuckDB's fill buffer, so a
    NaN saved from MATLAB came back as ``0`` (GAITRiteLoaded.L_StepLengths_GR,
    2026-09-15) — silently, through every load path, because they all funnel
    here. NULL in storage means NaN in Python: fill the masked slots with NaN,
    upcasting to float64 when the declared dtype (int/bool) cannot carry one.
    """
    if isinstance(value, np.ma.MaskedArray) and np.ma.is_masked(value):
        n_null = int(np.ma.count_masked(value))
        if dtype.kind != "f":
            logger.debug(
                "NULL list element(s) in a %s column: upcast to float64 so they "
                "can be restored as NaN",
                dtype,
            )
            dtype = np.dtype("float64")
        logger.debug("restored %d NULL list element(s) as NaN", n_null)
        return np.ma.filled(value.astype(dtype), np.nan)

    # Never cast NaN into an integer dtype: np.asarray([1., nan], dtype=int64)
    # yields INT_MIN silently. This fires when the DECLARED dtype cannot hold a
    # NaN the value actually has: a column that acquired a NULL after its dtype
    # was recorded, or an array this function already upcast.
    arr = np.asarray(value)
    if dtype.kind != "f" and arr.dtype.kind == "f" and arr.size and np.isnan(arr).any():
        logger.debug(
            "array holds NaN but is declared %s: keeping float64 rather than "
            "casting NaN to an integer",
            dtype,
        )
        return arr.astype(np.float64)
    return np.asarray(value, dtype=dtype)


def count_null_list_elements(values) -> int:
    """Number of NULL elements across stored list values (masked slots).

    ``values`` is any iterable of cells as DuckDB returned them — a pandas
    Series, a list, or a column of an object-dtype DataFrame. Nested lists
    (2-D ``ndarray`` columns arrive as an ndarray of per-row arrays) are
    counted one level down. Loaders use this to log how many NaN were
    restored, at the seam where the corruption used to happen.
    """
    n = 0
    for v in values:
        if isinstance(v, np.ma.MaskedArray):
            n += int(np.ma.count_masked(v))
        elif isinstance(v, np.ndarray) and v.dtype == object:
            n += sum(
                int(np.ma.count_masked(row))
                for row in v
                if isinstance(row, np.ma.MaskedArray)
            )
    return n


def count_nan_array_elements(values) -> int:
    """Number of NaN elements across in-memory array cells about to be saved.

    The save-side twin of :func:`count_null_list_elements`: DuckDB's pandas
    scanner stores these as NULL, and the loader restores them as NaN. Logged
    at save time so a NaN-vs-NULL question is answerable from scidb.model.log.
    """
    n = 0
    for v in values:
        if isinstance(v, np.ndarray) and v.dtype.kind == "f" and v.size:
            n += int(np.isnan(v).sum())
        elif isinstance(v, list) and v:
            try:
                arr = np.asarray(v, dtype=float)
            except (TypeError, ValueError):
                continue
            n += int(np.isnan(arr).sum())
    return n


def storage_to_python(value: Any, meta: dict) -> Any:
    """Restore a stored DuckDB value back to its original Python type."""
    if meta.get("empty"):
        # An undecided (all-empty) column: missing, as pandas reads a blank.
        return np.nan
    ptype = meta.get("python_type", "")

    if ptype == "ndarray":
        dtype = np.dtype(meta.get("numpy_dtype", "float64"))
        ndim = meta.get("ndim", 1)
        if _is_missing_cell(value):
            # NULL: the record held no value when the column took its type.
            return (
                np.empty((0, (meta.get("shape_hint") or [None, 0])[1] or 0), dtype=dtype)
                if ndim >= 2 else np.array([np.nan])
            )
        if ndim >= 2:
            if isinstance(value, (np.ndarray, list)) and len(value) == 0:
                # np.stack refuses an empty list of rows.
                hint = meta.get("shape_hint") or [None, 0]
                return np.empty((0, hint[1] or 0), dtype=dtype)
            # DuckDB returns an ndarray of ndarrays, or one 2-D masked array
            # when an element is NULL. The NaN restoration engages ONLY when a
            # mask is actually present: matrix shape through this branch is
            # load-bearing (TestEndToEnd.test_matrix_through_pipeline,
            # TestFromPython.test_numpy_2d_orientation_is_not_transposed), so
            # NaN-free data must take the exact path it always took.
            if isinstance(value, np.ma.MaskedArray):
                return array_from_storage(value, dtype)
            if any(
                isinstance(row, np.ma.MaskedArray) and np.ma.is_masked(row)
                for row in value
            ):
                return np.stack([array_from_storage(row, dtype) for row in value])
            return np.stack([np.asarray(row) for row in value]).astype(dtype)
        return array_from_storage(value, dtype)

    if ptype in ("ndarray_json", "json_fallback") and not isinstance(value, str):
        # Only text is still encoded. A NULL cell (this record holds no value)
        # is missing; anything else is already decoded.
        return None if _is_missing_cell(value) else value

    if ptype == "ndarray_json":
        dtype = np.dtype(meta.get("numpy_dtype", "float64"))
        return np.array(json.loads(value), dtype=dtype)

    if ptype == "dict":
        if isinstance(value, str):
            result = json.loads(value)
        else:
            result = value  # DuckDB JSON type may already return dict
        # Restore ndarray values if metadata exists
        ndarray_keys = meta.get("ndarray_keys", {})
        for k, arr_meta in ndarray_keys.items():
            if k in result:
                dtype = np.dtype(arr_meta.get("dtype", "float64"))
                result[k] = np.array(result[k], dtype=dtype)
        return result

    if ptype == "json_fallback":
        return json.loads(value)

    if ptype == "list":
        # DuckDB may return ndarray; convert back to list
        if meta.get("contains_ndarray"):
            # Restore as list of ndarrays
            dtype = np.dtype(meta.get("ndarray_dtype", "float64"))
            return [array_from_storage(v, dtype) for v in value]
        if isinstance(value, np.ndarray):
            if meta.get("nested"):
                return [v.tolist() if isinstance(v, np.ndarray) else v for v in value]
            return value.tolist()
        return value

    if ptype in SCALAR_PTYPES and _is_missing_cell(value):
        # A NULL scalar. fetchall hands it back as None; fetchdf as NaN (a
        # float or text column) or pd.NA (a boolean one). Converting those
        # made the text 'nan' of a blank text cell and raised on a blank
        # boolean one (2026-12-11), so a blank is returned as missing: None
        # where DuckDB said None, NaN otherwise, as pandas reads a blank.
        return None if value is None else np.nan

    if ptype == "int":
        return int(value)

    if ptype == "float":
        return float(value)

    if ptype == "bool":
        return bool(value)

    if ptype == "str":
        return str(value)

    if ptype == DATETIME_PTYPE:
        # The zone is folded in by merge_tz_columns (it needs the companion
        # column); here only a missing value is normalised: NULL is NaT.
        return pd.NaT if _is_missing_cell(value) else value

    return value


def storage_to_python_column(series: "pd.Series", meta: dict) -> "pd.Series":
    """Vectorized column-level dispatch of storage_to_python.

    Applied once per column in bulk loads instead of once per cell (N records ×
    M columns calls vs N×M calls for the per-element path).  Pass-through types
    (float, int, bool, str) are returned unchanged — DuckDB already emits the
    right pandas dtype for those.  Complex types use pd.Series.apply, which is
    still faster than an explicit Python for-loop.
    """
    if meta.get("empty"):
        # An undecided (all-empty) column: missing, as pandas reads a blank.
        return pd.Series(np.nan, index=series.index, dtype=float, name=series.name)
    ptype = meta.get("python_type", "")

    # Scalar types: DuckDB already returns the right pandas dtype — no-op.
    # Datetimes too: merge_tz_columns has already restored them.
    if ptype in ("float", "int", "bool", "str", "", DATETIME_PTYPE):
        return series

    # JSON blob types: decode string once per cell, but at column granularity.
    if ptype in ("dict", "json_fallback"):
        return series.apply(lambda v: json.loads(v) if isinstance(v, str) else v)

    # All remaining types (ndarray, ndarray_json, list, …): delegate per-element.
    # NULL list elements are restored as NaN inside storage_to_python; the
    # caller aggregates count_null_list_elements() into one INFO line per load.
    return series.apply(lambda v: storage_to_python(v, meta))


def storage_to_python_cells(values, meta: dict, *, column: str, where: str) -> list:
    """:func:`storage_to_python` over one column's cells. A cell that cannot
    be decoded is logged with its column and *where* (e.g. ``load(MyVar)``)
    before the error is raised: the error itself names neither."""
    result = []
    for i, value in enumerate(values):
        try:
            result.append(storage_to_python(value, meta))
        except Exception as exc:
            logger.error(
                "%s: cannot decode column %r, row %d (stored as %s, got a %s): %s: %s",
                where, column, i, meta.get("python_type"), type(value).__name__,
                type(exc).__name__, exc,
            )
            raise
    return result


def restore_types(
    df: pd.DataFrame, dtype_meta: dict, *, where: str = "restore_types"
) -> pd.DataFrame:
    """Restore the Python types of a non-DataFrame variable's data columns, in place.

    The result is fully decoded: never pass its cells to ``storage_to_python``
    again (a decoded JSON ``null`` is None, which ``json.loads`` rejects).

    ``df`` holds stored rows (one per record) as DuckDB returned them, after
    ``merge_tz_columns``. NULL list elements come back as NaN; their count is
    logged once per call.
    """
    columns_meta = dtype_meta.get("columns", {})
    null_counts: dict = {}
    for col_name, col_meta in columns_meta.items():
        if col_name in df.columns:
            n_null = count_null_list_elements(df[col_name])
            if n_null:
                null_counts[col_name] = n_null
            values = storage_to_python_cells(
                (df[col_name].iloc[i] for i in range(len(df))),
                col_meta, column=col_name, where=where,
            )
            if col_meta.get("python_type") in SCALAR_PTYPES | {"json_fallback"}:
                # An object column keeps the Python scalars storage_to_python
                # returned; a list assignment let pandas re-infer a numpy
                # dtype, and a saved True / 42 loaded as np.True_ / np.int64
                # (`x is True` False, json.dumps raising, a re-save hashing
                # differently: scicanonicalhash takes the ndarray branch for
                # numpy ints and bools). A JSON column likewise: next to a
                # number, its None would become NaN.
                df[col_name] = pd.Series(values, index=df.index, dtype=object)
            else:
                df[col_name] = values
    if null_counts:
        logger.debug(
            "restore_types: restored NULL list element(s) as NaN: %s", null_counts
        )
    if logger.isEnabledFor(logging.DEBUG):
        _log_scalar_kinds(df, columns_meta)
    return df


#: ``python_type`` of a column holding one plain scalar per record.
SCALAR_PTYPES = frozenset({"bool", "int", "float", "str"})


def _log_scalar_kinds(df: pd.DataFrame, columns_meta: dict) -> None:
    """How many restored scalar cells are Python scalars against numpy
    scalars (P4 stage 10: a saved ``True`` / ``42`` loaded back as
    ``np.True_`` / ``np.int64`` once pandas re-inferred the column's dtype)."""
    counts = {}
    for col_name, col_meta in columns_meta.items():
        if col_name not in df.columns or col_meta.get("python_type") not in SCALAR_PTYPES:
            continue
        numpy_n = sum(1 for v in df[col_name] if isinstance(v, np.generic))
        counts[col_name] = (len(df) - numpy_n, numpy_n)
    if counts:
        logger.debug(
            "restore_types: scalar cells (python, numpy) per column: %s", counts
        )


def _flatten_dict(d, _prefix=()):
    """Flatten a nested dict into {dot.separated.key: leaf_value} pairs.
    Returns (flat_dict, path_map) where path_map maps each dot-key
    to its tuple-of-keys path for faithful reconstruction."""
    flat = {}
    paths = {}
    for k, v in d.items():
        current = _prefix + (k,)
        if isinstance(v, dict):
            sub_flat, sub_paths = _flatten_dict(v, current)
            flat.update(sub_flat)
            paths.update(sub_paths)
        else:
            dot_key = ".".join(current)
            flat[dot_key] = v
            paths[dot_key] = list(current)
    return flat, paths


def unflatten_dict(flat, path_map):
    """Reconstruct a nested dict from flat dot-keys using stored path_map."""
    result = {}
    for dot_key, value in flat.items():
        path = path_map.get(dot_key, dot_key.split("."))
        current = result
        for key in path[:-1]:
            current = current.setdefault(key, {})
        current[path[-1]] = value
    return result


# ---------------------------------------------------------------------------
# Struct-valued table columns: one stored column per field
#
# A table column holding a struct (dict) per row is stored like a struct saved
# on its own: one column per leaf field, named ``<column>.<dot.path>``.
# ``dtype_meta["struct_columns"]`` maps each such column to
# ``{stored column: path}``; ``dtype_meta["df_columns"]`` keeps the table's
# own names. infer_data_columns decides, bulk_df_to_storage_rows expands the
# values, and a loader calls nest_struct_columns to rebuild the struct.
# ---------------------------------------------------------------------------


def _object_column(values: list) -> pd.Series:
    """An object Series holding ``values`` as they are (pandas would turn a
    list of equal-length arrays into a 2-D block)."""
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.Series(cells, dtype=object)


def _holds_struct(value: Any) -> bool:
    """True for a struct array: a list / tuple / object array with a dict in it."""
    if isinstance(value, np.ndarray):
        return value.dtype == object and any(isinstance(v, dict) for v in value.flat)
    if isinstance(value, (list, tuple)):
        return any(isinstance(v, dict) for v in value)
    return False


def _has_empty_struct(d: dict) -> bool:
    """True when ``d`` or a struct inside it has no fields (_flatten_dict
    would drop it without a trace)."""
    if not d:
        return True
    return any(isinstance(v, dict) and _has_empty_struct(v) for v in d.values())


def _struct_column_fields(
    cells: pd.Series, col_name: Any, taken: set
) -> "tuple[dict | None, str | None]":
    """Whether one table column is stored one column per struct field.

    Returns ``(fields, None)`` with ``fields = {stored column: path}`` when
    every non-empty cell is a struct with the same leaf fields;
    ``(None, reason)`` when the column holds structs that cannot be stored
    that way (it stays JSON); ``(None, None)`` when it holds no struct.
    ``taken`` is every other column name of the table.
    """
    if cells.dtype != object:
        return None, None
    present = [v for v in cells.tolist() if not _is_missing_cell(v)]
    structs = [v for v in present if isinstance(v, dict)]
    if not structs:
        return None, None
    if len(structs) < len(present):
        return None, (
            f"{len(present) - len(structs)} of {len(present)} value(s) are "
            f"not a struct"
        )
    if any(_has_empty_struct(v) for v in structs):
        return None, "a struct with no fields cannot be stored as columns"
    first_flat, first_paths = _flatten_dict(structs[0])
    for struct in structs:
        flat, paths = _flatten_dict(struct)
        if set(paths) != set(first_paths):
            differing = sorted(set(paths) ^ set(first_paths))
            return None, (
                f"the rows do not all have the same fields (differing: {differing[:5]})"
            )
        for dot_key, leaf in flat.items():
            if _holds_struct(leaf):
                return None, f"field {dot_key!r} is a struct array"
    fields = {f"{col_name}.{dot_key}": path for dot_key, path in first_paths.items()}
    clashes = sorted(name for name in fields if name in taken)
    if clashes:
        return None, f"the table already has column(s) named {clashes}"
    return fields, None


def _find_struct_columns(batch: pd.DataFrame, columns: list) -> dict:
    """``{column: {stored column: path}}`` for the struct-valued ``columns``
    of ``batch`` that are stored one column per field. A struct column that
    cannot be is named in one WARN: it is stored as JSON, which nothing
    downstream plots or queries (scistack-debug.log 2026-12-11)."""
    struct_columns: dict = {}
    for col_name in columns:
        taken = {str(c) for c in batch.columns if c != col_name}
        fields, reason = _struct_column_fields(batch[col_name], col_name, taken)
        if fields:
            struct_columns[col_name] = fields
            # INFO: the stored column names differ from the table's own,
            # and this is the line that says so (once per save).
            logger.info(
                "table column %r holds structs: stored as %d column(s), one "
                "per field: %s%s",
                col_name, len(fields), list(fields)[:8],
                " ..." if len(fields) > 8 else "",
            )
        elif reason:
            logger.warning(
                "table column %r holds structs but is stored as JSON, not one "
                "column per field — %s. A JSON column cannot be plotted or "
                "queried by field.", col_name, reason,
            )
    return struct_columns


def _struct_leaf(cell: Any, path: list) -> Any:
    """The value at ``path`` of one struct cell; None where the cell, or a
    struct on the way, is missing."""
    for key in path:
        if not isinstance(cell, dict) or key not in cell:
            return None
        cell = cell[key]
    return cell


def expand_struct_columns(df: pd.DataFrame, struct_columns: dict) -> pd.DataFrame:
    """``df`` with each struct column replaced, in place, by its field
    columns (``dtype_meta["struct_columns"]``). The same frame when it has
    none of them."""
    if not any(col in struct_columns for col in df.columns):
        return df
    columns: dict = {}
    for col in df.columns:
        if col not in struct_columns:
            columns[col] = df[col].reset_index(drop=True)
            continue
        cells = df[col].tolist()
        for stored_name, path in struct_columns[col].items():
            columns[stored_name] = _object_column(
                [_struct_leaf(cell, path) for cell in cells]
            )
    return pd.DataFrame(columns)


def nest_struct_columns(df: pd.DataFrame, struct_columns: dict) -> pd.DataFrame:
    """Rebuild each struct column of a loaded table from its field columns.

    The inverse of ``expand_struct_columns``; ``struct_columns`` is
    ``dtype_meta.get("struct_columns", {})``. The struct takes the place of
    its first field column. A row saved without a struct comes back as a
    struct of empty fields: NULL in every field column is all that is stored.
    """
    if not struct_columns:
        return df
    columns: dict = {}
    nested: set = set()
    for col in df.columns:
        owner = next(
            (name for name, fields in struct_columns.items() if col in fields), None
        )
        if owner is None:
            columns[col] = df[col].reset_index(drop=True)
            continue
        if owner in nested:
            continue
        nested.add(owner)
        fields = {k: v for k, v in struct_columns[owner].items() if k in df.columns}
        leaf_cells = {name: df[name].tolist() for name in fields}
        columns[owner] = _object_column(
            [
                unflatten_dict({name: leaf_cells[name][i] for name in fields}, fields)
                for i in range(len(df))
            ]
        )
    return pd.DataFrame(columns)


# ---------------------------------------------------------------------------
# Column inference & storage-row helpers (module-level, used by SciDuck and
# DatabaseManager)
# ---------------------------------------------------------------------------


def _is_missing_cell(value: Any) -> bool:
    """True for a scalar missing marker (None, NaN, pd.NA, NaT); never for
    an array/list cell, which is data even when it holds NaN."""
    if value is None:
        return True
    if isinstance(value, (np.ndarray, list, tuple, dict)):
        return False
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


# Column metadata of a DataFrame column that is empty (NULL / NaN / None /
# NaT) in every row of every record of a save: no type is decided yet. It is
# stored as an all-NULL VARCHAR placeholder and loads back as NaN; the first
# save that brings values decides the type (scidb's _reconcile_column_types
# converts the stored column then). The flag describes the data, never a
# promise: a later save re-derives it.
_EMPTY_COLUMN_META = {"python_type": "str", "empty": True}

# pd.api.types.infer_dtype verdicts (skipna=True) for the non-missing cells
# of an object column, mapped to the DuckDB type the batch decides.
_INFERRED_KIND_TYPES = {
    "string": ("VARCHAR", "str"),
    "boolean": ("BOOLEAN", "bool"),
    "integer": ("BIGINT", "int"),
    "floating": ("DOUBLE", "float"),
    "mixed-integer-float": ("DOUBLE", "float"),
    "decimal": ("DOUBLE", "float"),
}


def _is_number_cell(value: Any) -> bool:
    """One number: a Python or numpy numeric scalar, or a 0-d numeric array."""
    if isinstance(value, np.ndarray):
        return value.ndim == 0 and value.dtype.kind in "fiub"
    if isinstance(value, np.generic):
        return value.dtype.kind in "fiub"
    return isinstance(value, (bool, int, float))


def _numbers_among_vectors(present: list, col_name: Any) -> "tuple[str, dict] | None":
    """The type of a column whose non-empty cells are numbers AND 1-D numeric
    vectors: a vector column, each lone number stored as a vector of length 1
    (bulk_df_to_storage_rows). ``None`` for any other column, and when every
    vector has length 1.

    The first cell used to decide, so vectors after a leading number did not
    fit a DOUBLE column. Real case, scistack-debug.log 2026-12-11: gait
    cycles of one sample beside cycles of ~1600 in one struct field. The
    element type is the one that holds every cell (an integer vector beside
    2.5 is DOUBLE[]).
    """
    numbers = [v for v in present if _is_number_cell(v)]
    if not numbers or len(numbers) == len(present):
        return None
    vectors = []
    for value in present:
        if _is_number_cell(value):
            continue
        if not isinstance(value, (np.ndarray, list, tuple)):
            return None
        array = np.asarray(value)
        if array.ndim != 1 or array.dtype.kind not in "fiub":
            return None
        vectors.append(array)
    if all(v.size == 1 for v in vectors):
        # Length-1 arrays beside numbers are numbers too: typed from the
        # first cell as before, and either type stores them all.
        return None
    dtype = np.result_type(
        *{v.dtype for v in vectors}, *{np.asarray(v).dtype for v in numbers}
    )
    logger.info(
        "infer_data_columns: column %r holds %d number(s) among vectors "
        "(%d of %d cells) -> a vector column; each number is stored as a "
        "vector of length 1",
        col_name, len(numbers), len(numbers), len(present),
    )
    return _infer_duckdb_type(vectors[0].astype(dtype))


def _arrays_of_one_depth(arrays: list) -> "tuple[str, dict] | None":
    """The type of a column of vectors only, or of matrices only, when its
    first cell does not say it all: the element type holds every array ([3, 4]
    before [2.7] is DOUBLE[], or 2.7 would be stored as 3), and matrices of
    different widths share no column count (``shape_hint`` ``[None, None]``).
    ``None`` when the first cell's type is right for all."""
    filled = [a for a in arrays if a.size]
    if not filled:
        return None
    widths = {a.shape[1] for a in filled} if filled[0].ndim == 2 else set()
    if len({a.dtype for a in filled}) == 1 and len(widths) <= 1 and arrays[0].size:
        return None
    ddb_type, meta = _infer_duckdb_type(
        filled[0].astype(np.result_type(*{a.dtype for a in filled}))
    )
    if len(widths) > 1:
        meta["shape_hint"] = [None, None]
    return ddb_type, meta


def _vectors_among_matrices(present: list, col_name: Any) -> "tuple[str, dict] | None":
    """The type of a column whose non-empty cells are 2-D numeric matrices AND
    1-D numeric vectors: a matrix column, each vector stored as a matrix of
    one row (_vector_cell_to_storage). Arrays of one kind get an element type
    that holds every one of them (``_arrays_of_one_depth``). ``None`` for any
    other column.

    MATLAB hands every vector over as 1-D (to_python.m), so an N x 2 matrix
    with N = 1 arrives as a vector of length 2. Real case, scistack-debug.log
    2026-12-21: ``seconds.gaitPhases.leftStanceStartStop``, one trial with a
    single stance. A vector is a row only when its length is the column count
    every matrix shares; otherwise its orientation is unknown and the save is
    refused here, by name, instead of by a DuckDB cast error.
    """
    matrices, vectors = [], []
    for value in present:
        if not isinstance(value, (np.ndarray, list)):
            return None
        try:
            array = np.asarray(value)
        except ValueError:  # a ragged list
            return None
        if array.dtype.kind not in "fiub" or array.ndim not in (1, 2):
            return None
        (matrices if array.ndim == 2 else vectors).append(array)
    if not matrices or not vectors:
        return _arrays_of_one_depth(matrices or vectors)
    # An empty cell (MATLAB's [] is 0 x 0) fits either kind of column.
    matrices = [m for m in matrices if m.size]
    vectors = [v for v in vectors if v.size]
    if not matrices and not vectors:
        return None
    dtype = np.result_type(*{a.dtype for a in matrices + vectors})
    if not matrices:
        return _infer_duckdb_type(vectors[0].astype(dtype))
    matrix_type = _infer_duckdb_type(matrices[0].astype(dtype))
    if len({m.shape[1] for m in matrices}) > 1:
        matrix_type[1]["shape_hint"] = [None, None]
    if not vectors:
        return matrix_type
    widths = sorted({m.shape[1] for m in matrices})
    lengths = sorted({v.size for v in vectors})
    if lengths != widths:
        raise TypeError(
            f"column {col_name!r} holds {len(vectors)} vector(s) of length "
            f"{lengths} among {len(matrices)} matrices with {widths} column(s): "
            f"a vector can only be stored as a one-row matrix when its length "
            f"is the column count of every matrix"
        )
    logger.info(
        "infer_data_columns: column %r holds %d vector(s) among matrices "
        "(%d of %d cells, %d columns each) -> a matrix column; each "
        "vector is stored as a matrix of one row",
        col_name, len(vectors), len(vectors), len(present), widths[0],
    )
    return matrix_type


def _batch_column_type(cells: pd.Series, col_name: Any) -> tuple[str, dict]:
    """The DuckDB type of one DataFrame column, judged over the WHOLE batch.

    ``cells`` is the column across every record of one save (one run's
    output: every iteration, every schema level). History, scistack.log
    2026-10-22: ``pd.read_csv`` of a CERNER pull gave IP_SPINAL_STIMULATION
    (mostly blank, some 'Y') object dtype; typing from row 0 read NaN and
    made it DOUBLE, then 'Y' failed the insert. The re-run spread the CSV one
    record per subject and the first subject was blank, so the judgement
    must cross records, not just rows. The rule:

    - every cell empty -> undecided (``_EMPTY_COLUMN_META``, VARCHAR placeholder)
    - every non-empty cell numeric -> BIGINT (all integers) / DOUBLE
    - any non-empty cell a string -> VARCHAR (numbers in it stored as text)
    - numbers among 1-D numeric vectors -> a vector column
      (``_numbers_among_vectors``)
    - 1-D numeric vectors among matrices -> a matrix column
      (``_vectors_among_matrices``)
    - other array / list / dict / datetime cells -> the first non-empty
      cell's type, as before
    - a datetime64 column (naive or tz-aware), or an object column whose
      every cell is NaT -> datetime even when it holds no value: the dtype
      already says what it is, and a datetime column needs its __tz
      companion from the first save (sciduckdb.datetimes)
    """
    if pd.api.types.is_datetime64_any_dtype(cells.dtype):
        return INSTANT_TYPE, datetime_meta(column_unit(cells.dtype))
    if cells.dtype != object:
        present = cells[cells.notna()]
        if present.empty:
            return "VARCHAR", dict(_EMPTY_COLUMN_META)
        cell_val = present.iloc[0]
        if isinstance(cell_val, np.generic):
            cell_val = cell_val.item()
        return _infer_duckdb_type(cell_val)

    all_cells = cells.tolist()
    present = [v for v in all_cells if not _is_missing_cell(v)]
    if not present:
        if all_cells and all(is_missing_datetime(v) for v in all_cells):
            return INSTANT_TYPE, datetime_meta()
        return "VARCHAR", dict(_EMPTY_COLUMN_META)
    first = present[0]
    if isinstance(first, np.generic):
        first = first.item()
    if any(isinstance(v, (np.ndarray, list, tuple, dict)) for v in present):
        mixed = _numbers_among_vectors(present, col_name)
        if mixed is None:
            mixed = _vectors_among_matrices(present, col_name)
        if mixed is not None:
            return mixed
        # to_python.m sends array cells as Python lists (via .tolist()).
        # Normalise to ndarray so _infer_duckdb_type handles them correctly.
        if isinstance(first, list) and len(first) > 0:
            first = np.asarray(first)
        return _infer_duckdb_type(first)
    kind = pd.api.types.infer_dtype(present, skipna=True)
    if kind == "integer" and len(present) < len(cells):
        # Integers with blanks: a BIGINT column cannot hold NaN; pandas
        # makes the same call (int column + NaN -> float64).
        return "DOUBLE", {"python_type": "float"}
    if kind in _INFERRED_KIND_TYPES:
        ddb_type, ptype = _INFERRED_KIND_TYPES[kind]
        return ddb_type, {"python_type": ptype}
    if any(isinstance(v, str) for v in present):
        logger.info(
            "infer_data_columns: column %r holds strings mixed with other "
            "values (%s) -> VARCHAR, non-strings stored as text", col_name, kind,
        )
        return "VARCHAR", {"python_type": "str"}
    return _infer_duckdb_type(first)


def _unwrap_single(value: Any) -> Any:
    """A numpy scalar, or an array holding one value, as a Python scalar:
    MATLAB sends a scalar as a 1x1 array, and it is stored as a scalar."""
    if isinstance(value, np.ndarray) and value.size == 1:
        return value.item()
    if isinstance(value, np.generic) and value.dtype.kind in "fiub":
        return value.item()
    return value


def _is_numeric(value: Any) -> bool:
    """A number, or an array of numbers."""
    return _is_number_cell(value) or (
        isinstance(value, np.ndarray) and value.dtype.kind in "fiub" and value.ndim <= 2
    )


def join_record_columns(cells: list, col_name: Any, where: str = "") -> tuple[str, dict]:
    """The type of one struct field (or of a single value), judged over every
    record of a save: ``cells`` holds one value per record.

    The dict counterpart of ``_batch_column_type``, on the same rules for
    numbers, vectors and matrices. It differs in what it does with a record
    that fits none of them: a table's save is refused, a record is skipped
    (``record_schema_mismatch``), so here such a value only leaves the type
    undisturbed. Until 2026-12-22 the first record decided alone: a 1x2 beside
    another subject's 3x2 was skipped, and 2.7 after 3 was stored as 3.
    """
    present = [v for v in cells if not _is_missing_cell(v)]
    if not present:
        return _infer_duckdb_type(cells[0])
    first = present[0]
    if not _is_numeric(first):
        return _infer_duckdb_type(first)
    numeric = [v for v in present if _is_numeric(v)]
    label = where + str(col_name)
    if any(isinstance(v, np.ndarray) for v in numeric):
        joined = _numbers_among_vectors(numeric, label)
        if joined is None:
            try:
                joined = _vectors_among_matrices(numeric, label)
            except TypeError as exc:
                logger.debug("infer_data_columns: %s; nothing converted", exc)
                depth = np.ndim(first)
                joined = _arrays_of_one_depth([v for v in numeric if np.ndim(v) == depth])
        return joined or _infer_duckdb_type(first)
    # A NaN among integers makes DOUBLE too, as in a table column.
    if type(first) is int and any(isinstance(v, float) for v in cells):
        return "DOUBLE", {"python_type": "float"}
    return _infer_duckdb_type(first)


def _match_neighbours(
    col_types: dict, metas: dict, paths: dict, cells: dict, where: str = ""
) -> None:
    """Make a vector field a matrix field, in place, when the matrix fields
    beside it in the same struct share its length as their column count.

    MATLAB hands a 1x2 over as a vector of length 2, so ``TA`` with one
    cluster was DOUBLE[] beside DOUBLE[][] ``HAM``, ``RF``, ``MG``, ``GLUT``
    (SPM_EMG_6MWT, scistack-debug.log 2026-12-22). Square matrices count too
    (user decision 2026-12-22). ``paths``: ``{column: path}``; fields with the
    same path but for the last key are one struct. Numbers are never changed
    here: beside a vector, a number is most often a real scalar.
    """
    structs: dict = {}
    for col, path in paths.items():
        if metas[col].get("python_type") == "ndarray":
            structs.setdefault(tuple(path[:-1]), []).append(col)
    for cols in structs.values():
        matrices = [c for c in cols if metas[c].get("ndim") == 2]
        vectors = [c for c in cols if metas[c].get("ndim") == 1]
        if not matrices or not vectors:
            continue
        widths = {metas[c]["shape_hint"][1] for c in matrices} - {0}
        for col in vectors:
            lengths = {np.size(v) for v in cells[col] if not _is_missing_cell(v)} - {0}
            if len(widths) != 1 or None in widths or lengths != widths:
                logger.debug(
                    "infer_data_columns: field %r stays %s: vector length(s) %s, "
                    "column count(s) of the matrices beside it %s (None: they vary)",
                    where + str(col), col_types[col], sorted(lengths),
                    sorted(widths, key=str),
                )
                continue
            old = col_types[col]
            col_types[col] = old + "[]"
            metas[col] = {**metas[col], "ndim": 2, "shape_hint": [None, *widths]}
            logger.info(
                "infer_data_columns: field %r %s -> %s (neighbouring fields): "
                "the matrices beside it %s have %d columns, so each vector is "
                "stored as a matrix of one row",
                where + str(col), old, col_types[col], matrices[:8], *widths,
            )


def _record_fields(value: Any) -> dict:
    """The fields of one record by stored column name, single values unwrapped
    (``_unwrap_single``)."""
    return {k: _unwrap_single(v) for k, v in _flatten_dict(value)[0].items()}


def stored_cells(value: Any, dtype_meta: dict) -> pd.DataFrame:
    """One record's values under its STORED column names, before conversion."""
    if isinstance(value, pd.DataFrame):
        return expand_struct_columns(value, dtype_meta.get("struct_columns", {}))
    fields = (
        _record_fields(value) if isinstance(value, dict)
        else {next(iter(dtype_meta["columns"])): value}
    )
    return pd.DataFrame({k: _object_column([v]) for k, v in fields.items()})


def _batch_frame(sample: pd.DataFrame, more_frames: list | tuple) -> pd.DataFrame:
    """``sample`` plus every DataFrame of ``more_frames``, as one frame (one
    concat; a column a record lacks reads as missing there)."""
    frames = [f for f in more_frames if isinstance(f, pd.DataFrame) and len(f)]
    if not frames:
        return sample
    t0 = time.perf_counter()
    big = pd.concat([sample, *frames], ignore_index=True, sort=False)
    logger.debug(
        "infer_data_columns: typed %d column(s) over %d record(s), %d row(s) "
        "in %.3fs", len(sample.columns), len(frames) + 1, len(big),
        time.perf_counter() - t0,
    )
    return big


def infer_data_columns(
    sample_value: Any,
    data_col_name: str | None = None,
    *,
    more_values: list | tuple = (),
    variable: str = "",
) -> tuple[dict, dict]:
    """
    From a sample data value, return:
      - data_col_types: dict of {col_name: duckdb_type_str}
      - dtype_meta: metadata dict for round-trip restoration

    ``more_values``: the rest of the batch. Each column's type is judged over
    the sample AND these (``_batch_column_type`` for tables,
    ``join_record_columns`` for structs and single values).
    ``variable``: the variable's name, for the log.

    ``data_col_types`` are the STORED columns: each datetime column is
    followed by its ``<col>__tz`` companion (sciduckdb.datetimes), which
    ``dtype_meta["columns"]`` never lists.
    A table column holding structs is stored as its field columns
    (``dtype_meta["struct_columns"]``, see ``_find_struct_columns``).
    """
    where = f"{variable}." if variable else ""
    # DataFrame mode: each DataFrame column → its own DuckDB column.
    # One DuckDB row is stored per DataFrame row; the column type reflects
    # the individual cell value type (independent of table height).
    if isinstance(sample_value, pd.DataFrame):
        col_types = {}
        meta = {
            "mode": "dataframe",
            "columns": {},
            "df_columns": list(sample_value.columns),
        }
        batch = _batch_frame(sample_value, more_values)
        stored_names = list(sample_value.columns)
        struct_columns = _find_struct_columns(batch, stored_names)
        if struct_columns:
            meta["struct_columns"] = struct_columns
            batch = expand_struct_columns(batch, struct_columns)
            stored_names = [
                name
                for col in sample_value.columns
                for name in struct_columns.get(col, [col])
            ]
        for col_name in stored_names:
            if len(batch) == 0:
                ddb_type = "VARCHAR"
                col_meta = {"python_type": "str"}
            else:
                ddb_type, col_meta = _batch_column_type(
                    batch[col_name], f"{where}{col_name}"
                )
            col_types[col_name] = ddb_type
            meta["columns"][col_name] = col_meta
        for fields in struct_columns.values():
            _match_neighbours(
                col_types, meta["columns"], fields,
                {name: batch[name].tolist() for name in fields}, where,
            )
        return storage_column_types(col_types, meta), meta

    # Dict mode: each key → its own DuckDB column (nested dicts are flattened)
    if isinstance(sample_value, dict):
        # The columns are the union of the records' fields, first seen first;
        # a field is typed from the records that have it.
        structs = [v for v in (sample_value, *more_values) if isinstance(v, dict)]
        has_nested = any(isinstance(f, dict) for v in structs for f in v.values())
        path_map: dict = {}
        for struct in structs:
            for col, path in _flatten_dict(struct)[1].items():
                path_map.setdefault(col, path)
        col_types = {}
        meta = {"mode": "multi_column", "columns": {}}
        if has_nested:
            meta["nested"] = True
            meta["path_map"] = path_map
        # An empty struct has nothing to store and is skipped.
        records = [f for f in map(_record_fields, structs) if f]
        if any(f.keys() != path_map.keys() for f in records):
            meta["own_fields"] = True
        cells = {col: [f[col] for f in records if col in f] for col in path_map}
        for col_name in path_map:
            col_types[col_name], meta["columns"][col_name] = join_record_columns(
                cells[col_name], col_name, where
            )
        _match_neighbours(col_types, meta["columns"], path_map, cells, where)
        return storage_column_types(col_types, meta), meta

    # Single-column mode — use provided name or default to "value"
    col_name = data_col_name or "value"
    ddb_type, col_meta = join_record_columns(
        [
            _unwrap_single(v) if isinstance(v, np.generic) else v
            for v in (sample_value, *more_values)
            if v is sample_value or not isinstance(v, (dict, pd.DataFrame))
        ],
        col_name, where,
    )
    meta = {"mode": "single_column", "columns": {col_name: col_meta}}
    return storage_column_types({col_name: ddb_type}, meta), meta


# DuckDB type categories used by _storage_signature.  Records can only share a
# column if their values reduce to the same (category, array-depth) signature;
# this is intentionally coarse so benign coercions (BIGINT -> DOUBLE) are
# allowed while shape changes (scalar vs vector) and category changes
# (DOUBLE vs VARCHAR) are rejected.
_NUMERIC_DDB_TYPES = {
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "FLOAT",
    "REAL",
    "DOUBLE",
}
# Temporal types are each their own category. One shared "temporal" bucket
# made column_type_change call TIMESTAMP vs TIMESTAMP_NS (or even INTERVAL)
# "same", letting DuckDB cast a save into a column whose values mean
# something else (datetime round-trip work, 2026-10-22).
_TEMPORAL_DDB_TYPES = {"DATE", "TIME", "TIMESTAMP", INSTANT_TYPE, "TIMESTAMPTZ", "INTERVAL"}


def _storage_signature(ddb_type: str) -> tuple[str, int]:
    """Reduce a DuckDB column type string to (base_category, array_depth).

    array_depth counts trailing ``[]`` (0 = scalar, 1 = vector, 2 = matrix).
    base_category is a coarse bucket so that, e.g., ``BIGINT`` and ``DOUBLE``
    are both ``numeric`` (DuckDB coerces them into one column) but ``DOUBLE``
    and ``VARCHAR`` differ.  This is the unit of comparison for deciding
    whether two records can be stored in the same batch column.
    """
    t = ddb_type.strip().upper()
    depth = 0
    while t.endswith("[]"):
        depth += 1
        t = t[:-2].strip()
    if t in _NUMERIC_DDB_TYPES or t.startswith("DECIMAL"):
        category = "numeric"
    elif t == "VARCHAR":
        category = "string"
    elif t == "JSON":
        category = "json"
    elif t in _TEMPORAL_DDB_TYPES:
        category = "temporal:" + t
    else:
        category = t
    return (category, depth)


_INTEGER_DDB_TYPES = {
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT",
}
_FLOAT_DDB_TYPES = {"FLOAT", "REAL", "DOUBLE"}


_NUMPY_OF_DDB = {
    "BOOLEAN": "bool", "TINYINT": "int8", "SMALLINT": "int16", "INTEGER": "int32",
    "BIGINT": "int64", "UTINYINT": "uint8", "USMALLINT": "uint16",
    "UINTEGER": "uint32", "UBIGINT": "uint64", "FLOAT": "float32",
    "REAL": "float32", "DOUBLE": "float64",
}


def _split_type(ddb_type: str) -> tuple[str, int]:
    """``DOUBLE[][]`` -> ``("DOUBLE", 2)``."""
    t = ddb_type.strip().upper()
    return t.replace("[]", "").strip(), t.count("[]")


def widened_type(stored_type: str, incoming_type: str) -> str:
    """The numeric type that holds the values of both: the element type numpy
    promotes the two to, at the deeper of the two array depths. The stored
    element type where numpy has no answer (DECIMAL, HUGEINT) and for BOOLEAN
    beside numbers."""
    (s, s_depth), (i, i_depth) = _split_type(stored_type), _split_type(incoming_type)
    element = s
    if s != i and i.startswith("DECIMAL") and s in _INTEGER_DDB_TYPES:
        element = "DOUBLE"
    elif s != i and "BOOLEAN" not in (s, i) and s in _NUMPY_OF_DDB and i in _NUMPY_OF_DDB:
        joined = np.result_type(_NUMPY_OF_DDB[s], _NUMPY_OF_DDB[i])
        element = s if joined == np.dtype(_NUMPY_OF_DDB[s]) else _numpy_dtype_to_duckdb(joined)
    return element + "[]" * max(s_depth, i_depth)


def merged_column_meta(stored: dict, incoming: dict) -> dict:
    """One metadata for a numeric column that restores the stored records AND
    the incoming ones: there is one per column, not one per record. With the
    last save's int64 alone, an earlier [1.5, 2.7] loaded as [1, 2]."""
    if "ndarray" not in (stored.get("python_type"), incoming.get("python_type")):
        kinds = {stored.get("python_type"), incoming.get("python_type")}
        return dict(incoming) if kinds == {"int", "float"} and (
            incoming["python_type"] == "float"
        ) else dict(stored)
    if stored.get("python_type") == incoming.get("python_type"):
        deeper = stored if stored.get("ndim", 1) >= incoming.get("ndim", 1) else incoming
        merged = dict(deeper)
        merged["numpy_dtype"] = str(np.result_type(
            stored.get("numpy_dtype", "float64"), incoming.get("numpy_dtype", "float64")
        ))
        return merged
    # A scalar column turned into an array one, or arrays beside Python lists.
    if stored.get("python_type") in SCALAR_PTYPES:
        merged = dict(incoming)
        if stored["python_type"] == "float":
            merged["numpy_dtype"] = str(np.result_type(
                "float64", incoming.get("numpy_dtype", "float64")
            ))
        return merged
    return dict(stored)


def column_type_change(stored_type: str, incoming_type: str) -> str:
    """What values of ``incoming_type`` do to a column of ``stored_type`` that
    already holds values — the one owner of the rule, for a stored column and
    for the records of one save.

    - ``"same"``: the values fit as they are (equal types, or one numeric
      kind into a wider one: BIGINT values into DOUBLE).
    - ``"widen"``: the element type cannot hold the values (fractions into an
      integer column or array, doubles into FLOAT); the column becomes
      ``widened_type`` (user decision D1, 2026-10-22: no stored number changes
      value).
    - ``"as_text"``: a VARCHAR column receives numbers; they are stored as
      text (user decision D2, 2026-10-22).
    - ``"wrap"``: numbers into a vector column, or vectors into a matrix
      column: each is stored as a vector of length 1 / a matrix of one row
      (``_vector_cell_to_storage``), as in a save that holds both. The element
      type must hold the values.
    - ``"deepen"``: the other way round, vectors into a number column or
      matrices into a vector column: the column becomes ``widened_type`` and
      its stored values are wrapped (``deepen_sql``). One level at a time,
      never back (user decision 2026-12-22).
    - ``"refuse"``: anything else (text into a numeric column, a matrix into
      a number column, temporal vs number). The save is refused, nothing
      written.

    A vector is a row of a matrix only when its length is the matrices' column
    count. That check needs the data, for ``wrap`` and ``deepen`` alike, so it
    is the caller's; so is "a stored column that is still EMPTY takes any
    type" (scidb ``_reconcile_column_types``).
    """
    s = stored_type.strip().upper()
    i = incoming_type.strip().upper()
    if s == i:
        return "same"
    s_cat, s_depth = _storage_signature(s)
    i_cat, i_depth = _storage_signature(i)
    numeric = s_cat == i_cat == "numeric"
    (element, _), (values, _) = _split_type(s), _split_type(i)
    if numeric and max(s_depth, i_depth) <= 2:
        if s_depth == i_depth + 1:
            whole_into_whole = not (
                element in _INTEGER_DDB_TYPES
                and (values in _FLOAT_DDB_TYPES or values.startswith("DECIMAL"))
            )
            if element == values or (element != "BOOLEAN" and whole_into_whole):
                return "wrap"
        if i_depth == s_depth + 1 and (element == values or "BOOLEAN" not in (element, values)):
            return "deepen"
    if s_depth != i_depth:
        return "refuse"
    if numeric:
        return "same" if widened_type(s, i) == s else "widen"
    if s_cat == i_cat:
        return "same"
    if s_depth == 0 and s_cat == "string" and i_cat == "numeric":
        return "as_text"
    return "refuse"


def deepen_sql(column: str, stored_type: str, new_type: str) -> str:
    """The SQL that wraps the stored values of ``column`` for a column one
    level deeper: 3.2 -> [3.2], [1, 2] -> [[1, 2]]. The SQL twin of
    ``_vector_cell_to_storage``, so a converted value equals one saved into
    the converted column: a blank is a vector [NULL] or a matrix of no rows."""
    quoted = f'"{column}"'
    element, depth = _split_type(stored_type)
    inner = _split_type(new_type)[0] + "[]" * depth
    if depth == 0:
        return f"[CAST({quoted} AS {inner})]"
    blank = f"{quoted} IS NULL OR len({quoted}) = 0 OR ({blank_vector_sql(column, element)})"
    return f"CASE WHEN {blank} THEN [] ELSE [CAST({quoted} AS {inner})] END"


def blank_vector_sql(column: str, element: str) -> str:
    """SQL: this vector is one blank value, how a vector column holds a
    record without a value."""
    first = f'"{column}"[1]'
    nan = f" OR isnan({first})" if element in _FLOAT_DDB_TYPES else ""
    return f'len("{column}") = 1 AND ({first} IS NULL{nan})'


def row_length(cell: Any) -> int | None:
    """The column count an array cell has, or would have as a matrix of one
    row; None for a blank or empty cell."""
    if _is_missing_cell(_unwrap_single(cell)) or not isinstance(cell, (np.ndarray, list)):
        return None
    if len(cell) == 0:
        return None
    return len(cell[0] if is_matrix_cell(cell) else cell) or None


def is_matrix_cell(cell: Any) -> bool:
    """True for a 2-D array, or a list of lists, that has rows."""
    if isinstance(cell, np.ndarray) and cell.dtype != object:
        return cell.ndim == 2 and cell.size > 0
    return (
        isinstance(cell, (np.ndarray, list)) and len(cell) > 0
        and isinstance(cell[0], (np.ndarray, list))
    )


def _cell_mismatch(value: Any, col_type: str, col_meta: dict) -> str | None:
    """Why one record's value cannot join a column of the batch, or None."""
    ref_depth = _split_type(col_type)[1]
    is_array_column = col_meta.get("python_type") == "ndarray"
    if ref_depth == 0:
        value = _unwrap_single(value)
    if _is_missing_cell(value):
        return None
    if is_array_column and isinstance(value, np.ndarray) and not value.size:
        return None  # MATLAB's [] fits a vector and a matrix column
    value_type = _infer_duckdb_type(value)[0]
    change = column_type_change(col_type, value_type)
    if change == "same":
        return None
    if change == "wrap" and is_array_column:
        width = (col_meta.get("shape_hint") or [None, None])[1] if ref_depth == 2 else None
        if ref_depth == 1 or np.size(value) == width:
            return None
    return f"batch column is {col_type} but record value is {value_type}" + (
        f" of length {np.size(value)}" if change == "wrap" else ""
    )


def record_schema_mismatch(value: Any, col_types: dict, dtype_meta: dict) -> str | None:
    """Return a human-readable reason a record can't join the batch, or None.

    A record "fits" when each value can be stored in its column
    (``column_type_change``: as it is, or wrapped; a blank fits any). A struct
    may lack some of the batch's fields: it stores the ones it has (own_fields).
    Used by save_batch to skip (with a warning) records that would otherwise
    abort the atomic batch insert:

      * an empty dict        -> nothing to store
      * a string where the column is numeric, a vector whose length is not
        the matrices' column count -> type mismatch
    """
    metas = dtype_meta["columns"]
    if dtype_meta.get("mode") == "multi_column" and isinstance(value, dict):
        fields = _record_fields(value)
    elif dtype_meta.get("mode") == "single_column" and not isinstance(value, (dict, pd.DataFrame)):
        fields = {next(iter(metas)): value}
    else:
        return f"key set differs from batch schema: a {type(value).__name__} value"
    if not fields:
        return f"the struct has no fields (missing keys {sorted(metas)})"
    if metas.keys() != fields.keys() and not has_own_fields(dtype_meta):
        missing = sorted(metas.keys() - fields.keys())
        extra = sorted(fields.keys() - metas.keys())
        parts = []
        if missing:
            parts.append(f"missing keys {missing}")
        if extra:
            parts.append(f"unexpected keys {extra}")
        return "; ".join(parts)
    for col, meta in metas.items():
        if col not in fields:
            continue
        reason = _cell_mismatch(fields[col], col_types[col], meta)
        if reason:
            return f"column '{col}' shape/type mismatch: {reason}"
    return None


def _vector_cell_to_storage(value: Any, ndim: int = 1) -> Any:
    """One cell of an array column of a table, as DuckDB takes it: a list.
    A lone number (Python or numpy scalar, 0-d array) in such a column is a
    list of length 1 (``_numbers_among_vectors``). In a matrix column
    (``ndim`` 2) a non-empty vector is one row (``_vectors_among_matrices``)
    and a blank is a matrix of no rows. ``deepen_sql`` is its SQL twin."""
    if ndim == 2 and _is_missing_cell(_unwrap_single(value)):
        return []
    if ndim == 1 and isinstance(value, np.ndarray) and value.ndim > 1 and value.size <= 1:
        return value.reshape(-1).tolist()
    if ndim == 2 and (
        isinstance(value, list) or (isinstance(value, np.ndarray) and value.ndim)
    ):
        cell = value.tolist() if isinstance(value, np.ndarray) else value
        is_vector = bool(cell) and not isinstance(cell[0], (list, np.ndarray))
        return [cell] if is_vector else cell
    if isinstance(value, np.ndarray):
        return value.tolist() if value.ndim else [value.item()]
    if isinstance(value, list):
        return value
    if isinstance(value, np.generic):
        return [value.item()]
    return [value]


def dataframe_to_storage_rows(df: pd.DataFrame, dtype_meta: dict) -> list:
    """Convert a DataFrame to a list of per-row storage values.

    Returns a list of lists: one inner list per DataFrame row, each containing
    one storage-ready value per STORED column (``storage_column_types``
    order: a datetime column's value is followed by its zone label).

    This is ``bulk_df_to_storage_rows`` over one frame, so a single save and
    a batch save store a cell the same way. They were two implementations
    until 2026-12-11 and had drifted (tests/test_table_storage_rows.py).
    """
    return [list(row[1:]) for row in bulk_df_to_storage_rows([df], [None], dtype_meta)]


def bulk_df_to_storage_rows(df_list: list, record_ids: list, dtype_meta: dict) -> list:
    """Bulk convert N DataFrames to (record_id, ...storage_values) rows.

    THE conversion of table cells to their stored form: every table save
    goes through here (``dataframe_to_storage_rows`` is this over one frame).
    Each column is processed as a whole to avoid O(N×C) per-cell pandas iloc
    overhead.

    Frames whose columns differ are converted one frame at a time.
    """
    if not df_list:
        return []

    struct_columns = dtype_meta.get("struct_columns")
    if struct_columns:
        df_list = [expand_struct_columns(df, struct_columns) for df in df_list]

    col_metas = dtype_meta["columns"]
    first_cols = list(df_list[0].columns)

    # Fall back to per-row path if schemas differ (shouldn't happen in normal use).
    if not all(list(df.columns) == first_cols for df in df_list):
        rows: list = []
        for rid, df in zip(record_ids, df_list, strict=False):
            for storage_row in dataframe_to_storage_rows(df, dtype_meta):
                rows.append((rid,) + tuple(storage_row))
        return rows

    # Build flat record_id list: one entry per storage row (multi-row records
    # contribute len(df) entries, typical 1-row records contribute 1).
    expanded_rids = []
    for rid, df in zip(record_ids, df_list, strict=False):
        expanded_rids.extend([rid] * len(df))

    # Concat once so column operations don't cross DataFrame boundaries.
    big_df = pd.concat(df_list, ignore_index=True)

    # Build per-column storage arrays using column-level operations.
    col_arrays: dict = {}
    nan_counts: dict = {}
    dt_counts: dict = {}
    for col, col_meta in col_metas.items():
        ptype = col_meta.get("python_type", "")
        raw = big_df[col]

        if ptype == DATETIME_PTYPE:
            instants, labels, dt_counts[col] = datetime_series_to_storage(raw.tolist())
            col_arrays[col] = instants
            col_arrays[tz_column_name(col)] = labels
        elif ptype == "ndarray":
            vals = raw.to_numpy()
            n_nan = count_nan_array_elements(vals)
            if n_nan:
                nan_counts[col] = n_nan
            col_arrays[col] = [
                _vector_cell_to_storage(v, col_meta.get("ndim", 1)) for v in vals
            ]
        elif ptype in ("dict", "json_fallback"):
            col_arrays[col] = [json.dumps(_convert_for_json(v)) for v in raw.to_numpy()]
        elif ptype == "list":
            if col_meta.get("contains_ndarray"):
                col_arrays[col] = [
                    [e.tolist() if isinstance(e, np.ndarray) else e for e in v]
                    for v in raw.to_numpy()
                ]
            else:
                col_arrays[col] = raw.tolist()
        elif ptype == "str":
            col_arrays[col] = [_str_to_storage(v) for v in raw.tolist()]
        elif ptype == "ndarray_json":
            # A 3-D+ array cell (a list of lists from to_python.m) is JSON
            # text in a VARCHAR column.
            col_arrays[col] = [
                None if _is_missing_cell(v) else json.dumps(np.asarray(v).tolist())
                for v in raw.to_numpy()
            ]
        elif raw.dtype != object:
            # A typed scalar column (float, int, bool …): tolist() converts
            # numpy scalars to Python builtins, which is what DuckDB expects.
            col_arrays[col] = raw.tolist()
        else:
            # Object cells of a scalar column can be numpy scalars or
            # length-1 arrays; _python_to_storage owns unwrapping them.
            col_arrays[col] = [
                _python_to_storage(v.item() if isinstance(v, np.generic) else v, col_meta)
                for v in raw.to_numpy()
            ]

    if nan_counts:
        # DuckDB's pandas scanner stores these as NULL; the loader restores
        # them as NaN (array_from_storage). Said once per batch so a
        # NaN-vs-NULL question is answerable from the log.
        logger.info(
            "array column(s) contain NaN — stored as NULL, reload as NaN: %s",
            nan_counts,
        )
    if dt_counts:
        mixed = [c for c, n in dt_counts.items() if n["naive"] and n["aware"]]
        logger.log(
            logging.INFO if mixed else logging.DEBUG,
            "datetime column(s) stored as UTC TIMESTAMP_NS + zone column: %s%s",
            dt_counts,
            f" — {mixed} mix naive and tz-aware values (NULL zone = naive)"
            if mixed else "",
        )

    cols_in_order = storage_column_names(dtype_meta)
    n = len(big_df)
    return [
        (expanded_rids[i],) + tuple(col_arrays[col][i] for col in cols_in_order)
        for i in range(n)
    ]


def value_to_storage_row(value: Any, dtype_meta: dict) -> list:
    """Convert a data value to a list of storage-ready column values.

    For DataFrames use dataframe_to_storage_rows() instead. One value per
    STORED column: a datetime is followed by its zone label.
    """
    mode = dtype_meta.get("mode", "single_column")
    col_metas = dtype_meta["columns"]

    def cell(val, col_meta) -> list:
        if is_datetime_meta(col_meta):
            return list(datetime_to_storage(val))
        return [_python_to_storage(val, col_meta)]

    if mode == "multi_column":
        if dtype_meta.get("nested"):
            flat, _ = _flatten_dict(value)
        else:
            flat = value
        out = []
        for col, col_meta in col_metas.items():
            if col in flat:
                out += cell(flat[col], col_meta)
            else:  # not a field of this record
                out += [None, None] if is_datetime_meta(col_meta) else [None]
        if has_own_fields(dtype_meta):
            out.append(list(flat))
        return out
    else:
        # Single column — get the one key (could be "value" or a named column)
        col_name = next(iter(col_metas))
        col_meta = col_metas[col_name]
        return cell(value, col_meta)



# ---------------------------------------------------------------------------
# What a variable's data is, in words ("dict of vectors"). The one owner:
# it reads this module's own dtype_meta format plus the stored DuckDB types.
# ---------------------------------------------------------------------------

_KIND_PLURAL = {
    "string": "strings",
    "scalar numeric": "numeric scalars",
    "scalar logical": "logical scalars",
    "vector": "vectors",
    "string vector": "string vectors",
    "logical vector": "logical vectors",
    "2D matrix": "2D matrices",
    "dict": "dicts",
    "date": "dates",
    "datetime": "datetimes",
    "duration": "durations",
}

_SCALAR_NUMERIC = (
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT",
    "FLOAT", "REAL", "DOUBLE",
)


def _column_kind(col_meta: dict | None, ddb_type: str | None) -> str:
    """One stored column in words: ``string``, ``scalar numeric``,
    ``vector``, ``2D matrix``, ``3D array``, ``dict``, ... The metadata
    decides where the DuckDB type alone cannot (a dict and an N-D array are
    both text in DuckDB); otherwise the DuckDB type does."""
    meta = col_meta or {}
    ptype = meta.get("python_type", "")
    ddb = (ddb_type or "").upper().strip()
    if ptype == "dict":
        return "dict"
    if ptype == "ndarray_json":
        return f"{meta.get('ndim', 'N')}D array"
    if ptype == "json_fallback":
        return "object (JSON)"
    if is_datetime_meta(meta) or ddb.startswith("TIMESTAMP"):
        return "datetime"
    if ptype == "date" or ddb == "DATE":
        return "date"
    if ptype == "INTERVAL" or ddb == "INTERVAL":
        return "duration"
    if ddb.endswith("[][]"):
        return "2D matrix"
    if ddb.endswith("[]"):
        base = ddb[:-2]
        if base == "VARCHAR":
            return "string vector"
        if base == "BOOLEAN":
            return "logical vector"
        return "vector"
    if ddb == "VARCHAR" or ptype in ("str", "categorical"):
        return "string"
    if ddb == "BOOLEAN" or ptype == "bool":
        return "scalar logical"
    if ddb.startswith("DECIMAL") or ddb in _SCALAR_NUMERIC or ptype in ("int", "float"):
        return "scalar numeric"
    if ddb == "JSON":
        return "dict"
    return ddb.lower() or "unknown"


def describe_data_kind(dtype_meta: dict | None, column_types: dict | None = None) -> dict:
    """What a variable's data is, in words, for people (the GUI's data view).

    *dtype_meta*: the variable's stored metadata (``infer_data_columns``).
    *column_types*: ``{column: DuckDB type}`` of its data table as stored.

    Returns ``{"summary": str, "columns": [{"name", "kind", "duckdb_type"}]}``:

    * one value (``single_column``): its kind (``string``, ``scalar
      numeric``, ``vector``, ``2D matrix``, ...);
    * a dict saved as columns (``multi_column``): ``dict of vectors`` when
      every field is the same kind, else ``dict of 2 vectors, 1 string``
      (``nested dict ...`` when the dict was nested);
    * a DataFrame: ``table with N columns``.

    ``summary`` is ``"unknown"`` when nothing was ever saved (no metadata).
    """
    types = column_types or {}
    if not dtype_meta:
        return {"summary": "unknown", "columns": []}
    cols_meta = dtype_meta.get("columns", {}) or {}
    columns = [
        {"name": str(name), "kind": _column_kind(meta, types.get(name)), "duckdb_type": types.get(name) or ""}
        for name, meta in cols_meta.items()
    ]
    mode = dtype_meta.get("mode", "single_column")
    if mode == "dataframe":
        summary = f"table with {len(columns)} column{'s' if len(columns) != 1 else ''}"
    elif mode == "multi_column":
        prefix = "nested dict of " if dtype_meta.get("nested") else "dict of "
        counts: dict[str, int] = {}
        for c in columns:
            counts[c["kind"]] = counts.get(c["kind"], 0) + 1
        if len(counts) == 1:
            (kind,) = counts
            summary = prefix + _KIND_PLURAL.get(kind, kind + "s")
        else:
            summary = prefix + ", ".join(
                f"{n} {_KIND_PLURAL.get(k, k + 's') if n != 1 else k}" for k, n in counts.items()
            )
    else:
        summary = columns[0]["kind"] if columns else "unknown"
    logger.debug("describe_data_kind: mode=%s columns=%s -> %s", mode, {c["name"]: c["kind"] for c in columns}, summary)
    return {"summary": summary, "columns": columns}
