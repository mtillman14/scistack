"""What a variable holds: each column's types and values, and its rows.

The one owner of "show me this variable". The CLI (``scidb show --types``) and
the GUI's data preview only display this result. It reads through
``load_all_as_df(layout="spread", stringify_schema=True)``, the loader
``for_each`` uses, so it shows what a function receives: list cells, NaN and
text keys included. It never writes.
"""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from scidb.model.log import Log
from scicanonicalhash._cells import cell_stats, nan_count, numeric_elements

#: Rows returned by default; the column summaries still cover every row.
DEFAULT_ROW_LIMIT = 50
_SAMPLES = 5
_TEXT_LIMIT = 80


@dataclass
class ColumnPreview:
    name: str
    #: The DuckDB type, or ``"(all blank)"`` for a column with no value yet.
    stored_type: str
    #: Python type name -> how many cells hold it, most common first.
    loaded_types: dict[str, int]
    non_null: int
    n_rows: int
    #: Up to five distinct values, as text.
    samples: list[str] = field(default_factory=list)
    #: What is inside the cells: NaN elements, all-NaN / constant arrays
    #: (scicanonicalhash._cells, the owner; CellStats.to_dict()).
    cells: dict = field(default_factory=dict)


@dataclass
class DataPreview:
    variable: str
    schema_keys: list[str]
    location: dict[str, str]
    #: Values of each schema key that this variable has, for a location picker.
    levels: dict[str, list[str]]
    n_records: int
    n_rows: int
    columns: list[ColumnPreview]
    #: Row dicts, JSON-safe, at most the row limit: schema keys, then data.
    rows: list[dict[str, Any]]
    truncated: bool
    #: Requested columns this variable does not have.
    missing_columns: list[str] = field(default_factory=list)
    note: str | None = None


def _is_missing(value: Any) -> bool:
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    return isinstance(value, (float, np.floating)) and bool(np.isnan(value))


def _array_text(value: Any) -> str | None:
    """``float[1200]``, ``int[3x4]`` or ``list[5] 2 NaN`` for a numeric array
    cell; None for anything else. Its NaN count is ``scicanonicalhash._cells``'
    (the one reader of what is inside a cell)."""
    elements = numeric_elements(value)
    if elements is None:
        return None
    if isinstance(value, np.ndarray):
        kind = {"f": "float", "i": "int", "u": "int", "b": "bool"}.get(value.dtype.kind, "list")
        shape = "x".join(str(n) for n in value.shape)
    else:
        kind, shape = "list", str(len(value))
    nan, _n = nan_count(elements)
    return f"{kind}[{shape}]" + (f" {nan} NaN" if nan else "")


def _text(value: Any) -> str:
    """THE text of one cell: a numeric array's shape and NaN count, else its
    text clipped to ``_TEXT_LIMIT``. The preview's samples and rows and the
    data view's table all show this."""
    array = _array_text(value)
    if array is not None:
        return array
    text = str(value)
    return text if len(text) <= _TEXT_LIMIT else text[:_TEXT_LIMIT] + "…"


def _json_cell(value: Any) -> Any:
    """A cell for a JSON response: numbers and bools as they are, blanks as
    null, everything else (lists, arrays, datetimes) as :func:`_text`."""
    if _is_missing(value):
        return None
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        return float(value)
    return _text(value)


def column_previews(db, variable: str, frame: pd.DataFrame, data_columns: list[str]) -> list[ColumnPreview]:
    """Each data column's stored type, loaded types and samples over *frame*."""
    stored = _stored_types(db, variable)
    # The loader names the column of a single value after its variable; it is
    # stored as "value".
    if "value" in stored:
        stored.setdefault(variable, stored["value"])
    return [_column_preview(c, frame[c], stored.get(c, "(not stored)")) for c in data_columns]


def load_frame(db, variable: str, location: "dict | None" = None) -> "tuple[pd.DataFrame, list[str]]":
    """``(frame, data columns)``: every row of *variable* at *location*, as a
    function receives it (``load_all_as_df(layout="spread")``), with
    ``__record_id``. THE load of the preview and the data view's table."""
    from sciduckdb import schema_str

    t0 = time.perf_counter()
    location = {k: schema_str(v) for k, v in (location or {}).items() if v not in (None, "")}
    keys = list(db.dataset_schema_keys)
    unknown = sorted(set(location) - set(keys))
    if unknown:
        raise ValueError(f"{unknown} are not schema keys. Schema keys: {keys}")
    frame = db.load_all_as_df(
        _variable_class(variable),
        metadata=location or None,
        layout="spread",
        include_rid=True,
        stringify_schema=True,
    )
    data_columns = [c for c in frame.columns if c not in keys and not str(c).startswith("__")]
    Log.info(
        f"[preview] load {variable}: {len(frame)} row(s), {len(data_columns)} data column(s), "
        f"location={location or 'all'} in {time.perf_counter() - t0:.3f}s"
    )
    return frame, data_columns


def _column_preview(name: str, series: pd.Series, stored_type: str) -> ColumnPreview:
    cells = series.tolist()
    present = [c for c in cells if not _is_missing(c)]
    types = Counter(type(c).__name__ for c in present)
    samples: list[str] = []
    for cell in present:
        text = _text(cell)
        if text not in samples:
            samples.append(text)
            if len(samples) == _SAMPLES:
                break
    return ColumnPreview(
        name=name,
        stored_type=stored_type,
        loaded_types=dict(types.most_common()),
        non_null=len(present),
        n_rows=len(cells),
        samples=samples,
        cells=cell_stats(cells).to_dict(),
    )


def _stored_types(db, type_name: str) -> dict[str, str]:
    types = db.stored_data_column_types(f"{type_name}_data")
    metas = (db.get_dtype_meta(type_name) or {}).get("columns", {})
    return {
        col: "(all blank)" if (metas.get(col) or {}).get("empty") else stored
        for col, stored in types.items()
    }


def _variable_class(type_name: str) -> type:
    """The class called *type_name* (``BaseVariable.get_subclass_by_name``,
    which also knows a plot's figure type), or a stand-in when none is
    imported (the CLI). The loader needs only the name unless the variable
    has custom serialization.

    The stand-in is never registered: a registered stand-in named like a
    figure took that name from the figure type, and the next plot run was
    refused (2026-12-21, ``Figure_joint_rom``)."""
    from scidb.model.variable import BaseVariable

    known = BaseVariable.get_subclass_by_name(type_name)
    if known is not None:
        return known
    stand_in = type(type_name, (BaseVariable,), {})
    if BaseVariable._all_subclasses.get(type_name) is stand_in:
        BaseVariable.unregister(type_name)
    return stand_in


def _kept(db, variable: str, frame: pd.DataFrame, data_columns: list[str], keep: dict) -> "tuple[pd.DataFrame, str]":
    """*frame* as a run with this ``scidb.Keep`` would be given it, and a
    sentence saying so."""
    from scidb.model.keep import Keep
    from scidb.run.keep_input import filter_frame
    from scidb.store.derived_keys import current_definitions

    spec = Keep(_variable_class(variable), **keep)
    spec.definitions = current_definitions(spec.keys, db, context=f"preview of {variable}")
    kept, names, match = filter_frame(
        spec, frame.reset_index(drop=True), data_columns, f"preview of {variable}", db
    )
    dropped = len(frame) - len(kept)
    note = (
        f"Kept only {spec.text}: other values are blank (NaN)"
        + (f", and {dropped} row(s) with nothing left are not passed." if dropped else ".")
    )
    Log.info(
        f"[derived_keys] preview of {variable}: keep {spec.text}: {len(kept)} of {len(frame)} row(s), "
        f"{int(match.sum())} of {match.size} value(s) kept in them"
    )
    return kept, note


def data_preview(
    db,
    variable: str,
    *,
    columns: "list[str] | None" = None,
    keep: "dict[str, str] | None" = None,
    location: "dict | None" = None,
    limit: int = DEFAULT_ROW_LIMIT,
) -> DataPreview:
    """Each column's stored and loaded types, non-blank count and sample values,
    plus the first *limit* rows, at *location*. *columns* restricts the data
    columns, as a ``ColumnSelection`` does; *keep* (``{derived key: value}``)
    blanks and leaves out what ``scidb.Keep`` would, by the run's own code."""
    from sciduckdb import schema_str

    frame, data_columns = load_frame(db, variable, location)
    location = {k: schema_str(v) for k, v in (location or {}).items() if v not in (None, "")}
    keys = list(db.dataset_schema_keys)

    index = db._find_record(variable, nested_metadata={"schema": {}, "version": {}}, version_id="latest")
    levels = {
        key: sorted({str(v) for v in index[key].tolist() if v is not None and not _is_missing(v)})
        for key in keys
        if key in index.columns
    }
    missing_columns: list[str] = []
    if columns:
        missing_columns = [c for c in columns if c not in data_columns]
        data_columns = [c for c in columns if c in data_columns]
    notes = []
    if keep and data_columns and len(frame):
        frame, note = _kept(db, variable, frame, data_columns, keep)
        notes.append(note)

    key_columns = [k for k in keys if k in frame.columns and frame[k].notna().any()]
    previews = column_previews(db, variable, frame, data_columns)
    shown = frame[key_columns + data_columns].head(limit)
    rows = [{c: _json_cell(v) for c, v in row.items()} for row in shown.to_dict("records")]

    n_records = (
        int(frame["__record_id"].nunique()) if "__record_id" in frame.columns else len(frame)
    )
    if key_columns and n_records and frame.drop_duplicates(key_columns).shape[0] < n_records:
        notes.append(
            "Some locations hold more than one variant; rows from every variant are "
            "shown. A run reads the variant its node selects."
        )
    Log.info(
        f"[preview] {variable}: {n_records} record(s), {len(frame)} row(s), "
        f"{len(data_columns)} column(s), location={location or 'all'}"
    )
    return DataPreview(
        variable=variable,
        schema_keys=keys,
        location=location,
        levels=levels,
        n_records=n_records,
        n_rows=len(frame),
        columns=previews,
        rows=rows,
        truncated=len(frame) > limit,
        missing_columns=missing_columns,
        note=" ".join(notes) or None,
    )
