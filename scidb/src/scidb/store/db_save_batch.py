"""DatabaseManager: saving many records in one batch — validate, plan the rows, resolve schema ids, insert, and log the timings.

Moved verbatim out of database.py (grug follow-up): DatabaseManager inherits
this mixin, so every method is still `db.<name>`. Each method's `self` is
annotated as DatabaseManager, so the IDE knows its attributes.
"""

from typing import TYPE_CHECKING

import array
import numpy as np
import pandas as pd
import time
from datetime import datetime
from importlib import metadata
from scicanonicalhash import canonical_hash
from scicanonicalhash import frame_path_counts
from scicanonicalhash import generate_record_id
from scidb.model.log import Log
from scidb.model.variable import BaseVariable
from scidb.store.db_helpers import _describe_data
from scidb.store.db_helpers import _log_first_content_hash
from scidb.store.db_helpers import _pyarrow_available
from scidb.store.record_store import BatchRows
from scidb.store.schema_values import schema_str
from sciduckdb import bulk_df_to_storage_rows
from sciduckdb import has_own_fields
from sciduckdb import infer_data_columns
from sciduckdb import OWN_FIELDS_COLUMN
from sciduckdb import record_schema_mismatch
from sciduckdb import stored_cells
from sciduckdb import trimmed_names
from sciduckdb import value_to_storage_row
from scifor.outputs import is_empty_table
from typing import Any

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager


def _direct_save_kwargs(version_keys: dict) -> dict:
    """The non-schema kwargs of a DIRECT save, which the write anchors in the
    graph as a synthetic save invocation; ``{}`` for a record an invocation
    produced (``for_each`` stamps ``__invocation_id``, and ``record_run``
    writes that record's graph)."""
    if "__invocation_id" in version_keys:
        return {}
    return {k: v for k, v in version_keys.items() if not str(k).startswith("__")}


def _array_values_as_numpy(type_name: str, data_items: list) -> list:
    """*data_items* with every ``array.array`` value of a dict turned into a
    numpy array (the caller's dicts are not changed)."""
    converted = 0
    out = []
    for data, meta in data_items:
        if isinstance(data, dict) and any(isinstance(v, array.array) for v in data.values()):
            data = {
                k: np.array(v) if isinstance(v, array.array) else v
                for k, v in data.items()
            }
            converted += 1
        out.append((data, meta))
    if converted:
        Log.debug(
            f"save_batch({type_name}): array.array values of {converted} "
            f"record(s) converted to numpy arrays"
        )
    return out


def _columns_joined(frame: "pd.DataFrame", colliding: list) -> "tuple[pd.DataFrame, dict, list]":
    """*frame* with each column of *colliding* (``(name, trimmed)`` pairs
    from ``trimmed_names``: trimming ``name`` gives a column that is already
    there) joined INTO that column, when no row holds a different value in
    both: each row takes whichever of the two is filled. That is the table a
    concat of ``"ROM - Left"`` and ``" ROM - Left"`` sheets makes (each NaN
    where the other is filled). A pair that disagrees in some row is left as
    two columns: joining would throw one of the two values away.

    Returns ``(frame, joined, left)``: ``joined`` maps each name that was
    joined to its column, ``left`` the pairs not joined. A new frame when
    anything was joined."""
    joined: dict = {}
    left: list = []
    for name, trimmed in colliding:
        target = frame[trimmed] if trimmed and trimmed in frame.columns else None
        extra = frame[name]
        if not isinstance(target, pd.Series) or not isinstance(extra, pd.Series):
            left.append((name, trimmed))
            continue
        both = target.notna() & extra.notna()
        try:
            differ = bool((both & ~(target == extra)).any())
        except Exception:  # noqa: BLE001 - cells that cannot be compared are not known to agree
            differ = bool(both.any())
        if differ:
            left.append((name, trimmed))
            continue
        frame = frame.drop(columns=[name])
        frame[trimmed] = target.combine_first(extra)
        joined[name] = trimmed
    return frame, joined, left


def _names_trimmed(type_name: str, data_items: list, schema_keys: "list[str]", data_names: bool = True) -> list:
    """*data_items* with surrounding whitespace taken off what NAMES things
    (user, 2026-12-15; the rule is ``sciduckdb.trimmed_names``): a table's
    column names, a dict's keys, and the text values of the schema keys in
    the metadata. ``" ROM - Left"`` in one subject's spreadsheet made a
    third column beside ``"ROM - Left"``, NaN wherever the other was filled.
    Before anything is typed or hashed, so the record IS the trimmed one.
    The caller's objects are not changed. Every change is a WARN; a name
    that cannot be trimmed (it would collide) is left and said too."""
    keys = set(schema_keys)
    out = []
    renamed: dict = {}
    merged: dict = {}
    kept: dict = {}
    values: dict = {}
    for data, meta in data_items:
        names = None
        if not data_names:
            pass
        elif isinstance(data, pd.DataFrame):
            names = list(data.columns)
        elif isinstance(data, dict):
            names = list(data.keys())
        if names is not None and any(isinstance(n, str) and n != n.strip() for n in names):
            renames, left = trimmed_names(names)
            if isinstance(data, pd.DataFrame) and left:
                if renames:
                    data = data.rename(columns=renames)
                    renamed.update(renames)
                    renames = {}
                data, joined, left = _columns_joined(data, left)
                merged.update(joined)
            kept.update(left)
            if renames:
                renamed.update(renames)
                data = (
                    data.rename(columns=renames)
                    if isinstance(data, pd.DataFrame)
                    else {renames.get(k, k): v for k, v in data.items()}
                )
        fixed = {
            k: v.strip() for k, v in meta.items()
            if k in keys and isinstance(v, str) and v.strip() and v != v.strip()
        }
        if fixed:
            values.update({(k, meta[k]): v for k, v in fixed.items()})
            meta = {**meta, **fixed}
        out.append((data, meta))
    if renamed:
        Log.warn(
            f"[whitespace] {type_name}: {len(renamed)} column name(s) had surrounding "
            f"whitespace and are saved without it: {renamed}"
        )
    if merged:
        Log.warn(
            f"[whitespace] {type_name}: column(s) that differ from another column only by "
            f"surrounding whitespace were joined into it (no row had a different value in "
            f"both): {merged}"
        )
    if kept:
        Log.warn(
            f"[whitespace] {type_name}: column name(s) that differ from another column "
            f"only by surrounding whitespace are saved AS THEY ARE, because some row holds "
            f"a DIFFERENT value in each (or they are a dict's keys) and one of the two "
            f"would be lost: {sorted(kept.items())}. Rename or remove one in the source."
        )
    if values:
        Log.warn(
            f"[whitespace] {type_name}: schema key value(s) had surrounding whitespace "
            f"and are saved without it: "
            + ", ".join(f"{k}={old!r} -> {new!r}" for (k, old), new in list(values.items())[:20])
            + (f" (+{len(values) - 20} more)" if len(values) > 20 else "")
        )
    return out


class BatchSaveMixin:
    """DatabaseManager: saving many records in one batch — validate, plan the rows, resolve schema ids, insert, and log the timings."""

    def save_batch(
        self: "DatabaseManager",
        variable_class: type[BaseVariable],
        data_items: list[tuple[Any, dict]],
        profile: bool = False,
        skipped: "dict[int, str] | None" = None,
        as_saved: "list | None" = None,
    ) -> list[str]:
        """
        Save a list of (data_value, metadata_dict) pairs for a single variable type.

        THE save: every save goes through here. ``DatabaseManager.save`` (a
        direct ``Var.save``) is this with one item.

        Amortizes setup work (registration, table creation) and batches SQL
        operations using DataFrame-based inserts for speed.

        Data is deduplicated by record_id (same content → same record_id → stored once).
        Every call appends a (record_id, timestamp) save-event row to _record_save.
        A record nothing produced (no ``__invocation_id``: a direct save) gets
        its non-schema kwargs anchored in the graph (``record_direct_save``).

        Two phases: :meth:`_plan_batch_rows` (metadata canonicalization, type
        reconciliation, record ids and storage rows, as a
        :class:`BatchRows`), then ``RecordStore.write_batch_rows`` (the inserts,
        in one re-entrant transaction).

        Args:
            variable_class: The BaseVariable subclass to save as
            data_items: List of (data_value, flat_metadata_dict) tuples
            profile: If True, print phase-by-phase timing summary
            skipped: if given, filled with ``{slot: reason}`` for every item
                that was not stored (``missing keys ['Fz']``, ...), so a
                caller can report it (``for_each`` puts it in the run report).
            as_saved: if given, extended with each item's value as it is
                stored (names without surrounding whitespace, two spellings
                of one column joined), in input order. ``for_each`` checks
                THESE for anomalies, not the values it handed in: a column
                that only existed before the join is not part of the record.

        Returns:
            List of record_ids for each saved item (in input order), None in
            the slot of a record that was skipped.
        """
        if not data_items:
            return []
        # One transaction: columns the plan adds to the table are undone with
        # the rows when the save fails (re-entrant inside a for_each save).
        with self._duck.transaction(f"save_batch({variable_class.__name__})"):
            rows = self._plan_batch_rows(variable_class, data_items)
            if rows.writable:
                self.record_store.write_batch_rows(rows)
        if rows.writable:
            self._log_batch_timings(rows, profile)
        out = rows.aligned_record_ids()
        if as_saved is not None:
            as_saved.extend(rows.named_values)
        if skipped is not None:
            for i, rid in enumerate(out):
                if rid is None:
                    skipped[i] = rows.skip_reasons.get(i, "not stored (the batch had no usable columns)")
        return out

    def _plan_batch_rows(
        self: "DatabaseManager",
        variable_class: type[BaseVariable],
        data_items: list[tuple[Any, dict]],
    ) -> "BatchRows":
        """Everything a batch save decides before its inserts.

        Canonicalizes declared-numeric schema keys, converts custom-serialized
        values, infers and reconciles the column types,
        skips records that do not fit the batch schema, prepares the table,
        resolves schema ids, and computes each record's content hash, record
        id and storage row. Raises a duplicate-location error before anything
        is written for two different records of one variant at one location.
        """
        n_original = len(data_items)

        # Declared-numeric schema keys canonicalize at every DB entry point —
        # this covers the MATLAB bridge (save_batch_bridge) as well as the
        # Python for_each save path with one seam.
        if self.dataset_schema_key_types:
            data_items = [(d, self.canonicalize_metadata(m)) for d, m in data_items]

        timings: dict = {}
        t0 = time.perf_counter()
        table_name = self._ensure_registered(variable_class)
        type_name = variable_class.__name__
        rows = BatchRows(
            variable_class=variable_class,
            table_name=table_name,
            n_original=n_original,
            timings=timings,
            t0=t0,
        )

        # Values the MATLAB bridge can hand over as array.array become numpy
        # arrays before anything is typed or hashed.
        data_items = _array_values_as_numpy(type_name, data_items)

        # --- Custom serialization (to_db/from_db): convert first, then batch ---
        # Every item becomes its to_db() frame BEFORE any hashing or SQL, so the
        # rest of the batch (hashing, record ids, dedup, one bulk insert, the
        # _record/_record_save rows) runs on stored frames exactly as `save`
        # as any stored table: the columnar ("custom": True) table. Loads then hand each
        # record's frame to from_db (_deserialize_custom_subdf).
        rows.is_custom = self._has_custom_serialization(variable_class)
        # Names without surrounding whitespace, before anything is typed or
        # hashed. A custom class's value is its own business (its to_db()
        # names the columns): only its metadata is trimmed.
        data_items = _names_trimmed(
            type_name, data_items, list(self.dataset_schema_keys), data_names=not rows.is_custom
        )
        # The value each record IS, for whoever looks at what was saved (the
        # anomaly findings): still one per caller slot here.
        rows.named_values = [d for d, _ in data_items]
        if rows.is_custom:
            _t = time.perf_counter()
            data_items = [
                (self._custom_storage_frame(variable_class(d)), m)
                for d, m in data_items
            ]
            timings["to_db"] = time.perf_counter() - _t
            Log.debug(
                f"save_batch({type_name}): custom serialization, to_db() on "
                f"{len(data_items)} item(s) in {timings['to_db']:.3f}s"
            )

        first_data = self._batch_reference_schema(rows, data_items)
        # No usable schema anywhere (e.g. every record is an empty dict): there
        # is nothing to store. Skip the whole batch rather than create an
        # empty-column table or write contentless rows.
        if not rows.data_col_types and not rows.is_dataframe:
            Log.warn(
                f"[batch_save] {type_name}: no usable data schema in any of "
                f"{len(data_items)} record(s) (all empty); nothing saved."
            )
            return rows

        col_types_str = ", ".join(f"{c}: {t}" for c, t in rows.data_col_types.items())
        Log.debug(
            f"save_batch({type_name}): {len(data_items)} items, "
            f"mode={rows.dtype_meta.get('mode', 'single_column')}, "
            f"data: {_describe_data(first_data)}, "
            f"DuckDB columns: [{col_types_str}]"
        )

        data_items = self._validate_batch_items(rows, data_items)
        if not data_items:
            return rows
        if has_own_fields(rows.dtype_meta):
            self._describe_own_fields(rows, data_items)

        # Two different records of one variant at one location: refuse the
        # save before anything (table, schema ids, rows) is written.
        self._check_duplicate_locations(type_name, data_items)
        self._prepare_batch_table(rows, data_items, first_data)
        timings["setup"] = time.perf_counter() - t0

        all_nested = self._resolve_batch_schema_ids(rows, data_items)
        self._compute_batch_rows(rows, data_items, all_nested)
        rows.writable = True
        return rows

    def _batch_reference_schema(
        self: "DatabaseManager", rows: "BatchRows", data_items: list
    ) -> Any:
        """Infer the batch's column types from its first usable item, into
        ``rows``; returns that reference item's value."""
        type_name = rows.variable_class.__name__
        first_data = data_items[0][0]
        if not rows.is_custom and is_empty_table(first_data):
            # An empty frame (pd.DataFrame(), or 0 rows) must not define the
            # table: zero columns made CREATE TABLE fail, or a stored table's
            # column set "change". The first non-empty frame does; the empty
            # ones are skipped by _validate_batch_items.
            first_data = next(
                (d for d, _ in data_items if not is_empty_table(d)), first_data
            )
            Log.debug(
                f"save_batch({type_name}): first record is an empty table; "
                f"reference schema taken from "
                + ("the first non-empty one" if not is_empty_table(first_data) else
                   "nothing (every record is empty)")
            )
        if rows.is_custom:
            rows.data_col_types = {c: str(first_data[c].dtype) for c in first_data.columns}
            rows.dtype_meta = {"custom": True}
        else:
            # Every record has a say in the types: a blank first subject (a
            # spread CSV), or a field that is one row here and two there.
            rows.data_col_types, rows.dtype_meta = infer_data_columns(
                first_data, more_values=[d for d, _ in data_items[1:]], variable=type_name
            )
        rows.is_dataframe = rows.dtype_meta.get("mode") == "dataframe"

        # Reference-schema selection: a leading degenerate record (e.g. an
        # empty dict -> no columns) must not define the table schema. Fall back
        # to the first record that yields a usable (non-empty) schema. The
        # degenerate record itself is caught by the validation pass.
        if not rows.data_col_types and not rows.is_dataframe and not rows.is_custom:
            for _dv, _ in data_items:
                _ct, _dm = infer_data_columns(
                    _dv, more_values=[d for d, _ in data_items], variable=type_name
                )
                if _ct:
                    first_data = _dv
                    rows.data_col_types, rows.dtype_meta = _ct, _dm
                    rows.is_dataframe = rows.dtype_meta.get("mode") == "dataframe"
                    break
        return first_data

    def _validate_batch_items(
        self: "DatabaseManager", rows: "BatchRows", data_items: list
    ) -> list:
        """The items that fit the batch's columns; the rest are skipped.

        A single record whose value doesn't fit the batch's columns (empty
        dict, text where the column is numeric, etc.) would abort the atomic batch insert and lose ALL saves
        in the batch. Skip such records with a clear per-record warning and
        persist the rest. ``rows.valid_orig_idx`` maps each kept item back to
        its slot in the caller's list, so the returned record ids stay
        aligned (None in each skipped slot).

        DataFrame mode stores one DuckDB row per frame row with its own
        empty-frame handling, so it is left unvalidated here to avoid
        false-positive skips (e.g. an empty frame inferring VARCHAR columns).
        """
        type_name = rows.variable_class.__name__
        if rows.is_dataframe:
            # An EMPTY frame (no rows) has nothing to store: written, it was a
            # record with no data rows. for_each already turns an empty return
            # into "no output" (scifor.outputs.is_empty_table); this catches
            # every other caller of save_batch.
            valid_items = []
            for _idx, (_dv, _fm) in enumerate(data_items):
                if is_empty_table(_dv):
                    rows.skipped = True
                    rows.skip_reasons[_idx] = "the table is empty (no rows)"
                    _meta_str = (
                        ", ".join(
                            f"{k}={v}" for k, v in _fm.items() if not str(k).startswith("__")
                        )
                        or f"item #{_idx}"
                    )
                    Log.warn(
                        f"[batch_save] {type_name}: SKIPPED record ({_meta_str}) — "
                        f"the table is empty (no rows); nothing to save"
                    )
                    continue
                valid_items.append((_dv, _fm))
                rows.valid_orig_idx.append(_idx)
            return valid_items
        valid_items = []
        for _idx, (_dv, _fm) in enumerate(data_items):
            if rows.is_custom:
                # One table per variable: every to_db() frame in the batch
                # must have the first frame's columns, in order.
                _reason = (
                    None
                    if list(_dv.columns) == list(rows.data_col_types)
                    else f"to_db() columns {list(_dv.columns)} differ from "
                    f"the batch's {list(rows.data_col_types)}"
                )
            else:
                _reason = record_schema_mismatch(_dv, rows.data_col_types, rows.dtype_meta)
            if _reason is None:
                valid_items.append((_dv, _fm))
                rows.valid_orig_idx.append(_idx)
                continue
            rows.skipped = True
            rows.skip_reasons[_idx] = _reason
            _meta_str = (
                ", ".join(f"{k}={v}" for k, v in _fm.items() if not str(k).startswith("__"))
                or f"item #{_idx}"
            )
            Log.warn(
                f"[batch_save] {type_name}: SKIPPED record ({_meta_str}) — "
                f"incompatible with batch schema and NOT saved: {_reason}"
            )
        if not valid_items:
            Log.warn(
                f"[batch_save] {type_name}: all {rows.n_original} record(s) "
                f"incompatible with the batch schema; nothing saved."
            )
        return valid_items

    def _describe_own_fields(self: "DatabaseManager", rows: "BatchRows", data_items: list) -> None:
        """Say which fields the batch's structs do not share. When records
        were skipped, the columns are taken again from the ones left: a field
        only a skipped record had is no column."""
        type_name = rows.variable_class.__name__
        if rows.skipped:
            values = [d for d, _ in data_items]
            rows.data_col_types, rows.dtype_meta = infer_data_columns(
                values[0], more_values=values[1:], variable=type_name
            )
            if not has_own_fields(rows.dtype_meta):
                return
        having = dict.fromkeys(rows.dtype_meta["columns"], 0)
        for data, _ in data_items:
            for field in stored_cells(data, rows.dtype_meta).columns:
                having[field] = having.get(field, 0) + 1
        partial = {f: n for f, n in having.items() if n < len(data_items)}
        Log.warn(
            f"[save] {type_name}: fields differ between the {len(data_items)} record(s) of this "
            f"save; each record keeps its own. Records that have it, per field not in all: {partial}"
        )

    def _prepare_batch_table(self: "DatabaseManager", rows: "BatchRows", data_items: list, first_data: Any) -> None:
        """Check the batch against the variable's stored columns (a variable
        keeps the columns of its first save), reconcile column
        types, and create the data table on a variable's first save."""
        variable_class = rows.variable_class
        table_name = rows.table_name
        if rows.is_custom:
            self._ensure_columnar_table(table_name, variable_class, first_data)
            return
        self._check_column_set(
            table_name, variable_class, list(rows.data_col_types), dtype_meta=rows.dtype_meta
        )
        values = [d for d, _ in data_items]
        rows.data_col_types, rows.dtype_meta = self._reconcile_column_types(
            table_name, variable_class, rows.data_col_types, rows.dtype_meta, values
        )
        if self._duck.table_exists(table_name):
            return
        data_cols_sql = ", ".join(f'"{col}" {dtype}' for col, dtype in rows.data_col_types.items())
        record_id_col = (
            "record_id VARCHAR NOT NULL" if rows.is_dataframe else "record_id VARCHAR PRIMARY KEY"
        )
        self._duck.execute(f'''
            CREATE TABLE "{table_name}" (
                {record_id_col},
                {data_cols_sql}
            )
        ''')
        self._create_variable_view(variable_class)

    def _resolve_batch_schema_ids(self: "DatabaseManager", rows: "BatchRows", data_items: list) -> list:
        """Split each item's metadata and resolve every distinct schema
        location to its schema id (one batch query). Returns the split
        metadata per item; the ids land in ``rows.schema_ids``."""
        t1 = time.perf_counter()
        all_nested = []
        unique_schema_combos: dict = {}  # {combo_key: schema_keys_dict}
        for _data_val, flat_meta in data_items:
            # Drop transient for_each bookkeeping that must not become a
            # version key: __branch_params (derived from the graph). The
            # record's producing invocation is a version key on purpose —
            # `__invocation_id`, stamped by the save path — so identical
            # content from different inputs, code or options is a different
            # record; the edges themselves travel typed on the GraphRecord.
            flat_meta_cleaned = {k: v for k, v in flat_meta.items() if k != "__branch_params"}
            nested = self._split_metadata(flat_meta_cleaned)
            self._refuse_listed_keys(nested["schema"], rows.variable_class.__name__)
            all_nested.append(nested)
            combo_key = self._schema_combo_key(nested.get("schema", {}))
            if combo_key is not None and combo_key not in unique_schema_combos:
                unique_schema_combos[combo_key] = nested.get("schema", {})
        rows.timings["split_metadata"] = time.perf_counter() - t1

        t2 = time.perf_counter()
        self._forget_schema_key_kinds()
        rows.schema_ids = self._duck.batch_get_or_create_schema_ids(
            {
                k: {col: schema_str(v) for col, v in vals.items()}
                for k, vals in unique_schema_combos.items()
            }
        )
        rows.unique_schemas = len(unique_schema_combos)
        rows.timings["schema_resolution"] = time.perf_counter() - t2
        return all_nested

    def _schema_combo_key(self: "DatabaseManager", schema_keys: dict) -> "tuple | None":
        """The key set and values naming one schema location, or None for a
        record at no location (schema id 0). Order-free: a location is its
        key SET (plan-order-free-keys.md, stage B)."""
        named = {k: v for k, v in schema_keys.items() if k in self.dataset_schema_keys}
        if not named:
            return None
        return tuple(sorted((k, schema_str(v)) for k, v in named.items()))

    def _compute_batch_rows(self: "DatabaseManager", rows: "BatchRows", data_items: list, all_nested: list) -> None:
        """Per-record content hash, record id, storage row and ``_record``
        row (no SQL)."""
        type_name = rows.variable_class.__name__
        schema_version = rows.variable_class.schema_version
        timings = rows.timings
        t4 = time.perf_counter()
        timestamp = datetime.now().isoformat()

        # Arrow fast path for multi_column mode of 1-D arrays: indexes
        # `data_val[col]` per column, which only works when data_val is a dict.
        # Single-column mode stores data_val as a bare ndarray/scalar, so it
        # falls through to the generic value_to_storage_row path.
        if not rows.is_dataframe and rows.dtype_meta.get("mode") == "multi_column":
            col_metas = rows.dtype_meta.get("columns", {})
            own_fields = has_own_fields(rows.dtype_meta) and not rows.dtype_meta.get("nested")
            if _pyarrow_available() and all(
                m.get("python_type") == "ndarray" and m.get("ndim", 1) == 1
                for m in col_metas.values()
            ) and all(
                # Anything else (a lone number, a blank, a nested struct) is
                # converted by value_to_storage_row.
                (isinstance(d.get(c), np.ndarray) and d[c].ndim == 1)
                or (own_fields and c not in d)  # not a field of this record
                for d, _ in data_items for c in col_metas
            ):
                rows.arrow_columns = {col: [] for col in rows.data_col_types}

        t4_hash = 0.0
        # Which DataFrame serialization path the hashes took (F30): "fast"
        # skips pandas' per-column Series; "reference" is the public-API path
        # (unaddressable frames, or a signature whose fast path disagreed).
        frames_before = frame_path_counts()
        t4_record_id = 0.0
        t4_storage = 0.0
        t4_meta = 0.0
        # DataFrames are converted to storage rows in bulk after the loop.
        # Per-row dataframe_to_storage_rows (54 iloc calls × 7k records) was
        # the dominant cost; bulk_df_to_storage_rows processes column-by-column.
        df_bulk: list = []
        df_bulk_rids: list = []

        for i, (data_val, _flat_meta) in enumerate(data_items):
            combo_key = self._schema_combo_key(all_nested[i].get("schema", {}))
            schema_id = rows.schema_ids[combo_key] if combo_key is not None else 0

            _t = time.perf_counter()
            content_hash = canonical_hash(data_val)
            t4_hash += time.perf_counter() - _t
            if i == 0:
                _log_first_content_hash(type_name, data_val, content_hash)

            _t = time.perf_counter()
            record_id = generate_record_id(
                class_name=type_name,
                schema_version=schema_version,
                content_hash=content_hash,
                metadata=all_nested[i],
            )
            rows.record_ids.append(record_id)
            t4_record_id += time.perf_counter() - _t

            _t = time.perf_counter()
            if rows.arrow_columns is not None:
                for col in rows.data_col_types:
                    rows.arrow_columns[col].append(
                        list(data_val) if col == OWN_FIELDS_COLUMN else data_val.get(col)
                    )
            elif rows.is_custom:
                rows.custom_frames.append((record_id, data_val))
            elif rows.is_dataframe:
                df_bulk.append(data_val)
                df_bulk_rids.append(record_id)
            else:
                storage_values = value_to_storage_row(data_val, rows.dtype_meta)
                rows.data_rows.append((record_id,) + tuple(storage_values))
            t4_storage += time.perf_counter() - _t

            _t = time.perf_counter()
            rows.metadata_rows.append(
                (record_id, timestamp, type_name, schema_id, content_hash, schema_version)
            )
            rows.direct_kwargs.append(_direct_save_kwargs(all_nested[i].get("version", {})))
            t4_meta += time.perf_counter() - _t

        if df_bulk:
            _t = time.perf_counter()
            rows.data_rows = bulk_df_to_storage_rows(df_bulk, df_bulk_rids, rows.dtype_meta)
            t4_storage += time.perf_counter() - _t

        timings["per_row_hashing"] = time.perf_counter() - t4
        timings["canonical_hash"] = t4_hash
        frames_after = frame_path_counts()
        rows.hash_paths = (
            f"hash frames fast={frames_after['fast'] - frames_before['fast']} "
            f"reference={frames_after['reference'] - frames_before['reference']}"
        )
        timings["record_id"] = t4_record_id
        timings["storage_row"] = t4_storage
        timings["meta_row"] = t4_meta
        n_direct = sum(1 for kw in rows.direct_kwargs if kw)
        if n_direct:
            Log.debug(
                f"save_batch({type_name}): {n_direct} direct-save record(s) "
                f"carry non-schema kwargs, anchored in the graph on write"
            )

    def _log_batch_timings(self: "DatabaseManager", rows: "BatchRows", profile: bool) -> None:
        """The phase breakdown of one batch save.

        At INFO, not DEBUG. This path is measured in tens of seconds on
        payload-heavy batches (77.3s for 419 RawEMG records, 2026-09-13) and a
        single opaque total gives no way to tell hashing from inserts from the
        commit. ~18 phases is far too many for one readable line, so the INFO
        line carries the costliest few and every phase still gets its DEBUG
        line.
        """
        type_name = rows.variable_class.__name__
        n = len(rows.record_ids)
        if rows.is_custom:
            n_total_rows = sum(len(_df) for _, _df in rows.custom_frames)
        elif rows.arrow_columns is not None:
            n_total_rows = len(rows.record_ids)
        else:
            n_total_rows = len(rows.data_rows)
        Log.timings(
            f"save_batch({type_name})",
            rows.timings,
            extra=(
                f"{n} items ({rows.n_new} new rows, {n_total_rows} total storage rows), "
                f"{rows.unique_schemas} schemas, {rows.hash_paths}, "
                f"serialization={'custom' if rows.is_custom else 'native'}"
            ),
            top=6,
        )
        if profile:
            print(f"\n--- save_batch() profile ({n} items, {rows.unique_schemas} unique schemas) ---")
            for phase, elapsed in rows.timings.items():
                print(f"  {phase:30s} {elapsed:8.3f}s")
            print()
