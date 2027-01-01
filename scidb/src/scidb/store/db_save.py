"""DatabaseManager: what every save shares — registration, duplicate-location and column-set checks, the data table's shape, stored column types — and ``save``, a batch save of one record (the batch is in db_save_batch.py).

Moved verbatim out of database.py (grug follow-up): DatabaseManager inherits
this mixin, so every method is still `db.<name>`. Each method's `self` is
annotated as DatabaseManager, so the IDE knows its attributes.
"""

from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import time
import warnings
from importlib import metadata
from sciduckdb import commit_log
from scidb.model.exceptions import NotRegisteredError
from scidb.model.log import Log
from scidb.model.variable import BaseVariable
from scidb.store.db_helpers import _colliding_locations
from scidb.store.db_helpers import _sample_values
from sciduckdb import blank_vector_sql
from sciduckdb import column_type_change
from sciduckdb import deepen_sql
from sciduckdb import is_matrix_cell
from sciduckdb import merged_column_meta
from sciduckdb import row_length
from sciduckdb import storage_column_types
from sciduckdb import stored_cells
from sciduckdb import has_own_fields
from sciduckdb import names_differing_by_case
from sciduckdb import OWN_FIELDS_COLUMN
from sciduckdb import OWN_FIELDS_TYPE
from sciduckdb import stored_tz_companions
from sciduckdb import without_own_fields
from sciduckdb import tz_companions
from sciduckdb import user_column_types
from sciduckdb import widened_type
from typing import Any

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager


# Hoisted from function bodies (grug follow-up): no cycle, and already
# loaded by `import scidb`, so this changes neither import order risk nor cost.
from scidb.model.exceptions import ColumnSetChangedError
from scidb.model.exceptions import ColumnTypeChangedError
from scidb.model.exceptions import DuplicateLocationError
from scidb.store.db_helpers import _ordered_data_columns
from scidb.store.emptiness import is_empty
from scidb.store.record_exclusion import excluded_sql
class SaveMixin:
    """DatabaseManager: what every save shares, and ``save`` (one record through ``save_batch``)."""

    def _check_duplicate_locations(
        self: "DatabaseManager", type_name: str, data_items: "list[tuple[Any, dict]]"
    ) -> None:
        """Raise DuplicateLocationError when the batch puts two different
        records of one variant at one location (rule: _colliding_locations)."""
        schema_keys = list(self.dataset_schema_keys)
        collisions, stats = _colliding_locations(data_items, schema_keys)
        Log.debug(
            f"save_batch({type_name}): {stats['items']} item(s) -> "
            f"{stats['locations']} location(s), {stats['variant_groups']} "
            f"variant group(s), {stats['no_location']} without schema keys, "
            f"{len(collisions)} duplicate location(s)"
        )
        if not collisions:
            return

        Log.warn(
            f"[batch_save] {type_name}: {len(collisions)} location(s) with more "
            f"than one different record in one save; refusing the save: "
            + "; ".join(
                f"{c['location']} x{c['count']} differ in {c['differing_columns']}"
                for c in collisions
            )
        )
        data_columns: list[str] = []
        for data, _meta in data_items:
            for column in _ordered_data_columns(data):
                if column not in data_columns:
                    data_columns.append(column)
        raise DuplicateLocationError(
            type_name,
            collisions,
            schema_keys,
            data_columns=data_columns,
            dataset_empty=is_empty(self),
        )

    def _check_column_set(
        self: "DatabaseManager",
        table_name: str,
        variable_class: type[BaseVariable],
        columns,
        *,
        dtype_meta: dict | None = None,
    ) -> None:
        """The one owner of "may this save write these data columns into the
        variable's existing table". Call it before the create-if-missing
        block of every save path.

        Same columns: nothing to do. Structs whose fields differ from the
        stored structs': fine, each record keeps its own fields (user decision
        2026-12-31); a WARN names them, and ``_reconcile_column_types`` adds
        the new columns. Anything else with different columns:
        - the table holds no rows (every record was deleted): drop it and its
          view, so the caller's create-if-missing builds it with the new
          columns. Nothing is lost, and it is what makes "delete the old
          records and run again" work;
        - the table holds records: raise ColumnSetChangedError, naming the
          columns and the two ways out. Before 2026-10-01 a NEW column failed
          as an opaque DuckDB Binder Error, and a MISSING one silently
          overwrote the variable's column list, so old records loaded
          without their columns.

        A datetime column's ``__tz`` zone companion (``dtype_meta``'s
        datetime columns, sciduckdb.datetimes) is not a column of its own
        here: when this save turns a still-empty column into a datetime one,
        ``_reconcile_column_types`` adds the companion.
        """
        type_name = variable_class.__name__
        stored_types = self.stored_data_column_types(table_name)
        existing = list(stored_types)
        new = without_own_fields(str(c) for c in columns)
        structs = (dtype_meta or {}).get("mode") == "multi_column"
        if structs and (same := names_differing_by_case([*existing, *new])):
            err = ValueError(
                f"{type_name}: field names that differ only by case "
                f"{[f'{a} / {b}' for a, b in same]}. The database takes them for one "
                f"column, so nothing was saved. Give the field one spelling in every record."
            )
            Log.error(f"[save] {err}")
            raise err
        if not existing and not self._duck.table_exists(table_name):
            return  # a table WITHOUT data columns (an empty first save) is rebuilt below
        if set(existing) == set(new):
            return
        # This save's companions and the stored ones: a datetime column
        # meeting non-datetime values is a TYPE question, answered (and
        # refused) by _reconcile_column_types, not a column-set change.
        companions = set(tz_companions(dtype_meta)) | set(
            stored_tz_companions(stored_types)
        )
        if companions and (set(existing) - companions) == (set(new) - companions):
            Log.debug(
                f"[save] {variable_class.__name__}: column set matches; only "
                f"datetime zone column(s) differ "
                f"({sorted((set(new) ^ set(existing)) & companions)}), "
                f"reconciled with the column types"
            )
            return
        added = [c for c in new if c not in set(existing)]
        removed = [c for c in existing if c not in set(new)]
        n_existing = self._duck.fetchall(
            f'SELECT COUNT(DISTINCT record_id) FROM "{table_name}"'
        )[0][0]
        if n_existing == 0:
            Log.info(
                f"[save] {type_name}: its table is empty, so it is rebuilt with "
                f"this save's columns ({len(added)} new, {len(removed)} dropped)"
            )
            self._duck.execute(
                f'DROP VIEW IF EXISTS "{variable_class.view_name()}"'
            )
            self._duck.execute(f'DROP TABLE "{table_name}"')
            return

        if structs and (self.get_dtype_meta(type_name) or {}).get("mode") == "multi_column":
            added, removed = ([c for c in cs if c not in companions] for cs in (added, removed))
            # A set of fields some stored record already has is nothing new.
            known = not added and has_own_fields(self.get_dtype_meta(type_name)) and any(
                set(fields) == set(new) - companions
                for (fields,) in self._duck.fetchall(
                    f'SELECT DISTINCT "{OWN_FIELDS_COLUMN}" FROM "{table_name}"'
                )
            )
            (Log.info if known else Log.warn)(
                f"[save] {type_name}: fields differ between records: {len(added)} new "
                f"{added}, {len(removed)} not in this save {removed}. Each record keeps its "
                f"own fields; the {n_existing} stored record(s) are unchanged. If a field was "
                f"renamed by mistake, fix the function and run again."
            )
            return

        err = ColumnSetChangedError(type_name, added, removed, n_existing)
        Log.error(f"[save] {err}")
        raise err

    def _create_variable_view(self: "DatabaseManager", variable_class: type[BaseVariable]):
        """Create a view joining a variable table with _schema via _record.

        ``schema_id`` comes straight from the content-addressed ``_record``
        entity and ``excluded`` from ``_record_exclusion`` (WP A5) (one row per record_id), so no
        latest-by-timestamp CTE over the save-event log is needed.
        """
        table_name = variable_class.table_name()
        view_name = variable_class.view_name()
        self._duck.execute(
            variable_view_sql(self._duck, view_name, table_name, self.dataset_schema_keys)
        )
        from scidb.store.key_names import same_name_pairs

        columns = [
            row[0]
            for row in self._duck.fetchall(
                "SELECT column_name FROM information_schema.columns WHERE table_name = ?",
                [table_name],
            )
        ]
        pairs = same_name_pairs(columns, self.dataset_schema_keys)
        if pairs:
            # The database reads `Group` and `group` as one column name, so
            # in the view it renames the key column (`group_1`). scidb's own
            # readers never go through the view; this is for SQL written by hand.
            Log.warn(
                f"[save] {variable_class.__name__}: data column(s) named like a schema key but "
                f"for case {pairs}. In the view \"{view_name}\" the database renames each such "
                "key column (for example group_1). Rename the data column to avoid this."
            )

    def _save_record_event(
        self: "DatabaseManager",
        record_id: str,
        timestamp: str,
    ) -> None:
        """Append a save-event row to ``_record_save``. Always inserts (audit trail).

        The record's type/schema/content metadata is carried by the ``_record``
        entity row (written alongside by the caller), not here.
        """
        Log.debug(
            f"_save_record_event: record_id={record_id[:12]}, timestamp={timestamp}"
        )
        self._duck.execute(
            """
            INSERT INTO _record_save (record_id, timestamp)
            VALUES (?, ?)
            ON CONFLICT (record_id, timestamp) DO NOTHING
            """,
            [record_id, timestamp],
        )

    def stored_data_columns(self: "DatabaseManager", table_name: str) -> list[str]:
        """The data columns of a variable's ``<Type>_data`` table, in stored
        order (``record_id`` excluded); ``[]`` when the table does not exist.

        The one owner of reading them: ``_check_column_set`` compares a save
        against them, and the MATLAB bridge uses them to tell a custom
        (``to_db``) record's stored columns from the metadata columns of a
        loaded input (``scimatlab.bridge.codec_storage_columns``).
        """
        return list(self.stored_data_column_types(table_name))

    def stored_data_column_types(self: "DatabaseManager", table_name: str) -> dict[str, str]:
        """``{column: DuckDB type}`` of a variable's ``<Type>_data`` table, in
        stored order (``record_id`` and the hidden own-fields column excluded);
        ``{}`` when it does not exist.
        The one reader of the stored columns (``stored_data_columns`` is its
        key view)."""
        if not self._duck.table_exists(table_name):
            return {}
        return {
            row[0]: row[1]
            for row in self._duck.fetchall(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_name = ? AND column_name NOT IN ('record_id', ?) "
                "ORDER BY ordinal_position",
                [table_name, OWN_FIELDS_COLUMN],
            )
        }

    def _stored_empty_columns(
        self: "DatabaseManager", table_name: str, col_types: dict[str, str]
    ) -> set[str]:
        """Which of ``col_types`` hold no value in any stored row (all NULL,
        or NaN in a float column) — one aggregate query. The stored DATA is
        the owner of "is this column's type still undecided"; no flag is
        persisted that could disagree with it."""
        if not col_types:
            return set()
        exprs = []
        for col, ddb_type in col_types.items():
            cond = f'"{col}" IS NOT NULL'
            if ddb_type.strip().upper() in ("DOUBLE", "FLOAT", "REAL"):
                cond += f' AND NOT isnan("{col}")'
            exprs.append(f"COUNT(*) FILTER (WHERE {cond})")
        counts = self._duck.fetchall(
            f'SELECT {", ".join(exprs)} FROM "{table_name}"'
        )[0]
        return {col for col, n in zip(col_types, counts) if n == 0}

    def _stored_row_lengths(
        self: "DatabaseManager", source: str, col: str, ddb_type: str
    ) -> set[int]:
        """The distinct column counts of a stored matrix column, or lengths
        of a stored vector column, read from the data; blanks do not count.
        ``source``: a quoted table name, or ``read_parquet(...)``."""
        if ddb_type.strip().endswith("[][]"):
            expr, keep = f'len("{col}"[1])', f'len("{col}") > 0'
        else:
            element = ddb_type.replace("[]", "").strip().upper()
            expr = f'len("{col}")'
            keep = f'len("{col}") > 0 AND NOT coalesce({blank_vector_sql(col, element)}, FALSE)'
        return {
            n for (n,) in self._duck.fetchall(
                f'SELECT DISTINCT {expr} FROM {source} WHERE {keep}'
            ) if n
        }

    def _shape_change(
        self: "DatabaseManager", table_name: str, col: str, change: str,
        s_type: str, in_type: str, s_meta: "dict | None", cells: list,
    ) -> str:
        """``change`` (``"wrap"`` / ``"deepen"``, sciduckdb
        ``column_type_change``) once the data has been looked at: a number
        always becomes a vector of length 1, a vector becomes a row of a
        matrix only when its length is the one column count all the matrices
        share, stored and incoming. ``cells``: this save's values of ``col``."""
        if change == "wrap" and (s_meta or {}).get("python_type") != "ndarray":
            return "refuse"  # only an array column's cells are wrapped on save
        matrix_type = s_type if change == "wrap" else in_type
        if not matrix_type.strip().endswith("[][]"):
            return change
        stored = self._stored_row_lengths(f'"{table_name}"', col, s_type)
        incoming = {n for n in map(row_length, cells) if n}
        fits = len(stored | incoming) <= 1
        if not fits and change == "deepen" and not any(map(is_matrix_cell, cells)):
            # Vectors that only the fields beside them made matrices of; the
            # stored vectors say otherwise, and vectors fit as they are.
            change = "same"
        elif not fits:
            change = "refuse"
        Log.debug(
            f"[save] {table_name}.{col}: {in_type} into {s_type}: stored row "
            f"length(s) {sorted(stored)}, this save's {sorted(incoming)} -> {change}"
        )
        return change

    def _reconcile_column_types(
        self: "DatabaseManager",
        table_name: str,
        variable_class: type[BaseVariable],
        data_col_types: dict,
        dtype_meta: dict,
        values: list,
    ) -> tuple[dict, dict]:
        """The one owner of "may this save's column TYPES go into the
        variable's existing table". Call it right after ``_check_column_set``
        on every save path but a ``to_db`` one; store and upsert with what it
        returns. ``values``: the records of this save.

        Per column (rule for a column with values: sciduckdb
        ``column_type_change``):
        - this save is empty in it -> the stored type and metadata stand;
        - the stored column is still empty -> converted in place to this
          save's type (a blank first CSV load, values in a later one);
        - an element type that cannot hold the values (integers, then
          fractions) -> widened;
        - text column, numbers -> stored as text;
        - vector column, numbers / matrix column, vectors of the matrices'
          column count -> stored as vectors of length 1 / one-row matrices
          (MATLAB hands a 1x1 and a 1xN over that way: a save whose every
          trial has one stance, scistack-debug.log 2026-12-21);
        - the other order -> the column is converted one level deeper and its
          stored values wrapped the same way (user decision 2026-12-22);
        - otherwise -> ColumnTypeChangedError, before anything is changed.

        Returns the MERGED ``(data_col_types, dtype_meta)``: the stored type
        and metadata wherever they stand, so the ``_variables.dtype`` upsert
        never overwrites a decided column with this save's guess. History:
        scistack.log 2026-10-22, IP_SPINAL_STIMULATION blank then 'Y'.
        """
        if dtype_meta.get("custom"):
            return data_col_types, dtype_meta
        stored_types = self.stored_data_column_types(table_name)
        if not stored_types:
            return data_col_types, dtype_meta
        t0 = time.perf_counter()
        type_name = variable_class.__name__
        stored_meta = self.get_dtype_meta(type_name) or {}
        stored_metas = stored_meta.get("columns", {})
        in_metas = dict(dtype_meta.get("columns", {}))
        # Datetime zone companions follow their column (sciduckdb.datetimes):
        # judged through it, and re-derived from the merged metadata below.
        user_types = user_column_types(data_col_types, dtype_meta)

        changes = {}
        for col, in_type in user_types.items():
            s_type = stored_types.get(col)
            if s_type is None or in_metas.get(col, {}).get("empty"):
                continue
            change = column_type_change(s_type, in_type)
            kinds = (
                stored_metas.get(col, {}).get("python_type"),
                in_metas.get(col, {}).get("python_type"),
            )
            if change == "same" and kinds[0] != kinds[1] and (
                "ndarray_json" in kinds or kinds == ("str", "json_fallback")
            ):
                # Text and JSON share VARCHAR, but are not read back alike.
                change = "refuse"
            if change != "same" or stored_metas.get(col, {}).get("empty", col not in stored_metas):
                changes[col] = change

        frames: list = []
        if set(changes.values()) - {"same"}:
            frames = [stored_cells(v, dtype_meta) for v in values]
        blank: set = set()
        for col in list(changes):
            cells = [v for f in frames if col in f.columns for v in f[col].tolist()]
            if cells and all(
                v is None or (isinstance(v, float) and np.isnan(v)) for v in cells
            ):
                # A struct field or single value without a value in any record
                # of this save says nothing about the column.
                blank.add(col)
                del changes[col]
                continue
            in_type = user_types[col]
            if (
                changes[col] == "refuse" and in_type.endswith("[][]")
                and "[" not in stored_types[col] and not any(map(is_matrix_cell, cells))
            ):
                # Vectors that only the fields beside them made matrices of,
                # into a number column: vectors again, one level at a time.
                user_types[col] = in_type[:-2]
                in_metas[col] = {**in_metas[col], "ndim": 1}
                changes[col] = column_type_change(stored_types[col], user_types[col])
            if changes[col] in ("wrap", "deepen"):
                changes[col] = self._shape_change(
                    table_name, col, changes[col], stored_types[col],
                    user_types[col], stored_metas.get(col), cells,
                )
                if changes[col] == "same":  # they stay vectors
                    in_metas[col] = {**in_metas[col], "ndim": 1}
        empty = self._stored_empty_columns(
            table_name, {c: stored_types[c] for c in changes}
        )

        new_types = dict(user_types)
        new_metas = dict(in_metas)
        alters: list[tuple[str, str, str]] = []  # (column, new type, why)
        conflicts = []
        for col, in_type in user_types.items():
            s_type = stored_types.get(col)
            if s_type is None:
                continue
            s_meta = stored_metas.get(col)
            in_meta = in_metas.get(col, {})
            change = changes.get(col, "same")
            if col in empty and change != "deepen":
                if s_type.upper() != in_type.upper():
                    alters.append((col, in_type, "empty"))
                continue  # this save's type and metadata decide the column
            if change in ("widen", "deepen"):
                new_types[col] = widened_type(s_type, in_type)
                new_metas[col] = merged_column_meta(s_meta or in_meta, in_meta)
                alters.append((col, new_types[col], change))
                continue
            if in_meta.get("empty") or col in blank or change in (
                "same", "as_text", "wrap",
            ):
                new_types[col] = s_type
                if s_meta is not None and not s_meta.get("empty"):
                    decided = in_meta.get("empty") or col in blank or change != "same"
                    new_metas[col] = (
                        s_meta if decided else merged_column_meta(s_meta, in_meta)
                    )
                if change == "as_text":
                    Log.info(
                        f"[save] {type_name}: column {col} is stored as text; "
                        f"this save's {in_type} values are stored as text too"
                    )
                elif change == "wrap":
                    Log.info(
                        f"[save] {type_name}: column {col} is stored as {s_type}; "
                        f"each of this save's {in_type} values is stored as "
                        + ("a matrix of one row" if s_type.endswith("[][]")
                           else "a vector of length 1")
                    )
                continue
            conflicts.append(
                (col, s_type, in_type, _sample_values(frames, col))
            )

        if conflicts:
            n_existing = self._duck.fetchall(
                f'SELECT COUNT(DISTINCT record_id) FROM "{table_name}"'
            )[0][0]
            err = ColumnTypeChangedError(type_name, conflicts, n_existing)
            Log.error(f"[save] {err}")
            raise err

        if alters:
            self._duck.execute(
                f'DROP VIEW IF EXISTS "{variable_class.view_name()}"'
            )
            for col, new_type, why in alters:
                old_type = stored_types[col]
                using, note = "", (
                    f"widened {old_type} -> {new_type}: the stored type cannot "
                    f"hold this save's values"
                )
                if why == "empty":
                    using = f" USING CAST(NULL AS {new_type})"
                    note = (
                        f"was empty in every stored record; its type is now "
                        f"{new_type}, decided by this save's values"
                    )
                elif why == "deepen":
                    using = f" USING {deepen_sql(col, old_type, new_type)}"
                    n_rows = self._duck.fetchall(f'SELECT COUNT(*) FROM "{table_name}"')[0][0]
                    note = (
                        f"{old_type} -> {new_type} (stored column): this save has "
                        f"{user_types[col]} values, so each of the {n_rows} stored "
                        f"value(s) is now "
                        + ("a matrix of one row" if new_type.endswith("[][]")
                           else "a vector of length 1")
                    )
                self._duck.execute(
                    f'ALTER TABLE "{table_name}" ALTER COLUMN "{col}" '
                    f"SET DATA TYPE {new_type}{using}"
                )
                Log.info(f"[save] {type_name}: column {col} {note}")
            self._create_variable_view(variable_class)

        merged_meta = dict(dtype_meta)
        merged_meta["columns"] = new_metas
        if dtype_meta.get("mode") == "multi_column" and (
            has_own_fields(stored_meta) or has_own_fields(dtype_meta)
            or new_metas.keys() != stored_metas.keys()
        ):
            new_types, merged_meta = self._add_struct_fields(
                table_name, variable_class, stored_types, stored_meta, new_types, merged_meta
            )
            stored_types = self.stored_data_column_types(table_name)
        # A column that just became a datetime one (it was empty in every
        # stored record) gets its zone companion now; every other datetime
        # column has had one since its first save.
        missing_tz = [c for c in tz_companions(merged_meta) if c not in stored_types]
        if missing_tz:
            self._duck.execute(
                f'DROP VIEW IF EXISTS "{variable_class.view_name()}"'
            )
            for comp in missing_tz:
                self._duck.execute(
                    f'ALTER TABLE "{table_name}" ADD COLUMN "{comp}" VARCHAR'
                )
            self._create_variable_view(variable_class)
            Log.info(
                f"[save] {type_name}: added datetime zone column(s) {missing_tz} "
                f"(NULL = naive) for column(s) that are now datetimes"
            )

        Log.debug(
            f"[save] {type_name}: column types reconciled in "
            f"{time.perf_counter() - t0:.3f}s — {len(user_types)} column(s), "
            f"{len(changes)} checked against stored data, "
            f"{len(empty)} still empty, {len(alters)} altered, "
            f"{len(missing_tz)} zone column(s) added"
        )
        return storage_column_types(new_types, merged_meta), merged_meta

    def _add_struct_fields(
        self: "DatabaseManager",
        table_name: str,
        variable_class: type[BaseVariable],
        stored_types: dict,
        stored_meta: dict,
        types: dict,
        meta: dict,
    ) -> tuple[dict, dict]:
        """Make a struct variable's table hold records whose fields differ:
        add this save's new fields as columns, and the hidden column listing
        each record's own fields (``sciduckdb.own_fields``). The rows already
        stored get the columns they were saved with as that list (the DEFAULT),
        so they load as before. ``_check_column_set`` has allowed it.

        Returns the ``(types, meta)`` of the union: stored fields first, in
        stored order, so a field this save lacks keeps its type and metadata.
        """
        t0 = time.perf_counter()
        type_name = variable_class.__name__
        stored_metas = stored_meta.get("columns", {})
        stored_user = user_column_types(stored_types, stored_meta)
        order = [*stored_metas, *(c for c in meta["columns"] if c not in stored_metas)]
        union = {
            **meta,
            "own_fields": True,
            "columns": {c: meta["columns"].get(c) or stored_metas[c] for c in order},
        }
        if meta.get("nested") or stored_meta.get("nested"):
            union["nested"] = True
            union["path_map"] = {
                c: (meta.get("path_map") or {}).get(c)
                or (stored_meta.get("path_map") or {}).get(c)
                or [c]
                for c in order
            }
        union_types = {c: types.get(c) or stored_user[c] for c in order}

        added = {c: union_types[c] for c in order if c not in stored_types}
        add_list = not has_own_fields(stored_meta)
        if added or add_list:
            self._duck.execute(f'DROP VIEW IF EXISTS "{variable_class.view_name()}"')
            for col, ddb_type in added.items():
                self._duck.execute(f'ALTER TABLE "{table_name}" ADD COLUMN "{col}" {ddb_type}')
            if add_list:
                names = ", ".join("'" + c.replace("'", "''") + "'" for c in stored_metas)
                self._duck.execute(
                    f'ALTER TABLE "{table_name}" ADD COLUMN "{OWN_FIELDS_COLUMN}" '
                    f"{OWN_FIELDS_TYPE} DEFAULT [{names}]"
                )
            self._create_variable_view(variable_class)
            Log.info(
                f"[save] {type_name}: added field column(s) {added}"
                + (", and the list of each record's own fields" if add_list else "")
                + f" in {time.perf_counter() - t0:.3f}s"
            )
        return union_types, union

    def _ensure_columnar_table(
        self: "DatabaseManager",
        table_name: str,
        variable_class: type[BaseVariable],
        df: pd.DataFrame,
    ) -> None:
        """Create the columnar (``"custom": True``) data table from *df*'s
        columns if it does not exist yet; check the column set if it does.

        The one owner of the columnar table's shape, shared by ``save`` and
        ``save_batch`` so both paths store a custom-serialized variable alike.
        """
        self._check_column_set(table_name, variable_class, list(df.columns))
        if self._duck.table_exists(table_name):
            return
        col_defs = []
        for col in df.columns:
            dtype = df[col].dtype
            if pd.api.types.is_integer_dtype(dtype):
                ddb_type = "BIGINT"
            elif pd.api.types.is_float_dtype(dtype):
                ddb_type = "DOUBLE"
            elif pd.api.types.is_bool_dtype(dtype):
                ddb_type = "BOOLEAN"
            elif dtype == object:
                first_val = next(
                    (
                        v
                        for v in df[col]
                        if v is not None
                        and not (isinstance(v, float) and np.isnan(v))
                    ),
                    None,
                )
                if isinstance(first_val, np.ndarray) and np.issubdtype(
                    first_val.dtype, np.number
                ):
                    ddb_type = "DOUBLE[]"
                elif (
                    isinstance(first_val, list)
                    and len(first_val) > 0
                    and all(isinstance(x, (int, float)) for x in first_val)
                ):
                    ddb_type = "DOUBLE[]"
                else:
                    ddb_type = "VARCHAR"
            else:
                ddb_type = "VARCHAR"
            col_defs.append(f'"{col}" {ddb_type}')

        data_cols_sql = ", ".join(col_defs)
        self._duck.execute(f"""
            CREATE TABLE "{table_name}" (
                record_id VARCHAR NOT NULL,
                {data_cols_sql}
            )
        """)
        self._create_variable_view(variable_class)
        Log.debug(f"_ensure_columnar_table: created table '{table_name}'")

    def _custom_storage_frame(self: "DatabaseManager", variable: BaseVariable) -> pd.DataFrame:
        """The frame a custom-serialized *variable* is stored (and hashed) as:
        its ``to_db()`` result. THE owner of calling ``to_db`` on save, for
        both ``save`` and ``save_batch``; raises a ``TypeError`` naming the
        class when ``to_db`` does not return a DataFrame."""
        df = variable.to_db()
        if not isinstance(df, pd.DataFrame):
            raise TypeError(
                f"{type(variable).__name__}.to_db() must return a pandas "
                f"DataFrame, got {type(df).__name__}"
            )
        return df

    @staticmethod
    def _has_custom_serialization(variable_class: type) -> bool:
        """Check if a BaseVariable subclass overrides to_db or from_db."""
        return (
            "to_db" in variable_class.__dict__ or "from_db" in variable_class.__dict__
        )

    def _variable_names_for_validation(self: "DatabaseManager", what: str) -> "list[str] | None":
        """The variable names, or None when they cannot be read right now.

        For the display-only validation of `[aliases]` and `[colors]`, which
        Plot Studio reads lazily, sometimes after the GUI has released this
        connection. A closed connection is asked first (`SciDuck.is_open`)
        rather than queried: querying it made sciduckdb log an ERROR with a
        traceback for a case this code expects and handles (scistack.log
        2026-10-01 22:29, "Connection already closed!").

        The check and the query are one atomic step in sciduckdb
        (`list_variables_if_open`): checking `is_open` here and querying
        after left a window that a concurrent GUI request's close hit
        (scistack.log 2026-10-19 15:08:27).
        """
        duck = getattr(self, "_duck", None)
        if duck is None:
            Log.debug(f"[{what}] no connection; validation deferred to a later access")
            return None
        try:
            frame = duck.list_variables_if_open()
        except Exception as exc:  # a half-open database
            Log.debug(f"[{what}] variable names unavailable for validation: {exc}")
            return None
        if frame is None:
            Log.debug(f"[{what}] connection closed; validation deferred to a later access")
            return None
        return [str(name) for name in frame["variable_name"]]

    def register(self: "DatabaseManager", variable_class: type[BaseVariable]) -> None:
        """
        Register a variable type for storage.

        Args:
            variable_class: The BaseVariable subclass to register
        """
        type_name = variable_class.__name__
        table_name = variable_class.table_name()
        schema_version = variable_class.schema_version

        # Register in metadata table (skip if already registered)
        existing = self._duck.fetchall(
            "SELECT 1 FROM _registered_types WHERE type_name = ?",
            [type_name],
        )
        if not existing:
            self._duck.execute(
                """
                INSERT INTO _registered_types (type_name, table_name, schema_version)
                VALUES (?, ?, ?)
                """,
                [type_name, table_name, schema_version],
            )

        self._remember_type(variable_class)

    def ensure_variable_table(self: "DatabaseManager", variable_class: type[BaseVariable]) -> bool:
        """Give a variable with no records an EMPTY data table and its view,
        so SQL on the view returns no rows instead of "does not exist".
        Returns whether a table was created (False: it already existed).

        The table holds ``record_id`` only: a variable's data columns are
        not known until a value exists. ``_check_column_set`` drops and
        rebuilds an empty table with the first real save's columns, so the
        placeholder never conflicts. scidb's loads answer from the record
        tables and behave the same with or without it (Stage 0 of
        .claude/plan-for-columns-groups.md, 2026-10-28).
        """
        table_name = self._ensure_registered(variable_class)
        if self._duck.table_exists(table_name):
            return False
        self._duck.execute(
            f'CREATE TABLE "{table_name}" (record_id VARCHAR NOT NULL)'
        )
        self._create_variable_view(variable_class)
        Log.debug(f"ensure_variable_table: created empty table '{table_name}'")
        return True

    def _ensure_registered(
        self: "DatabaseManager", variable_class: type[BaseVariable], auto_register: bool = True
    ) -> str:
        """
        Ensure a variable type is registered.

        Returns:
            The table name for this variable type
        """
        type_name = variable_class.__name__

        if type_name in self._registered_types:
            if type_name not in self._unconfirmed_types or self._confirm_type(type_name):
                return variable_class.table_name()

        # Check database
        rows = self._duck.fetchall(
            "SELECT table_name FROM _registered_types WHERE type_name = ?",
            [type_name],
        )

        if not rows:
            if auto_register:
                self.register(variable_class)
                return variable_class.table_name()
            else:
                raise NotRegisteredError(
                    f"Variable type '{type_name}' is not registered. "
                    f"No data has been saved for this type yet."
                )

        self._remember_type(variable_class)
        return rows[0][0]

    def _remember_type(self: "DatabaseManager", variable_class: type[BaseVariable]) -> None:
        """Cache a registered type (name -> class). Registered inside an open
        transaction, it is *unconfirmed* (the registration may still roll
        back): the commit revision R then is kept, and :meth:`_confirm_type`
        settles it on a later save."""
        type_name = variable_class.__name__
        self._registered_types[type_name] = variable_class
        if self._duck.in_transaction:
            revision = commit_log.current_revision(self._duck)
            self._unconfirmed_types[type_name] = revision
            Log.debug(f"[registered_types] {type_name}: unconfirmed inside a transaction (revision {revision})")
        else:
            self._unconfirmed_types.pop(type_name, None)

    def _confirm_type(self: "DatabaseManager", type_name: str) -> bool:
        """Whether an unconfirmed registered type is real. Looks the row up
        (~2 ms): absent means the registration rolled back, so the type is
        forgotten (the caller registers it again); present and either outside
        any transaction or committed since (revision greater than the one
        recorded) confirms it for good; present inside the same open
        transaction stays unconfirmed (trusted, as the writer sees its rows)."""
        recorded = self._unconfirmed_types[type_name]
        row = self._duck.fetchall(
            "SELECT 1 FROM _registered_types WHERE type_name = ?", [type_name]
        )
        if not row:
            Log.debug(f"[registered_types] {type_name}: registration was rolled back; will register again")
            self._registered_types.pop(type_name, None)
            self._unconfirmed_types.pop(type_name, None)
            return False
        if self._duck.in_transaction:
            now = commit_log.current_revision(self._duck)
            if now is None or recorded is None or now <= recorded:
                return True
        else:
            now = None
        Log.debug(f"[registered_types] {type_name}: confirmed (revision {recorded} -> {now})")
        self._unconfirmed_types.pop(type_name, None)
        return True

    def save_variable(
        self: "DatabaseManager",
        variable_class: type[BaseVariable],
        data: Any,
        index: Any = None,
        **metadata,
    ) -> str:
        """
        Save data as a variable.

        Accepts a BaseVariable instance or raw data.

        Args:
            variable_class: The BaseVariable subclass to save as
            data: The data to save (BaseVariable or raw data)
            index: Accepted and not stored (see ``save``)
            **metadata: Addressing metadata (e.g., subject=1, trial=1)

        Returns:
            The record_id of the saved data
        """
        metadata = self.canonicalize_metadata(metadata)
        type_name = variable_class.__name__
        user_keys = {k: v for k, v in metadata.items() if not k.startswith("__")}
        Log.debug(f"save_variable({type_name}): metadata={user_keys}")

        raw_data = data.data if isinstance(data, BaseVariable) else data

        instance = variable_class(raw_data)
        record_id = self.save(instance, metadata, index=index)

        instance.record_id = record_id
        instance.metadata = metadata

        Log.info(f"save_variable({type_name}): saved -> record_id={record_id[:12]}")
        return record_id

    def save(
        self: "DatabaseManager",
        variable: BaseVariable,
        metadata: dict,
        index: Any = None,
    ) -> str:
        """
        Save one variable: a batch save of one item (``save_batch``), which
        owns everything a save does. This adds only what a direct save of ONE
        record needs: it raises where a batch would skip the record.

        Args:
            variable: The variable instance to save
            metadata: Addressing metadata (flat dict)
            index: Accepted and not stored (it never was: the stored frame's
                index is dropped on insert). A WARN says so.

        Returns:
            The record_id of the saved data
        """
        variable_class = type(variable)
        type_name = variable_class.__name__

        # Warn if no metadata keys match the schema (skip internal __* keys)
        user_metadata_keys = [k for k in metadata if not k.startswith("__")]
        if user_metadata_keys and not self._split_metadata(metadata).get("schema"):
            warnings.warn(
                f"None of the metadata keys {user_metadata_keys} match the "
                f"configured dataset_schema_keys {self.dataset_schema_keys}. "
                f"All keys will be treated as version parameters.",
                UserWarning,
                stacklevel=2,
            )
        if index is not None:
            Log.warn(
                f"save({type_name}): index= is not stored (a saved table "
                f"keeps its rows in order, without an index); ignored"
            )

        # Registered before the transaction opens: a type registered inside
        # one stays unconfirmed (it could still roll back, _remember_type).
        self._ensure_registered(variable_class)

        skipped: dict[int, str] = {}
        # One transaction for the table, the rows and the graph anchor, so a
        # failed save leaves nothing behind (and one commit, not one per
        # statement: each can trigger a checkpoint/fsync).
        try:
            with self._duck.transaction("save"):
                record_id = self.save_batch(
                    variable_class, [(variable.data, metadata)], skipped=skipped
                )[0]
        except Exception as e:
            Log.error(f"save({type_name}): transaction rolled back: {e}")
            raise
        if record_id is None:
            reason = skipped.get(0, "it has no data to store")
            Log.error(f"save({type_name}): not saved: {reason}")
            raise ValueError(f"{type_name} was not saved: {reason}")
        Log.debug(f"save({type_name}): record_id={record_id[:12]}, transaction committed")
        return record_id


def variable_view_sql(duck, view_name: str, table_name: str, schema_keys) -> str:
    """THE statement that creates a variable's view (its data table joined
    with ``_record`` and ``_schema``). Owned here; ``change_schema_keys``
    re-creates every view with it after the schema key columns change. The
    hidden own-fields column is left out."""
    hidden = duck.fetchone(
        "SELECT 1 FROM information_schema.columns WHERE table_name = ? AND column_name = ?",
        [table_name, OWN_FIELDS_COLUMN],
    )
    data_cols = f't.* EXCLUDE ("{OWN_FIELDS_COLUMN}")' if hidden else "t.*"
    schema_cols = ", ".join(f's."{col}"' for col in schema_keys)
    return f"""
            CREATE OR REPLACE VIEW "{view_name}" AS
            SELECT
                {data_cols},
                {schema_cols},
                {excluded_sql('r')} AS excluded
            FROM "{table_name}" t
            LEFT JOIN _record r ON t.record_id = r.record_id
            LEFT JOIN _schema s ON r.schema_id = s.schema_id
        """
