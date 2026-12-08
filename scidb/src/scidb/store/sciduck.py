"""SciDuck: a ``DuckConnection`` bound to one dataset schema.

Maps schema locations to integer ``schema_id``s (``_schema``) and keeps the
variable list and groups (``_variables``, ``_variable_groups``). Moved here
from sciduckdb (D4): sciduckdb is the codec and the connection and creates
no tables; every fixed table of a project database, these three included,
is declared in ``scidb.store.tables`` and created on a writable open.
"""

from pathlib import Path

import pandas as pd

from sciduckdb import DuckConnection, connect_file

from scidb.model.exceptions import SchemaKeysMismatchError
from scidb.model.log import Log
from scidb.store import key_orders, tables
from scidb.store.schema_values import schema_str


def schema_keys_from_db(db_path: str | Path) -> list[str]:
    """Read the dataset schema keys stored in an existing database.

    Opens ``db_path`` read-only, reads the ``_schema`` table's key columns
    (everything except ``schema_id``/``schema_level``), and closes the
    connection. They come in the stored default order
    (``scidb.store.key_orders``), or column order for a database that has
    none stored yet. This lets tools open a database without knowing
    its schema keys in advance (e.g. the ``scidb`` CLI).

    Raises ValueError if the file has no ``_schema`` table (not a
    scidb/sciduckdb database) and whatever duckdb raises if the file does not
    exist or is locked.
    """
    con = connect_file(db_path, read_only=True)
    try:
        rows = con.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = '_schema' "
            "AND column_name NOT IN ('schema_id', 'schema_level') "
            "ORDER BY ordinal_position"
        ).fetchall()
        has_table = (
            con.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_name = '_schema'"
            ).fetchall()[0][0]
            > 0
        )
        has_orders = con.execute(
            "SELECT COUNT(*) FROM information_schema.tables "
            "WHERE table_name = '_schema_key_order'"
        ).fetchall()[0][0]
        order = (
            [r[0] for r in con.execute(key_orders.DEFAULT_ORDER_SQL).fetchall()]
            if has_orders
            else []
        )
    finally:
        con.close()
    if not has_table:
        raise ValueError(
            f"{db_path} has no _schema table — not a scidb/sciduckdb database"
        )
    columns = [r[0] for r in rows]
    if order and sorted(order) == sorted(columns):
        return order
    return columns


class SciDuck(DuckConnection):
    """A ``DuckConnection`` bound to one dataset schema.

    Parameters
    ----------
    db_path : str or Path
        Path to the DuckDB database file.  Use ":memory:" for in-memory.
    dataset_schema : list of str
        Ordered hierarchy, e.g. ["subject", "session", "trial"].
    read_only : bool
        Open read-only. No DDL is executed (the database must already exist).

    Opening writable runs ``connect -> scidb.store.tables.ensure_core -> validate``:
    the tables exist before the schema columns are checked against
    *dataset_schema*.
    """

    def __init__(
        self, db_path: str | Path, dataset_schema: list[str], read_only: bool = False
    ):
        self.dataset_schema = list(dataset_schema)
        super().__init__(db_path, read_only=read_only)
        if self.read_only:
            self._validate_schema_columns()
            return
        had_level = self._has_legacy_schema_level()
        tables.ensure_core(self, self.dataset_schema)
        if had_level:
            # ensure_core dropped _schema.schema_level (gone 2026-12-06); the
            # variable views selected it, so they are re-created.
            self._recreate_variable_views()
        # Always checked, empty or not: an empty _schema still has the columns
        # it was created with (a database whose keys were changed while empty
        # must not reopen silently under the old ones).
        self._validate_schema_columns()

    def _has_legacy_schema_level(self) -> bool:
        """A database made before 2026-12-06 still has ``_schema.schema_level``."""
        return bool(
            self.fetchall(
                "SELECT 1 FROM information_schema.columns "
                "WHERE table_name = '_schema' AND column_name = 'schema_level'"
            )
        )

    def _recreate_variable_views(self) -> None:
        from scidb.store.db_save import variable_view_sql

        if not self.table_exists("_registered_types"):
            return
        views = self.fetchall("SELECT type_name, table_name FROM _registered_types")
        for view, table in views:
            if self.table_exists(table):
                self.execute(variable_view_sql(view, table, self.dataset_schema))
        Log.info(f"[sciduck] schema_level dropped; {len(views)} variable view(s) re-created")

    # ------------------------------------------------------------------
    # Schema validation
    # ------------------------------------------------------------------

    def _validate_schema_columns(self):
        """Check that the existing _schema columns are dataset_schema's keys.

        The SET is compared, not the order: since 2026-12-06 column order
        means nothing (the order is ``_schema_key_order``,
        plan-order-free-keys.md stage D). Runs no DDL, so it is safe on a read-only connection (where the
        tables must already exist).
        """
        if not self.table_exists("_schema"):
            if self.read_only:
                raise ValueError(
                    f"{self.db_path} has no _schema table — not a scidb/sciduckdb "
                    f"database (read-only open cannot create it)"
                )
            return
        existing_cols = [
            row[0]
            for row in self.fetchall(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = '_schema' "
                "AND column_name NOT IN ('schema_id', 'schema_level') "
                "ORDER BY ordinal_position"
            )
        ]
        if sorted(existing_cols) != sorted(self.dataset_schema):
            Log.warn(
                f"[sciduck] schema key mismatch on {self.db_path}: "
                f"passed {self.dataset_schema}, database {existing_cols}"
            )
            raise SchemaKeysMismatchError(
                self.dataset_schema, existing_cols, self.db_path
            )

    # ------------------------------------------------------------------
    # Schema entry management
    # ------------------------------------------------------------------

    def get_or_create_schema_id(self, key_values: dict) -> int:
        """Look up or insert a row in _schema. Return the schema_id.

        A location is its key SET and values: the named keys equal *key_values*
        and every other key column is NULL. No ``schema_level``: since
        2026-12-06 nothing about a location depends on key order
        (plan-order-free-keys.md, stage B)."""
        key_cols = [k for k in self.dataset_schema if k in key_values]

        # Build WHERE clause
        conditions = []
        params = []
        for col in key_cols:
            conditions.append(f'"{col}" = ?')
            params.append(schema_str(key_values[col]))
        # Columns above the level that should be NULL are implicit —
        # but to be safe, also require NULLs for levels below.
        for col in self.dataset_schema:
            if col not in key_cols:
                conditions.append(f'"{col}" IS NULL')

        where = " AND ".join(conditions)
        rows = self.fetchall(
            f"SELECT schema_id FROM _schema WHERE {where}",
            params,
        )
        if rows:
            Log.debug(f"[sciduck] schema id for {sorted(key_cols)}: found {rows[0][0]}")
            return rows[0][0]

        # Insert new entry — use MAX+1 for consistency with batch path
        new_id = self.fetchall("SELECT COALESCE(MAX(schema_id), 0) + 1 FROM _schema")[
            0
        ][0]
        col_names = ["schema_id"] + key_cols
        placeholders = ", ".join(["?"] * len(col_names))
        col_str = ", ".join(f'"{c}"' for c in col_names)
        values = [new_id] + [schema_str(key_values[c]) for c in key_cols]
        Log.debug(f"[sciduck] schema id for {sorted(key_cols)}: new {new_id}")
        self.execute(
            f"INSERT INTO _schema ({col_str}) VALUES ({placeholders})", values
        )
        return new_id

    def batch_get_or_create_schema_ids(
        self,
        combos: dict,  # {combo_key: key_values_dict}
    ) -> dict:
        """
        Batch-resolve schema IDs for many locations. *combos* maps any
        hashable key the caller uses to name a location to its key values;
        the answer maps the same keys to schema ids. A location is its key
        set and values (see :meth:`get_or_create_schema_id`).

        One SELECT per key set for the existing rows, then one batch INSERT
        for the missing ones.
        """
        if not combos:
            return {}

        result = {}

        by_keys: dict = {}
        for combo_key, key_values in combos.items():
            by_keys.setdefault(frozenset(key_values.keys()), []).append((combo_key, key_values))

        for key_set, entries in by_keys.items():
            key_cols = [k for k in self.dataset_schema if k in key_set]
            null_cols = [c for c in self.dataset_schema if c not in key_cols]

            null_conditions = " AND ".join(f'"{col}" IS NULL' for col in null_cols)
            where_clause = f" WHERE {null_conditions}" if null_conditions else ""

            col_select = ", ".join(f'"{c}"' for c in key_cols)
            rows = self.fetchall(
                f"SELECT schema_id, {col_select} FROM _schema{where_clause}",
            )

            # Build lookup: tuple of col values -> schema_id
            existing_lookup = {}
            for row in rows:
                sid = row[0]
                row_key = tuple(
                    schema_str(v) if v is not None else "" for v in row[1:]
                )
                existing_lookup[row_key] = sid

            # Match entries against existing rows
            missing = []  # [(combo_key, key_values), ...]
            for combo_key, key_values in entries:
                match_key = tuple(schema_str(key_values.get(c, "")) for c in key_cols)
                if match_key in existing_lookup:
                    result[combo_key] = existing_lookup[match_key]
                else:
                    missing.append((combo_key, key_values, match_key))

            # Batch insert missing entries
            if missing:
                # Allocate a block of IDs from current max instead of N nextval() calls
                max_row = self.fetchall(
                    "SELECT COALESCE(MAX(schema_id), 0) FROM _schema"
                )
                first_id = max_row[0][0] + 1

                col_names = ["schema_id"] + key_cols

                insert_rows = []
                for idx, (combo_key, key_values, _) in enumerate(missing):
                    new_id = first_id + idx
                    row = [new_id] + [
                        schema_str(key_values[c]) for c in key_cols
                    ]
                    insert_rows.append(row)
                    result[combo_key] = new_id

                self.bulk_insert("_schema", col_names, insert_rows)

        return result

    # ------------------------------------------------------------------
    # List / inspect
    # ------------------------------------------------------------------

    # ``_variables`` is an append-only log (plan WP A6): a variable's
    # created_at is its first log row's written_at.
    _LIST_VARIABLES_SQL = """
            SELECT v.variable_name,
                   (SELECT min(l.written_at) FROM _variables__log l
                    WHERE l.variable_name = v.variable_name) AS created_at,
                   v.description
            FROM _variables v
            ORDER BY v.variable_name
        """

    def list_variables(self) -> pd.DataFrame:
        """
        List all variables with their schema level and creation time.
        """
        return self.fetchdf(self._LIST_VARIABLES_SQL)

    def list_variables_if_open(self) -> pd.DataFrame | None:
        """``list_variables``, or None when the connection is closed.

        For best-effort readers that can do without the database. The
        open check and the query are one step under ``_lock``, so a
        concurrent ``close()`` cannot slip between them.
        """
        return self.fetchdf_if_open(self._LIST_VARIABLES_SQL)

    # ------------------------------------------------------------------
    # Groups
    # ------------------------------------------------------------------

    def add_to_group(self, group_name: str, variable_names: str | list[str]):
        """Add one or more variables to a group."""
        if isinstance(variable_names, str):
            variable_names = [variable_names]
        for vn in variable_names:
            self.execute(
                "INSERT INTO _variable_groups (group_name, variable_name) "
                "VALUES (?, ?) ON CONFLICT DO NOTHING",
                [group_name, vn],
            )

    def remove_from_group(self, group_name: str, variable_names: str | list[str]):
        """Remove one or more variables from a group."""
        if isinstance(variable_names, str):
            variable_names = [variable_names]
        for vn in variable_names:
            self.execute(
                "DELETE FROM _variable_groups "
                "WHERE group_name = ? AND variable_name = ?",
                [group_name, vn],
            )

    def list_groups(self) -> list[str]:
        """List all group names."""
        rows = self.fetchall(
            "SELECT DISTINCT group_name FROM _variable_groups ORDER BY group_name"
        )
        return [r[0] for r in rows]

    def get_group(self, group_name: str) -> list[str]:
        """Get all variable names in a group."""
        rows = self.fetchall(
            "SELECT variable_name FROM _variable_groups "
            "WHERE group_name = ? ORDER BY variable_name",
            [group_name],
        )
        return [r[0] for r in rows]

    # ------------------------------------------------------------------
    # Schema introspection
    # ------------------------------------------------------------------

    def distinct_schema_values(self, key: str) -> list:
        """Return all distinct non-null values for a schema column, sorted."""
        if key not in self.dataset_schema:
            raise ValueError(
                f"'{key}' is not a schema column. Available: {self.dataset_schema}"
            )
        rows = self.fetchall(
            f'SELECT DISTINCT "{key}" FROM _schema '
            f'WHERE "{key}" IS NOT NULL '
            f'ORDER BY "{key}"'
        )
        return [r[0] for r in rows]

    def distinct_schema_combinations(self, keys: list[str]) -> list[tuple]:
        """Return all distinct non-null combinations for multiple schema columns.

        Args:
            keys: List of schema column names to query.

        Returns:
            List of tuples, each tuple being one existing combination of values
            (as strings, since _schema stores VARCHAR columns). Sorted by the
            column order given.
        """
        for k in keys:
            if k not in self.dataset_schema:
                raise ValueError(
                    f"'{k}' is not a schema column. Available: {self.dataset_schema}"
                )
        col_list = ", ".join(f'"{k}"' for k in keys)
        where_clause = " AND ".join(f'"{k}" IS NOT NULL' for k in keys)
        order_clause = ", ".join(f'"{k}"' for k in keys)
        rows = self.fetchall(
            f"SELECT DISTINCT {col_list} FROM _schema "
            f"WHERE {where_clause} "
            f"ORDER BY {order_clause}"
        )
        return [tuple(r) for r in rows]

    def __repr__(self):
        try:
            n_vars = self.fetchall(
                "SELECT COUNT(DISTINCT variable_name) FROM _variables"
            )[0][0]
        except Exception:
            n_vars = "?"
        return (
            f"SciDuck(path='{self.db_path}', "
            f"schema={self.dataset_schema}, variables={n_vars})"
        )
