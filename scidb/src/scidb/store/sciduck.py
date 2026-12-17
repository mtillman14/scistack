"""SciDuck: a ``DuckConnection`` bound to one dataset schema.

Maps schema locations to integer ``schema_id``s (``_schema``) and keeps the
variable list and groups (``_variables``, ``_variable_groups``). Moved here
from sciduckdb (D4): sciduckdb is the codec and the connection and creates
no tables; every fixed table of a project database, these three included,
is declared in ``scidb.store.tables`` and created on a writable open.

Location ids come from the database's own counter (``_schema_id_seq``, plan
``.claude/plan-duckdb-owned-state.md`` B1): one get-or-create
(:meth:`SciDuck.batch_get_or_create_schema_ids`) serves a single location
and a batch alike, and a unique index over the keys
(``tables.SCHEMA_LOCATION_INDEX``) keeps one row per location
(``docs/claude/schema-id-allocation.md``).
"""

import time
from pathlib import Path

import pandas as pd

from sciduckdb import DuckConnection, OldTableShapeError, append_log, connect_file

from scidb.model.exceptions import SchemaKeysMismatchError
from scidb.model.log import Log
from scidb.store import key_orders, tables
from scidb.store.schema_values import schema_str

_NON_KEY_SQL = "'schema_id', 'schema_level'"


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
            f"AND column_name NOT IN ({_NON_KEY_SQL}) "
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


#: The ``schema_id`` of a record that belongs to no location: the output of one
#: call over the whole dataset. It has no ``_schema`` row (ids there start at 1).
WHOLE_DATASET_SCHEMA_ID = 0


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
        # An older project file (schema_id not drawn from the counter) is
        # refused, not repaired (plan D5).
        self._check_schema_shape()
        # Always checked, empty or not: an empty _schema still has the columns
        # it was created with (a database whose keys were changed while empty
        # must not reopen silently under the old ones). Checked BEFORE
        # ensure_core: the location index is built from *dataset_schema*,
        # and under the wrong keys its DDL fails with a binder error.
        self._validate_schema_columns()
        if self.read_only:
            # TEMP copies: a file last opened writable by older code has none.
            tables.ensure_macros(self)
            return
        tables.ensure_core(self, self.dataset_schema)

    def _check_schema_shape(self) -> None:
        """Raise ``OldTableShapeError`` if ``_schema`` exists with a
        ``schema_id`` that has no ``nextval('_schema_id_seq')`` default (made
        before B1, 2026-12-07; that includes every file still carrying the
        ``schema_level`` column dropped 2026-12-06)."""
        if not self.table_exists("_schema"):
            return
        row = self.fetchone(
            "SELECT column_default FROM information_schema.columns "
            "WHERE table_name = '_schema' AND column_name = 'schema_id'"
        )
        default = (row[0] if row else None) or ""
        if "_schema_id_seq" not in default:
            Log.error(
                f"[sciduck] refusing old-shape _schema (schema_id default "
                f"{default or 'none'}, not _schema_id_seq) on {self.db_path}"
            )
            self.close()
            raise OldTableShapeError("_schema")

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
                f"AND column_name NOT IN ({_NON_KEY_SQL}) "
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
        (plan-order-free-keys.md, stage B). One location through
        :meth:`batch_get_or_create_schema_ids`, the one get-or-create."""
        return self.batch_get_or_create_schema_ids({0: key_values})[0]

    def batch_get_or_create_schema_ids(
        self,
        combos: dict,  # {combo_key: key_values_dict}
    ) -> dict:
        """
        Resolve schema ids for many locations, creating the missing ones.
        *combos* maps any hashable key the caller uses to name a location
        to its key values (keys outside the dataset schema are ignored;
        values are spelled by ``schema_str``); the answer maps the same
        keys to schema ids. A location is its key set and values.

        THE get-or-create of ``_schema`` rows (B1). Three statements at
        most, whatever the batch size or how many key sets it mixes:

        1. look the locations up (each key ``IS NOT DISTINCT FROM``, so an
           unnamed key matches only NULL);
        2. if any are missing, insert them with ``INSERT ... SELECT DISTINCT
           ... WHERE NOT EXISTS`` (a location another writer created
           meanwhile is skipped, not duplicated); ``schema_id`` comes from
           the column default, ``_schema_id_seq``;
        3. look the missing ones up again.

        The unique index ``tables.SCHEMA_LOCATION_INDEX`` is the safety net:
        a duplicate that slipped past step 2 raises. Ids have gaps; nothing
        reads meaning into them.
        """
        if not combos:
            return {}
        started = time.perf_counter()
        keys = list(self.dataset_schema)
        # location (one value or None per key) -> requested; a batch naming
        # one location twice (1.0 and "1" spell one trial) asks for it once.
        combo_location = {
            combo_key: tuple(
                schema_str(key_values[k]) if k in key_values else None for k in keys
            )
            for combo_key, key_values in combos.items()
        }
        locations = list(dict.fromkeys(combo_location.values()))

        caught_up = False
        # Callers that save run this inside their write transaction (step 5,
        # plan-schema-keys-one-path.md); alone, each statement autocommits and
        # WHERE NOT EXISTS plus the location index still keep one row.
        ids = self._lookup_schema_ids(locations, keys)
        found = len(ids)
        missing = [loc for loc in locations if loc not in ids]
        if missing:
            self._insert_locations(missing, keys)
            ids.update(self._lookup_schema_ids(missing, keys))
            missing = [loc for loc in missing if loc not in ids]
        if missing:
            # A new location still has no row: its insert was skipped on
            # a schema_id clash, so the counter is behind ids written with
            # explicit values (a bundle load copies them verbatim).
            caught_up = True
            self._catch_up_schema_id_seq()
            self._insert_locations(missing, keys)
            ids.update(self._lookup_schema_ids(missing, keys))
            missing = [loc for loc in missing if loc not in ids]
        inserted = len(ids) - found
        if missing:
            Log.error(
                f"[sciduck] schema ids: {len(missing)} location(s) got no _schema row "
                f"after insert and counter catch-up: {missing[:5]}"
            )
            raise RuntimeError(f"_schema: no schema_id for location(s) {missing[:5]}")
        Log.debug(
            f"[sciduck] schema ids: {len(combos)} request(s), {len(locations)} "
            f"location(s), {found} found, {inserted} new, counter caught up: "
            f"{caught_up} ({(time.perf_counter() - started) * 1000:.1f} ms)"
        )
        return {combo_key: ids[loc] for combo_key, loc in combo_location.items()}

    @staticmethod
    def _batch_sql(keys: list[str]) -> str:
        """The requested locations as a relation ``b`` (one list parameter
        per key, zipped by ``unnest``)."""
        cols = ", ".join(f'unnest(?::VARCHAR[]) AS "{k}"' for k in keys)
        return f"(SELECT {cols}) AS b"

    @staticmethod
    def _same_location_sql(keys: list[str]) -> str:
        return " AND ".join(f's."{k}" IS NOT DISTINCT FROM b."{k}"' for k in keys)

    def _lookup_schema_ids(self, locs: list[tuple], keys: list[str]) -> dict[tuple, int]:
        """``{location: schema_id}`` for those of *locs* that have a row."""
        if not locs:
            return {}
        cols = ", ".join(f's."{k}"' for k in keys)
        rows = self.fetchall(
            f"SELECT s.schema_id, {cols} FROM {self._batch_sql(keys)} "
            f"JOIN _schema AS s ON {self._same_location_sql(keys)}",
            [[loc[i] for loc in locs] for i in range(len(keys))],
        )
        return {tuple(row[1:]): int(row[0]) for row in rows}

    def _insert_locations(self, locs: list[tuple], keys: list[str]) -> None:
        """Insert the locations *locs* that have no row, in one statement
        (``execute``, so the commit log sees the write). ``ON CONFLICT DO
        NOTHING`` only covers a ``schema_id`` clash with a counter left
        behind (see :meth:`_catch_up_schema_id_seq`); it does not use the
        expression index, so a duplicate location raises."""
        cols = ", ".join(f'"{k}"' for k in keys)
        bcols = ", ".join(f'b."{k}"' for k in keys)
        self.execute(
            f"INSERT INTO _schema ({cols}) SELECT DISTINCT {bcols} "
            f"FROM {self._batch_sql(keys)} "
            f"WHERE NOT EXISTS (SELECT 1 FROM _schema AS s "
            f"WHERE {self._same_location_sql(keys)}) "
            f"ON CONFLICT DO NOTHING",
            [[loc[i] for loc in locs] for i in range(len(keys))],
        )

    def _catch_up_schema_id_seq(self) -> None:
        """Advance ``_schema_id_seq`` past the highest ``schema_id``.

        Rows written with explicit ids (a bundle's history loaded verbatim
        by ``scidb.project.table_copy``) leave the counter behind them, and
        an insert whose drawn id is taken is skipped by ``ON CONFLICT DO
        NOTHING``. DuckDB has no ``setval``, so the counter is drawn
        forward. This repairs the counter; it allocates nothing."""
        current = self.fetchone("SELECT nextval('_schema_id_seq')")[0]
        highest = self.fetchone("SELECT COALESCE(MAX(schema_id), 0) FROM _schema")[0]
        behind = max(int(highest) - int(current), 0)
        if behind:
            self.fetchone(
                "SELECT count(nextval('_schema_id_seq')) FROM range(?)", [behind]
            )
        Log.warn(
            f"[sciduck] _schema_id_seq was behind the stored ids (at {current}, "
            f"highest schema_id {highest}): drew {behind} value(s) forward on "
            f"{self.db_path}"
        )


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
        """Add one or more variables to a group: appends to the
        ``_variable_groups`` log (plan D1); a membership that is already
        current is skipped."""
        if isinstance(variable_names, str):
            variable_names = [variable_names]
        rows = [{"group_name": group_name, "variable_name": vn} for vn in variable_names]
        n = append_log.append(self, tables.VARIABLE_GROUPS.log, rows)
        Log.debug(f"[sciduck] group {group_name!r}: {n} of {len(rows)} membership(s) appended")

    def remove_from_group(self, group_name: str, variable_names: str | list[str]):
        """Remove one or more variables from a group: appends tombstones to
        the ``_variable_groups`` log (plan D1); nothing is deleted."""
        if isinstance(variable_names, str):
            variable_names = [variable_names]
        keys = [{"group_name": group_name, "variable_name": vn} for vn in variable_names]
        n = append_log.remove(self, tables.VARIABLE_GROUPS.log, keys)
        Log.debug(f"[sciduck] group {group_name!r}: {n} of {len(keys)} membership(s) removed")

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

    def distinct_schema_values(self, key: str, row_filter: str | None = None) -> list:
        """Return all distinct non-null values for a schema column, sorted.

        ``row_filter``: an extra SQL predicate over the ``_schema`` row, the
        caller's rule for which locations count (``DatabaseManager`` passes
        ``deleted_records.live_locations_sql``, plan D16). None: every row.
        """
        if key not in self.dataset_schema:
            raise ValueError(
                f"'{key}' is not a schema column. Available: {self.dataset_schema}"
            )
        extra = f"AND {row_filter} " if row_filter else ""
        rows = self.fetchall(
            f'SELECT DISTINCT "{key}" FROM _schema '
            f'WHERE "{key}" IS NOT NULL {extra}'
            f'ORDER BY "{key}"'
        )
        return [r[0] for r in rows]

    def locations_by_first_save(self, row_filter: str | None = None) -> list[tuple]:
        """``(schema_id, *key values)`` of every location, in the order data
        was first saved there, by any variable.

        Read from the save events (``_record_save``), not from ``schema_id``:
        a clear deletes the save events and keeps the ``_schema`` rows, so data
        saved after a clear sets a new order. One batch shares one timestamp;
        ``rowid`` keeps its row order (``RecordStore.write_batch_rows``).
        Locations with no save event come last. ``row_filter``: as for
        :meth:`distinct_schema_values`.
        """
        cols = ", ".join(f'_schema."{k}"' for k in self.dataset_schema)
        where = f"WHERE {row_filter} " if row_filter else ""
        return self.fetchall(
            "WITH saves AS (SELECT r.schema_id, "
            "ROW_NUMBER() OVER (ORDER BY sv.timestamp, sv.rowid) AS pos "
            "FROM _record_save sv JOIN _record r ON r.record_id = sv.record_id), "
            "first_save AS (SELECT schema_id, MIN(pos) AS pos FROM saves GROUP BY schema_id) "
            f"SELECT _schema.schema_id, {cols} FROM _schema "
            f"LEFT JOIN first_save ON first_save.schema_id = _schema.schema_id {where}"
            "ORDER BY first_save.pos NULLS LAST, _schema.schema_id"
        )

    def distinct_schema_combinations(
        self, keys: list[str], row_filter: str | None = None
    ) -> list[tuple]:
        """Return all distinct non-null combinations for multiple schema columns.

        Args:
            keys: List of schema column names to query.
            row_filter: as for :meth:`distinct_schema_values`.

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
        where_clause = " AND ".join(
            [f'"{k}" IS NOT NULL' for k in keys] + ([row_filter] if row_filter else [])
        )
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
