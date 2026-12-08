"""Append-only tables: a log of rows plus a view of the current rows.

The database is append-only (``.claude/plan-duckdb-owned-state.md`` D1): no
row is ever updated or deleted. A mutable concept such as "node 7's
position" is therefore stored as a **log table** ``<name>__log`` that only
ever gains rows, and read through a **view under the old name** ``<name>``
that shows the latest row per key, hiding keys whose latest row is a
tombstone. Readers keep selecting from ``<name>``; writers use only
:func:`append` and :func:`remove` (a write to the view fails loudly).

    POSITIONS = LogTable(
        "_node_positions",
        columns={"pipeline_id": "VARCHAR", "node_id": "VARCHAR",
                 "x": "DOUBLE", "y": "DOUBLE"},
        keys=("pipeline_id", "node_id"),
    )
    ensure_log(duck, POSITIONS)                      # DDL, idempotent
    append(duck, POSITIONS, [{"pipeline_id": "p", "node_id": "7", "x": 1.0, "y": 2.0}])
    remove(duck, POSITIONS, [{"pipeline_id": "p", "node_id": "7"}])
    with duck.transaction("rename node"):            # rekey / move / rename
        remove(duck, POSITIONS, [old_key])
        append(duck, POSITIONS, [new_row])

The log carries four bookkeeping columns after the declared ones:
``seq`` (from the one shared sequence ``_append_seq``: a global order,
and the primary key), ``change_id`` (stamped from ``duck.change(...)``),
``removed`` (tombstone) and ``written_at``.

This module owns the shape: one :class:`LogTable` is the one owner of a
table's key columns, and the view, the index and the append/remove SQL are
all generated from it. In a project database the ``LogTable`` lives on its
``scidb.store.tables.TableDecl`` (``TableDecl.log``).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import pandas as pd

logger = logging.getLogger("sciduck")

#: The one sequence every log table draws ``seq`` from: a global order.
SEQUENCE = "_append_seq"
#: Suffix of the log table behind the view ``<name>``.
LOG_SUFFIX = "__log"
#: Bookkeeping columns every log table adds after the declared columns.
BOOKKEEPING_COLUMNS = ("seq", "change_id", "removed", "written_at")

# Where a column definition's constraints start; the text before is its type.
_CONSTRAINT = re.compile(
    r"\s+(?:NOT\s+NULL|NULL|DEFAULT|CHECK|PRIMARY|UNIQUE|REFERENCES|COLLATE)\b",
    re.IGNORECASE,
)


class OldTableShapeError(RuntimeError):
    """A declared append-only table exists as a plain table: the project file
    predates the append-only database. Not repaired (no migration in beta)."""

    def __init__(self, table: str):
        self.table = table
        super().__init__(
            f"This project file was created by an older SciStack (table {table} "
            f"has the old shape). Create a new project."
        )


@dataclass(frozen=True)
class LogTable:
    """One append-only table: ``name`` (the view readers query), its
    ``columns`` in order (``{name: definition}``, e.g. ``"VARCHAR"`` or
    ``"VARCHAR NOT NULL DEFAULT ''"``) and which of them are the ``keys``.

    A value column declared ``NOT NULL`` needs a ``DEFAULT``: a tombstone
    row writes only the key columns. ``keys=()`` makes a one-row table (a
    single current value)."""

    name: str
    columns: tuple[tuple[str, str], ...]
    keys: tuple[str, ...]

    def __init__(
        self,
        name: str,
        columns: Mapping[str, str] | Sequence[tuple[str, str]],
        keys: Sequence[str],
    ):
        cols = tuple(columns.items()) if isinstance(columns, Mapping) else tuple(columns)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "columns", tuple((str(c), str(d)) for c, d in cols))
        object.__setattr__(self, "keys", tuple(keys))
        self._validate()

    def _validate(self) -> None:
        names = self.column_names
        if not names:
            raise ValueError(f"LogTable {self.name!r}: no columns")
        if len(set(names)) != len(names):
            raise ValueError(f"LogTable {self.name!r}: duplicate columns in {names}")
        clash = set(names) & set(BOOKKEEPING_COLUMNS)
        if clash:
            raise ValueError(
                f"LogTable {self.name!r}: {sorted(clash)} are bookkeeping "
                f"columns every log table adds; rename them"
            )
        unknown = [k for k in self.keys if k not in names]
        if unknown:
            raise ValueError(f"LogTable {self.name!r}: keys {unknown} are not columns")
        for col, definition in self.columns:
            upper = definition.upper()
            if col not in self.keys and re.search(r"NOT\s+NULL", upper) and "DEFAULT" not in upper:
                raise ValueError(
                    f"LogTable {self.name!r}: value column {col!r} is NOT NULL "
                    f"without a DEFAULT; a tombstone row writes only the keys"
                )

    @property
    def log_name(self) -> str:
        """The log table behind the view."""
        return self.name + LOG_SUFFIX

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c for c, _ in self.columns)

    @property
    def value_columns(self) -> tuple[str, ...]:
        return tuple(c for c in self.column_names if c not in self.keys)

    def column_type(self, column: str) -> str:
        """The declared type of *column*, without its constraints."""
        definition = dict(self.columns)[column]
        return _CONSTRAINT.split(definition, maxsplit=1)[0].strip()

    def view_sql(self) -> str:
        """The SELECT behind the view: latest row per key, tombstones hidden."""
        return self._latest_sql(self.column_names, "") + " AND NOT l.removed"

    def _latest_sql(self, select: Sequence[str], where: str) -> str:
        """The *select* columns of the latest log row per key (tombstones
        included), only among log rows matching *where* (a WHERE clause over
        alias ``l``, or "")."""
        partition = f"PARTITION BY {_cols(self.keys, 'l.')} " if self.keys else ""
        return (
            f'SELECT {_cols(select, "l.")} FROM "{self.log_name}" AS l {where}'
            f"QUALIFY row_number() OVER ({partition}ORDER BY l.seq DESC) = 1"
        )

    def ddl(self) -> list[str]:
        """The statements creating the sequence, log, key index and view.
        All idempotent (``IF NOT EXISTS``); run them after :func:`check_shape`
        (a plain table under ``name`` would make the view a silent no-op)."""
        col_defs = ",\n    ".join(f'"{c}" {d}' for c, d in self.columns)
        statements = [
            f"CREATE SEQUENCE IF NOT EXISTS {SEQUENCE}",
            f'CREATE TABLE IF NOT EXISTS "{self.log_name}" (\n'
            f"    {col_defs},\n"
            f"    seq BIGINT DEFAULT nextval('{SEQUENCE}') PRIMARY KEY,\n"
            f"    change_id VARCHAR,\n"
            f"    removed BOOLEAN NOT NULL DEFAULT false,\n"
            f"    written_at TIMESTAMP DEFAULT current_timestamp\n"
            f")",
        ]
        if self.keys:
            statements.append(
                f'CREATE INDEX IF NOT EXISTS "{self.log_name}_key" '
                f'ON "{self.log_name}" ({_cols(self.keys)})'
            )
        statements.append(f'CREATE VIEW IF NOT EXISTS "{self.name}" AS {self.view_sql()}')
        return statements


def _cols(names: Sequence[str], prefix: str = "") -> str:
    return ", ".join(f'{prefix}"{c}"' for c in names)


def check_shape(duck, log: LogTable) -> None:
    """Raise :class:`OldTableShapeError` if ``log.name`` exists as a plain
    table (an older project file). A missing name or a view is fine."""
    row = duck.fetchone(
        "SELECT table_type FROM information_schema.tables "
        "WHERE table_name = ? AND table_schema = current_schema()",
        [log.name],
    )
    if row is not None and row[0] == "BASE TABLE":
        logger.error(
            "[append_log] refusing old-shape table %s (a plain table, not a "
            "view over %s): db=%s", log.name, log.log_name,
            getattr(duck, "db_path", "?"),
        )
        raise OldTableShapeError(log.name)


def ensure_log(duck, log: LogTable) -> None:
    """Check the shape, then create the log table and view if absent."""
    check_shape(duck, log)
    for statement in log.ddl():
        duck.execute(statement)


def _frame(log: LogTable, rows, required: Sequence[str], what: str) -> pd.DataFrame:
    """*rows* (a DataFrame or a list of dicts) as a DataFrame of exactly the
    *required* columns; the last row of each key wins."""
    df = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(list(rows))
    if df.empty:
        return df
    unknown = [c for c in df.columns if c not in log.column_names]
    if unknown:
        raise ValueError(f"{what}({log.name}): unknown columns {unknown}")
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"{what}({log.name}): rows lack columns {missing}")
    df = df[list(required)]
    if log.keys:
        df = df.drop_duplicates(subset=list(log.keys), keep="last")
    else:
        df = df.tail(1)
    return df.reset_index(drop=True)


def _insert(duck, log: LogTable, df: pd.DataFrame, columns: Sequence[str],
            removed: bool, what: str) -> int:
    """INSERT the frame's rows into the log in one statement, whatever the
    row count. A row (append) is skipped when the view already holds an
    identical current row; a tombstone (remove) is skipped when the view
    holds no current row for its key. Returns rows appended."""
    if df.empty:
        return 0
    casts = ", ".join(
        f'CAST(f."{c}" AS {log.column_type(c)}) AS "{c}"' for c in columns
    )
    match = " AND ".join(
        f'cur."{c}" IS NOT DISTINCT FROM n."{c}"' for c in columns
    ) or "true"
    exists = "EXISTS" if removed else "NOT EXISTS"
    # The current rows of only the keys being written: windowing the whole
    # log (what the view does) cost ~10x more over 200k rows (A1 timing).
    where = ""
    if log.keys:
        key_match = " AND ".join(
            f'l."{k}" IS NOT DISTINCT FROM CAST(k."{k}" AS {log.column_type(k)})'
            for k in log.keys
        )
        where = f"WHERE EXISTS (SELECT 1 FROM _append_frame AS k WHERE {key_match}) "
    current = log._latest_sql((*log.column_names, "removed"), where)
    sql = (
        f'INSERT INTO "{log.log_name}" ({_cols(columns)}, change_id, removed) '
        f"SELECT {_cols(columns, 'n.')}, CAST(? AS VARCHAR), "
        f"{'true' if removed else 'false'} "
        f"FROM (SELECT {casts} FROM _append_frame AS f) AS n "
        f"WHERE {exists} (SELECT 1 FROM ({current}) AS cur "
        f"WHERE NOT cur.removed AND {match})"
    )
    change_id = duck.current_change()
    result = duck._fetchall_with_frame(sql, df, view="_append_frame", params=[change_id])
    appended = int(result[0][0]) if result else 0
    logger.debug(
        "[append_log] %s table=%s rows=%d appended=%d skipped_unchanged=%d "
        "change_id=%s keys=%s",
        what, log.log_name, len(df), appended, len(df) - appended, change_id,
        _key_sample(df, log.keys),
    )
    return appended


def _key_sample(df: pd.DataFrame, keys: Sequence[str], limit: int = 5) -> str:
    if not keys:
        return "()"
    sample = [tuple(r) for r in df[list(keys)].head(limit).itertuples(index=False)]
    more = f" +{len(df) - limit} more" if len(df) > limit else ""
    return f"{sample}{more}"


def append(duck, log: LogTable, rows) -> int:
    """Append *rows* (a DataFrame or a list of dicts, each holding every
    declared column) to the log, skipping each row identical to its key's
    current row (``IS NOT DISTINCT FROM`` on every column, so NULLs
    compare equal): repeated saves don't grow the log. A key whose latest
    row is a tombstone is re-added. Within *rows*, the last row of a key
    wins. One statement for any number of rows; stamps
    ``duck.current_change()``. Returns how many rows were appended.

    Note: a pandas float NaN is stored as NULL (DuckDB reads it so)."""
    df = _frame(log, rows, log.column_names, "append")
    return _insert(duck, log, df, log.column_names, False, "append")


def remove(duck, log: LogTable, keys) -> int:
    """Append a tombstone for each key in *keys* (a DataFrame or a list of
    dicts holding the key columns; other declared columns are ignored)
    whose current row exists; an absent or already-removed key is skipped.
    Stamps ``duck.current_change()``. Returns how many tombstones were
    appended. A keyless table (``keys=()``) has no remove: append its new
    value instead."""
    if not log.keys:
        raise ValueError(f"remove({log.name}): a keyless log table has no keys to remove")
    df = _frame(log, keys, log.keys, "remove")
    return _insert(duck, log, df, log.keys, True, "remove")


def removed_keys(duck, log: LogTable, values: Sequence) -> set:
    """The members of *values* whose key's latest row is a tombstone: keys
    that existed and were removed. A key never written, or written again
    after its removal, is not in the result. For a log with ONE key column;
    *values* are values of that column."""
    if len(log.keys) != 1:
        raise ValueError(f"removed_keys({log.name}): needs exactly one key column, has {log.keys}")
    values = list(dict.fromkeys(values))
    if not values:
        return set()
    key = log.keys[0]
    marks = ", ".join("?" for _ in values)
    latest = log._latest_sql((key, "removed"), f'WHERE l."{key}" IN ({marks}) ')
    rows = duck.fetchall(f"SELECT \"{key}\" FROM ({latest}) WHERE removed", values)
    return {r[0] for r in rows}
