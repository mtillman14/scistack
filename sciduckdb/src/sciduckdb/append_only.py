"""The append-only guard: refuse SQL that changes or removes stored rows.

The database is append-only (``docs/claude/duckdb-owned-state.md``,
"Decided: the database is append-only"; plan D1, D3, D4, D10, D11). This
module is the one owner of the rule's check:

- ``check_append_only(sql, allowance=..., con=...)`` raises
  :class:`AppendOnlyViolation` for ``UPDATE``, ``DELETE``, ``TRUNCATE``,
  ``INSERT ... ON CONFLICT DO UPDATE``, ``INSERT OR REPLACE``, a
  data-modifying CTE, and (given ``con``) ``DROP TABLE`` /
  ``CREATE OR REPLACE TABLE`` / ``ALTER TABLE ... DROP COLUMN`` on a table
  or column that holds data.
- The one allowance is :func:`allow_data_delete` (also reached as
  ``DuckConnection.allow_data_delete``): per thread, ``DELETE FROM`` on the
  named variable-data tables only.
- :class:`GuardedConnection` wraps a raw ``duckdb`` connection so every
  statement that reaches DuckDB is checked: ``DuckConnection.execute``,
  the fetch methods, ``insert_frame`` / ``bulk_insert`` (the statement they
  build) and anything else that calls ``self.con.execute``.
- ``DuckConnection.__init__`` and ``reopen`` wrap every connection in
  :class:`GuardedConnection` (plan WP A11), so the guard is always on;
  there is no switch and no warn-only mode (D3).
"""

import logging
import re
import threading
from contextlib import contextmanager
from dataclasses import dataclass

import duckdb

logger = logging.getLogger("sciduck")

DOC_POINTER = (
    "The database is append-only: see docs/claude/duckdb-owned-state.md, "
    "'Decided: the database is append-only'. Append a new row (or a "
    "tombstone) instead."
)

# Step 1: a cheap whole-word pre-filter (about 1.5 us). Most statements stop
# here. DROP is included for the D11 DDL checks; ``updated_at`` and
# ``dropped`` do not match.
_PREFILTER = re.compile(r"\b(UPDATE|DELETE|TRUNCATE|REPLACE|DROP)\b", re.IGNORECASE)
_PREFILTER_WORDS = ("UPDATE", "DELETE", "TRUNCATE", "REPLACE", "DROP")

# String literals, quoted identifiers and comments, removed before the text
# checks so ``WHERE action = 'DELETE'`` is not mistaken for a delete.
_LITERALS = re.compile(
    r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?\*/", re.DOTALL
)
_DO_UPDATE = re.compile(r"\bDO\s+UPDATE\b", re.IGNORECASE)
_OR_REPLACE = re.compile(r"\bOR\s+REPLACE\b", re.IGNORECASE)
_MODIFYING_WORD = re.compile(r"\b(UPDATE|DELETE)\b", re.IGNORECASE)
_TRUNCATE = re.compile(r"^\s*TRUNCATE\b", re.IGNORECASE)

_IDENT = r'(?:"(?:[^"]|"")+"|[A-Za-z_][\w$]*)'
_QNAME = rf"({_IDENT}(?:\s*\.\s*{_IDENT})*)"
_DELETE_TARGET = re.compile(rf"\bDELETE\s+FROM\s+{_QNAME}", re.IGNORECASE)
_DROP_TABLE = re.compile(
    rf"^\s*DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?{_QNAME}", re.IGNORECASE
)
_CREATE_OR_REPLACE_TABLE = re.compile(
    rf"^\s*CREATE\s+OR\s+REPLACE\s+(?:(?:TEMP|TEMPORARY)\s+)?TABLE\s+{_QNAME}",
    re.IGNORECASE,
)
_ALTER_DROP_COLUMN = re.compile(
    rf"^\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?{_QNAME}\s+DROP\s+(?:COLUMN\s+)?"
    rf"(?:IF\s+EXISTS\s+)?({_IDENT})",
    re.IGNORECASE,
)


class AppendOnlyViolation(RuntimeError):
    """A statement would update or delete stored rows, which the
    append-only database never does (outside :func:`allow_data_delete`)."""


@dataclass(frozen=True)
class DataDeleteAllowance:
    """``DELETE FROM`` is permitted on ``tables`` (lower-cased names)."""

    reason: str
    tables: frozenset


def _truncate_sql(sql: str, limit: int = 200) -> str:
    flat = " ".join(sql.split())
    return flat if len(flat) <= limit else flat[:limit] + "...(truncated)"


def _split_name(qname: str) -> list[str]:
    """``main."My Table"`` -> ``["main", "My Table"]``."""
    parts = re.findall(r'"((?:[^"]|"")+)"|([A-Za-z_][\w$]*)', qname)
    return [(q.replace('""', '"') if q else bare) for q, bare in parts]


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _refuse(kind: str, sql: str, detail: str = "") -> None:
    raise AppendOnlyViolation(
        f"Refused {kind}{(' (' + detail + ')') if detail else ''}: "
        f"{_truncate_sql(sql)}. {DOC_POINTER}"
    )


# ----------------------------------------------------------------------
# D11: DDL that would delete rows
# ----------------------------------------------------------------------


def _table_exists(con, parts: list[str]) -> bool:
    table = parts[-1]
    schema = parts[-2] if len(parts) >= 2 else "main"
    row = con.execute(
        "SELECT count(*) FROM duckdb_tables() "
        "WHERE lower(table_name) = lower(?) AND lower(schema_name) = lower(?)",
        [table, schema],
    ).fetchone()
    return bool(row and row[0])


def _table_has_rows(con, parts: list[str]) -> bool:
    if not _table_exists(con, parts):
        return False
    qualified = ".".join(_quote(p) for p in parts)
    return bool(con.execute(f"SELECT EXISTS (SELECT 1 FROM {qualified})").fetchone()[0])


def _column_has_values(con, parts: list[str], column: str) -> bool:
    if not _table_exists(con, parts):
        return False
    schema = parts[-2] if len(parts) >= 2 else "main"
    found = con.execute(
        "SELECT count(*) FROM duckdb_columns() WHERE lower(table_name) = lower(?) "
        "AND lower(schema_name) = lower(?) AND lower(column_name) = lower(?)",
        [parts[-1], schema, column],
    ).fetchone()[0]
    if not found:
        return False
    qualified = ".".join(_quote(p) for p in parts)
    return bool(con.execute(
        f"SELECT EXISTS (SELECT 1 FROM {qualified} WHERE {_quote(column)} IS NOT NULL)"
    ).fetchone()[0])


def _check_ddl(stmt_type: str, text: str, con) -> None:
    """D11: refuse DDL that would drop stored data. Views and other DDL pass."""
    if stmt_type == "DROP":
        m = _DROP_TABLE.match(text)
        if m and _table_has_rows(con, _split_name(m.group(1))):
            _refuse("DROP TABLE", text, f"table {m.group(1)} holds rows")
    elif stmt_type == "CREATE":
        m = _CREATE_OR_REPLACE_TABLE.match(text)
        if m and _table_has_rows(con, _split_name(m.group(1))):
            _refuse("CREATE OR REPLACE TABLE", text, f"table {m.group(1)} holds rows")
    elif stmt_type == "ALTER":
        m = _ALTER_DROP_COLUMN.match(text)
        if m:
            column = _split_name(m.group(2))[0]
            if _column_has_values(con, _split_name(m.group(1)), column):
                _refuse(
                    "ALTER TABLE ... DROP COLUMN", text,
                    f"column {column} of {m.group(1)} holds non-NULL values",
                )


# ----------------------------------------------------------------------
# The check
# ----------------------------------------------------------------------


def check_append_only(sql: str, *, allowance: DataDeleteAllowance | None = None,
                      con=None) -> None:
    """Raise :class:`AppendOnlyViolation` if ``sql`` would change or remove rows.

    ``allowance`` (from :func:`allow_data_delete`) permits ``DELETE FROM`` on
    its tables only; UPDATE, TRUNCATE, upserts and modifying CTEs stay
    refused. ``con`` is a raw ``duckdb`` connection used for the D11 DDL
    checks (one ``EXISTS`` query each); without it DDL is not checked.
    SQL that does not parse is left for DuckDB to refuse.
    """
    upper = sql.upper()
    if not any(w in upper for w in _PREFILTER_WORDS) or not _PREFILTER.search(sql):
        return
    try:
        statements = duckdb.extract_statements(sql)
    except Exception as exc:  # DuckDB refuses it itself when executed
        logger.debug("append-only check: SQL did not parse (%s): %s", exc,
                     _truncate_sql(sql))
        return
    for stmt in statements:
        stmt_type = stmt.type.name
        text = stmt.query
        bare = _LITERALS.sub(" ", text)
        if stmt_type == "UPDATE":
            _refuse("UPDATE", text)
        elif stmt_type == "DELETE":
            if _TRUNCATE.match(bare):
                _refuse("TRUNCATE", text)
            if allowance is None:
                _refuse("DELETE", text, "outside allow_data_delete")
            if re.search(r"\bUPDATE\b", bare, re.IGNORECASE):
                _refuse("data-modifying CTE", text)
            m = _DELETE_TARGET.search(text)
            target = _split_name(m.group(1))[-1] if m else None
            if target is None or target.lower() not in allowance.tables:
                _refuse(
                    "DELETE", text,
                    f"table {target!r} is not in allow_data_delete({allowance.reason!r}) "
                    f"tables {sorted(allowance.tables)}",
                )
            logger.info(
                "append-only: data delete ALLOWED reason=%r table=%s thread=%d sql=%s",
                allowance.reason, target, threading.get_ident(), _truncate_sql(text),
            )
        elif stmt_type == "INSERT":
            if _DO_UPDATE.search(bare):
                _refuse("INSERT ... ON CONFLICT DO UPDATE", text)
            if _OR_REPLACE.search(bare):
                _refuse("INSERT OR REPLACE", text)
            if _MODIFYING_WORD.search(bare):
                _refuse("data-modifying CTE", text)
        elif stmt_type == "SELECT":
            if _MODIFYING_WORD.search(bare):
                _refuse("data-modifying CTE", text)
        elif stmt_type in ("DROP", "CREATE", "ALTER") and con is not None:
            _check_ddl(stmt_type, text, con)


# ----------------------------------------------------------------------
# The one allowance: per thread, per connection
# ----------------------------------------------------------------------

_local = threading.local()


def _stack(duck) -> list:
    stacks = getattr(_local, "stacks", None)
    if stacks is None:
        stacks = _local.stacks = {}
    return stacks.setdefault(id(duck), [])


def current_allowance(duck) -> DataDeleteAllowance | None:
    """The innermost open allowance for ``duck`` on this thread, or None."""
    stacks = getattr(_local, "stacks", None)
    stack = stacks.get(id(duck)) if stacks else None
    return stack[-1] if stack else None


@contextmanager
def allow_data_delete(duck, reason: str, tables):
    """Permit ``DELETE FROM`` on ``tables`` through ``duck``, on this thread only.

    Callers pass variable-data table names only (lineage is kept, D2).
    UPDATE, TRUNCATE and upserts stay refused. Logs INFO on open and close.
    """
    if isinstance(tables, str):
        tables = [tables]
    names = frozenset(str(t).lower() for t in tables)
    if not reason or not names:
        raise ValueError("allow_data_delete needs a reason and at least one table")
    allowance = DataDeleteAllowance(reason=reason, tables=names)
    stack = _stack(duck)
    stack.append(allowance)
    logger.info(
        "append-only: allow_data_delete OPEN reason=%r tables=%s thread=%d",
        reason, sorted(names), threading.get_ident(),
    )
    try:
        yield allowance
    finally:
        stack.pop()
        if not stack:
            _local.stacks.pop(id(duck), None)
        logger.info(
            "append-only: allow_data_delete CLOSED reason=%r thread=%d",
            reason, threading.get_ident(),
        )


# ----------------------------------------------------------------------
# Wiring: a checking wrapper around the raw duckdb connection
# ----------------------------------------------------------------------

#: Statements that cannot add or remove a table. Anything else (CREATE,
#: DROP, ALTER, ROLLBACK undoing one of those, ATTACH, a script of several
#: statements, something not text) is taken to: a wrong "may" only costs
#: one repeated lookup, a wrong "cannot" would leave a stale answer.
_KEEPS_TABLES = re.compile(r"\s*(SELECT|WITH|INSERT|UPDATE|DELETE|BEGIN|COMMIT)\b", re.IGNORECASE)


def may_change_tables(sql) -> bool:
    """Whether running *sql* could change which tables and views exist."""
    if not isinstance(sql, str) or not _KEEPS_TABLES.match(sql):
        return True
    return ";" in sql.rstrip().rstrip(";")



def guard_statement(duck, raw_con, sql) -> None:
    """Check one statement about to run on ``duck``; log ERROR and re-raise
    on refusal. ``raw_con`` runs the D11 queries (the caller holds the lock).
    Read-only connections skip the D11 queries (DuckDB refuses writes there)."""
    if not isinstance(sql, str):
        return
    try:
        check_append_only(
            sql,
            allowance=current_allowance(duck),
            con=None if getattr(duck, "read_only", False) else raw_con,
        )
    except AppendOnlyViolation as exc:
        logger.error(
            "append-only: REFUSED thread=%d tx_owner=%s db=%s: %s",
            threading.get_ident(), getattr(duck, "_tx_owner", None),
            getattr(duck, "db_path", "?"), exc,
        )
        raise


class GuardedConnection:
    """A raw ``duckdb`` connection whose statement-running methods check
    every statement first. Everything else passes through unchanged."""

    __slots__ = ("_raw", "_duck")

    def __init__(self, raw_con, duck):
        self._raw = raw_con
        self._duck = duck

    def execute(self, sql, *args, **kwargs):
        guard_statement(self._duck, self._raw, sql)
        self._note_catalog(sql)
        return self._raw.execute(sql, *args, **kwargs)

    def executemany(self, sql, *args, **kwargs):
        guard_statement(self._duck, self._raw, sql)
        self._note_catalog(sql)
        return self._raw.executemany(sql, *args, **kwargs)

    def sql(self, sql, *args, **kwargs):
        guard_statement(self._duck, self._raw, sql)
        self._note_catalog(sql)
        return self._raw.sql(sql, *args, **kwargs)

    def _note_catalog(self, sql) -> None:
        """Tell the connection when a statement may add or remove a table,
        so ``DuckConnection.table_exists`` asks again. Every statement
        passes here, which is why this is the place."""
        if may_change_tables(sql):
            forget = getattr(self._duck, "_forget_known_tables", None)
            if forget is not None:
                forget(sql)

    query = sql

    def cursor(self):
        """A cursor shares the database, so it is checked the same way."""
        return GuardedConnection(self._raw.cursor(), self._duck)

    def __getattr__(self, name):
        return getattr(self._raw, name)

