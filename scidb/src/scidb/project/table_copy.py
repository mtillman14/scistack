"""
Copying whole tables between project databases (portability Stage 7).

The one owner of "move these tables to another database, exactly": each
table's DDL (from DuckDB's own catalog, so primary keys and defaults survive
-- a copied variable table must still accept ``INSERT ... ON CONFLICT``),
its rows as Parquet, and the views over them. Used by the bundle's history
and data sections and by the GUI section's verbatim mode.

Loading is for a NEW project, and the database is append-only
(``.claude/plan-duckdb-owned-state.md`` D1, D13): a table the target already
has keeps the target's DDL and must be EMPTY -- a target table holding rows
refuses the whole load (:class:`TargetNotEmptyError`) before anything is
written, never emptied. The import opens the new database without starter
rows so that this holds. Each table receives the columns both sides have;
a column only the target has keeps its default; a column only the bundle has
is reported and dropped.

Append-only LOG tables (``sciduckdb.append_log``: ``<name>__log`` behind a
view ``<name>``) travel as their log, every row of the history. Asking
:func:`dump` for ``<name>`` dumps ``<name>__log``.

Every table whose ``seq`` is drawn from the shared ``_append_seq`` (the logs,
and write-once tables such as ``_data_clear``) is marked ``seq`` in
``tables.json``. On load, the ``seq`` values of ALL such tables in one load
are renumbered TOGETHER from the target's own ``_append_seq``: one block of
numbers is reserved and each old ``seq`` maps to its rank across the tables,
so the history keeps its original global order (stays linear) and never
collides with a ``seq`` the target hands out later. Separate :func:`load`
calls (the bundle's history, data and GUI sections) get separate blocks, in
the order they are loaded.
"""

from __future__ import annotations

import json
import re
import tempfile
from pathlib import Path

from sciduckdb.append_log import BOOKKEEPING_COLUMNS, LOG_SUFFIX, SEQUENCE
from scistacklog import Log

TABLES_FILE = "tables.json"

# A column default drawing from a sequence: ``DEFAULT nextval('_schema_id_seq')``.
_NEXTVAL = re.compile(r"nextval\(\s*'([^']+)'\s*\)", re.IGNORECASE)


class TargetNotEmptyError(ValueError):
    """A load into a database whose table already holds rows: an import
    makes a NEW project, and the database never deletes rows to make room."""

    def __init__(self, nonempty: "dict[str, int]"):
        self.nonempty = dict(nonempty)
        listed = ", ".join(f"{t} ({n} row(s))" for t, n in sorted(self.nonempty.items()))
        super().__init__(
            f"cannot load into tables that already hold rows: {listed}. A bundle "
            f"loads only into a NEW project's empty tables; nothing was loaded."
        )


def _ddl(duck, name: str) -> "str | None":
    row = duck.fetchone(
        "SELECT sql FROM duckdb_tables() WHERE schema_name = 'main' AND table_name = ?",
        [name],
    )
    return row[0] if row else None


def _view_ddl(duck, name: str) -> "str | None":
    row = duck.fetchone(
        "SELECT sql FROM duckdb_views() WHERE schema_name = 'main' AND view_name = ?",
        [name],
    )
    return row[0] if row else None


def _columns(duck, name: str) -> list[str]:
    return [
        r[0]
        for r in duck.fetchall(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = ? ORDER BY ordinal_position",
            [name],
        )
    ]


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def is_log(duck, name: str) -> bool:
    """Whether table *name* is an append-only log (``sciduckdb.append_log``):
    named ``<view>__log`` and carrying the bookkeeping columns."""
    return name.endswith(LOG_SUFFIX) and set(BOOKKEEPING_COLUMNS) <= set(_columns(duck, name))


def draws_seq(duck, name: str) -> bool:
    """Whether table *name* has a ``seq`` column drawn from the shared
    ``_append_seq`` (the one rule for "this table's seq is renumbered on
    load")."""
    row = duck.fetchone(
        "SELECT column_default FROM duckdb_columns() WHERE schema_name = 'main' "
        "AND table_name = ? AND column_name = 'seq'",
        [name],
    )
    return bool(row and row[0] and SEQUENCE in str(row[0]))


def _resolve(duck, name: str) -> "str | None":
    """The table to dump for *name*: itself, or ``<name>__log`` when *name* is
    the view over a log table. ``None`` when neither exists."""
    if _ddl(duck, name) is not None:
        return name
    log = name + LOG_SUFFIX
    if _view_ddl(duck, name) is not None and _ddl(duck, log) is not None and is_log(duck, log):
        return log
    return None


def dump(
    duck,
    tables: list[str],
    views: "list[str] | None" = None,
    *,
    select: "dict[str, str] | None" = None,
) -> "dict[str, bytes]":
    """``{relpath: bytes}``: ``tables.json`` (DDL per table, view DDL, row
    counts) and ``<table>.parquet`` per table. A table that does not exist is
    skipped (an untouched store never created it). A name that is the view
    over an append-only log dumps the log (``<name>__log``), marked ``log``.

    *select* ``{table: SQL SELECT}`` writes a table's Parquet from that query
    instead of ``SELECT *`` -- how an export transforms values while copying
    (``path_redaction.redact_tables``) without changing a row anywhere."""
    select = select or {}
    spec = {"tables": {}, "views": {}}
    files: dict[str, bytes] = {}
    with tempfile.TemporaryDirectory() as tmp:
        for requested in tables:
            name = _resolve(duck, requested)
            if name is None:
                continue
            ddl = _ddl(duck, name)
            query = select.get(name) or f"SELECT * FROM {_q(name)}"
            path = Path(tmp) / f"{name}.parquet"
            duck.execute(f"COPY ({query}) TO '{path.as_posix()}' (FORMAT PARQUET)")
            files[f"{name}.parquet"] = path.read_bytes()
            count = duck.fetchone(f"SELECT count(*) FROM ({query})")[0]
            entry = {"ddl": ddl, "rows": count}
            if draws_seq(duck, name):
                entry["seq"] = True
            if is_log(duck, name):
                view = name[: -len(LOG_SUFFIX)]
                entry.update({"log": True, "view": view, "view_ddl": _view_ddl(duck, view)})
            spec["tables"][name] = entry
    for name in views or []:
        if _resolve(duck, name) not in (None, name):
            # A view over an append-only log travels WITH its log (the log
            # entry's ``view_ddl``), never on its own: in a section that does
            # not carry the log (e.g. the data section's "every view" list
            # meeting a GUI log), loading it would name a missing table.
            Log.debug(f"[table_copy] dump: view {name} travels with its log, not as a view")
            continue
        ddl = _view_ddl(duck, name)
        if ddl is not None:
            spec["views"][name] = ddl
    files[TABLES_FILE] = json.dumps(spec, indent=2).encode("utf-8")
    Log.info(
        f"[table_copy] dump: {len(spec['tables'])} table(s), "
        f"{sum(t['rows'] for t in spec['tables'].values())} row(s), "
        f"{len(spec['views'])} view(s); log tables "
        f"{[n for n, t in spec['tables'].items() if t.get('log')] or 'none'}; "
        f"seq tables {[n for n, t in spec['tables'].items() if t.get('seq')] or 'none'}; "
        f"transformed while copying {sorted(select) or 'none'}"
    )
    return files


def _create_sequences_for(duck, name: str, ddl: str) -> None:
    """Create every sequence *ddl*'s column defaults draw from, if missing.

    A table recreated from its DDL in a database that lacks its sequence
    (``_schema`` and ``_schema_id_seq`` in the export's scratch database,
    WP B1 x A7) would fail with "sequence does not exist". The loaded rows
    carry their own ids, so the sequence's start does not matter there; a
    project's own tables already exist and keep their own sequences."""
    for seq in dict.fromkeys(_NEXTVAL.findall(ddl or "")):
        duck.execute(f"CREATE SEQUENCE IF NOT EXISTS {'.'.join(_q(p) for p in seq.split('.'))}")
        Log.debug(f"[table_copy] load {name}: ensured sequence {seq} for its DDL")


def _nonempty(duck, names) -> "dict[str, int]":
    out = {}
    for name in names:
        if _ddl(duck, name) is None:
            continue
        n = duck.fetchone(f"SELECT count(*) FROM {_q(name)}")[0]
        if n:
            out[name] = int(n)
    return out


def _renumbers(info: dict) -> bool:
    """Whether a dumped table's ``seq`` is renumbered on load (``seq`` marks
    any table drawing from ``_append_seq``; ``log`` predates that mark)."""
    return bool(info.get("seq") or info.get("log"))


def _seq_map(duck, sources: "dict[str, str]") -> "tuple[str | None, dict]":
    """Reserve one block of the target's ``_append_seq`` for every row of the
    renumbered tables (``{table: parquet path}``) and return the SQL of the
    map ``(old, new)``: each old ``seq`` -> its rank across all the tables,
    offset into the block. Returns ``(None, {})`` when there is nothing to
    renumber. Refuses a bundle whose tables share a ``seq`` (they were all
    drawn from one sequence, so that cannot be a real export)."""
    if not sources:
        return None, {}
    union = " UNION ALL ".join(f"SELECT seq FROM read_parquet('{p}')" for p in sources.values())
    n, distinct, old_lo, old_hi = duck.fetchone(
        f"SELECT count(*), count(DISTINCT seq), min(seq), max(seq) FROM ({union}) AS u"
    )
    if not n:
        return None, {}
    if distinct != n:
        msg = (
            f"[table_copy] the bundle's seq values are not unique across "
            f"{sorted(sources)} ({n} rows, {distinct} distinct); nothing loaded"
        )
        Log.error(msg)
        raise ValueError(msg)
    # One block of n consecutive numbers: the import is the database's only writer.
    new_lo, new_hi = duck.fetchone(
        f"SELECT min(s), max(s) FROM (SELECT nextval('{SEQUENCE}') AS s FROM range(?))", [int(n)]
    )
    if new_hi - new_lo + 1 != n:
        msg = (
            f"[table_copy] reserved {SEQUENCE} values {new_lo}..{new_hi} are not "
            f"{n} consecutive numbers (another writer?); nothing loaded"
        )
        Log.error(msg)
        raise RuntimeError(msg)
    Log.info(
        f"[table_copy] seq renumbering: {n} row(s) across {sorted(sources)}, "
        f"seq {old_lo}..{old_hi} -> {new_lo}..{new_hi} (original order kept)"
    )
    sql = (
        f"SELECT seq AS old, {int(new_lo)} + row_number() OVER (ORDER BY seq) - 1 AS new "
        f"FROM ({union}) AS u"
    )
    return sql, {"from": [old_lo, old_hi], "to": [new_lo, new_hi]}


def load(
    duck,
    files: "dict[str, bytes]",
    *,
    keep: "dict[str, str] | None" = None,
    clear: "dict[str, list[str]] | None" = None,
) -> dict:
    """Recreate the dumped tables in *duck* (a NEW project's database).

    Every table the target already has must be empty: otherwise
    :class:`TargetNotEmptyError` names each one and its row count, and
    nothing is loaded.

    *keep* ``{table: SQL condition}`` loads only the rows meeting it; *clear*
    ``{table: [column, ...]}`` loads those columns as NULL. Both filter while
    loading (nothing is loaded and then deleted); the bundle's own files are
    untouched, so what was left out is still there.

    Returns ``{"tables": {name: rows}, "views": [...], "dropped_columns":
    {table: [...]}, "left_out": {table: rows not kept}, "cleared": {table:
    kept rows that had a value in a cleared column}, "renumbered": {table:
    {"to": [lo, hi], "block": {"from": [lo, hi], "to": [lo, hi]}}}}`` --
    ``block`` is the whole load's old and new seq range (the last three only name
    tables where something was left out, cleared or renumbered)."""
    spec = json.loads(files[TABLES_FILE].decode("utf-8"))
    keep = keep or {}
    clear = clear or {}
    tables = spec.get("tables", {})
    nonempty = _nonempty(duck, tables)
    if nonempty:
        error = TargetNotEmptyError(nonempty)
        Log.error(f"[table_copy] load refused: {error}")
        raise error
    out = {
        "tables": {}, "views": [], "dropped_columns": {}, "left_out": {}, "cleared": {},
        "renumbered": {},
    }
    with tempfile.TemporaryDirectory() as tmp:
        paths = {}
        for name in tables:
            path = Path(tmp) / f"{name}.parquet"
            path.write_bytes(files[f"{name}.parquet"])
            paths[name] = path.as_posix()
        renumbered = [n for n, info in tables.items() if _renumbers(info)]
        if renumbered:
            # The renumbered tables' DDL draws seq from the shared sequence.
            duck.execute(f"CREATE SEQUENCE IF NOT EXISTS {SEQUENCE}")
        seq_map, seq_range = _seq_map(duck, {n: paths[n] for n in renumbered})
        for name, info in tables.items():
            is_log_table = bool(info.get("log"))
            if _ddl(duck, name) is None:
                _create_sequences_for(duck, name, info["ddl"])
                duck.execute(info["ddl"])
            if is_log_table and info.get("view_ddl") and _view_ddl(duck, info["view"]) is None:
                duck.execute(info["view_ddl"].replace("CREATE VIEW", "CREATE VIEW IF NOT EXISTS", 1))
            src = paths[name]
            # Top-level columns only (parquet_schema() would also list nested
            # list/struct fields, which can share a name with a real column).
            bundle_cols = [
                r[0] for r in duck.fetchall(f"DESCRIBE SELECT * FROM read_parquet('{src}')")
            ]
            target_cols = _columns(duck, name)
            shared = [c for c in bundle_cols if c in target_cols]
            dropped = [c for c in bundle_cols if c not in target_cols]
            if dropped:
                out["dropped_columns"][name] = dropped
            cols = ", ".join(_q(c) for c in shared)
            cleared = [c for c in clear.get(name, []) if c in shared]
            select = ", ".join(f"NULL AS {_q(c)}" if c in cleared else _q(c) for c in shared)
            condition = keep.get(name)
            where = f" WHERE coalesce(({condition}), FALSE)" if condition else ""
            if condition:
                left = duck.fetchone(
                    f"SELECT count(*) FROM read_parquet('{src}') "
                    f"WHERE NOT coalesce(({condition}), FALSE)"
                )[0]
                if left:
                    out["left_out"][name] = int(left)
            if cleared:
                had = " OR ".join(f"{_q(c)} IS NOT NULL" for c in cleared)
                n = duck.fetchone(f"SELECT count(*) FROM read_parquet('{src}'){where}"
                                  f"{' AND' if where else ' WHERE'} ({had})")[0]
                if n:
                    out["cleared"][name] = int(n)
            if seq_map is not None and name in renumbered and "seq" in shared:
                others = [c for c in shared if c != "seq"]
                col_list = ", ".join(_q(c) for c in others)
                b_cols = ", ".join(f"b.{_q(c)}" for c in others)
                duck.execute(
                    f"INSERT INTO {_q(name)} ({col_list}, seq) "
                    f"SELECT {b_cols}, m.new FROM (SELECT {select} FROM read_parquet('{src}'){where}) AS b "
                    f"JOIN ({seq_map}) AS m ON m.old = b.seq ORDER BY m.new"
                )
                lo, hi = duck.fetchone(f"SELECT min(seq), max(seq) FROM {_q(name)}")
                if lo is not None:
                    out["renumbered"][name] = {"to": [lo, hi], "block": seq_range}
                Log.info(f"[table_copy] load {name}: seq renumbered into {lo}..{hi}")
            else:
                duck.execute(
                    f"INSERT INTO {_q(name)} ({cols}) SELECT {select} FROM read_parquet('{src}'){where}"
                )
            out["tables"][name] = duck.fetchone(f"SELECT count(*) FROM {_q(name)}")[0]
            Log.debug(f"[table_copy] load {name}: {out['tables'][name]} row(s)")
    for name, ddl in spec.get("views", {}).items():
        duck.execute(ddl.replace("CREATE VIEW", "CREATE OR REPLACE VIEW", 1))
        out["views"].append(name)
    Log.info(
        f"[table_copy] load: {len(out['tables'])} table(s), "
        f"{sum(out['tables'].values())} row(s), {len(out['views'])} view(s); "
        f"dropped columns {out['dropped_columns'] or 'none'}; "
        f"left out {out['left_out'] or 'none'}; cleared {out['cleared'] or 'none'}; "
        f"renumbered {out['renumbered'] or 'none'}"
    )
    return out
