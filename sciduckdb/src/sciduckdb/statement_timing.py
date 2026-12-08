"""How long each statement took on the locked connection, and a per-request tally.

The one owner of statement timing. ``DuckConnection`` calls :func:`record`
for every statement it runs (time measured with ``_lock`` held, so it is the
statement's own execute + fetch, not the wait for the lock, which is recorded
separately). A caller that wants totals for a unit of work wraps it in
:func:`statement_tally`::

    with statement_tally("get_pipeline") as tally:
        ...
    log(tally.summary())

Why it exists: a 3–5 s ``get_pipeline`` for ~10 nodes was made of ~40 steps
of 50–150 ms each, and the log could not say whether those milliseconds were
SQL, macro planning, DDL commits or Python (scistack-debug.log 2026-12-08,
``.claude/plan-get-pipeline-perf.md``).

The tally is held in a ``ContextVar``: a statement counts toward the tallies
open in the context that ran it. The GUI serves each request on its own
thread, and a new thread starts with an empty context, so concurrent requests
never count each other's statements. Work handed to another thread is not
counted unless that thread opens its own tally.
"""

from __future__ import annotations

import logging
import re
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

logger = logging.getLogger("sciduck")

#: A statement at least this long is DEBUG-logged with its SQL.
SLOW_STATEMENT_S = 0.025

#: Shapes are cut to this many characters: enough to tell queries apart.
_SHAPE_CHARS = 140

_ACTIVE: ContextVar[tuple["StatementTally", ...]] = ContextVar(
    "sciduck_statement_tallies", default=()
)

_WS = re.compile(r"\s+")
_STRING = re.compile(r"'(?:[^']|'')*'")
_NUMBER = re.compile(r"\b\d+(?:\.\d+)?\b")
_PARAM_LIST = re.compile(r"\(\s*\?(?:\s*,\s*\?)+\s*\)")


def sql_shape(sql: str) -> str:
    """*sql* with literals and parameter lists blanked, so the same query
    with different values groups together."""
    if not isinstance(sql, str):
        return f"<{type(sql).__name__}>"
    shape = _WS.sub(" ", sql).strip()
    shape = _STRING.sub("'?'", shape)
    shape = _NUMBER.sub("?", shape)
    shape = _PARAM_LIST.sub("(?, …)", shape)
    if len(shape) > _SHAPE_CHARS:
        shape = shape[: _SHAPE_CHARS - 1] + "…"
    return shape


@dataclass
class ShapeStats:
    count: int = 0
    total_s: float = 0.0
    max_s: float = 0.0


@dataclass
class StatementTally:
    """Totals for the statements run while this tally was open."""

    label: str = ""
    count: int = 0
    sql_s: float = 0.0
    lock_wait_s: float = 0.0
    #: Statements that were the first on a freshly (re)opened file.
    first_after_open: int = 0
    by_shape: dict[str, ShapeStats] = field(default_factory=dict)
    by_op: dict[str, int] = field(default_factory=dict)
    #: Statement kind (first SQL word: SELECT, CREATE, ...) -> [count, seconds].
    by_kind: dict[str, list] = field(default_factory=dict)
    started: float = field(default_factory=time.perf_counter)

    def add(self, op: str, shape: str, elapsed_s: float, waited_s: float,
            first_after_open: bool) -> None:
        self.count += 1
        self.sql_s += elapsed_s
        self.lock_wait_s += waited_s
        if first_after_open:
            self.first_after_open += 1
        self.by_op[op] = self.by_op.get(op, 0) + 1
        kind = self.by_kind.setdefault(shape.split(" ", 1)[0].upper(), [0, 0.0])
        kind[0] += 1
        kind[1] += elapsed_s
        stats = self.by_shape.get(shape)
        if stats is None:
            stats = self.by_shape[shape] = ShapeStats()
        stats.count += 1
        stats.total_s += elapsed_s
        stats.max_s = max(stats.max_s, elapsed_s)

    def top_shapes(self, n: int = 5) -> list[tuple[str, ShapeStats]]:
        """The *n* shapes with the most total time, most first."""
        return sorted(self.by_shape.items(), key=lambda kv: -kv[1].total_s)[:n]

    def headline(self) -> str:
        """One short clause for a request's log line."""
        return (
            f"sql: {self.count} stmt in {self.sql_s * 1000:.0f} ms, "
            f"lock wait {self.lock_wait_s * 1000:.0f} ms"
        )

    def summary(self, top: int = 5) -> str:
        """Headline, wall time, statements by kind, and the costliest shapes."""
        wall_ms = (time.perf_counter() - self.started) * 1000
        sql_ms = self.sql_s * 1000
        parts = [
            f"[sql-tally] {self.label}: {self.count} statement(s), "
            f"SQL {sql_ms:.0f} ms of {wall_ms:.0f} ms wall "
            f"({(sql_ms / wall_ms * 100) if wall_ms else 0:.0f}%), "
            f"lock wait {self.lock_wait_s * 1000:.0f} ms, "
            f"first-after-open {self.first_after_open}, "
            f"{len(self.by_shape)} distinct shape(s); by op {self.by_op}",
            "  by kind: " + ", ".join(
                f"{k} {n}x {t * 1000:.0f} ms"
                for k, (n, t) in sorted(self.by_kind.items(), key=lambda kv: -kv[1][1])
            ),
        ]
        for i, (shape, st) in enumerate(self.top_shapes(top), 1):
            parts.append(
                f"  #{i} {st.total_s * 1000:.0f} ms over {st.count}x "
                f"(max {st.max_s * 1000:.0f} ms): {shape}"
            )
        return "\n".join(parts)


@contextmanager
def statement_tally(label: str = ""):
    """Count every statement this context runs until the block exits.
    Tallies nest: a statement counts toward every open one."""
    tally = StatementTally(label=label)
    token = _ACTIVE.set(_ACTIVE.get() + (tally,))
    try:
        yield tally
    finally:
        _ACTIVE.reset(token)


def record(op: str, sql, elapsed_s: float, waited_s: float = 0.0, *,
           n_since_open: int = 0, db_path: str = "") -> None:
    """Note one statement. Called by ``DuckConnection`` with its lock held.

    ``n_since_open`` is the statement's 1-based position since the file was
    last opened, so the first statement after a reopen (cold buffer cache)
    can be told apart.
    """
    first = n_since_open == 1
    tallies = _ACTIVE.get()
    slow = elapsed_s >= SLOW_STATEMENT_S
    if not tallies and not slow and not first:
        return
    shape = sql_shape(sql)
    for tally in tallies:
        tally.add(op, shape, elapsed_s, waited_s, first)
    if first:
        logger.debug(
            "[sql] first statement after open of %s: %s %.1f ms: %s",
            db_path, op, elapsed_s * 1000, shape,
        )
    elif slow:
        logger.debug(
            "[sql] slow %s %.1f ms (#%d since open): %s",
            op, elapsed_s * 1000, n_since_open, shape,
        )
