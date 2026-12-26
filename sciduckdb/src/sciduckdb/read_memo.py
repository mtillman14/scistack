"""Never ask DuckDB an exact repeat while one task runs.

``with remember_reads(duck):`` — inside the block, on this thread, a plain
read asked again with the same SQL and the same parameters is answered from
memory (``DuckConnection.fetchall`` / ``fetchone``). Off by default: the
caller opens the block around one task that asks many small questions.

Why: judging the 8 steps inside one submodule ran 672 statements, 355 of them
exact repeats costing a third of the time (2026-12-26,
.claude/plan-submodule-step-view.md).

An answer is kept only while nothing changed: any write, rollback, or
statement that may change which tables exist drops them all
(``DuckConnection.read_version``). Never remembered: a statement that is not a
plain SELECT, one with a clock, a random value, a sequence or a file in it,
one with a parameter whose value cannot be compared exactly, and a result of
more than :data:`MAX_ROWS` rows. Every caller gets its own copy.
"""

import copy
import datetime
import logging
import re
from contextlib import contextmanager
from contextvars import ContextVar

logger = logging.getLogger("sciduck")

#: A larger result is returned but not kept.
MAX_ROWS = 50_000

_MEMO: ContextVar["_Memo | None"] = ContextVar("sciduckdb_read_memo", default=None)

_READ = re.compile(r"\s*(SELECT|WITH)\b", re.IGNORECASE)
#: Anything that can answer differently, or do something, with no write between.
_NOT_REPEATABLE = re.compile(
    r"\b(now|random|uuid|uuidv4|uuidv7|gen_random_uuid|nextval|currval|setseed|today|"
    r"current_date|current_time|current_timestamp|localtime|localtimestamp|"
    r"get_current_time|get_current_timestamp|transaction_timestamp|"
    r"read_\w+|parquet_\w+|glob|sample|tablesample|"
    r"insert|update|delete|merge|current_setting|getenv)\b",
    re.IGNORECASE,
)
_EXACT = (str, bytes, int, float, bool, type(None), datetime.date, datetime.time)


class _Memo:
    def __init__(self, duck) -> None:
        self.duck = duck
        self.version = None
        self.answers: dict = {}
        self.asked = self.repeats = self.dropped = 0


def _key(value):
    """*value* as a hashable that equals another only for the same value of
    the same type (``1``, ``1.0`` and ``True`` differ). TypeError otherwise."""
    if isinstance(value, (list, tuple)):
        return (type(value).__name__, *(_key(v) for v in value))
    if isinstance(value, dict):
        return ("dict", *((_key(k), _key(v)) for k, v in value.items()))
    if type(value) in _EXACT or isinstance(value, datetime.datetime):
        return (type(value).__name__, repr(value) if isinstance(value, float) else value)
    raise TypeError(type(value).__name__)


def _has_containers(rows) -> bool:
    return any(isinstance(cell, (list, dict)) for row in rows for cell in row)


@contextmanager
def remember_reads(duck):
    """See the module docstring. Nested blocks share the outer one."""
    if _MEMO.get() is not None:
        yield
        return
    memo = _Memo(duck)
    token = _MEMO.set(memo)
    try:
        yield
    finally:
        _MEMO.reset(token)
        if memo.asked or memo.repeats:
            logger.info(
                "[read_memo] queries asked=%d, repeats answered from memory=%d, dropped by a write=%d",
                memo.asked, memo.repeats, memo.dropped,
            )


def answer(duck, op: str, sql, params, read):
    """``read()``, or the answer the same question got earlier in the block.
    *op*: the fetch method asking (their results differ in shape)."""
    memo = _MEMO.get()
    if memo is None or memo.duck is not duck:
        return read()
    try:
        if not isinstance(sql, str) or not _READ.match(sql) or _NOT_REPEATABLE.search(sql):
            raise TypeError("not a plain read")
        key = (op, sql, _key(params) if params else None)
    except TypeError:
        memo.asked += 1
        return read()
    version = duck.read_version
    if memo.version != version:
        memo.dropped += len(memo.answers)
        memo.answers, memo.version = {}, version
    if key in memo.answers:
        memo.repeats += 1
        held, containers = memo.answers[key]
        return _own(held, containers)
    memo.asked += 1
    result = read()
    rows = result if op == "fetchall" else [r for r in (result,) if r is not None]
    if len(rows) > MAX_ROWS or duck.read_version != version:
        return result
    containers = _has_containers(rows)
    memo.answers[key] = (result, containers)
    return _own(result, containers)


def _own(result, containers: bool):
    """The caller's own copy: rows are tuples, so only the list around them
    and list/dict cells can be changed."""
    if containers:
        return copy.deepcopy(result)
    return list(result) if isinstance(result, list) else result
