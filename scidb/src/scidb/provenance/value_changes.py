"""What differs between the values of two records of one variable: which
columns, before and now. THE owner of "91 → 130" in a run's report.

The database compares (one row per record in every value table): a column of
200,000 numbers is counted there in milliseconds, and only what differs is
read. A blank equals a blank, NaN included. Python writes the words.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass

from sciduckdb import OWN_FIELDS_COLUMN

from scidb.model.log import Log

#: Columns of one variable whose values are read; the rest are only named.
_COLUMNS_MAX = 40
#: Differing columns named in one sentence.
SHOWN = 3
_TEXT_CHARS = 60


@dataclass(frozen=True)
class ColumnChange:
    """One column that differs. ``text``: ``HR Post (bpm) 91 → 130``."""

    column: str
    before: str
    now: str
    text: str


def value_changes(duck, variable: str, pairs: "list[tuple[str, str]]") -> "dict[tuple[str, str], list[ColumnChange] | None]":
    """``{(earlier record, new record): its differing columns}``. ``[]``: no
    value differs. None: one of the two has no stored value any more."""
    pairs = list(dict.fromkeys(pairs))
    table = f"{variable}_data"
    if not pairs or not duck.table_exists(table):
        return dict.fromkeys(pairs)
    t0 = time.perf_counter()
    types = {
        c: t for c, t in duck.fetchall(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = ? "
            "AND column_name NOT IN ('record_id', ?) ORDER BY ordinal_position", [table, OWN_FIELDS_COLUMN])
    }
    columns = list(types)
    if not columns:
        return dict.fromkeys(pairs, [])
    asked = [[a for a, _b in pairs], [b for _a, b in pairs]]
    paired = (
        "WITH p AS (SELECT unnest(?::VARCHAR[]) AS a, unnest(?::VARCHAR[]) AS b) "
    )
    joined = f"FROM p LEFT JOIN {_q(table)} o ON o.record_id = p.a LEFT JOIN {_q(table)} n ON n.record_id = p.b"
    flags = ", ".join(
        f"CASE WHEN o.{_q(c)} IS DISTINCT FROM n.{_q(c)} THEN {i} END" for i, c in enumerate(columns)
    )
    out: dict = {}
    differing: dict[int, None] = {}
    for a, b, gone, found in duck.fetchall(
        f"{paired}SELECT p.a, p.b, o.record_id IS NULL OR n.record_id IS NULL, "
        f"list_filter([{flags}], lambda x: x IS NOT NULL) {joined}", asked,  # noqa: S608
    ):
        out[(a, b)] = None if gone else list(found)
        differing.update(dict.fromkeys([] if gone else found))
    read = sorted(differing)[:_COLUMNS_MAX]
    said: dict[tuple, ColumnChange] = {}
    if read:
        alone = len(columns) == 1
        for a, b, i, before, now, n_before, n_now, n_differ, most in duck.fetchall(
            paired + " UNION ALL ".join(_read_sql(i, columns[i], types[columns[i]], joined) for i in read),
            asked,
        ):
            said[(a, b, i)] = _said(
                "" if alone else columns[i], before, now, n_before, n_now, n_differ, most
            )
    answer = {
        pair: None if found is None else [
            said.get((*pair, i)) or ColumnChange(columns[i], "", "", f"{columns[i]} differs") for i in found
        ]
        for pair, found in out.items()
    }
    n_cells = sum(len(c) for c in answer.values() if c)
    Log.info(
        f"[changes] {variable}: {n_cells} of {len(columns) * len(pairs)} value(s) differ at "
        f"{sum(1 for c in answer.values() if c)} of {len(pairs)} result(s) in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return answer


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _read_sql(i: int, column: str, sql_type: str, joined: str) -> str:
    """One differing column's values: a scalar as text; a list as its two
    lengths, how many of its numbers differ, and the largest difference."""
    o, n = f"o.{_q(column)}", f"n.{_q(column)}"
    where = f"WHERE {o} IS DISTINCT FROM {n}"
    if not sql_type.endswith("[]"):
        return (
            f"SELECT p.a, p.b, {i}, CAST({o} AS VARCHAR), CAST({n} AS VARCHAR), "
            f"NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, NULL::DOUBLE {joined} {where}"
        )
    for _ in range(sql_type.count("[]") - 1):
        o, n = f"flatten({o})", f"flatten({n})"
    differ = f"list_filter(list_zip({o}, {n}), lambda x: x[1] IS DISTINCT FROM x[2])"
    numeric = sql_type.rstrip("[]") in ("DOUBLE", "FLOAT", "BIGINT", "INTEGER", "SMALLINT", "TINYINT", "HUGEINT")
    most = (
        f"list_max(list_filter(list_transform({differ}, lambda x: abs(x[1]::DOUBLE - x[2]::DOUBLE)), "
        f"lambda x: x IS NOT NULL AND NOT isnan(x)))" if numeric else "NULL::DOUBLE"
    )
    short = "CASE WHEN len({0}) <= 6 THEN CAST({0} AS VARCHAR) END"
    return (
        f"SELECT p.a, p.b, {i}, {short.format(o)}, {short.format(n)}, len({o}), len({n}), "
        f"len({differ}), {most} {joined} {where}"
    )


def _tidy(text: "str | None") -> str:
    if text is None or text.lower() == "nan":
        return "blank"
    return text[:-2] if text.endswith(".0") and text[:-2].lstrip("-").isdigit() else text


def _short(text: str) -> str:
    return text if len(text) <= _TEXT_CHARS else text[: _TEXT_CHARS - 1] + "…"


def _said(column: str, before, now, n_before, n_now, n_differ, most) -> ColumnChange:
    name = f"{column} " if column else ""
    if n_before is None and n_now is None:
        a, b = _short(_tidy(before)), _short(_tidy(now))
        return ColumnChange(column, a, b, f"{name}{a} → {b}")
    a = _short(before) if before is not None else _count(n_before)
    b = _short(now) if now is not None else _count(n_now)
    if n_before != n_now or (before is not None and now is not None):
        return ColumnChange(column, a, b, f"{name}{a} → {b}")
    by = f", by up to {most:.4g}" if most else ""
    return ColumnChange(column, a, b, f"{name}{n_differ:,} of {n_now:,} values differ{by}")


def _count(n: "int | None") -> str:
    return "blank" if n is None else f"{n:,} values"


def changes_text(changes: "list[ColumnChange] | None") -> str:
    """The differing columns of one result, in one sentence."""
    if changes is None:
        return "the earlier value was deleted"
    if not changes:
        return "stored in another form; no value differs"
    more = len(changes) - SHOWN
    return ", ".join(c.text for c in changes[:SHOWN]) + (f", and {more} more column{'s' if more > 1 else ''}" if more > 0 else "")


def of_columns(changes: "list[ColumnChange] | None", selector: "str | None") -> "list[ColumnChange] | None":
    """*changes* limited to the columns an argument reads. *selector*: its
    recorded column selection, or None for all of them. A dotted name is a
    field of the selected column (``segmented_data.RHAM``)."""
    if not changes or not selector:
        return changes
    try:
        read = json.loads(selector).get("columns")
    except (TypeError, ValueError, AttributeError):
        return changes
    if not read:
        return changes
    return [c for c in changes if any(c.column == r or c.column.startswith(f"{r}.") for r in map(str, read))]
