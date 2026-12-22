"""Where ``distribute="<key>"`` files a returned value's pieces. The one owner.

The target is the key the caller names. It must not be iterated, and a returned
table must not carry it as a column (its rows would already say where they go).
Every other schema-key column the table carries, and that the run does not
iterate, is part of each row's address, wherever it sits in the key order. Rows
are numbered 1, 2, ... in table order, restarting within each group of carried
key values. A table with no key columns (or a vector) is numbered from 1 per
combination.

No tree and no key order: since 2026-12-06 ``distribute=True`` (the tree's "key
below the iterated ones") is refused, so key order decides nothing about where
data goes (``.claude/plan-order-free-keys.md`` stage C). The target never depends
on whether duplicates exist. Both languages use these functions
(``scifor.matlab_loop`` for MATLAB). The shared cases are in
``docs/claude/distribute-cases.json``.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Sequence
from typing import Any

from .failures import ActionableError, SetupError, UserValueError


class DistributeError(ActionableError, ValueError):
    """``distribute`` cannot file this table. Deterministic across
    combinations, so it stops the run instead of skipping each one."""

    scifor_fatal = True


class MissingSchemaKeyError(UserValueError, ValueError):
    """Rows of a returned table have a blank value in a schema-key column, so
    they have no address to be saved at. About what the user's function
    returned, so a :class:`UserValueError` ("Fixable in your function")."""

    scifor_fatal = True


def distribute_option(value: Any) -> "bool | str":
    """THE spelling of the ``distribute`` option: ``False``, a schema key NAME
    (the target), or ``True``. ``True`` is still READ (rows stored before
    2026-12-06 say ``distribute=true`` and must still label and recompute);
    ``for_each`` refuses it (``scifor.foreach.resolve_distribute_target``). Every reader (scifor, the MATLAB bridge, scidb's
    ``RunOptions``, the GUI) goes through here, so ``"trial"``, ``True`` and
    the text ``"true"`` mean one thing everywhere.

    A name is the way to say where pieces land when the tree's default is
    wrong for some of the data (a task that has no ``speed``):
    docs/claude/branched-schema-keys.md, "Direction".
    """
    if value is None or value is False:
        return False
    if value is True:
        return True
    if isinstance(value, str):
        text = value.strip()
        if text.lower() in ("", "false", "0"):
            return False
        if text.lower() in ("true", "1"):
            return True
        return text
    return bool(value)


def distribute_target_name(value: Any) -> "str | None":
    """The stated target of a ``distribute`` option, or None (off, or ``True``)."""
    option = distribute_option(value)
    return option if isinstance(option, str) else None


def distribute_target_choices(
    schema_keys: Sequence[str], iterated: Iterable[str]
) -> "list[str]":
    """The keys ``distribute="<key>"`` may name for a run iterating *iterated*:
    every schema key the run does not iterate, in dataset order. THE rule:
    ``for_each`` refuses any other name, and the GUI's target dropdown lists
    exactly these (``get_schema_level``'s ``distribute_targets``)."""
    skip = set(iterated)
    return [k for k in schema_keys if k not in skip]


def resolve_target(
    schema_keys: Sequence[str],
    target: str,
    columns: Iterable[str],
    *,
    iterated: Iterable[str] = (),
    output_name: str = "output",
) -> "tuple[str, list[str]]":
    """``(target, carried)`` for one returned table.

    *carried* are the table's schema-key columns that the run does not
    iterate, in dataset order; each row's values in them are part of its
    address. The table must not carry *target* itself.
    """
    keys = list(schema_keys)
    present = {str(c) for c in columns}
    if target not in keys:
        raise SetupError(f"{target!r} is not a schema key (schema keys: {keys}).")
    if target in present:
        raise DistributeError(
            f"distribute={target!r} but {output_name} carries a {target!r} column: its "
            f"rows already say where they go. Turn distribute off (the column files "
            f"them), or name a key the table does not carry."
        )
    skip = set(iterated)
    carried = [k for k in keys if k in present and k not in skip]
    return target, carried


def row_order_warning(value: Any, *, reads_file: bool, reads_data: bool) -> "str | None":
    """What to say about a file loader that uses ``distribute``, or None. THE
    condition and the wording: the run's log, the run report and the step's
    status all show this.

    A returned table that names the target key is refused
    (:func:`resolve_target`), so distribute always means row order. Splitting
    saved data that way defines the key (cycle 1, 2, ...). In a file the rows
    usually have numbers of their own, and a gap shifts every later one
    (2026-12-21: a GAITRite file without trial 4 filed trials 5-11 as 4-10, and
    the EMG was cut with the next trial's gait events)."""
    target = distribute_target_name(value)
    if target is None or not reads_file or reads_data:
        return None
    return (
        f"{target} was numbered 1, 2, 3... by row order, not read from the file. If the "
        f"file skips a {target}, every later one gets the wrong number. To use the "
        f"file's own numbers, return a table with a {target!r} column and turn off "
        f"distribute."
    )


def _is_blank(value: Any) -> bool:
    if value is None:
        return True
    try:
        return bool(value != value)
    except (TypeError, ValueError):
        return False


def group_ordinals(
    carried: Sequence[str],
    columns: Sequence[Sequence[Any]],
    *,
    output_name: str = "output",
    where: str = "",
) -> "list[int]":
    """1-based position of each row within its group of carried key values, in
    table order. *columns* holds one sequence per key in *carried*. A blank
    value raises :class:`MissingSchemaKeyError` naming the rows."""
    details = []
    for key, values in zip(carried, columns, strict=True):
        rows = [i for i, value in enumerate(values) if _is_blank(value)]
        if rows:
            details.append(f"{key}: row(s) {rows[:20]}")
    if details:
        raise MissingSchemaKeyError(
            f"{output_name}{f' at {where}' if where else ''}: blank schema key "
            f"value(s), so these rows cannot be distributed ({'; '.join(details)}; "
            f"0-based rows of the returned table). Nothing from this call was "
            f"saved. Give every row a value, or leave these rows out."
        )
    seen: Counter = Counter()
    ordinals: list[int] = []
    for group in zip(*columns, strict=True):
        seen[group] += 1
        ordinals.append(seen[group])
    return ordinals


def multi_row_groups(
    carried: Sequence[str],
    columns: Sequence[Sequence[Any]],
) -> "list[tuple[dict, int]]":
    """``[({key: value}, row count)]`` of the groups with more than one row, in
    table order, for the log: these are the rows the numbering tells apart."""
    counts = Counter(zip(*columns, strict=True))
    return [
        (dict(zip(carried, group, strict=True)), count)
        for group, count in counts.items()
        if count > 1
    ]
