"""Data inventory: which schema-key combinations have no ``_schema`` row?

The question is answered at exactly the keys the caller chooses (default:
every schema key). The universe is the Cartesian product of each chosen key's
values, and each combination in it gets one status:

* ``present``  — some ``_schema`` row projects onto it. A deeper row counts
  for its projection: ``S01/T2/trial3/cycle5`` makes ``S01/T2/trial3`` present
  when ``cycle`` is not chosen. A row that is NULL at any chosen key can't fill
  a combination and is ignored.
* ``excluded`` — an active ``exclude_schema`` matches it (rules owned by
  :func:`scidb.store.exclusions.exclusion_status`). Excluded wins over present.
* ``missing``  — neither.

Only the database is consulted, never a Variable. Each key's values are every
value it has anywhere in ``_schema`` (``DatabaseManager.distinct_schema_values``,
which also applies the declared ``[schema_keys]`` level order), so a subject
that exists only at subject level shows every deeper combination as missing.

**Planning keys** (``scidb.store.key_roles``; formerly "Within"). Each chosen
key is either *crossed* (``keys``) or *planning* (``planning``). The inventory runs separately for every combination of the
Planning keys' values that exists in ``_schema`` (a *stratum*); inside a
stratum the universe is the product of each Cross key's values **found in
that stratum's rows**. So in a two-arm study, ``planning=["group"]`` stops a
CBrace subject from being reported missing at Traditional-only sessions. A
row NULL at a Planning key belongs to no stratum. Limitation: a value only
counts as expected in a stratum if something in that stratum has it.

**Collapsed blocks.** A view collapses by default: when every combination
sharing a prefix of the Cross keys (schema order) has one status, the block
is shown as ONE row with :data:`ALL_LEVELS` in the deeper Cross columns. The
shallowest uniform block wins, so a subject with no data at all is one row
``(all), (all)``. ``(all)`` means every level of that key in the stratum.
Statuses and counts are per combination and do not change.

Owners (CLAUDE.md NOTE 4): :func:`schema_inventory` computes statuses,
:func:`strata_of` the strata and their per-key values, :func:`inventory_table`
decides which columns and rows a "missing only" / "all" view shows (and
collapses them, via :func:`_collapse_rows`), and
:func:`write_inventory_csv` writes that table. The CLI, the Inspector and the
GUI only consume these. Design notes: docs/claude/data-inventory.md.
"""

from __future__ import annotations

import csv
import itertools
import math
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from scidb.model.log import Log

if TYPE_CHECKING:
    from collections.abc import Iterable

    from scidb.store.database import DatabaseManager

PRESENT = "present"
MISSING = "missing"
EXCLUDED = "excluded"
STATUSES = (PRESENT, MISSING, EXCLUDED)

#: Value shown in a Cross column a collapsed row stands for every level of.
ALL_LEVELS = "(all)"

#: Above this many combinations the product is refused before it is built.
MAX_COMBINATIONS = 1_000_000


def _zero_counts() -> dict[str, int]:
    return {s: 0 for s in STATUSES}


@dataclass
class StratumSummary:
    """One combination of the Planning keys' values and its own inventory.

    ``levels`` holds each Cross key's values seen in this stratum, in the
    global (declared) order.
    """

    values: dict[str, str]
    levels: dict[str, list[str]]
    product_size: int = 0
    counts: dict[str, int] = field(default_factory=_zero_counts)

    def label(self) -> str:
        return ", ".join(f"{k}={v}" for k, v in self.values.items())

    def to_dict(self) -> dict:
        return {
            "values": dict(self.values),
            "product_size": self.product_size,
            "counts": dict(self.counts),
        }


@dataclass
class SchemaInventory:
    """Every combination of the chosen keys, each with its status.

    ``keys`` are the Cross keys and ``planning`` the Planning keys (both in schema
    order). ``columns`` — every Cross and Planning key, in schema order — is the
    one owner of column order. ``rows`` holds one tuple per combination: the
    values in ``columns`` order (as stored — always strings) followed by the
    status. Rows are grouped by stratum, then in product order of the
    declared level order.

    ``levels`` is each column's global value list. ``strata`` is empty when
    there are no Planning keys; ``product_size`` and ``counts`` are totals over
    all strata.

    ``row_blocks`` is how ``rows`` is laid out: consecutive runs of
    ``product_size`` rows, one per block, in order. It equals ``strata`` with
    Planning keys and is one stratum (no values, global levels) without them.
    :func:`_collapse_rows` reads it.
    """

    keys: list[str]
    levels: dict[str, list[str]]
    planning: list[str] = field(default_factory=list)
    columns: list[str] = field(default_factory=list)
    strata: list[StratumSummary] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=_zero_counts)
    product_size: int = 0
    row_blocks: list[StratumSummary] = field(default_factory=list, repr=False)

    def __post_init__(self):
        if not self.columns:
            self.columns = list(self.keys)

    def to_dict(
        self,
        missing_only: bool = True,
        limit: int | None = None,
        collapse: bool = True,
    ) -> dict:
        """JSON shape shared by ``scidb inventory --json`` and the GUI."""
        columns, rows = inventory_table(self, missing_only, collapse=collapse)
        total = len(rows)
        if limit is not None and total > limit:
            rows = rows[:limit]
        return {
            "keys": list(self.keys),
            "planning": list(self.planning),
            "levels": {k: list(v) for k, v in self.levels.items()},
            "columns": columns,
            "rows": [list(r) for r in rows],
            "total_rows": total,
            "truncated": len(rows) < total,
            "counts": dict(self.counts),
            "product_size": self.product_size,
            "strata": [s.to_dict() for s in self.strata],
            "missing_only": missing_only,
            "collapse": collapse,
            "all_marker": ALL_LEVELS,
        }


def schema_inventory(
    db: DatabaseManager,
    keys: list[str] | None = None,
    planning: list[str] | None = None,
    *,
    max_combinations: int = MAX_COMBINATIONS,
) -> SchemaInventory:
    """Cross the chosen schema keys and give every combination a status.

    Args:
        db: DatabaseManager.
        keys: Schema keys to cross. ``None`` = every schema key not in
            ``planning``. Returned in schema order whatever order they are
            given in.
        planning: Planning keys: the inventory runs separately for each (one stratum per
            existing combination of their values). ``None``/empty = no strata.
        max_combinations: Refuse (ValueError) when the product (summed over
            strata) would be larger.

    Raises:
        ValueError: ``keys`` is empty, names an unknown key, a key is both
            Cross and Planning, no Cross key is left, or the product exceeds
            ``max_combinations``.
    """
    from scidb.store.exclusions import exclusion_status

    t0 = time.perf_counter()
    schema_keys = list(db.dataset_schema_keys)
    planning_keys = _resolve_planning(schema_keys, planning)
    chosen = _resolve_cross(schema_keys, keys, planning_keys)
    columns = [k for k in schema_keys if k in chosen or k in planning_keys]

    levels = {k: [str(v) for v in db.distinct_schema_values(k)] for k in columns}
    sizes = {k: len(levels[k]) for k in chosen}

    if planning_keys:
        strata = strata_of(db, planning_keys, chosen, levels)
    else:
        strata = [StratumSummary(values={}, levels={k: levels[k] for k in chosen})]
    for s in strata:
        s.product_size = math.prod(len(s.levels[k]) for k in chosen)
    product_size = sum(s.product_size for s in strata)

    if product_size > max_combinations:
        if planning_keys:
            largest = sorted(strata, key=lambda s: -s.product_size)[:3]
            detail = (
                f"{len(strata)} strata of {planning_keys}; largest: "
                + "; ".join(f"{s.label()}: {s.product_size:,}" for s in largest)
            )
        else:
            detail = f"values per key: {sizes}"
        msg = (
            f"Inventory of {chosen} would have {product_size:,} combinations "
            f"({detail}), above the limit of {max_combinations:,}. "
            f"Uncheck a key to cross fewer"
            + (", or make a key Planning." if not planning_keys else ".")
        )
        Log.warn(f"schema_inventory: refused — {msg}")
        raise ValueError(msg)

    inv = SchemaInventory(
        keys=chosen,
        levels=levels,
        planning=planning_keys,
        columns=columns,
        strata=strata if planning_keys else [],
        product_size=product_size,
        row_blocks=strata,
    )
    if product_size == 0:
        Log.info(
            f"schema_inventory: keys={chosen} planning={planning_keys} "
            f"strata={len(inv.strata)} values={sizes} product=0 "
            f"(no _schema values) in {(time.perf_counter() - t0) * 1000:.1f} ms"
        )
        return inv

    present = {
        tuple(str(v) for v in combo)
        for combo in db.distinct_schema_combinations(columns)
    }

    # Every combination, in columns order, tagged with its stratum.
    combos: list[tuple] = []
    owners: list[StratumSummary] = []
    for s in strata:
        for cross_combo in itertools.product(*(s.levels[k] for k in chosen)):
            values = {**s.values, **dict(zip(chosen, cross_combo))}
            combos.append(tuple(values[k] for k in columns))
            owners.append(s)
    excluded = exclusion_status(
        [dict(zip(columns, combo)) for combo in combos], schema_keys, db
    )

    rows = []
    for combo, stratum, is_excluded in zip(combos, owners, excluded):
        if is_excluded:
            status = EXCLUDED
        elif combo in present:
            status = PRESENT
        else:
            status = MISSING
        inv.counts[status] += 1
        stratum.counts[status] += 1
        rows.append((*combo, status))
    inv.rows = rows

    for s in inv.strata:
        Log.debug(
            f"schema_inventory: stratum {s.label()} "
            f"values={ {k: len(v) for k, v in s.levels.items()} } "
            f"product={s.product_size} present={s.counts[PRESENT]} "
            f"missing={s.counts[MISSING]} excluded={s.counts[EXCLUDED]}"
        )
    Log.info(
        f"schema_inventory: keys={chosen} planning={planning_keys} "
        f"strata={len(inv.strata)} values={sizes} product={product_size} "
        f"present={inv.counts[PRESENT]} missing={inv.counts[MISSING]} "
        f"excluded={inv.counts[EXCLUDED]} "
        f"in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return inv


def strata_of(
    db: DatabaseManager,
    planning: list[str],
    cross: list[str],
    levels: dict[str, list[str]],
) -> list[StratumSummary]:
    """The strata (existing combinations of the Planning keys' values) and each
    one's Cross-key values. The one owner of both, public since GitHub #28:
    planned locations (``scidb.provenance.status``) take a variable's levels
    within each group of the planning keys (``scidb.store.key_roles``)
    through this, as the inventory does.

    Strata are in product order of the Planning keys' global values; a stratum's
    values for a key keep the global (declared) order. A row NULL at a Planning
    key or at the Cross key belongs to no stratum (``distinct_schema_combinations``
    skips NULLs).
    """
    existing = {
        tuple(str(v) for v in combo)
        for combo in db.distinct_schema_combinations(planning)
    }
    keys_in_stratum: dict[tuple, dict[str, set[str]]] = {
        combo: {k: set() for k in cross} for combo in existing
    }
    n = len(planning)
    for key in cross:
        for combo in db.distinct_schema_combinations([*planning, key]):
            combo = tuple(str(v) for v in combo)
            keys_in_stratum[combo[:n]][key].add(combo[n])

    strata = []
    for combo in itertools.product(*(levels[k] for k in planning)):
        if combo not in existing:
            continue
        seen = keys_in_stratum[combo]
        strata.append(
            StratumSummary(
                values=dict(zip(planning, combo)),
                levels={k: [v for v in levels[k] if v in seen[k]] for k in cross},
            )
        )
    return strata


def inventory_table(
    inv: SchemaInventory, missing_only: bool, collapse: bool = True
) -> tuple[list[str], list[tuple]]:
    """The columns and rows one view shows: the one owner of both modes.

    ``missing_only``: only ``missing`` rows, key columns only (no status —
    every row would say the same thing). Otherwise every row plus a
    ``status`` column. Key columns are ``inv.columns`` (Cross and Planning keys
    in schema order).

    ``collapse``: each block of combinations that share a prefix of the Cross
    keys and all have one status is shown as one row, with
    :data:`ALL_LEVELS` in the deeper Cross columns (:func:`_collapse_rows`).
    ``False`` = one row per combination.
    """
    n = len(inv.columns)
    rows = _collapse_rows(inv) if collapse else inv.rows
    if missing_only:
        return list(inv.columns), [r[:n] for r in rows if r[n] == MISSING]
    return [*inv.columns, "status"], list(rows)


def row_keyset(
    columns: list[str], row: list[str] | tuple, all_marker: str = ALL_LEVELS
) -> dict[str, str]:
    """The schema keys one displayed row stands for — what to pass to
    ``exclude_schema`` / ``include_schema`` to act on exactly that row.

    *columns* and *row* are one view's header and row as
    :func:`inventory_table` (or ``to_dict``) produced them. The ``status``
    cell is dropped, and so is every *all_marker* cell (and every
    not-recorded ``—`` cell, see below): a collapsed row
    ``subject=C03, session=(all)`` stands for every session of C03, which is
    the wildcard ``{subject: C03}``. Keys not in the view (Off) are absent,
    so they are wildcards too.

    Raises ``ValueError`` when *row* and *columns* differ in length or no key
    is left (a row that is ``(all)`` everywhere is the whole dataset, which
    is refused rather than excluded).
    """
    if len(row) != len(columns):
        raise ValueError(
            f"row has {len(row)} cell(s) but there are {len(columns)} column(s): "
            f"{columns}"
        )
    from scidb.store.unrecorded import UNRECORDED_TEXT

    # A not-recorded cell ("—", scidb.store.unrecorded) is dropped too: an
    # exclusion cannot name "blank", so it leaves the key out (every value of
    # it at the rest of the row's keys). Fine where the group has no other
    # value for that key (the usual case); docs/claude/planning-keys.md.
    keys = {
        c: str(v)
        for c, v in zip(columns, row)
        if c != "status" and str(v) not in (all_marker, UNRECORDED_TEXT)
    }
    if not keys:
        raise ValueError(
            "This row stands for every combination (no key has a single "
            "value); refusing to act on the whole dataset."
        )
    Log.debug(f"row_keyset: columns={list(columns)} row={list(row)} -> {keys}")
    return keys


def _collapse_rows(inv: SchemaInventory) -> list[tuple]:
    """``inv.rows`` with every uniform block folded into one row.

    Per row block (stratum), a *block* is every combination sharing a prefix
    of the Cross-key values. Walking prefixes shallow-to-deep in level order,
    the first prefix whose rows all have one status becomes one row: its own
    values, :data:`ALL_LEVELS` in the deeper Cross columns (the value itself
    for a key with one level in the stratum), the Planning values of the
    stratum, and that status. Otherwise it recurses one key deeper. A
    single combination is always uniform, so every row is accounted for, and
    rows keep product order. O(rows × Cross keys).
    """
    n = len(inv.columns)
    cross = list(inv.keys)
    m = len(cross)
    cross_pos = [inv.columns.index(k) for k in cross]
    blocks = inv.row_blocks or [
        StratumSummary(values={}, levels={k: inv.levels[k] for k in cross},
                       product_size=len(inv.rows))
    ]

    clash = [k for k in cross if ALL_LEVELS in inv.levels.get(k, ())]
    if clash:
        Log.warn(
            f"inventory_table: schema key(s) {clash} have a real level "
            f"{ALL_LEVELS!r}; collapsed rows use the same text"
        )

    out: list[tuple] = []
    collapsed_at: Counter = Counter()  # first collapsed key -> blocks
    start = 0
    for block in blocks:
        block_rows = inv.rows[start:start + block.product_size]
        start += block.product_size
        if not block_rows:
            continue
        levels = [block.levels[k] for k in cross]
        # Rows still to come at depth d, for one prefix: product of the
        # remaining level counts.
        remaining = [math.prod(len(lv) for lv in levels[d:]) for d in range(m + 1)]
        tally: Counter = Counter()
        for r in block_rows:
            values = tuple(r[p] for p in cross_pos)
            for d in range(m + 1):
                tally[(values[:d], r[n])] += 1

        def walk(prefix: tuple, depth: int) -> None:
            for status in STATUSES:
                if tally[(prefix, status)] == remaining[depth]:
                    row = [None] * n
                    for k, v in block.values.items():
                        row[inv.columns.index(k)] = v
                    for d, p in enumerate(cross_pos):
                        row[p] = prefix[d] if d < depth else _all_of(levels[d])
                    out.append((*row, status))
                    folded = [k for k, lv in zip(cross[depth:], levels[depth:]) if len(lv) > 1]
                    if folded:
                        collapsed_at[folded[0]] += 1
                    return
            for v in levels[depth]:
                walk((*prefix, v), depth + 1)

        walk((), 0)

    if collapsed_at:
        Log.debug(
            f"inventory_table: collapse rows {len(inv.rows)} -> {len(out)} "
            f"(blocks collapsed from key: {dict(collapsed_at)})"
        )
    return out


def _all_of(levels: list[str]) -> str:
    """A collapsed cell: :data:`ALL_LEVELS`, or the value itself when the key
    has only one level in the stratum (nothing was folded, so say which)."""
    return levels[0] if len(levels) == 1 else ALL_LEVELS


def absent_locations(
    db: DatabaseManager,
    keys: list[str],
    present: "Iterable[tuple]",
) -> list[tuple]:
    """Locations the dataset HAS at these schema keys where a variable has no
    record: the "No record" reason of a plot's "Not plotted" list
    (`scistackplot.reduce.omissions`; user, 2026-11-01).

    A location exists when some ``_schema`` row projects onto it with every
    one of ``keys`` non-NULL — another variable saved there, at that depth or
    deeper (`DatabaseManager.distinct_schema_combinations`). Not the Cartesian
    product: a combination nobody ever saved at is not "missing a record", it
    is not a place. Excluded locations (`scidb.store.exclusions.exclusion_status`)
    are left out — an exclusion is the user's choice, never an omission.
    ``present`` holds the variable's own locations (values as text). Returned
    sorted, values as stored text.
    """
    from scidb.store.exclusions import exclusion_status

    t0 = time.perf_counter()
    keys = list(keys)
    if not keys:
        return []
    have = {tuple(str(v) for v in row) for row in present}
    existing = [tuple(str(v) for v in row) for row in db.distinct_schema_combinations(keys)]
    candidates = sorted(row for row in set(existing) if row not in have)
    if candidates:
        order = list(db.dataset_schema_keys)
        excluded = exclusion_status([dict(zip(keys, row)) for row in candidates], order, db)
        absent = [row for row, out in zip(candidates, excluded) if not out]
    else:
        excluded, absent = [], []
    Log.info(
        "absent_locations %s: %d location(s) exist, %d with a record, %d without "
        "(%d excluded, left out) in %.3fs",
        keys,
        len(set(existing)),
        len(set(existing)) - len(candidates),
        len(absent),
        sum(excluded),
        time.perf_counter() - t0,
    )
    return absent


def write_inventory_csv(
    inv: SchemaInventory, path: str | Path, missing_only: bool, collapse: bool = True
) -> int:
    """Write the inventory as long-format CSV; return the number of data rows.

    One column per chosen key (schema order), plus ``status`` unless
    ``missing_only`` — exactly :func:`inventory_table`, collapsed the same way.
    """
    columns, rows = inventory_table(inv, missing_only, collapse=collapse)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(columns)
        writer.writerows(rows)
    Log.info(
        f"write_inventory_csv: {len(rows)} row(s), columns={columns} -> {path}"
    )
    return len(rows)


def _resolve_planning(schema_keys: list[str], planning: list[str] | None) -> list[str]:
    if not planning:
        return []
    unknown = [k for k in planning if k not in schema_keys]
    if unknown:
        raise ValueError(
            f"Unknown Planning schema key(s): {unknown}. Schema keys: {schema_keys}"
        )
    return [k for k in schema_keys if k in planning]


def _resolve_cross(
    schema_keys: list[str], keys: list[str] | None, planning: list[str]
) -> list[str]:
    if keys is None:
        chosen = [k for k in schema_keys if k not in planning]
        if not chosen:
            raise ValueError(
                f"Every schema key is Planning {planning}; at least one must be "
                f"crossed. Schema keys: {schema_keys}"
            )
        return chosen
    keys = list(keys)
    if not keys:
        raise ValueError(
            f"Choose at least one schema key to cross. Schema keys: {schema_keys}"
        )
    unknown = [k for k in keys if k not in schema_keys]
    if unknown:
        raise ValueError(
            f"Unknown schema key(s): {unknown}. Schema keys: {schema_keys}"
        )
    both = [k for k in schema_keys if k in keys and k in planning]
    if both:
        raise ValueError(
            f"Schema key(s) {both} are both Cross and Planning; choose one role."
        )
    return [k for k in schema_keys if k in keys]


def describe_locations(
    keys: list[str],
    locations: "Iterable[dict]",
    universe: "Iterable[dict] | None" = None,
    *,
    levels: "dict[str, list[str]] | None" = None,
) -> list[str]:
    """Some locations written compactly: ``subject=1, trial=11–20``.

    The collapsed-block rule is :func:`_collapse_rows`' (THE owner): the
    locations are the PRESENT rows of an inventory over *universe* (default:
    the locations themselves, crossed), so a subject whose every trial is in
    the set reads ``subject=1, trial=(all)``. On top of it, rows that differ
    only in their deepest key and sit at consecutive levels merge into a
    range ``11–20`` (level order is *levels*' or the values' sorted order).
    """
    keys = list(keys)
    wanted = {tuple(str(loc.get(k)) for k in keys) for loc in locations}
    if not wanted:
        return []
    if not keys:
        return ["(the whole dataset)"]
    space = (
        {tuple(str(loc.get(k)) for k in keys) for loc in universe}
        if universe is not None else set()
    ) | wanted
    lv = {
        k: list((levels or {}).get(k) or sorted({row[i] for row in space}, key=_level_sort_key))
        for i, k in enumerate(keys)
    }
    inv = SchemaInventory(keys=keys, levels=lv, columns=list(keys))
    block = StratumSummary(values={}, levels=lv)
    rows = []
    for combo in itertools.product(*(lv[k] for k in keys)):
        rows.append((*combo, PRESENT if combo in wanted else MISSING))
    block.product_size = len(rows)
    inv.rows = rows
    inv.row_blocks = [block]
    collapsed = [r[:-1] for r in _collapse_rows(inv) if r[-1] == PRESENT]
    merged = _merge_ranges(collapsed, lv[keys[-1]])
    return [", ".join(f"{k}={v}" for k, v in zip(keys, row)) for row in merged]


def _level_sort_key(v: str):
    try:
        return (0, float(v), v)
    except ValueError:
        return (1, 0.0, v)


def _merge_ranges(rows: list[tuple], last_levels: list[str]) -> list[tuple]:
    """Consecutive rows equal but for the last key, at consecutive levels of
    it, become one row with ``first–last`` there."""
    pos = {v: i for i, v in enumerate(last_levels)}
    out: list[tuple] = []
    run: list[tuple] = []

    def flush():
        if not run:
            return
        if len(run) == 1:
            out.append(run[0])
        else:
            out.append((*run[0][:-1], f"{run[0][-1]}–{run[-1][-1]}"))
        run.clear()

    for row in rows:
        if (
            run and row[:-1] == run[-1][:-1]
            and row[-1] in pos and run[-1][-1] in pos
            and pos[row[-1]] == pos[run[-1][-1]] + 1
        ):
            run.append(row)
            continue
        flush()
        run.append(row)
    flush()
    return out
