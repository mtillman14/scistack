"""What the "Derived keys" dialog shows (the header's ⋯ menu): the project's
derived keys and everything a user needs to type one.

Every rule about a derived key is scidb's (``scidb.store.derived_keys``);
what a definition does to a table is scistackplot's
(``reduce.derived_keys``). This only gathers the lists the dialog lays out.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def column_sets(db) -> list[dict]:
    """The table-valued variables of the project, grouped by the columns
    they share: ``[{variables, columns}]``. A key read from column names
    belongs to a set of names, not to one variable, so ``SegmentedEMG`` and
    ``SegmentedEMG_TimeNormalized`` (the same muscles) are one entry."""
    from scistackplotdb.load import data_columns_for

    by_columns: dict[tuple[str, ...], list[str]] = {}
    for variable in sorted(db.record_store.variable_names()):
        try:
            columns = [str(c) for c in data_columns_for(db, variable)]
        except Exception as exc:  # noqa: BLE001 - one unreadable variable must not empty the dialog
            logger.warning("[derived_keys] columns of %s not read: %s", variable, exc)
            continue
        if len(columns) < 2:
            continue
        by_columns.setdefault(tuple(columns), []).append(variable)
    sets = [{"variables": names, "columns": list(columns)} for columns, names in by_columns.items()]
    sets.sort(key=lambda entry: entry["variables"][0])
    logger.debug(
        "[derived_keys] %d column set(s): %s",
        len(sets), [(entry["variables"], len(entry["columns"])) for entry in sets],
    )
    return sets


def describe(db) -> dict:
    """``{keys, comparisons, schema_keys, levels, column_sets}``: the stored
    MAPPING keys (in effect in every plot), the stored COMPARISON keys (named
    ``where=``; a library a plot takes a copy from, each with the column to
    join), the schema keys a key may be read from with each one's values in
    the dataset, and the column sets (:func:`column_sets`).

    The two kinds are told apart HERE, once, by the store's own field
    (``compare_with``): a reader of ``keys`` never meets a comparison."""
    from scidb import derived_keys

    schema_keys = [str(key) for key in db.dataset_schema_keys]
    stored = derived_keys(db)
    comparisons = [entry for entry in stored if entry.get("compare_with")]
    logger.debug("[derived_keys] describe: %d mapping key(s), comparisons %s", len(stored) - len(comparisons), [c["name"] for c in comparisons])
    return {
        "keys": [entry for entry in stored if not entry.get("compare_with")],
        "comparisons": comparisons,
        "schema_keys": schema_keys,
        "levels": {key: [str(v) for v in db.distinct_schema_values(key)] for key in schema_keys},
        "column_sets": column_sets(db),
    }
