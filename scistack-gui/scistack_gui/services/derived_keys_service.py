"""What the Derived keys window shows (the header's ⋯ menu, and Plot Studio's
"Derived keys" button): the project's derived keys and everything a user
needs to make one.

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
    """``{keys, schema_keys, levels, column_sets, formula_keys}``: what the
    Derived keys window lays out.

    * ``keys``: every stored key as the store gives it, plus ``kind``
      (``columns`` / ``typed`` / ``where`` / ``variable``; the store's own
      test, ``scidb.derived_key_kind``), so no reader tells the kinds apart
      a second way, ``values``, what it can be (null for a ``variable``
      key, whose values are in the data), and ``problem`` when it can no
      longer be read (``scidb.derived_key_problem``);
    * ``schema_keys`` with each one's values in the dataset (``levels``): what
      a typed key is read from;
    * ``column_sets`` (:func:`column_sets`): what a column-name key is read from;
    * ``formula_keys``: ``[{name, kind}]``, the keys a where formula may use
      (``scidb.formula_keys``), ``kind`` ``schema`` for a schema key.
    """
    from scidb import derived_key_kind, derived_key_problem, derived_key_values, derived_keys, formula_keys

    schema_keys = [str(key) for key in db.dataset_schema_keys]
    keys = [
        {
            **entry, "kind": derived_key_kind(entry), "values": derived_key_values(entry),
            **({"problem": problem} if (problem := derived_key_problem(entry)) else {}),
        }
        for entry in derived_keys(db)
    ]
    for key in keys:
        if key.get("problem"):
            logger.warning("[derived_keys] %s", key["problem"])
    kinds = {entry["name"]: entry["kind"] for entry in keys}
    logger.debug("[derived_keys] describe: %s", [(k["name"], k["kind"]) for k in keys])
    return {
        "keys": keys,
        "schema_keys": schema_keys,
        "levels": {key: [str(v) for v in db.distinct_schema_values(key)] for key in schema_keys},
        "column_sets": column_sets(db),
        "formula_keys": [{"name": name, "kind": kinds.get(name, "schema")} for name in formula_keys(db)],
    }
