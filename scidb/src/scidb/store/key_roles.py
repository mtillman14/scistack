"""Key roles: how each schema key takes part in planned locations.

THE one owner of the setting (reader and writer). Doc:
``docs/claude/planning-keys.md``. Plan:
``.claude/plan-planning-keys-ragged-unrecorded.md``. Replaces the former
"between keys" (and the inventory's "within", the same setting).

Every schema key has exactly one role:

* ``crossed`` (the default): inside a planning group, every value the key has
  there is expected under every combination of the other crossed keys;
* ``planning``: splits the dataset into planning groups (each existing
  combination of the planning keys' values); inside each group the other keys
  take only the values found in that group. A study arm, a subject, a task;
* ``ragged``: inside each group and under each combination of the crossed
  keys, only the values found there are expected (a trial count that differs
  between conditions). A condition with none is one "all trials" location.

**Only planned locations read this** (the step verdict, the data view's
counts, the inventory's default grouping). Runs, plots and Stat Studio never
do: a step that pools all subjects behaves the same whatever the roles.

**Declared explicitly, always.** Nothing is worked out from the data.

One more setting, for the whole project (:func:`ragged_shared`): whether a
ragged value found in ANY variable is expected in every variable (the default),
or each variable is expected only at values of its own.

Storage: ``_schema_key_role`` and ``_ragged_shared``, append-only; the newest
row (per key) is current.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Iterable

from scidb.model.log import Log
from scidb.store.tables import RAGGED_SHARED, SCHEMA_KEY_ROLE

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

TABLE = SCHEMA_KEY_ROLE.name

CROSSED = "crossed"
PLANNING = "planning"
RAGGED = "ragged"
ROLES = (CROSSED, PLANNING, RAGGED)

#: One sentence per role, the words every surface shows (dialog help, CLI).
MEANINGS = {
    CROSSED: "every value is expected under every combination of the other crossed keys",
    PLANNING: "each combination of these keys has its own expected values",
    RAGGED: "only the values found under each condition are expected (e.g. trial counts)",
}

#: The project-wide setting's two choices, by the value they store.
RAGGED_CHOICES = {
    True: {
        "label": "All variables share the same values",
        "text": "A value found in any variable is expected in every variable, so one that was lost is reported missing.",
    },
    False: {
        "label": "Each variable has its own values",
        "text": "Each variable is expected only at values of its own. "
        "Data that should exist but was never saved or found is not reported.",
    },
}

#: One small dataset, read under each role: what the dialog draws beside the
#: roles. ``places`` are (subject, session); each lists the trials saved there.
#: Every place without data is ``missing`` where the role expects it, and not
#: expected otherwise. ``test_key_roles_example.py`` checks it against the rule.
EXAMPLE = {
    "keys": ["subject", "session", "trial"],
    "trials": ["1", "2", "3"],
    "places": [
        {"at": ["S1", "pre"], "saved": ["1", "2", "3"]},
        {"at": ["S1", "post"], "saved": ["1", "2"]},
        {"at": ["S2", "pre"], "saved": ["1", "2"]},
        {"at": ["S2", "post"], "saved": ["1", "2"]},
    ],
    "roles": {
        CROSSED: {
            "key": None,
            "caption": "Every key crossed",
            "missing": [["S1", "post", "3"], ["S2", "pre", "3"], ["S2", "post", "3"]],
        },
        PLANNING: {
            "key": "subject",
            "caption": "subject is planning: S2 has no trial 3 at all",
            "missing": [["S1", "post", "3"]],
        },
        RAGGED: {"key": "trial", "caption": "trial is ragged: the counts may differ", "missing": []},
    },
}


def ragged_shared(db: "DatabaseManager") -> bool:
    """Whether a ragged value found in any variable is expected in every
    variable. True when nothing is declared, or before the table exists."""
    duck = getattr(db, "_duck", None)
    if duck is None or not duck.table_exists(RAGGED_SHARED.name):
        return True
    row = duck.fetchone(
        f"SELECT shared FROM {RAGGED_SHARED.name} ORDER BY declared_at DESC, rowid DESC LIMIT 1"
    )
    return True if row is None else bool(row[0])


def set_ragged_shared(db: "DatabaseManager", shared: bool, source: str = "api") -> bool:
    """Set :func:`ragged_shared`. Returns whether anything changed."""
    before = ragged_shared(db)
    if before == bool(shared):
        return False
    db._duck.execute(
        f"INSERT INTO {RAGGED_SHARED.name} (shared, declared_at, source) VALUES (?, ?, ?)",
        [bool(shared), datetime.now(timezone.utc).isoformat(), source],
    )
    words = {True: "on", False: "off"}
    Log.info(
        f"[key_roles] ragged values shared across variables: "
        f"{words[before]} -> {words[bool(shared)]} (source={source})"
    )
    return True


def key_roles(db: "DatabaseManager") -> dict[str, str]:
    """``{key: role}`` for every schema key, in schema order (``crossed``
    when nothing is declared, or before the table exists)."""
    order = list(db.dataset_schema_keys)
    declared: dict[str, str] = {}
    duck = getattr(db, "_duck", None)
    if duck is not None and duck.table_exists(TABLE):
        rows = duck.fetchall(f"""
            SELECT key, role FROM (
                SELECT key, role,
                       ROW_NUMBER() OVER (
                           PARTITION BY key ORDER BY declared_at DESC, rowid DESC
                       ) AS rn
                FROM {TABLE}
            ) WHERE rn = 1
        """)
        declared = {k: r for k, r in rows if r in ROLES}
        stale = sorted(set(declared) - set(order))
        if stale:
            Log.debug(f"[key_roles] declared key(s) {stale} are no longer schema keys; ignored")
    return {k: declared.get(k, CROSSED) for k in order}


def planning_keys(db: "DatabaseManager") -> list[str]:
    """The planning keys, in schema order."""
    return [k for k, r in key_roles(db).items() if r == PLANNING]


def ragged_keys(db: "DatabaseManager") -> list[str]:
    """The ragged keys, in schema order."""
    return [k for k, r in key_roles(db).items() if r == RAGGED]


def set_key_role(db: "DatabaseManager", key: str, role: str, source: str = "api") -> bool:
    """Give *key* one role. Returns whether anything changed; writing the
    current role again writes nothing."""
    order = list(db.dataset_schema_keys)
    if key not in order:
        raise ValueError(f"{key!r} is not a schema key. Schema keys: {order}")
    if role not in ROLES:
        raise ValueError(f"{role!r} is not a key role. Roles: {list(ROLES)}")
    if key_roles(db)[key] == role:
        Log.debug(f"[key_roles] {key}: already {role}")
        return False
    db._duck.execute(
        f"INSERT INTO {TABLE} (key, role, declared_at, source) VALUES (?, ?, ?, ?)",
        [key, role, datetime.now(timezone.utc).isoformat(), source],
    )
    Log.info(f"[key_roles] {key}: now {role} (source={source})")
    return True


def set_key_roles(
    db: "DatabaseManager",
    planning: Iterable[str] = (),
    ragged: Iterable[str] = (),
    source: str = "api",
) -> list[str]:
    """Make exactly *planning* the planning keys and *ragged* the ragged keys;
    every other key is crossed (the Schema Keys dialog's save). Returns the
    keys whose role changed."""
    planning, ragged = list(dict.fromkeys(planning)), list(dict.fromkeys(ragged))
    order = list(db.dataset_schema_keys)
    unknown = sorted((set(planning) | set(ragged)) - set(order))
    if unknown:
        raise ValueError(f"{unknown} are not schema keys. Schema keys: {order}")
    both = sorted(set(planning) & set(ragged))
    if both:
        raise ValueError(f"{both} cannot be both planning and ragged: a key has one role.")
    if planning and set(planning) == set(order):
        raise ValueError(
            "Every schema key cannot be a planning key: at least one must be crossed or ragged."
        )
    wanted = {k: PLANNING if k in planning else RAGGED if k in ragged else CROSSED for k in order}
    return [k for k in order if set_key_role(db, k, wanted[k], source=source)]
