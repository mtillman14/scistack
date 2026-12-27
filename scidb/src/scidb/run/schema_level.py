"""Which schema keys a run iterates — THE owner of that decision.

Every run route asks here: the GUI's Python Run and compiled pipeline, the
generated MATLAB command and MATLAB pipeline script, and the settings panel
that shows the level a Run will use. Before 2026-09-23 only the Python routes
did; the MATLAB routes read an unset level as "every key", and the value
``[]`` meant three different things depending on the route
(docs/claude/cleanup-audit.md §4.2, F22–F27).

Two things live here:

* :class:`SchemaLevel` — the ONE spelling of a level, with three states. The
  GUI stores a node's level as JSON ``null`` / ``[]`` / ``["subject", ...]``;
  :meth:`SchemaLevel.from_stated` is the only reader of that shape, and
  :meth:`SchemaLevel.for_each_schema_keys` / :meth:`SchemaLevel.iterate_keys`
  the only writers of the two run spellings (``for_each(schema_keys=...)``
  reads ``None`` as one call and ``[]`` as every key — the opposite of the
  node's storage, which is exactly how the confusion arose).
* :func:`resolve_schema_level` — the precedence, pure: stated on the node >
  where THIS call site last ran > what its inputs imply > every key.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from scifor import EachOf, PathInput
from scifor.schema import Offered, tree_for

from scidb.provenance import query as provenance_query
from scidb.model.log import Log

UNSET = "unset"
ONE_CALL = "one_call"
KEYS = "keys"

RULE_STATED = "stated on the node"
RULE_RECORDED = "the level it last ran at"
RULE_RECORDED_NARROWED = (
    "the level it last ran at, narrowed to the keys its inputs carry"
)
RULE_INPUTS = "the finest level its inputs carry"
RULE_INPUTS_COMMON = (
    "the keys every input carries (its inputs sit on different branches of the schema)"
)
RULE_NOTHING = "no history and no bound input to read a level from"


@dataclass(frozen=True)
class SchemaLevel:
    """A run's iteration level: :data:`UNSET` (nobody said), :data:`ONE_CALL`
    (iterate nothing: one call over the whole dataset) or :data:`KEYS`
    (iterate exactly ``keys``, in dataset order).

    ``KEYS`` is never empty: an empty key list IS one call, and normalizing
    it here is what stops ``[]`` from meaning anything else downstream.
    """

    state: str
    keys: tuple[str, ...] = ()

    @classmethod
    def unset(cls) -> "SchemaLevel":
        return cls(UNSET)

    @classmethod
    def one_call(cls) -> "SchemaLevel":
        return cls(ONE_CALL)

    @classmethod
    def of(cls, keys, schema_keys=None) -> "SchemaLevel":
        """A level iterating *keys* — in *schema_keys* order when given, which
        also drops (and warns about) any key the dataset does not have."""
        keys = [str(k) for k in (keys or []) if k]
        if schema_keys is not None:
            order = list(schema_keys)
            unknown = [k for k in keys if k not in order]
            if unknown:
                Log.warn(
                    f"[schema-level] ignoring key(s) {unknown} that are not "
                    f"dataset schema keys {order}"
                )
            keys = [k for k in order if k in set(keys)]
        return cls(KEYS, tuple(keys)) if keys else cls(ONE_CALL)

    @classmethod
    def from_stated(cls, raw: Any, schema_keys=None) -> "SchemaLevel":
        """Read a node's stored level: ``None`` → unset, ``[]`` → one call,
        ``[k, ...]`` → those keys. A ``SchemaLevel`` passes through."""
        if isinstance(raw, SchemaLevel):
            return raw
        if raw is None:
            return cls.unset()
        if isinstance(raw, str):
            raw = [raw]
        return cls.of(list(raw), schema_keys)

    @property
    def is_unset(self) -> bool:
        return self.state == UNSET

    @property
    def is_one_call(self) -> bool:
        return self.state == ONE_CALL

    def to_stated(self) -> "list[str] | None":
        """The node-storage spelling: ``None`` / ``[]`` / ``[k, ...]``."""
        if self.is_unset:
            return None
        return list(self.keys)

    def _require_resolved(self, what: str) -> None:
        if self.is_unset:
            raise ValueError(
                f"{what} needs a resolved schema level; this one is unset — "
                f"call resolve_schema_level first"
            )

    def for_each_schema_keys(self) -> "list[str] | None":
        """The ``for_each(schema_keys=...)`` argument: ``None`` for one call,
        the key list otherwise. Never ``[]`` (which for_each reads as EVERY
        key)."""
        self._require_resolved("for_each(schema_keys=)")
        return list(self.keys) if self.keys else None

    def iterate_keys(self) -> list[str]:
        """The keys to iterate as a plain list, ``[]`` for one call — the
        MATLAB generator's spelling (it emits no schema kwargs for ``[]``)."""
        self._require_resolved("iterate_keys()")
        return list(self.keys)

    def describe(self) -> str:
        if self.is_unset:
            return "unset"
        if self.is_one_call:
            return "nothing: one call over the whole dataset"
        return "[" + ", ".join(self.keys) + "]"

    def to_json(self, rule: str | None = None, offered=None) -> dict:
        """Wire shape for the settings panel.

        *offered* (a ``scifor.schema.Offered``, see :func:`level_choices`) adds
        ``offered`` (the keys to show a checkbox for) and ``disabled``
        (``{key: reason}`` for offered keys whose tick would be incoherent).
        The panel holds no rule of its own; it renders these.
        """
        out = {"state": self.state, "keys": list(self.keys)}
        if rule is not None:
            out["rule"] = rule
        if offered is not None:
            out["offered"] = list(offered.keys)
            out["disabled"] = dict(offered.disabled)
        return out


# ---------------------------------------------------------------------------
# Input levels
# ---------------------------------------------------------------------------


def path_input_level(pi: Any, schema_keys) -> "list[str] | None":
    """The schema keys a PathInput's template names, in dataset order.

    An ``EachOf`` of PathInputs (alternate templates) contributes the UNION of
    its alternatives' placeholders (user decision 2026-09-23); alternatives
    that disagree are warned about, because they would resolve different
    files at different levels. Anything else returns ``None`` — no level to
    read — rather than being silently skipped by a caller's ``hasattr``.
    """
    order = list(schema_keys or [])
    if isinstance(pi, PathInput):
        names = set(pi.placeholder_keys())
        return [k for k in order if k in names]
    if isinstance(pi, EachOf) and pi.alternatives and all(
        isinstance(a, PathInput) for a in pi.alternatives
    ):
        per_alt = [
            [k for k in order if k in set(a.placeholder_keys())]
            for a in pi.alternatives
        ]
        union = {k for level in per_alt for k in level}
        if any(set(level) != union for level in per_alt):
            Log.warn(
                f"[schema-level] alternate PathInput templates name different "
                f"schema keys {per_alt}; iterating their union"
            )
        return [k for k in order if k in union]
    return None


def input_levels(duck, variable_types, path_inputs, schema_keys, *, within=None, planned=None) -> list[list[str]]:
    """Each bound input's level: a variable's is the keys its live records
    inside the key scope *within* populate (``provenance_query.
    variable_schema_keys``; a type with none there has none), a PathInput's the
    keys its template names. An EMPTY level is a real answer (dataset-level /
    no placeholder).

    *planned*: ``f(variable) -> level | None`` for a variable with no live
    record there: the level its maker will save it at (:func:`output_level`).
    Asked only then; a record always wins over a plan."""
    levels: list[list[str]] = []
    for pi in path_inputs or []:
        level = path_input_level(pi, schema_keys)
        if level is not None:
            levels.append(level)
    names = sorted({t for t in (variable_types or []) if t})
    if names:
        found = provenance_query.variable_schema_keys(duck, names, schema_keys, within=within)
        for name in names:
            level = found.get(name)
            if level is None and planned is not None:
                level = planned(name)
            if level is not None:
                levels.append(level)
    return levels


def scope_keys_saved(db, iterated, outputs, distribute, scope) -> list[str]:
    """The keys of *scope* a LOADER saves although it does not iterate them:
    those the scope holds at one value and other records of *outputs* name.
    Left blank, the new records would sit at "not recorded" beside them
    (2026-12-24). An output no record of which names the key keeps its own
    level: demographics loaded per subject on a task's tab stay per subject."""
    from scidb.store.unrecorded import named_keys

    missing = [k for k, values in scope.items() if k not in iterated and len(values) == 1 and k != distribute]
    if not missing or not outputs or db is None:
        return []
    return sorted(named_keys(db, outputs, missing))


def output_level(db, iterated, outputs, *, loader: bool, distribute, scope) -> list[str]:
    """The keys a step iterating *iterated* will save *outputs* at, before it
    has run: its own, its ``distribute`` target, and what a loader takes from
    the scope. A function that returns a table with a further key column saves
    finer than this; nothing says so until it runs."""
    keys = {*iterated, *([distribute] if isinstance(distribute, str) else [])}
    if loader:
        keys.update(scope_keys_saved(db, iterated, outputs, distribute, scope))
    return [k for k in db.dataset_schema_keys if k in keys]


# ---------------------------------------------------------------------------
# The precedence
# ---------------------------------------------------------------------------


def level_choices(tree, levels, keys, chain=None) -> Offered:
    """Which level checkboxes to offer for inputs at *levels*, with *keys*
    ticked (``SchemaTree.offered``; keys the tree does not know are ignored).

    *chain*: the keys the step's key scope uses (``key_orders.chain_for``; a
    tab scoped to ``task = ROM``). Then only those are offered, plus any key
    already ticked, so a ROM step is not offered ``trial`` and ``cycle``.
    None: no scope says, every coherent key is offered."""
    known = set(tree.keys)
    offered = tree.offered(
        [[k for k in (lv or []) if k in known] for lv in levels or []],
        [k for k in keys if k in known],
    )
    if chain is None:
        return offered
    kept = tuple(k for k in offered.keys if k in set(chain) or k in set(keys))
    left_out = [k for k in offered.keys if k not in kept]
    if left_out:
        Log.debug(f"[level] within the key scope's chain {list(chain)}: not offered {left_out}")
    return Offered(kept, {k: why for k, why in offered.disabled.items() if k in kept})


def resolve_schema_level(
    schema_keys,
    stated: Any = None,
    recorded: "list[str] | None" = None,
    levels: "list[list[str]] | None" = None,
    tree=None,
) -> "tuple[SchemaLevel, str]":
    """``(level, rule)`` — pure, so every route and the panel agree.

    1. **stated** on the node (anything but unset — ``[]`` included) wins;
    2. **recorded**: the keys THIS call site iterated on its last run
       (``None`` = no history under its current wiring; ``[]`` = it ran as
       one call) — never finer than the inputs' union (below);
    3. **inputs**: the union of every bound input's level when it lies on one
       branch of the schema tree (or inside one input), else the keys EVERY
       input carries (``SchemaTree.default_level``); a coarser input broadcasts
       (docs/claude/coarse-level-inputs.md). An empty result is one call;
    4. every dataset key, only with nothing to go on.

    Why the recorded level is narrowed: it is read off where the last run's
    RECORDS landed, and a record can land finer than the call that made it —
    one call returning a table with a ``subject`` column is spread into one
    record per subject (and ``distribute`` saves a level down). Iterating a key
    no input carries only repeats the identical call: a placeholder-free
    PathInput re-ran once per subject, every call reading the whole CSV and
    dropping its ``subject`` column (scistack.log run n1irqety, 2026-09-29). With
    no input level to go on (constants only), nothing is narrowed; a node that
    really wants that fan-out states its level, which wins above.
    """
    schema_keys = list(schema_keys or [])
    tree = tree or tree_for(schema_keys)
    level = SchemaLevel.from_stated(stated, schema_keys)
    if not level.is_unset:
        return level, RULE_STATED
    if recorded is not None:
        if levels:
            carried = set(provenance_query.finest_schema_keys(levels, schema_keys, tree))
            dropped = [k for k in recorded if k not in carried]
            if dropped:
                kept = [k for k in recorded if k in carried]
                narrowed = SchemaLevel.of(kept, schema_keys)
                Log.info(
                    f"[schema-level] recorded level {list(recorded)} narrowed to "
                    f"{narrowed.describe()}: no bound input carries {dropped} "
                    f"(input levels {levels}), so iterating it would repeat the "
                    f"same call — the records sit at that level because the "
                    f"call's rows were spread by a returned column (or "
                    f"distribute), not because the run iterated it. State a "
                    f"Schema Level on the node to iterate it anyway."
                )
                return narrowed, RULE_RECORDED_NARROWED
        return SchemaLevel.of(recorded, schema_keys), RULE_RECORDED
    if levels:
        inferred = provenance_query.finest_schema_keys(levels, schema_keys, tree)
        carried_by_any = {k for lv in levels for k in (lv or [])}
        narrowed = bool(carried_by_any - set(inferred))
        if narrowed:
            Log.info(
                f"[schema-level] inputs {levels} do not lie on one branch of the "
                f"schema ({tree.describe()}); iterating the keys every input "
                f"carries: {inferred}"
            )
        return SchemaLevel.of(inferred, schema_keys), (
            RULE_INPUTS_COMMON if narrowed else RULE_INPUTS
        )
    return SchemaLevel.of(schema_keys, schema_keys), RULE_NOTHING
