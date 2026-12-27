"""Which values a Parameter runs with, in one tab: THE one owner.

Concept: ``docs/claude/parameter-values-per-tab.md``. The declaration (the
entities file or a ``scidb.Parameter`` in source) says which values exist. A
tab's CHOICE says which of them that tab uses, so one ``sheet_name`` runs "ROM"
in the ROM tab and "MMT" in the MMT tab. Nothing else has a say: a value an
earlier run used is history, and a run never reaches for it (user decisions
2026-12-16 and 2026-12-27).

:meth:`ParameterValues._decide` is the rule:

1. a tab that has chosen uses exactly those values;
2. a tab that has not uses the only value there is;
3. several values and some tab has chosen: a tab that has not cannot run;
4. no tab has ever chosen: every value, everywhere.

A step asks for the tab its canvas is run from (:meth:`ParameterValues.for_node`),
so a Parameter inside a shared submodule uses the values of the tab it is run
from. Writing choices is ``services.parameter_service``'s.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from itertools import product

from scifor.failures import ActionableError

logger = logging.getLogger(__name__)


class ParameterValueError(ActionableError, ValueError):
    """A step is fed by a Parameter with no value (:meth:`ParameterValues.problem`)."""


@dataclass(frozen=True)
class Choice:
    """What one tab uses of one Parameter. *kept*: not typed or ticked in that
    tab, but what it was using when another tab chose, saved so that it goes on
    using it."""

    values: tuple
    kept: bool = False


def is_one_of(value, texts) -> bool:
    """Whether *value* is one of *texts*, THE text rule for "the same value".

    Rows on the canvas are strings while a Parameter holds real numbers, and a
    value declared 20 can come back as ``20.0`` (JSON has one number type,
    MATLAB one float), so a whole number matches both spellings."""
    candidates = {str(value)}
    if isinstance(value, bool):
        pass  # bool is an int subclass; its str() form is the only sane one
    elif isinstance(value, float) and value.is_integer():
        candidates.add(str(int(value)))
    elif isinstance(value, int):
        candidates.add(str(float(value)))
    return bool(candidates & set(texts))


def _texts(values) -> set[str]:
    return {str(v) for v in values}


class ParameterValues:
    """The values of every Parameter in *tab*. Pure: *declared* is
    ``registry.get_parameters_registry()``, *choices* is ``{Parameter: {tab:
    Choice}}``. *tab* ``None``: no tab was named."""

    def __init__(self, declared: dict, choices: "dict | None" = None, tab: "str | None" = None,
                 tab_name: "str | None" = None):
        self.declared, self.choices, self.tab = declared, choices or {}, tab
        self._tab_name = tab_name or tab
        self._decided: dict[str, tuple[list, str]] = {}

    # -- Loading ---------------------------------------------------------

    @classmethod
    def load(cls, db, tab: "str | None") -> "ParameterValues":
        from scistack_gui.project import registry
        from scistack_gui.stores import intent_store, pipeline_store

        declared = registry.get_parameters_registry()
        choices = intent_store.parameter_choices(db) if db is not None else {}
        name = None
        if choices and tab:
            name = next((p["name"] for p in pipeline_store.list_pipelines(db)
                         if p["pipeline_id"] == tab), None)
        return cls(declared, choices, tab, name)

    @classmethod
    def for_canvas(cls, db, canvas: "str | None") -> "ParameterValues":
        """For the tab *canvas* is asked about from."""
        from scistack_gui.domain.tabs import tab_for

        return cls.load(db, tab_for(db, canvas) if db is not None and canvas else None)

    @classmethod
    def for_node(cls, db, node_id: str, view) -> "ParameterValues":
        """For a run of *node_id*. *view* is an ``EdgeView``."""
        return cls.for_canvas(db, view.visibility.canvas_of_node(node_id))

    def in_tab(self, tab: "str | None") -> "ParameterValues":
        """The same Parameters, asked from *tab*."""
        return ParameterValues(self.declared, self.choices, tab)

    # -- The rule --------------------------------------------------------

    def _decide(self, name: str) -> tuple[list, str]:
        """``(values in declared order, why these)``."""
        # `.values`, never the Parameter itself: `bool(Parameter())` raises.
        values = list(self.declared[name].values) if name in self.declared else []
        if not values:
            return [], "none declared"
        by_tab = self.choices.get(name) or {}

        def chosen_by(tab) -> list:
            texts = _texts(by_tab[tab].values)
            return [v for v in values if is_one_of(v, texts)]

        mine = by_tab.get(self.tab)
        if mine is not None:
            now = chosen_by(self.tab)
            # A choice none of whose values exists any more is no choice.
            if now or not mine.values:
                return now, f"{'kept' if mine.kept else 'chosen'} in tab {self._tab_name}"
        if len(values) == 1:
            # Unless this tab chose another value and this one is another tab's.
            if mine is None or not any(chosen_by(t) for t in by_tab):
                return values, "only value"
            return [], "chosen value no longer declared"
        if self.tab is None and by_tab:
            distinct = {tuple(map(str, chosen_by(t))) for t in by_tab}
            if len(distinct) == 1:
                return chosen_by(next(iter(by_tab))), "every tab that chose uses these"
            return [], "tabs differ and none was named"
        if not by_tab:
            return values, "no tab has chosen: all"
        return [], "chosen value no longer declared" if mine else "not chosen in this tab"

    def _decided_for(self, name: str) -> tuple[list, str]:
        if name not in self._decided:
            self._decided[name] = self._decide(name)
        return self._decided[name]

    # -- Answers ---------------------------------------------------------

    def values(self, name: str) -> list:
        """*name*'s values here, in declared order. ``[]`` when it has none
        (:meth:`problem` says why)."""
        return list(self._decided_for(name)[0])

    def texts(self, name: str) -> set[str]:
        return _texts(self.values(name))

    def parameter(self, name: str):
        """The Parameter a run gets: the declared one, or one holding only the
        values used here."""
        declared, now = self.declared[name], self.values(name)
        if len(now) == len(declared.values):
            return declared
        out = type(declared)(*now, description=declared.description)
        # What for_each records it as, and where it was declared.
        out.name = declared.name
        out.source_file, out.source_line = declared.source_file, declared.source_line
        return out

    def missing(self, name: str) -> list:
        """Values this tab chose that are no longer declared; they are ignored."""
        mine = (self.choices.get(name) or {}).get(self.tab)
        if mine is None or name not in self.declared:
            return []
        declared = _texts(self.declared[name].values)
        return [v for v in mine.values if not is_one_of(v, declared)]

    def problem(self, name: str, rejected: "dict[str, str] | None" = None) -> "str | None":
        """Why a step fed by Parameter *name* cannot run, in words for the
        user, or ``None``. *rejected* is ``{name: reason}`` for entries the
        entities file has but could not declare."""
        if name not in self.declared:
            why = (rejected or {}).get(name)
            if why:
                return f"Parameter '{name}' could not be declared: {why}"
            return (
                f"Parameter '{name}' is not declared, so it has no value. Declare it "
                "in the entities file or in source"
            )
        now, why = self._decided_for(name)
        if now:
            return None
        if not self.declared[name].values:
            return f"Parameter '{name}' has no value yet. Give it at least one value on its node"
        if why == "tabs differ and none was named":
            return (
                f"Parameter '{name}' has different values in different tabs, and no tab "
                "was named. Open or run this from one of its tabs"
            )
        missing = self.missing(name)
        if missing:
            return (
                f"Parameter '{name}': this tab uses {', '.join(map(repr, missing))}, which "
                f"{'is' if len(missing) == 1 else 'are'} no longer declared. Tick or type "
                "another value on its node"
            )
        return (
            f"Parameter '{name}' has no value in this tab yet. Tick or type one on its node"
        )

    def log(self, context: str, name: str) -> None:
        now, why = self._decided_for(name)
        logger.info(
            "[parameter-values] %s: '%s' = %r (%s; %d of %d declared)",
            context, name, now, why, len(now),
            len(self.declared[name].values) if name in self.declared else 0,
        )
        if missing := self.missing(name):
            logger.warning(
                "[parameter-values] %s: '%s' chose %r in tab %s, no longer declared; ignored",
                context, name, missing, self._tab_name,
            )

    def combinations(
        self,
        parameter_params: dict[str, str],
        fixed: "dict[str, object] | None" = None,
        *,
        log_context: str = "",
    ) -> list[dict]:
        """Every ``{argument: value}`` a step runs with: the product of its
        Parameters' values here. *parameter_params* is ``{argument: Parameter
        name}`` from the wiring; *fixed* holds arguments with one value of
        their own (port defaults). ``[{}]`` when the step takes none."""
        axes: dict[str, list] = {}
        for arg, name in parameter_params.items():
            axes[arg] = self.values(name)
            self.log(f"{log_context} argument '{arg}'", name)
        for arg, value in (fixed or {}).items():
            axes[arg] = [value]
        names = sorted(axes)
        return [
            dict(zip(names, combo, strict=True)) for combo in product(*(axes[n] for n in names))
        ]

    def with_glue_values(self, glue_extras: "dict | None") -> dict:
        """*glue_extras* (``{param: {glue: {arg: binding}}}``) with each
        Parameter binding carrying its ``values`` here, which is all
        ``domain.glue_extras`` reads."""
        from scistack_gui.domain.edge_resolver import BINDING_PARAMETER

        def stamp(binding):
            if binding.get("kind") != BINDING_PARAMETER:
                return binding
            return {**binding, "values": self.values(binding.get("ref"))}

        return {
            param: {glue: {arg: stamp(b) for arg, b in args.items()} for glue, args in by.items()}
            for param, by in (glue_extras or {}).items()
        }


def ran_with(constants: dict, combination: dict) -> bool:
    """Whether a recorded run's *constants* are *combination*'s: the same
    arguments, each with the same value. A run that took one argument more is
    another call. Until 2026-12-17 extras were ignored, so a step whose
    arguments had been removed matched its old run and was passed them again
    ("unexpected keyword argument 'group_column_name'")."""
    from scidb.project.entities import is_declared_value

    return constants.keys() == combination.keys() and all(
        is_declared_value(constants[arg], value) for arg, value in combination.items()
    )
