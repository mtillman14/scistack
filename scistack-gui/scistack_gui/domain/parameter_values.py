"""A Parameter's current values: THE one owner.

A Parameter's values are the ones its declaration holds (the entities file or a
``scidb.Parameter`` in source), and nothing else. A value an earlier run used
is history: the database keeps it, but it is not on the Parameter's node and a
run never reaches for it. A Parameter with no declaration, or no values, stops
the run with a reason (user decisions 2026-12-16,
``.claude/plan-parameter-current-values.md``).

Until then five readers each had an order of their own (staged, recorded by any
call of the same function, stated on the canvas, declared). A new
``pandas.read_excel`` step wired to ``sheet_name_demographics`` ran with another
step's ``'ROM'`` and saved ROM rows as Demographics.

Pure: the registry and the entities-file errors are passed in.
"""

from __future__ import annotations

import logging
from itertools import product

from scifor.failures import ActionableError

logger = logging.getLogger(__name__)


class ParameterValueError(ActionableError, ValueError):
    """A step is fed by a Parameter with no value (:func:`value_problem`)."""


def current_values(name: str, declared: dict) -> list:
    """*name*'s current values, in declared order. ``[]`` when it has none
    (:func:`value_problem` says why). *declared* is
    ``registry.get_parameters_registry()``."""
    # `.values`, never the Parameter itself: `bool(Parameter())` raises.
    return list(declared[name].values) if name in declared else []


def value_problem(
    name: str, declared: dict, rejected: "dict[str, str] | None" = None
) -> "str | None":
    """Why a step fed by Parameter *name* cannot run, in words for the user,
    or ``None``. *rejected* is ``{name: reason}`` for entries the entities file
    has but could not declare."""
    if name not in declared:
        why = (rejected or {}).get(name)
        if why:
            return f"Parameter '{name}' could not be declared: {why}"
        return (
            f"Parameter '{name}' is not declared, so it has no value. Declare it "
            "in the entities file or in source"
        )
    if not declared[name].values:
        return f"Parameter '{name}' has no value yet. Give it at least one value on its node"
    return None


def combinations(
    parameter_params: dict[str, str],
    declared: dict,
    fixed: "dict[str, object] | None" = None,
    *,
    log_context: str = "",
) -> list[dict]:
    """Every ``{argument: value}`` a step runs with: the product of its
    Parameters' current values. *parameter_params* is ``{argument: Parameter
    name}`` from the wiring; *fixed* holds arguments with one value of their
    own (port defaults). ``[{}]`` when the step takes none."""
    axes: dict[str, list] = {}
    for arg, name in parameter_params.items():
        axes[arg] = current_values(name, declared)
        logger.info(
            "[parameter-values] %s: argument '%s' gets Parameter '%s' = %r (declared)",
            log_context,
            arg,
            name,
            axes[arg],
        )
    for arg, value in (fixed or {}).items():
        axes[arg] = [value]
    names = sorted(axes)
    return [dict(zip(names, combo, strict=True)) for combo in product(*(axes[n] for n in names))]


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
