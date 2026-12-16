"""A named output's identity: THE owner of "which figure (or report) is this".

A figure's identity = function + inputs + identity settings + **name**
(docs/claude/display-only-parameters.md). The name lives on
``scifor.PathOutput(template, name=...)``, mirroring ``PathInput``: the name
is identity, the template is only a location.

Consumers (each reads :func:`path_output_names`, never ``PathOutput.name``
directly):

- ``CallSite`` / ``call_id`` and the config keys (``__path_outputs``), so the
  record id moves too;
- ``compute_invocation_id`` (``path_outputs=``), stored per invocation in
  ``_invocation_path_output`` so every backward reader rebuilds the same id;
- the wiring id, through the OUTPUT type: each name records into its own
  implicit type (:func:`figure_type`), so two named instances are two canvas
  nodes by the recipe every reader shares;
- the latest-collapse key (``provenance.query.variant_keys_batch``), so two
  instances never supersede each other.

The name is NOT a branch param: it is not a variant of anything.

A ``plot_`` step declares no output variable (D6). scidb records each figure
into an implicit type it owns, one per name (:func:`figure_type`, a
:class:`FigureRecord` subclass named ``Figure_<name>``), and the name is the
handle for loading it (:func:`load_figure`). One type per name (the storage
picked in stage 0): two instances then have different output types, so
they are different canvas nodes by the wiring recipe every reader already
shares, and they never compete in a latest collapse.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from scidb.model.log import Log
from scidb.model.variable import BaseVariable

#: Prefix of the one config key / identity term that carries the names.
PATH_OUTPUTS_KEY = "__path_outputs"


class FigureRecord(BaseVariable):
    """Base of the implicit records of ``plot_`` steps: the figure file's path.

    Owned by scidb. A ``plot_`` step never declares one; each name gets its
    own subclass (:func:`figure_type`). Load a figure by its name with
    :func:`load_figure`.
    """

    schema_version = 1


#: Prefix of every implicit figure type's name.
FIGURE_TYPE_PREFIX = "Figure_"

_FIGURE_TYPES: dict[str, type] = {}


def figure_type_name(name: str) -> str:
    """``"my thing-2"`` -> ``"Figure_my_thing_2"``: the implicit type (and
    table) a named figure is recorded into."""
    import re

    safe = re.sub(r"[^0-9A-Za-z_]", "_", str(name)).strip("_") or "figure"
    return FIGURE_TYPE_PREFIX + safe


def figure_type(name: str) -> type:
    """The implicit ``FigureRecord`` subclass a figure named *name* is
    recorded into — THE owner; created once per process, then reused."""
    type_name = figure_type_name(name)
    cls = BaseVariable._all_subclasses.get(type_name) or _FIGURE_TYPES.get(type_name)
    if cls is None:
        cls = type(type_name, (FigureRecord,), {"schema_version": 1, "__module__": __name__})
        Log.debug(f"[figure] implicit figure type {type_name} for name {name!r}")
    _FIGURE_TYPES[type_name] = cls
    BaseVariable._all_subclasses[type_name] = cls  # a rescan may have dropped it
    return cls


def figure_type_by_name(type_name: str) -> "type | None":
    """The implicit type called *type_name*, or None when it is not a figure
    type's name. A new process has not made the class yet: it is made here.
    ``BaseVariable.get_subclass_by_name`` asks this, so a recorded figure's type
    is found by name like any other."""
    if not is_figure_type(type_name):
        return None
    return figure_type(str(type_name)[len(FIGURE_TYPE_PREFIX):])


def implicit_figure_type_name(fn_name: str, names: "Mapping[str, str] | None" = None) -> str:
    """The implicit output type a ``plot_`` function's step records into, from
    the names stated for its path outputs (none stated: the function's own,
    :func:`default_output_name`)."""
    stated = [names[p] for p in sorted(names or {}) if names[p]]
    return figure_type_name(stated[0] if stated else default_output_name(fn_name))


def is_figure_type(type_name: str) -> bool:
    """Whether *type_name* is an implicit figure type (a GUI may label it
    as the figure it is rather than as a declared variable)."""
    return str(type_name).startswith(FIGURE_TYPE_PREFIX)


def path_output_names(inputs: Mapping[str, Any]) -> dict[str, str]:
    """``{param: name}`` for every ``PathOutput`` input of a call, sorted by
    param. Empty when the call writes no named output."""
    from scifor import PathOutput

    return {
        k: inputs[k].name for k in sorted(inputs) if isinstance(inputs[k], PathOutput)
    }


def path_outputs_term(path_outputs: "Mapping[str, str] | None") -> "dict[str, str] | None":
    """The canonical identity term for *path_outputs* (sorted dict), or
    ``None`` when empty — so every id computed for a call without a
    PathOutput is unchanged."""
    if not path_outputs:
        return None
    return {str(k): str(path_outputs[k]) for k in sorted(path_outputs)}


def plot_step_outputs(fn_name: str, outputs, inputs: Mapping[str, Any]) -> list:
    """The outputs a ``plot_`` step records into: its name's implicit type
    (:func:`figure_type`).

    A ``plot_`` step takes no ``outputs=`` (D11): its figure is recorded under
    its PathOutput's name. Passing outputs is an error naming the fix, except
    the implicit type itself, which is what a recorded step's outputs are when
    a canvas runs it again.
    """
    if outputs and not all(isinstance(o, type) and issubclass(o, FigureRecord) for o in outputs):
        names = [getattr(o, "__name__", type(o).__name__) for o in outputs]
        raise TypeError(
            f"Plotting function '{fn_name}' takes no outputs= (got {names}). "
            f"Its figure is recorded under its PathOutput's name; drop outputs= "
            f"and load the figure with scidb.load_figure(<name>, subject=...)."
        )
    names = list(path_output_names(inputs).values())
    if not names:
        return []  # the endpoint policy already refused a plot_ without one
    cls = figure_type(names[0])
    Log.info(f"[figure] {fn_name}: figure {names[0]!r} recorded as {cls.__name__} (implicit)")
    return [cls]


def load_figure(name: str, db=None, **metadata):
    """Load the figure(s) recorded under *name* (a ``PathOutput`` name).

    ``metadata`` narrows by schema location (``subject="1"``). Returns one
    ``FigureRecord`` (its ``.data`` is the file path) when exactly one
    matches, else a list. Raises ``NotFoundError`` when none does.

    A function, not ``load()`` kwargs: unknown ``load`` kwargs are schema
    keys, and "name" is a common column.
    """
    from scidb.model.exceptions import NotFoundError, NotRegisteredError

    cls = figure_type(name)
    try:
        found = cls.load(db=db, **metadata)
    except NotRegisteredError as exc:
        raise NotFoundError(f"No figure named {name!r} has been recorded") from exc
    Log.debug(f"[figure] load_figure({name!r}, {metadata}) from {cls.__name__}")
    return found


def default_output_name(fn_name: str) -> str:
    """The name a function's first output instance takes when none is stated:
    its bare name without the ``plot_`` / ``stat_`` prefix (plan D8:
    ``plot_my_thing`` -> ``my_thing``; copies take ``my_thing_2``, ...)."""
    import re

    bare = str(fn_name or "").rsplit(".", 1)[-1]
    return re.sub(r"^(plot_|stat_)", "", bare) or bare or "output"


def next_instance_name(base: str, taken) -> str:
    """``base`` if free, else ``base_2``, ``base_3``, ... (never ``_v2``,
    which already means a code version). THE owner of instance naming."""
    import re

    taken = set(taken)
    if base not in taken:
        return base
    # A copy of `my_thing_2` counts on from `my_thing`, not `my_thing_2_2`.
    match = re.fullmatch(r"(.+)_(\d+)", base)
    root = match.group(1) if match and match.group(1) in taken else base
    n = 2
    while f"{root}_{n}" in taken:
        n += 1
    return f"{root}_{n}"
