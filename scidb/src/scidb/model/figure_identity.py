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

#: The input name a figure's path has when no argument of the function takes
#: it. One fixed name, because ``{param: name}`` is call identity. Also a
#: MATLAB struct field, so no leading underscore.
FIGURE_PATH_PARAM = "figure_path"

#: ``{auto}`` in a figure's template: the variables, constants and iterated
#: keys that tell this call's figures apart
#: (``foreach_prepare.settle_figure_template`` spells it).
AUTO_TOKEN = "{auto}"

#: Where a figure goes when its step states no path, under the project's plot
#: folder (``scifor.project.outputs``).
DEFAULT_FIGURE_TEMPLATE = "{name}/" + AUTO_TOKEN + ".png"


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
    if cls is not None and not (isinstance(cls, type) and issubclass(cls, FigureRecord)):
        # A plain class under a figure's name (2026-12-21: the data view made
        # one for Figure_joint_rom, and plot_joint_rom was then refused with
        # "takes no outputs="). The figure type owns the name.
        Log.warn(
            f"[figure] class {type_name} is not a FigureRecord (made by "
            f"{getattr(cls, '__module__', '?')}); the figure type replaces it"
        )
        cls = _FIGURE_TYPES.get(type_name)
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


def artifact_files(inputs: "Mapping[str, Any] | None", path: str) -> list[str]:
    """Every file of the output recorded at *path*: itself, then its other file
    types (``PathOutput.formats``). THE one answer to "which files is this
    figure" after a run."""
    from scifor import PathOutput

    for po in (inputs or {}).values():
        if isinstance(po, PathOutput) and po.formats and str(path).endswith("." + po.formats[0]):
            return po.files(path)
    return [str(path)]


def path_outputs_term(path_outputs: "Mapping[str, str] | None") -> "dict[str, str] | None":
    """The canonical identity term for *path_outputs* (sorted dict), or
    ``None`` when empty — so every id computed for a call without a
    PathOutput is unchanged."""
    if not path_outputs:
        return None
    return {str(k): str(path_outputs[k]) for k in sorted(path_outputs)}


def default_path_output(fn_name: str):
    """The ``PathOutput`` of a ``plot_`` step that states none — THE default."""
    from scifor import PathOutput

    return PathOutput(DEFAULT_FIGURE_TEMPLATE, name=default_output_name(fn_name))


def declared_arguments(fn: Any) -> "dict[str, Any] | None":
    """``{name: inspect.Parameter}`` of *fn*, or None when Python cannot read
    its signature (a MATLAB function, a C builtin)."""
    import inspect

    try:
        return dict(inspect.signature(fn).parameters)
    except (TypeError, ValueError):
        return None


def takes_argument(fn: Any, param: str) -> bool:
    """Whether *fn* can be passed ``param=``. A function whose signature cannot
    be read, or that takes ``**kwargs``, can, except for
    :data:`FIGURE_PATH_PARAM`, which only a function naming it receives."""
    declared = declared_arguments(fn)
    if declared is not None and param in declared:
        return True
    if param == FIGURE_PATH_PARAM:
        return False
    return declared is None or any(p.kind is p.VAR_KEYWORD for p in declared.values())


def unfilled_arguments(fn: Any, filled) -> list[str]:
    """The required arguments of *fn* that nothing fills: not in *filled*, not
    a schema key (a ``plot_`` function is passed the ones it declares), not
    ``context``."""
    import scifor

    known = {*filled, *scifor.get_schema(), "context"}
    return [
        p.name for p in (declared_arguments(fn) or {}).values()
        if p.name not in known and p.default is p.empty
        and p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
    ]


def holds_path_output(spec: Any) -> bool:
    """Whether an input spec is a ``PathOutput``, or an ``EachOf`` holding one."""
    from scifor import EachOf, PathOutput

    if isinstance(spec, EachOf):
        return any(isinstance(a, PathOutput) for a in spec.alternatives)
    return isinstance(spec, PathOutput)


def with_figure_path(fn: Any, inputs: dict, filled=()) -> dict:
    """*inputs* with the ``PathOutput`` a ``plot_`` step's figure is saved to.

    A ``plot_`` function returns its figure and need not take a path:

    * none stated: :func:`default_path_output`, under :data:`FIGURE_PATH_PARAM`;
    * stated under a name the function does not take: moved to
      :data:`FIGURE_PATH_PARAM`, so its spelling is not identity;
    * stated for an argument the function takes: unchanged (so is its call id).

    Nothing is guessed: while a required argument is unfilled (beyond *filled*,
    the keys the call iterates), no default is added, and the run is refused
    naming that argument (``foreach_load._endpoint_policy``). Other functions'
    inputs, and a second application, are returned unchanged.
    """
    from scifor.project.names import function_name

    from scidb.model.roles import endpoint_kind

    name = fn if isinstance(fn, str) else function_name(fn)
    if endpoint_kind(name) != "plot":
        return inputs
    stated = [p for p, spec in inputs.items() if holds_path_output(spec)]
    if not stated:
        missing = unfilled_arguments(fn, {*inputs, *filled})
        if missing:
            Log.debug(f"[figure] {name}: no default path while {missing} is unfilled")
            return inputs
        return {**inputs, FIGURE_PATH_PARAM: default_path_output(name)}
    if len(stated) == 1 and stated[0] != FIGURE_PATH_PARAM and not takes_argument(fn, stated[0]):
        Log.info(
            f"[figure] {name}: takes no '{stated[0]}' argument; the path is only "
            f"used to save the figure it returns"
        )
        return {FIGURE_PATH_PARAM if p == stated[0] else p: v for p, v in inputs.items()}
    return inputs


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
    """Load the current figure(s) recorded under *name* (a ``PathOutput`` name).

    ``metadata`` is spelled like the ``for_each`` call that drew the figure::

        load_figure("joint_mmt", subject="1")              # by location
        load_figure("joint_mmt", y=VarB, subject="1")      # drawn from VarB
        load_figure("joint_mmt", color="r", subject="1")   # by a constant

    Returns one ``FigureRecord`` when exactly one matches, else a list. Its
    ``.data`` is the file's path and ``.figure_inputs`` the variable each
    argument was fed (``{"y": "VarB"}``). Raises ``NotFoundError`` when none
    matches.

    A function, not ``load()`` kwargs: unknown ``load`` kwargs are schema
    keys, and "name" is a common column.
    """
    from scidb.model.exceptions import NotFoundError, NotRegisteredError
    from scidb.provenance.query import current_figure_inputs
    from scidb.store.database import get_database
    from scidb.store.variant_pins import default_load_args

    db = db or get_database()
    cls = figure_type(name)
    drawn_from = {
        k: v.__name__ for k, v in metadata.items()
        if isinstance(v, type) and issubclass(v, BaseVariable)
    }
    location = {k: v for k, v in metadata.items() if k in db.dataset_schema_keys}
    constants = {k: v for k, v in metadata.items() if k not in location and k not in drawn_from}
    pinned, version = default_load_args(db, cls, constants or None, "latest")
    try:
        records = list(db.load(
            cls, location, version_id=version, branch_params_filter=pinned,
        ))
    except NotRegisteredError as exc:
        raise NotFoundError(f"No figure named {name!r} has been recorded") from exc
    # The database says what each figure was drawn from.
    inputs = current_figure_inputs(db._duck, cls.__name__)
    found = []
    for record in records:
        record.figure_inputs = inputs.get(record.record_id, {})
        if all(record.figure_inputs.get(p) == v for p, v in drawn_from.items()):
            found.append(record)
    Log.debug(
        f"[figure] load_figure({name!r}): {len(found)} of {len(records)} figure(s) "
        f"match inputs {drawn_from}, constants {constants}, location {location}"
    )
    if not found:
        raise NotFoundError(f"No figure named {name!r} matches {metadata}")
    return found[0] if len(found) == 1 else found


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
