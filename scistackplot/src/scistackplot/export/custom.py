"""
Custom plot kinds: the user's own ``plot_`` function draws the figure.

Plot Studio opens on a ``plot_`` node of the canvas. The node's edges bind its
inputs to variables, and :class:`~scistackplot.model.spec.CustomPlot` names the
function in the spec. Everything else is the same Plot Studio: variant rows,
the location picker, filters, roles, size, text and colours
(``.claude/plan-custom-plot-kinds.md``, ``docs/claude/custom-plot-kinds.md``).

This module is the ONE owner of how the function is called:

* :func:`inspect_function` reads the signature. A function that accepts
  ``ax`` is **panel-level**: scistackplot builds the figure, the facet grid,
  the ticks, the legend and the text, and the function draws one panel's
  marks onto ``ax``. Without ``ax`` it is **figure-level** and returns a whole
  matplotlib or plotly figure.
* :func:`prepare` derives everything the calls need, and refuses (with the
  fix in the message) what cannot be drawn. :func:`custom_requirement` is that
  refusal as text, for the panel.
* :class:`CustomDraw` builds each call's arguments and makes the call.

**What one call receives.** Each variable input gets its OWN table, as in
``for_each``: rows selected by the figure's ITERATE values and the panel's
FACET values (only the keys that input carries: a subject-level input is
passed whole to every trial-level call, the coarse-input broadcast), then the
collapse chain's inner keys averaged away (``roles.collapse_steps``, nested
and unweighted, the same chain the built-in kinds use). The sample key and the
GROUP keys stay as columns. ``as_table`` decides between that table (schema
keys as columns, the data column named after the variable) and the bare value,
which needs one row per call.

**The layout input.** The DEEPEST input (most schema keys) is the one the
figure is laid out from: its factors are the ones roles can name, and its
table is what the ordinary ``resolve`` reduces to place panels, ticks and the
legend. It is drawn as the built-in kind for its shape (:func:`layout_kind`)
with every mark-only setting removed, and the renderer calls the function
instead of drawing that kind's marks.
"""

from __future__ import annotations

import contextlib
import contextvars
import inspect
import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Iterator, Mapping

import numpy as np
import pandas as pd

from scistacklog import Log

from ..model.boundary import takes_compiled
from ..reduce.diffbars import StatMarks
from ..model.roles import (
    CollapseSteps,
    RoleError,
    collapse_steps,
    drop_unknown_roles,
    complete_roles,
    custom_kind_problem,
    validate,
)
from ..model.shape import Shape
from ..model.compiled import compile_spec, lead_layer
from ..model.spec import PlotKind, PlotSpec, Role, Slot
from ..model.table import LongTable
from ..reduce.variants import narrowed_table

LAYER = "scistackplot"

#: Parameters the CALL supplies rather than an edge: the panel's axes and the
#: :class:`PlotContext`. A function opts into each by naming it.
AX_PARAM = "ax"
CONTEXT_PARAM = "context"
RESERVED_PARAMS = (AX_PARAM, CONTEXT_PARAM)

#: The level a function draws at, from its signature.
PANEL_LEVEL = "panel"
FIGURE_LEVEL = "figure"


class CustomFunctionError(RuntimeError):
    """The user's function raised, or returned something that is not a figure.

    The message names the function and the call (figure and panel), so the
    panel can say which call failed; the original exception is ``__cause__``
    and its traceback is in scistack.log.
    """


# ---------------------------------------------------------------------------
# The function
# ---------------------------------------------------------------------------


#: The controls an option can be shown as, from its annotation or default.
TOGGLE, INTEGER, NUMBER, CHOICE, TEXT = "toggle", "integer", "number", "choice", "text"

#: The function attribute that narrows where a plot type is offered
#: (``plot_x.accepts = {"shapes": ["scalar"], "needs_sample": True}``). A plain
#: attribute, not a decorator, so the file imports without scistack.
ACCEPTS_ATTR = "accepts"


@dataclass(frozen=True)
class OptionInfo:
    """One display option of a plot type: a parameter with a default.

    The control is read from the annotation when there is one, else from the
    default's type. ``nullable`` is an ``Optional[...]`` annotation or a
    ``None`` default: the option may be left unset (``None``).
    """

    name: str
    default: Any
    control: str
    choices: tuple = ()
    nullable: bool = False

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "default": self.default,
            "control": self.control,
            "choices": list(self.choices),
            "nullable": self.nullable,
        }

    def coerce(self, value: Any) -> Any:
        """``value`` as this option's type, or raise ``ValueError`` saying why.

        Values arrive through JSON, so an integer may come as ``2.0`` and a
        number as ``2``; anything else of the wrong type is refused rather than
        guessed at."""
        if value is None:
            if self.nullable:
                return None
            raise ValueError(f"{self.name} cannot be empty")
        if self.control == TOGGLE:
            if isinstance(value, bool):
                return value
        elif self.control == INTEGER:
            if isinstance(value, bool):
                pass
            elif isinstance(value, int):
                return value
            elif isinstance(value, float) and value.is_integer():
                return int(value)
        elif self.control == NUMBER:
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return float(value)
        elif self.control == CHOICE:
            if value in self.choices:
                return value
            raise ValueError(
                f"{self.name} must be one of {list(self.choices)}, not {value!r}"
            )
        elif self.control == TEXT:
            if isinstance(value, str):
                return value
        raise ValueError(
            f"{self.name} takes a {self.control} value, not {type(value).__name__} {value!r}"
        )


@dataclass(frozen=True)
class Accepts:
    """Where a plot type may be offered (``plot_x.accepts``). Empty = anywhere."""

    #: The measure shapes it draws, or empty for every shape.
    shapes: frozenset[Shape] = frozenset()
    #: It draws a distribution, so some key must be averaged over.
    needs_sample: bool = False

    def to_dict(self) -> dict:
        return {
            "shapes": sorted(str(s) for s in self.shapes),
            "needs_sample": self.needs_sample,
        }


@dataclass(frozen=True)
class CustomSignature:
    """What the function's signature says about how to call it.

    For a plot type (panel level) the signature is the whole declaration:
    the parameters without a default are its data slots (the first is the
    plotted measure), the ones with a default are its options
    (``docs/claude/custom-plot-kinds.md``)."""

    function: str
    #: Every named parameter, in order (``*args`` / ``**kwargs`` excluded).
    parameters: tuple[str, ...]
    #: Parameters with a default: the call may leave them out.
    optional: frozenset[str] = frozenset()
    accepts_ax: bool = False
    accepts_context: bool = False
    #: Options shown as controls, in signature order.
    options: tuple[OptionInfo, ...] = ()
    #: Options whose type has no control: they keep their default.
    hidden_options: tuple[str, ...] = ()
    accepts: Accepts = Accepts()
    #: The docstring's first line, or "".
    description: str = ""

    @property
    def level(self) -> str:
        """``"panel"`` when the function draws onto a given ``ax``, else
        ``"figure"``."""
        return PANEL_LEVEL if self.accepts_ax else FIGURE_LEVEL

    @property
    def is_plot_type(self) -> bool:
        """A ``plot_`` function that draws one panel: offered in every Chart
        grid. A ``plot_`` function without ``ax`` stays a pipeline endpoint,
        opened from its node."""
        return self.accepts_ax and self.function.rsplit(".", 1)[-1].startswith("plot_")

    @property
    def data_params(self) -> tuple[str, ...]:
        """The data slots: parameters without a default, ``ax`` and
        ``context`` excepted. The first is the plotted measure."""
        return tuple(
            p for p in self.parameters
            if p not in self.optional and p not in RESERVED_PARAMS
        )

    @property
    def label(self) -> str:
        """What the plot type reads as: ``plot_rain_cloud`` → "Rain cloud"."""
        return type_label(self.function)

    def option(self, name: str) -> OptionInfo | None:
        return next((o for o in self.options if o.name == name), None)

    def summary(self) -> dict:
        """JSON for the panel: what the type is and the controls it has."""
        return {
            "function": self.function,
            "label": self.label,
            "description": self.description,
            "level": self.level,
            "slots": list(self.data_params),
            "options": [o.to_dict() for o in self.options],
            "hidden_options": list(self.hidden_options),
            "accepts": self.accepts.to_dict(),
            "accepts_context": self.accepts_context,
            "section": type_section(self.function),
        }


def type_label(function: str) -> str:
    """``plot_rain_cloud`` (or ``lib.plot_rain_cloud``) → "Rain cloud"."""
    bare = function.rsplit(".", 1)[-1]
    if bare.startswith("plot_"):
        bare = bare[len("plot_"):]
    words = bare.replace("_", " ").strip()
    return words[:1].upper() + words[1:] if words else function


def type_section(function: str) -> str | None:
    """The library a plot type comes from (``emg_tools.plot_x`` →
    ``"emg_tools"``), or None for the project's own code. The grid's
    sections are this, so the panel never parses a name."""
    return function.rsplit(".", 1)[0] if "." in function else None


def _option_for(param: inspect.Parameter, hint: Any) -> OptionInfo | None:
    """The control for one defaulted parameter, or None when its type has none."""
    import types
    import typing

    default = param.default
    nullable = default is None
    annotation = hint
    origin = typing.get_origin(annotation)
    # Optional[X] / X | None → X, nullable.
    if origin is typing.Union or (hasattr(types, "UnionType") and origin is types.UnionType):
        args = [a for a in typing.get_args(annotation) if a is not type(None)]
        if len(args) == 1 and len(typing.get_args(annotation)) == 2:
            annotation, nullable = args[0], True
            origin = typing.get_origin(annotation)
        else:
            return None
    if origin is typing.Literal:
        choices = typing.get_args(annotation)
        if choices and all(isinstance(c, (str, int, float, bool)) for c in choices):
            return OptionInfo(param.name, default, CHOICE, tuple(choices), nullable)
        return None
    if annotation is inspect.Parameter.empty or annotation is None:
        annotation = type(default) if default is not None else None
    if annotation is bool:
        return OptionInfo(param.name, default, TOGGLE, nullable=nullable)
    if annotation is int:
        return OptionInfo(param.name, default, INTEGER, nullable=nullable)
    if annotation is float:
        return OptionInfo(param.name, default, NUMBER, nullable=nullable)
    if annotation is str:
        return OptionInfo(param.name, default, TEXT, nullable=nullable)
    return None


def _read_accepts(fn: Callable) -> Accepts:
    raw = getattr(fn, ACCEPTS_ATTR, None)
    if raw is None:
        return Accepts()
    if not isinstance(raw, Mapping):
        Log.warn(
            "[plot-kinds] %s.accepts is %s, not a dict; ignored",
            getattr(fn, "__name__", fn), type(raw).__name__, layer=LAYER,
        )
        return Accepts()
    shapes = set()
    for value in raw.get("shapes") or ():
        try:
            shapes.add(Shape(str(value)))
        except ValueError:
            Log.warn(
                "[plot-kinds] %s.accepts names an unknown shape %r (known: %s); ignored",
                getattr(fn, "__name__", fn), value, [str(s) for s in Shape], layer=LAYER,
            )
    return Accepts(shapes=frozenset(shapes), needs_sample=bool(raw.get("needs_sample", False)))


def inspect_function(fn: Callable, *, name: str | None = None) -> CustomSignature:
    """Read ``fn``'s signature. The precedent is ``share_limits``: an argument
    the call can supply is passed only when the signature names it.

    ``name`` is the function's identity when it is not ``fn.__name__``: a
    library function is known as ``lib.plot_x``."""
    import typing

    params = inspect.signature(fn).parameters
    named = [
        p
        for p in params.values()
        if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
    ]
    try:
        hints = typing.get_type_hints(fn)
    except Exception as exc:  # an unresolvable string annotation
        Log.debug(
            "[plot-kinds] %s: annotations not resolvable (%s); options read from defaults",
            getattr(fn, "__name__", fn), exc, layer=LAYER,
        )
        hints = {}
    options: list[OptionInfo] = []
    hidden: list[str] = []
    for p in named:
        if p.default is p.empty or p.name in RESERVED_PARAMS:
            continue
        option = _option_for(p, hints.get(p.name, p.annotation))
        if option is None:
            hidden.append(p.name)
        else:
            options.append(option)
    doc = inspect.getdoc(fn) or ""
    signature = CustomSignature(
        function=name or getattr(fn, "__name__", repr(fn)),
        parameters=tuple(p.name for p in named),
        optional=frozenset(p.name for p in named if p.default is not p.empty),
        accepts_ax=AX_PARAM in params,
        accepts_context=CONTEXT_PARAM in params,
        options=tuple(options),
        hidden_options=tuple(hidden),
        accepts=_read_accepts(fn),
        description=doc.strip().splitlines()[0] if doc.strip() else "",
    )
    if hidden:
        Log.debug(
            "[plot-kinds] %s: option(s) %s have no control (not bool/int/float/str/"
            "Literal); they keep their defaults",
            signature.function, hidden, layer=LAYER,
        )
    return signature


def option_values(
    signature: CustomSignature, stored: Mapping[str, Any]
) -> tuple[dict[str, Any], list[str]]:
    """The option values a call passes, and a note for each stored value that
    was dropped.

    The ONE reading of ``CustomPlot.options`` against the function as it is
    today: a value for an option the function no longer has, or of a type it
    no longer takes, is dropped (the function's default applies) and named.
    Values equal to nothing stored are not passed at all, so the function's
    own default is the default."""
    values: dict[str, Any] = {}
    notes: list[str] = []
    for name, value in stored.items():
        option = signature.option(name)
        if option is None:
            notes.append(
                f"{signature.label} has no option {name!r} any more; the setting "
                f"{value!r} is ignored."
            )
            continue
        try:
            values[name] = option.coerce(value)
        except ValueError as exc:
            notes.append(f"{signature.label}: {exc}; its default {option.default!r} is used.")
    return values, notes


@dataclass
class CustomCall:
    """The function and what its node's edges bind, before any spec.

    ``inputs`` maps each VARIABLE parameter to that variable's table, and
    ``variables`` to its name (the table's data column). ``constants`` are
    passed as they are: a constant edge's value, or ``None`` for the
    ``PathOutput`` parameter (Plot Studio writes the file itself).
    """

    fn: Callable
    inputs: dict[str, LongTable]
    variables: dict[str, str]
    constants: dict[str, Any] = field(default_factory=dict)
    signature: CustomSignature | None = None

    def __post_init__(self) -> None:
        if self.signature is None:
            self.signature = inspect_function(self.fn)
        missing = set(self.inputs) ^ set(self.variables)
        if missing:
            raise ValueError(
                f"CustomCall: inputs and variables must name the same "
                f"parameters; these differ: {sorted(missing)}"
            )

    @property
    def variable_params(self) -> list[str]:
        """The variable parameters, in signature order."""
        order = {name: i for i, name in enumerate(self.signature.parameters)}
        return sorted(self.inputs, key=lambda p: order.get(p, len(order)))

    @property
    def primary(self) -> str:
        """The layout input: the deepest one, ties to the first in signature
        order. See the module docstring."""
        params = self.variable_params
        if not params:
            raise RoleError(
                f"{self.signature.function} has no variable input wired. Connect a "
                f"variable to one of its inputs on the canvas."
            )
        return max(params, key=lambda p: (_depth(self.inputs[p]), -params.index(p)))

    def as_table_params(self, as_table: bool | list[str]) -> set[str]:
        """Which variable parameters get a table, from ``CustomPlot.as_table``."""
        if isinstance(as_table, list):
            return {p for p in as_table if p in self.inputs}
        return set(self.inputs) if as_table else set()


def _depth(table: LongTable) -> int:
    return len(table.schema_levels) if table.schema_levels else len(table.factor_names)


# ---------------------------------------------------------------------------
# Preparation: the one place every refusal is decided
# ---------------------------------------------------------------------------


def layout_kind(shape: Shape) -> PlotKind:
    """The built-in kind the layout input is laid out as.

    Scalars get categorical ticks from the GROUP layers (a point plot's layout);
    1-D data a numeric x and one series per GROUP level (a line's); 2-D a
    heatmap's, which cannot be grouped. Never cell-collapses: the function
    receives the arrays.
    """
    if shape is Shape.SERIES_1D:
        return PlotKind.LINE
    if shape is Shape.MATRIX_2D:
        return PlotKind.HEATMAP
    return PlotKind.POINT


@dataclass
class Prepared:
    """Everything decided before any call is made, shared by every figure."""

    spec: PlotSpec
    call: CustomCall
    #: The spec the layout input is resolved with (a built-in kind, with the
    #: mark-only settings removed).
    layout_spec: PlotSpec
    layout_table: LongTable
    roles: dict[str, Role]
    steps: CollapseSteps
    #: Per variable parameter: its rows after its variant pin and
    #: filters, cut to its factor columns plus its data column.
    frames: dict[str, pd.DataFrame]
    #: Per variable parameter: its factor columns, in table order.
    factors: dict[str, list[str]]
    tables: set[str]
    notes: list[str] = field(default_factory=list)
    #: The option values every call passes (`option_values`): only the ones
    #: the user set and the function still takes, coerced to its types.
    options: dict[str, Any] = field(default_factory=dict)

    @property
    def level(self) -> str:
        return self.call.signature.level


from ..model.compiled import slot_for  # noqa: E402  (its owner)


def _input_spec(spec: PlotSpec, variable: str, kind: PlotKind) -> PlotSpec:
    """``spec`` as it applies to one input: that input is the measure, and
    every setting that only means something for built-in marks is removed."""
    return replace(
        compile_spec(spec),
        kind=kind,
        custom=None,
        measures=[variable],
        x_measure=None,
        show_sample=[],
        join_sample=None,
        sample_color=None,
        comparison=None,
        difference_bars=[],
        stat_marks=StatMarks(),
        derived=None,
    )


@takes_compiled
def prepare(spec: PlotSpec, call: CustomCall) -> Prepared:
    """Derive every input and the layout, or raise :class:`RoleError` naming
    the fix. The ONE statement of what a custom figure needs; the panel's
    reasons (:func:`custom_requirement`) are this function's refusals."""
    from ..reduce.resolve import apply_filters

    spec = compile_spec(spec)
    problem = custom_kind_problem(spec)
    if problem is not None:
        raise RoleError(problem)
    signature = call.signature
    if spec.custom.function != signature.function:
        raise RoleError(
            f"The spec names the function {spec.custom.function!r}, but the call "
            f"was made with {signature.function!r}."
        )

    # --- every parameter is supplied ------------------------------------
    supplied = set(call.inputs) | set(call.constants) | set(RESERVED_PARAMS)
    unwired = [
        p for p in signature.parameters if p not in supplied and p not in signature.optional
    ]
    if unwired:
        where = (
            "Choose a variable for each under Data."
            if signature.is_plot_type
            else "Connect them on the canvas."
        )
        raise RoleError(
            f"{signature.function}: input(s) {', '.join(repr(p) for p in unwired)} "
            f"have no variable. {where}"
        )

    primary = call.primary
    primary_variable = call.variables[primary]
    primary_table = call.inputs[primary]
    kind = layout_kind(primary_table.shape_of(primary_variable))

    # --- the layout input, exactly as resolve will derive it ------------
    layout_spec = _input_spec(spec, primary_variable, kind)
    derived = narrowed_table(primary_table, slot_for(spec, primary_variable))
    layout_spec = drop_unknown_roles(layout_spec, derived)
    validate(layout_spec, derived)
    roles = complete_roles(layout_spec, derived)
    steps = collapse_steps(layout_spec, roles, derived)

    if signature.level == FIGURE_LEVEL:
        faceted = [name for name, role in roles.items() if role is Role.FACET]
        if faceted:
            raise RoleError(
                f"{signature.function} draws a whole figure (it has no 'ax' "
                f"parameter), so it cannot be split into panels by "
                f"{', '.join(repr(f) for f in faceted)}. Make "
                f"{'it' if len(faceted) == 1 else 'them'} 'separate figures', or "
                f"add an 'ax' parameter to draw one panel per call."
            )

    tables = call.as_table_params(spec.custom.as_table)
    allowed_for_value = (
        {Role.ITERATE, Role.FACET} if signature.level == PANEL_LEVEL else {Role.ITERATE}
    )

    frames: dict[str, pd.DataFrame] = {}
    factors: dict[str, list[str]] = {}
    notes: list[str] = []
    options, option_notes = option_values(signature, spec.custom.options)
    notes.extend(option_notes)
    for note in option_notes:
        Log.info("[custom] %s: %s", signature.function, note, layer=LAYER)
    for param in call.variable_params:
        variable = call.variables[param]
        table = call.inputs[param]
        if param == primary:
            input_table, input_spec = derived, layout_spec
        else:
            input_spec = _input_spec(spec, variable, kind)
            input_table = narrowed_table(table, slot_for(spec, variable))
        frame = apply_filters(input_table.frame, input_spec)
        columns = [name for name in input_table.factor_names if name in frame.columns]
        # A schema column the variable never populated means "no axis there",
        # and its rows broadcast across it (docs/claude/coarse-level-inputs.md).
        # Left in, every selection on it would match nothing.
        empty = [name for name in columns if frame[name].isna().all()]
        if empty:
            Log.debug(
                "[custom] %s: dropped unpopulated column(s) %s (broadcast)",
                param,
                empty,
                layer=LAYER,
            )
            columns = [name for name in columns if name not in empty]
        frames[param] = frame[[*columns, variable]]
        factors[param] = columns
        if (
            signature.is_plot_type
            and param in columns
            and param != variable
            and param in call.as_table_params(spec.custom.as_table)
        ):
            raise RoleError(
                f"{signature.function}: its input {param!r} would get a value column "
                f"named {param!r}, but {variable} already has a schema key of that "
                f"name. Rename the parameter."
            )

        # --- D3: averaging needs numbers ---------------------------------
        averaged = [key for key in steps.pre if key in columns]
        shape = table.shape_of(variable)
        if averaged:
            numeric = shape is Shape.SERIES_1D or (
                shape is Shape.SCALAR and pd.api.types.is_numeric_dtype(frame[variable])
            )
            if not numeric:
                raise RoleError(
                    f"{param} ({variable}) is {shape} data, which cannot be averaged, "
                    f"but {', '.join(repr(k) for k in averaged)} "
                    f"{'is' if len(averaged) == 1 else 'are'} collapsed. Make "
                    f"{'it' if len(averaged) == 1 else 'them'} 'separate figures', "
                    f"'separate panels' or a grouping instead."
                )

        # --- a bare value needs one row per call -------------------------
        if param not in tables:
            loose = [
                name for name in columns if roles.get(name) not in allowed_for_value
            ]
            if loose:
                placed = "'separate figures' or 'separate panels'" if (
                    signature.level == PANEL_LEVEL
                ) else "'separate figures'"
                described = ", ".join(
                    f"{name!r} ({roles[name] if name in roles else 'not placed'})"
                    for name in loose
                )
                raise RoleError(
                    f"{param} is passed as a value (as_table is off for it), so each "
                    f"call needs exactly one {variable} record, but {described} "
                    f"leave{'s' if len(loose) == 1 else ''} several. Make "
                    f"{'it' if len(loose) == 1 else 'them'} {placed}, or pass "
                    f"{param} as a table."
                )

    Log.info(
        "[custom] %s: %s-level, layout from %s (%s, drawn as %s), inputs %s, "
        "as_table %s, collapse %s, options %s",
        signature.function,
        signature.level,
        primary,
        primary_variable,
        kind,
        {p: f"{call.variables[p]}[{len(frames[p])} row(s), keys {factors[p]}]" for p in frames},
        sorted(tables),
        steps.all or "nothing",
        options or "defaults",
        layer=LAYER,
    )
    return Prepared(
        spec=spec,
        call=call,
        layout_spec=layout_spec,
        layout_table=primary_table,
        roles=roles,
        steps=steps,
        frames=frames,
        factors=factors,
        tables=tables,
        notes=notes,
        options=options,
    )


@takes_compiled
def custom_requirement(spec: PlotSpec, call: CustomCall) -> str | None:
    """Why this custom figure cannot be drawn, or None when it can."""
    try:
        prepare(spec, call)
    except RoleError as exc:
        return str(exc)
    return None


def find_plot_type(name: str, names) -> tuple[str | None, str | None]:
    """Which of ``names`` the stored plot type ``name`` is, and a note when it
    was found another way than by its exact name.

    The ONE rule for finding a plot type by name (scripts, presets, saved
    plots, the GUI):

    1. the exact name (``plot_x``, or ``lib.plot_x`` for a library's);
    2. else the one name with the same bare name: a type moved from the
       project's code into a library (or back) is found, with a note;
    3. else none, and the note says so (two candidates is none: guessing
       between two functions would draw the wrong figure silently).
    """
    names = list(names)
    if name in names:
        return name, None
    bare = name.rsplit(".", 1)[-1]
    matches = [n for n in names if n.rsplit(".", 1)[-1] == bare]
    if len(matches) == 1:
        note = f"The plot type {name!r} is now {matches[0]!r}; drawn with it."
        Log.info("[plot-kind-resolve] %s -> %s (bare-name match)", name, matches[0], layer=LAYER)
        return matches[0], note
    if matches:
        note = (
            f"The plot type {name!r} was not found, and {len(matches)} plot types share "
            f"its name ({', '.join(sorted(matches))}); choose one in the Chart group."
        )
    else:
        note = f"The plot type {name!r} was not found in this project or its libraries."
    Log.info("[plot-kind-resolve] %s: not found (%s)", name, note, layer=LAYER)
    return None, note


def plot_type_call(data: Any, spec: PlotSpec, plot_types) -> CustomCall:
    """The call for a script's plot type: ``spec.custom.function`` found among
    ``plot_types`` (by name; a library's ``lib.plot_x`` matches ``plot_x``),
    each data parameter filled by the custom layer's slot of that name (no
    parameter is privileged).

    ``data`` is what :func:`scistackplot.render` takes. A DataSource loads
    each slot's variable on its own, as Plot Studio does; a table or
    DataFrame must hold every slot's column."""
    from .. import as_table

    spec = compile_spec(spec)
    problem = custom_kind_problem(spec)
    if problem is not None:
        raise RoleError(problem)
    name = spec.custom.function
    bare = name.rsplit(".", 1)[-1]
    by_name = {getattr(f, "__name__", repr(f)): f for f in plot_types}
    found, _note = find_plot_type(name, by_name)
    if found is None:
        raise ValueError(
            f"The spec draws with {name!r}, which is not among plot_types "
            f"({list(by_name) or 'none given'}). Pass it: render(..., plot_types=[{bare}])."
        )
    fn = by_name[found]
    signature = inspect_function(fn, name=name)
    slots = signature.data_params
    if not signature.is_plot_type or not slots:
        raise ValueError(
            f"{name} is not a plot type: it needs an 'ax' parameter and at least one "
            f"data parameter (one without a default)."
        )
    layer = lead_layer(spec.source)
    variables = {p: layer.slots[p].variable for p in slots if layer and p in layer.slots}
    unfilled = [p for p in slots if p not in variables]
    if unfilled:
        raise ValueError(
            f"{name} also needs {', '.join(repr(p) for p in unfilled)}: give the "
            f"layer a slot for each (Layer(slots={{{', '.join(repr(p) + ': Slot(...)' for p in unfilled)}}}))."
        )
    is_source = hasattr(data, "describe") and hasattr(data, "get_table")
    if isinstance(data, Mapping):
        # ``{variable: table}``: each slot's own table (a generated pipeline
        # endpoint builds one per for_each input).
        absent = [v for v in variables.values() if v not in data]
        if absent:
            raise ValueError(
                f"{name}: no table for {absent}; the tables given are {list(data)}."
            )
        inputs = {param: as_table(data[variable]) for param, variable in variables.items()}
    else:
        shared = None if is_source else as_table(data)
        inputs = {
            param: data.get_table([variable]) if is_source else shared
            for param, variable in variables.items()
        }
    Log.info(
        "[plot-kinds] script call of %s: slots %s, options %s",
        name, variables, spec.custom.options or "defaults", layer=LAYER,
    )
    return CustomCall(fn=fn, inputs=inputs, variables=variables, signature=signature)


#: The function "New plot type" writes: runnable as it is, with every part
#: of the contract shown once. ``{name}`` is the function name.
_TEMPLATE = '''\
from typing import Literal


def {name}(y, ax, context=None, marker_size: float = 30.0, show_mean: bool = True,
           style: Literal["points", "lines"] = "points"):
    """{label}: one line saying what it draws (shown in Plot Studio)."""
    # `y` is a table: one row per sample, the schema keys as columns, and the
    # values in the column "y" (named after this parameter, whatever the
    # variable). Parameters with a default are options in Plot Studio.
    # `context` is None when you call this yourself with a plain matplotlib ax.
    groups = [g for g in (context.x_layers if context else []) if g in y.columns]
    rows = y.groupby(groups, sort=False) if groups else [((), y)]
    for i, (levels, part) in enumerate(rows):
        levels = levels if isinstance(levels, tuple) else (levels,)
        x = context.x(dict(zip(groups, levels))) if context and groups else i
        colour = context.color_of(part[context.color].iloc[0]) if (
            context and context.color in part.columns
        ) else None
        values = part["y"].to_numpy(dtype=float)
        if style == "points":
            ax.scatter([x] * len(values), values, s=marker_size, color=colour, alpha=0.6)
        else:
            ax.plot([x] * len(values), values, color=colour, alpha=0.6)
        if show_mean and len(values):
            ax.hlines(values.mean(), x - 0.3, x + 0.3, color=colour or "black", linewidth=2)


# Optional: where Plot Studio offers this type. Remove it to offer it everywhere.
{name}.accepts = {{"shapes": ["scalar"], "needs_sample": False}}
'''


def template_source(name: str) -> str:
    """The source "New plot type" writes for a function called ``name``. The
    ONE template: the GUI scaffold and any CLI read it from here."""
    if not name.isidentifier() or not name.startswith("plot_"):
        raise ValueError(
            f"{name!r} is not a plot type name: it must be a Python name starting "
            f"with 'plot_' (for example plot_raincloud)."
        )
    return _TEMPLATE.format(name=name, label=type_label(name))


def plot_type_problem(
    signature: CustomSignature, shape: Shape, roles: Mapping[str, Role]
) -> str | None:
    """Why this plot type cannot draw a measure of ``shape`` with ``roles``,
    or None. The ONE availability rule for user plot types, as
    ``why_unavailable`` is for the built-ins: it reads only what the function
    declared (``accepts``), so a type that declares nothing is offered
    everywhere and its own error shows if the data does not suit it."""
    if not signature.is_plot_type:
        return (
            f"{signature.function} draws a whole figure (it has no 'ax' parameter); "
            f"open it from its node on the canvas."
        )
    accepts = signature.accepts
    if accepts.shapes and shape not in accepts.shapes:
        allowed = ", ".join(sorted(str(s) for s in accepts.shapes))
        return f"{signature.label} draws {allowed} data; this measure is {shape}."
    if accepts.needs_sample and not any(r is Role.COLLAPSE for r in roles.values()):
        return (
            f"{signature.label} draws a distribution, so it needs a sample: set a "
            f"key to 'Average over'."
        )
    return None


def plot_type_entries(
    signatures: "list[CustomSignature] | tuple[CustomSignature, ...]",
    shape: Shape,
    roles: Mapping[str, Role],
) -> list[dict]:
    """Kind-grid entries for the user's plot types, in the built-ins' entry
    shape plus ``function`` and ``type`` (``CustomSignature.summary``), so the
    grid renders one list. Figure-level functions are not plot types and are
    left out."""
    entries = []
    for signature in signatures:
        if not signature.is_plot_type:
            continue
        reason = plot_type_problem(signature, shape, roles)
        entries.append(
            {
                "kind": str(PlotKind.CUSTOM),
                # The tile's identity (`kindTiles.tileKey`): several tiles
                # share the kind "custom".
                "id": f"custom:{signature.function}",
                "function": signature.function,
                "available": reason is None,
                "reason": reason,
                # Whether the spec on screen IS this type; `custom_capabilities`
                # sets it for the selected one.
                "selected": False,
                # What a click applies (`kindTiles.applyTile`): the function.
                # Its options are kept when the same type is clicked again.
                "custom": {"function": signature.function},
                "collapses": False,
                "assignment": None,
                "label": signature.label,
                "type": signature.summary(),
            }
        )
    Log.debug(
        "[plot-kinds] %d user plot type(s) for a %s measure: %s",
        len(entries),
        shape,
        {e["function"]: e["reason"] or "available" for e in entries},
        layer=LAYER,
    )
    return entries


#: Why each built-in-only section of the panel is off for a custom figure.
#: The function draws the marks, so settings that re-express or decorate the
#: layout input's own values would draw over marks they know nothing about.
_NOT_FOR_CUSTOM = {
    "sample_overlay": "Show sample draws the layout input's own values; a plot_ "
    "function draws its own marks.",
    "difference_bars": "Difference bars are placed on a built-in kind's marks.",
    "comparison": "Compare to reference re-expresses a built-in kind's values; "
    "compute the comparison in the plot_ function instead.",
    "data_export": "Save data is not available for a figure-level plot_ function's figure.",
}


@takes_compiled
def custom_capabilities(
    spec: PlotSpec,
    call: CustomCall,
    *,
    plot_types: "list[CustomSignature] | tuple[CustomSignature, ...]" = (),
) -> dict:
    """The capability report for a figure a plot type draws.

    The roles, factors, grouping and variants are the LAYOUT input's
    (``capability.capabilities`` on it, so the panel's controls behave as
    for any figure). The kind list is the same one a built-in figure gets,
    built-ins and every plot type in ``plot_types`` (the selected function is
    always listed, discovered or not), so the grid can switch to any of them.
    ``custom`` says how the function is called and why it cannot be, if so.
    """
    from ..model.capability import capabilities

    primary = call.primary
    variable = call.variables[primary]
    table = call.inputs[primary]
    kind = layout_kind(table.shape_of(variable))
    signature = call.signature
    reason = custom_requirement(spec, call)
    if signature.is_plot_type:
        listed = list(plot_types)
        if not any(s.function == signature.function for s in listed):
            listed.append(signature)
        caps = capabilities(
            _input_spec(spec, variable, kind), table, plot_types=listed
        )
        # The selected entry's availability is the whole figure's: `prepare`
        # knows about unfilled slots and value-mode refusals the grid rule
        # does not.
        for entry in caps["kinds"]:
            if entry.get("function") != signature.function:
                continue
            entry["selected"] = True
            if entry["available"]:
                entry["available"] = reason is None
                entry["reason"] = reason
    else:
        # A figure-level function draws a whole figure from its node's wiring;
        # it is not a plot type, so the grid is the function alone (as before
        # the plot-types plan, decision 4).
        caps = capabilities(_input_spec(spec, variable, kind), table)
        caps["kinds"] = [
            {
                "kind": str(PlotKind.CUSTOM),
                "id": f"custom:{signature.function}",
                "function": signature.function,
                "available": reason is None,
                "reason": reason,
                "selected": True,
                "custom": {"function": signature.function},
                "collapses": False,
                "assignment": None,
                "label": signature.function,
            }
        ]
        caps["available"] = []
    if reason is None:
        caps["available"] = [*caps["available"], str(PlotKind.CUSTOM)]
    caps["default"] = str(PlotKind.CUSTOM)
    values, value_notes = option_values(signature, spec.custom.options if spec.custom else {})
    for section, why in _NOT_FOR_CUSTOM.items():
        if section == "data_export" and signature.is_plot_type:
            # A plot type's Save data writes what each slot received
            # (`plot_type_data`), not the built-in sample table.
            caps[section] = {"available": True, "reason": None, "depths": [], "per_slot": True}
            continue
        caps[section] = {**caps.get(section, {}), "available": False, "reason": why}
    tables = call.as_table_params(spec.custom.as_table if spec.custom else True)
    caps["custom"] = {
        "function": signature.function,
        "level": signature.level,
        "layout_input": primary,
        "layout_kind": str(kind),
        "reason": reason,
        "accepts_context": signature.accepts_context,
        "inputs": [
            {
                "param": param,
                "variable": call.variables[param],
                "shape": str(call.inputs[param].shape_of(call.variables[param])),
                "keys": list(call.inputs[param].schema_levels),
                "as_table": param in tables,
            }
            for param in call.variable_params
        ],
        "constants": sorted(call.constants),
        # The controls and the values they show: what the call passes, plus
        # a note for each stored value it no longer can.
        "type": signature.summary(),
        "option_values": values,
        "option_notes": value_notes,
    }
    return caps


# ---------------------------------------------------------------------------
# Resolving: the built-in layout, with the function attached
# ---------------------------------------------------------------------------


@takes_compiled
def resolve_custom(
    spec: PlotSpec,
    call: CustomCall,
    *,
    max_points: int | None = None,
    narrate: bool = False,
    on_figure=None,
):
    """Every figure of the fan-out, each carrying its :class:`CustomDraw`.

    The same figure set ``resolve`` builds for the layout input: one figure
    per ITERATE combination, in the same order, so the panel's navigator and
    Save all work unchanged.
    """
    from ..reduce.resolve import resolve

    prepared = prepare(spec, call)
    figures = resolve(
        prepared.layout_spec,
        prepared.layout_table,
        max_points=max_points,
        narrate=narrate,
        on_figure=on_figure,
    )
    return [_attach(figure, prepared) for figure in figures]


@takes_compiled
def resolve_custom_one(
    spec: PlotSpec,
    call: CustomCall,
    index: int,
    *,
    max_points: int | None = None,
    narrate: bool = False,
):
    """One figure of the fan-out, as ``resolve_one``: ``(figure, labels, index)``."""
    from ..reduce.resolve import resolve_one

    prepared = prepare(spec, call)
    figure, labels, position = resolve_one(
        prepared.layout_spec,
        prepared.layout_table,
        index,
        max_points=max_points,
        narrate=narrate,
    )
    return _attach(figure, prepared), labels, position


def _attach(figure, prepared: Prepared):
    """Put the draw on the figure and give its panels the custom y rule."""
    from ..reduce.panels import override_for
    from ..reduce.resolve import _figure_limits
    from ..reduce.ylimits import limits_for

    spec = prepared.layout_spec
    # The layout input's computed range describes ITS values, not what the
    # function draws. Only a range the user pinned (both ends, per figure or
    # per panel) is kept; everything else autoscales to the drawn marks, and
    # a single pinned end is applied after the call (`CustomDraw.draw_panel`).
    for panel in figure.panels:
        panel.y_limits = limits_for({}, {}, [], spec.y_axis, override_for(spec, panel.key))
    figure.y_limits = _figure_limits(figure.panels)
    figure.custom = CustomDraw(prepared=prepared, figure_key=dict(figure.figure_key))
    return figure


# ---------------------------------------------------------------------------
# The context a function may ask for
# ---------------------------------------------------------------------------


@dataclass
class PlotContext:
    """What scistackplot decided, handed to a function that names ``context``.

    Use it rather than re-deriving any of it, so the marks agree with the
    ticks, the legend and the colours the user pinned:

    * ``x(levels)``: where a mark for these GROUP levels goes on a categorical
      x axis (``levels`` is a mapping or a table row);
    * ``color_of(level)``: the colour of a level of the coloured layer, with
      pinned and project colours applied;
    * ``label(thing)`` / ``level_label(factor, level)``: what a factor and a
      level read as, with the display aliases applied.
    """

    figure_key: dict[str, Any]
    panel_key: dict[str, Any]
    #: The GROUP factors, innermost first (``PlotSpec.groups``).
    groups: list[str]
    #: The factors sharing the x axis, outermost first.
    x_layers: list[str]
    #: The factor the marks are coloured by, or None.
    color: str | None
    #: The sample key(s): what one row of a collapsed input stands for.
    sample: list[str]
    #: Width and height in inches, text sizes, palette, weights.
    style: Any
    resolved: Any = field(default=None, repr=False)
    #: Each data parameter's variable, so `label(param)` names what it holds.
    variables: dict[str, str] = field(default_factory=dict)

    def x(self, levels: Mapping[str, Any] | pd.Series) -> float:
        """The x position of the mark for ``levels``."""
        from ..render.base import is_categorical_x, x_positions
        from ..text.xaxis import leaf_key

        resolved = self.resolved
        if resolved is None or not is_categorical_x(resolved):
            raise ValueError(
                "context.x: this figure's x axis is numeric (no grouping on x), "
                "so place marks at their own x values."
            )
        missing = [name for name in self.x_layers if name not in levels]
        if missing:
            raise KeyError(
                f"context.x needs a level for every x layer {self.x_layers}; "
                f"missing {missing}"
            )
        key = leaf_key([levels[name] for name in self.x_layers])
        position = x_positions(pd.Series([key]), resolved)[0][0]
        if np.isnan(position):
            raise KeyError(f"context.x: {dict((n, levels[n]) for n in self.x_layers)} "
                           f"is not on this figure's x axis")
        return float(position)

    def color_of(self, level: Any = None) -> str:
        """The colour of ``level`` of the coloured layer (or the one mark colour)."""
        from ..render.base import palette_for

        order = [str(v) for v in (self.resolved.color_order or [])] if self.resolved else []
        fallback = order.index(str(level)) if str(level) in order else 0
        return palette_for(self.resolved, level, fallback)

    def label(self, thing: str) -> str:
        """What a factor, a variable, or a data parameter (its variable) reads as."""
        thing = self.variables.get(thing, thing)
        text = getattr(self.resolved, "text", None)
        return text.name(thing, thing) if text is not None else thing

    def level_label(self, factor: str, level: Any) -> str:
        """What one level reads as."""
        text = getattr(self.resolved, "text", None)
        return text.level(factor, level) if text is not None else str(level)


# ---------------------------------------------------------------------------
# Making the calls
# ---------------------------------------------------------------------------

#: Set while autosize lays a figure out to measure it. The marks do not move
#: the labels it measures, so the function is not called for a trial layout:
#: only the final render calls it.
_MEASURING: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "scistackplot_custom_measuring", default=False
)


@contextlib.contextmanager
def measuring() -> Iterator[None]:
    token = _MEASURING.set(True)
    try:
        yield
    finally:
        _MEASURING.reset(token)


def _describe_value(value: Any) -> str:
    """An argument's shape for the log: never its contents."""
    if isinstance(value, pd.DataFrame):
        return f"DataFrame[{len(value)} row(s) x {list(value.columns)}]"
    if isinstance(value, np.ndarray):
        return f"ndarray{value.shape}"
    return type(value).__name__


@dataclass
class CustomDraw:
    """The function, ready to be called for one figure's panels."""

    prepared: Prepared
    figure_key: dict[str, Any]
    #: How many calls were made and the seconds spent inside the function.
    calls: int = 0
    seconds: float = 0.0

    @property
    def function(self) -> str:
        return self.prepared.call.signature.function

    @property
    def level(self) -> str:
        return self.prepared.level

    # --- arguments ------------------------------------------------------

    def arguments(self, panel_key: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """The variable, constant and option arguments of the call for one panel.

        For a plot type, a table's value column is named after the PARAMETER,
        not the variable (``y["y"]``), so one plot type works on every
        variable; the variable's display name is ``context.label(param)``. A
        figure-level function is a pipeline endpoint that ``for_each`` also
        calls, so it keeps the variable's name, as ``for_each`` passes it
        (``test_custom_parity``)."""
        prepared = self.prepared
        rename = prepared.call.signature.is_plot_type
        selection = {**self.figure_key, **dict(panel_key or {})}
        # An option the user set wins over a constant edge to the same
        # parameter: the panel's control is what they see.
        kwargs: dict[str, Any] = {**prepared.call.constants, **prepared.options}
        for param, frame in prepared.frames.items():
            variable = prepared.call.variables[param]
            columns = prepared.factors[param]
            rows = _select(frame, selection, columns)
            averaged = [key for key in prepared.steps.pre if key in columns]
            if averaged:
                rows = _average(rows, averaged, columns, variable, param)
            if param in prepared.tables:
                rows = rows.reset_index(drop=True)
                kwargs[param] = rows.rename(columns={variable: param}) if rename else rows
            else:
                kwargs[param] = _single_value(rows, variable, param, selection)
        return kwargs

    def context(self, resolved, panel_key: Mapping[str, Any] | None = None) -> PlotContext:
        prepared = self.prepared
        return PlotContext(
            figure_key=dict(self.figure_key),
            panel_key=dict(panel_key or {}),
            groups=[g for g in prepared.layout_spec.groups if prepared.roles.get(g) is Role.GROUP],
            x_layers=list(resolved.x_layers),
            color=resolved.color_factor,
            sample=list(prepared.steps.sample),
            style=prepared.spec.style,
            resolved=resolved,
            variables=dict(prepared.call.variables),
        )

    def _call(self, kwargs: dict[str, Any], where: str):
        Log.debug(
            "[custom] calling %s (%s): %s",
            self.function,
            where,
            {name: _describe_value(value) for name, value in kwargs.items()},
            layer=LAYER,
        )
        started = time.perf_counter()
        try:
            return self.prepared.call.fn(**kwargs)
        except Exception as exc:
            Log.error(
                "[custom] %s raised in %s: %s: %s",
                self.function,
                where,
                type(exc).__name__,
                exc,
                layer=LAYER,
                exc_info=True,
            )
            raise CustomFunctionError(
                f"{self.function} raised {type(exc).__name__} in {where}: {exc}"
            ) from exc
        finally:
            self.calls += 1
            self.seconds += time.perf_counter() - started

    # --- panel level ----------------------------------------------------

    def draw_panel(self, ax, panel, resolved) -> None:
        """Call the function for one panel, onto ``ax``."""
        from ..reduce.panels import override_for
        from ..reduce.ylimits import pinned_ends

        if _MEASURING.get():
            return
        kwargs = self.arguments(panel.key)
        if all(_is_empty(kwargs.get(p)) for p in self.prepared.frames):
            ax.text(0.5, 0.5, "no data", ha="center", va="center",
                    transform=ax.transAxes, color="#888888")
            return
        kwargs[AX_PARAM] = ax
        if self.prepared.call.signature.accepts_context:
            kwargs[CONTEXT_PARAM] = self.context(resolved, panel.key)
        where = _where(self.figure_key, panel.key)
        self._call(kwargs, where)
        # One pinned end, against the drawn marks (both ends are on the panel).
        low, high = pinned_ends(
            self.prepared.layout_spec.y_axis,
            override_for(self.prepared.layout_spec, panel.key),
        )
        if (low is None) != (high is None):
            ax.set_ylim(bottom=low, top=high)

    # --- figure level ---------------------------------------------------

    def draw_figure(self, resolved):
        """Call the function once for the whole figure; return what it drew,
        sized to ``resolved``'s style (matplotlib) or left as returned
        (plotly, which is sized when it is written)."""
        kwargs = self.arguments({})
        if self.prepared.call.signature.accepts_context:
            kwargs[CONTEXT_PARAM] = self.context(resolved, {})
        where = _where(self.figure_key, {})
        result = self._call(kwargs, where)
        style = resolved.spec.style
        if is_matplotlib_figure(result):
            result.set_size_inches(style.width, style.height)
        elif not is_plotly_figure(result):
            raise CustomFunctionError(
                f"{self.function} returned {type(result).__name__} for {where}; a "
                f"function without an 'ax' parameter must return a matplotlib or "
                f"plotly figure."
            )
        Log.info(
            "[custom] %s drew %s as a %s figure in %.3fs",
            self.function,
            where,
            "matplotlib" if is_matplotlib_figure(result) else "plotly",
            self.seconds,
            layer=LAYER,
        )
        return result


def is_matplotlib_figure(value: Any) -> bool:
    return hasattr(value, "savefig") and hasattr(value, "set_size_inches")


def is_plotly_figure(value: Any) -> bool:
    return hasattr(value, "to_plotly_json") and hasattr(value, "write_image")


def _where(figure_key: Mapping[str, Any], panel_key: Mapping[str, Any]) -> str:
    parts = [f"{k}={v}" for k, v in {**figure_key, **panel_key}.items()]
    return ", ".join(parts) if parts else "the figure"


def _is_empty(value: Any) -> bool:
    if value is None:
        return True
    return isinstance(value, pd.DataFrame) and value.empty


def _select(frame: pd.DataFrame, selection: Mapping[str, Any], columns: list[str]) -> pd.DataFrame:
    """The rows matching ``selection`` on the keys this input carries, compared
    as text (a selection crosses JSON as strings, a column may hold ints)."""
    mask = pd.Series(True, index=frame.index)
    for name, value in selection.items():
        if name in columns:
            mask &= frame[name].astype(str) == str(value)
    return frame[mask]


def _average(
    rows: pd.DataFrame, keys: list[str], columns: list[str], variable: str, param: str
) -> pd.DataFrame:
    """Average ``variable`` over each of ``keys`` in turn, deepest first, within
    every other factor still present: the nested, unweighted collapse
    (``roles.collapse_steps``). Scalars average as numbers; 1-D cells average
    sample by sample and must have equal lengths."""
    for key in keys:
        if key not in rows.columns:
            continue
        keep = [name for name in columns if name in rows.columns and name != key]
        if rows.empty:
            rows = rows.drop(columns=[key])
            continue
        if keep:
            # Row by row rather than `.agg`: pandas refuses an aggregation
            # that returns an array, which is what a 1-D cell's mean is.
            records = []
            for values, group in rows.groupby(keep, dropna=False, sort=False):
                values = values if isinstance(values, tuple) else (values,)
                record = dict(zip(keep, values))
                record[variable] = _mean_cells(group[variable], variable, param)
                records.append(record)
            rows = pd.DataFrame(records, columns=[*keep, variable])
        else:
            rows = pd.DataFrame({variable: [_mean_cells(rows[variable], variable, param)]})
    return rows


def _mean_cells(cells: pd.Series, variable: str, param: str) -> Any:
    first = cells.iloc[0] if len(cells) else None
    if first is None or np.isscalar(first):
        return pd.to_numeric(cells, errors="coerce").mean()
    arrays = [np.asarray(cell, dtype=float) for cell in cells]
    lengths = {a.shape for a in arrays}
    if len(lengths) > 1:
        raise CustomFunctionError(
            f"{param} ({variable}): cannot average records of different lengths "
            f"{sorted(lengths)}. Collapse fewer keys, or resample the data to one "
            f"length first."
        )
    return np.mean(np.stack(arrays), axis=0)


def _single_value(rows: pd.DataFrame, variable: str, param: str, selection) -> Any:
    if rows.empty:
        return None
    if len(rows) > 1:
        # `prepare` refuses the roles that allow this; reaching it means a
        # factor the layout does not know (a second input's own variants).
        raise CustomFunctionError(
            f"{param} is passed as a value, but {len(rows)} {variable} records match "
            f"{dict(selection)}. Pass {param} as a table, or pin its variant."
        )
    return rows[variable].iloc[0]


# ---------------------------------------------------------------------------
# Drawing, previewing and writing a custom figure
# ---------------------------------------------------------------------------

#: Preview images are drawn at this many pixels per inch: 1 pt = 1 px (the
#: panel's convention, ``PREVIEW_PX_PER_IN`` in the GUI) at 2x for sharp text
#: on a high-density screen.
PREVIEW_DPI = 144

#: plotly measures in CSS pixels, 96 to the inch.
PLOTLY_PX_PER_IN = 96

#: What to install when a plotly figure cannot be written.
PLOTLY_EXPORT_FIX = (
    "Writing a plotly figure to a file needs kaleido: "
    "pip install 'scistackplot[plotly-export]'. kaleido also needs Chrome; if it "
    "says Chrome is missing, run: plotly_get_chrome"
)


def resized(resolved, width_in: float | None, height_in: float | None):
    """``resolved`` drawn at another size (``None`` keeps that side), through
    the one owner of resizing a laid-out figure, ``autosize.at_size``."""
    from ..text.autosize import at_size

    style = resolved.spec.style
    return at_size(
        resolved,
        style.width if width_in is None else float(width_in),
        style.height if height_in is None else float(height_in),
    )


def draw(resolved, *, width_in: float | None = None, height_in: float | None = None):
    """A custom figure, drawn: a matplotlib ``Figure``, or the plotly figure a
    figure-level function returned. The caller closes a matplotlib one."""
    if resolved.custom is None:
        raise ValueError("draw: not a custom figure (ResolvedPlot.custom is None)")
    resolved = resized(resolved, width_in, height_in)
    if resolved.custom.level == PANEL_LEVEL:
        from ..render import render_matplotlib

        return render_matplotlib(resolved)

    import matplotlib

    if matplotlib.get_backend().lower() not in ("agg", "template"):
        matplotlib.use("Agg", force=False)
    import matplotlib.pyplot as plt

    from ..text.autosize import settle
    from ..text.paper import figure_rc_params
    from ..text.textsize import sizes_for

    resolved = settle(resolved)
    # The paper and the text sizes are in force while the function draws, so
    # its own artists are made on the same page as a built-in kind's.
    with plt.rc_context(figure_rc_params(sizes_for(resolved))):
        return resolved.custom.draw_figure(resolved)


def preview_payload(
    resolved,
    *,
    width_in: float | None = None,
    height_in: float | None = None,
    finish=None,
    interactive: bool = True,
    rc: dict | None = None,
) -> dict:
    """What the panel shows for a figure drawn as the file is: a custom
    figure, or any figure the project's figure hooks finish.

    ``interactive`` converts the finished matplotlib figure to plotly
    (``render.mpl_plotly.to_plotly``) so the preview can be zoomed and
    hovered, **only when nothing is lost**: if any artist cannot be
    converted, the payload stays the exact-file image and ``unconverted``
    says what (lossless or image, user decision 2026-12-02).

    ``{"kind": "image", ...}``: a PNG of exactly what Save writes (matplotlib).
    ``{"kind": "plotly", "figure": {...}}``: the plotly figure a figure-level
    function returned, which the panel draws interactively.

    ``finish(fig, resolved) -> fig`` runs on the drawn matplotlib figure
    before the PNG is made, as ``write_figure(finish=)`` does before the file
    is written (the figure hooks; ``scidb.figure_hooks``), so the preview is
    the file. ``rc`` is what the "before" hooks set, as for ``write_figure``.
    """
    from ..text.paper import project_session

    with project_session(rc):
        return _preview_payload(
            resolved, width_in=width_in, height_in=height_in, finish=finish, interactive=interactive
        )


def _preview_payload(resolved, *, width_in, height_in, finish, interactive) -> dict:
    from ..text.paper import effective_paper

    started = time.perf_counter()
    if resolved.custom is not None:
        figure = draw(resolved, width_in=width_in, height_in=height_in)
    else:
        from ..render import render_matplotlib

        figure = render_matplotlib(resized(resolved, width_in, height_in))
    if finish is not None and not is_plotly_figure(figure):
        figure = finish(figure, resolved)
    drawn_by = resolved.custom.function if resolved.custom is not None else str(resolved.spec.kind)
    unconverted: list[str] = []
    if interactive and not is_plotly_figure(figure):
        from ..render.mpl_plotly import to_plotly

        try:
            converted = to_plotly(figure)
        except Exception as exc:  # a converter bug must never cost the preview
            Log.warn("[mpl-plotly] conversion failed (%s); showing the image", exc,
                     layer=LAYER, exc_info=True)
            unconverted = [f"conversion failed: {exc}"]
        else:
            if converted.complete:
                import matplotlib.pyplot as plt

                width, height = (float(v) for v in figure.get_size_inches())
                plt.close(figure)
                Log.info(
                    "[custom] preview: %s as interactive plotly (%s) in %.3fs",
                    drawn_by, converted.counts, time.perf_counter() - started, layer=LAYER,
                )
                return {
                    "kind": "plotly",
                    "figure": converted.figure,
                    "converted": True,
                    "width_in": width,
                    "height_in": height,
                }
            unconverted = converted.unconverted
    payload = figure_payload(figure, facecolor=effective_paper()["savefig.facecolor"])
    Log.info(
        "[custom] preview: %s from %s in %.3fs%s%s",
        payload["kind"],
        drawn_by,
        time.perf_counter() - started,
        (
            f" ({resolved.custom.calls} call(s), {resolved.custom.seconds:.3f}s in the function)"
            if resolved.custom is not None else ""
        ),
        ", finished by the figure hooks" if finish is not None else "",
        layer=LAYER,
    )
    if payload["kind"] == "image":
        # Why this is not interactive: the artists the plotly conversion
        # could not carry over (empty when conversion was not asked for).
        payload["unconverted"] = unconverted
    return payload


def figure_payload(figure: Any, *, facecolor: Any = None) -> dict:
    """A finished figure as the JSON a panel shows, closing it: a matplotlib
    figure as a PNG at its own size, a plotly figure as it is.

    Call it under the settings the figure was drawn with: fonts are looked up
    here. ``facecolor`` None keeps the figure's own, as ``savefig`` does. The
    size is read off the image, so a tight bounding box is reported as drawn."""
    import base64
    import io
    import json

    if is_plotly_figure(figure):
        return {"kind": "plotly", "figure": json.loads(figure.to_json())}
    import matplotlib.pyplot as plt

    buffer = io.BytesIO()
    try:
        figure.savefig(
            buffer, format="png", dpi=PREVIEW_DPI,
            **({} if facecolor is None else {"facecolor": facecolor}),
        )
    finally:
        plt.close(figure)
    png = buffer.getvalue()
    # The PNG header: width and height are two big-endian uint32 at byte 16.
    width, height = (int.from_bytes(png[at:at + 4], "big") / PREVIEW_DPI for at in (16, 20))
    Log.debug("[custom] image: %.2f x %.2f in, %d bytes", width, height, len(png), layer=LAYER)
    return {
        "kind": "image",
        "mime": "image/png",
        "data": base64.b64encode(png).decode("ascii"),
        "width_in": width,
        "height_in": height,
        "dpi": PREVIEW_DPI,
    }


def write_plotly(figure, target, *, width_in: float, height_in: float, dpi: float,
                 image_format: str | None = None) -> None:
    """Write a plotly figure at ``width_in x height_in`` through kaleido.

    plotly sizes in CSS pixels (96 per inch); ``scale`` makes a raster
    ``dpi`` pixels per inch. A missing kaleido or Chrome fails with the fix.
    """
    options = {
        "width": round(width_in * PLOTLY_PX_PER_IN),
        "height": round(height_in * PLOTLY_PX_PER_IN),
        "scale": float(dpi) / PLOTLY_PX_PER_IN,
    }
    if image_format:
        options["format"] = image_format.lstrip(".")
    try:
        figure.write_image(target, **options)
    except Exception as exc:
        text = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, ImportError) or "kaleido" in text.lower() or "chrome" in text.lower():
            Log.error("[custom] plotly write failed: %s", text, layer=LAYER)
            raise RuntimeError(f"{PLOTLY_EXPORT_FIX}. ({text})") from exc
        raise


@takes_compiled
def plot_type_data(spec: PlotSpec, call: CustomCall) -> dict[str, pd.DataFrame]:
    """What a plot type's figure was drawn from: ``{slot: table}``, every
    figure's and panel's rows of that slot, exactly as the calls receive them
    (``CustomDraw.arguments``), with the figure and panel keys as columns.

    The ONE answer to "Save data" for a plot type: the statistics then run on
    what the function drew. A slot passed as a bare value is one row per call.
    """
    started = time.perf_counter()
    if not call.signature.is_plot_type:
        raise RoleError("Save data is not available for a figure-level plot_ function's figure.")
    figures = resolve_custom(spec, call)
    parts: dict[str, list[pd.DataFrame]] = {p: [] for p in call.variable_params}
    for figure in figures:
        panels = figure.panels or [None]
        for panel in panels:
            key = dict(panel.key) if panel is not None else {}
            kwargs = figure.custom.arguments(key)
            where = {**figure.custom.figure_key, **key}
            for param in call.variable_params:
                value = kwargs.get(param)
                frame = value.copy() if isinstance(value, pd.DataFrame) else pd.DataFrame({param: [value]})
                for name, level in where.items():
                    if name not in frame.columns:
                        frame.insert(0, name, level)
                parts[param].append(frame)
    data = {
        param: (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame())
        for param, frames in parts.items()
    }
    Log.info(
        "[custom] plot_type_data %s: %s in %.3fs",
        spec.custom.function,
        {p: len(f) for p, f in data.items()},
        time.perf_counter() - started,
        layer=LAYER,
    )
    return data
