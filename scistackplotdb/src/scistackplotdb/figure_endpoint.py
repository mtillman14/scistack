"""
One variable-agnostic ``plot_`` function per saved plot (plan D7).

The pipeline function a saved plot puts on the canvas holds only the plot's
**shared look** (``scistackplot.make_template``: the spec with its DATA and
VARIABLE_TEXT settings taken out) and draws with ``scistackplot.render`` at
run time. scidb tells it which variable fed which input
(``FigureInfo.inputs``, passed as ``context``), so one function placed as
many canvas **instances** draws whatever variable each instance is fed::

    StepLength ─► [plot_my_thing]  name=my_thing     ◄─ title="Step length"
    Cadence    ─► [plot_my_thing]  name=my_thing_2   ◄─ title="Cadence"

Its text arguments (``scistackplot.CANVAS_TEXT_FIELDS``) are declared
display-only (``fn.display_params``, read by ``scidb.model.display``): editing
a title replaces that named figure and never adds a variant.

"Export code" (readable literal code for scripts, ``endpoint.generate_endpoint``)
is unchanged. A spec this generator cannot draw from one input yet (a grouping
variable, an x variable, several layers, an axis line) raises
:class:`AgnosticExportError`; the caller falls back to the literal function,
which is then bound to its variable.

Everything is logged under ``[figure]``.
"""

from __future__ import annotations

import re
from dataclasses import replace
from typing import Any

from scistacklog import Log
from scistackplot import CANVAS_TEXT_FIELDS, Layer, LongTable, PlotKind, PlotSpec, Slot, default_function_name
from scistackplot.export.codegen import SlotInput
from scistackplot.model.compiled import compile_spec
from scistackplot.model.slots import drawn_layers, shown_layers

from .endpoint import (
    EndpointCode,
    EndpointExportError,
    EndpointInput,
    _bare,
    endpoint_iterate_keys,
    output_name_for,
    resolved_from_tables,
    slot_expression,
)
from .text_fields import base_variable

LAYER = "scistackplotdb"

#: The PathOutput template a new instance gets: ``{name}`` gives every named
#: instance its own folder (plan stage 3).
DEFAULT_TEMPLATE_DIR = "plots/{name}"


class AgnosticExportError(EndpointExportError):
    """A figure the variable-agnostic function cannot draw yet, with why."""


def default_instance_template(iterate_keys: list[str]) -> str:
    """``plots/{name}/{subject}_{session}.png`` — every iterated key in the
    file name (two figures never share a file) and the instance's name in the
    folder (two instances never share one)."""
    parts = "_".join(f"{{{key}}}" for key in iterate_keys) or "figure"
    return f"{DEFAULT_TEMPLATE_DIR}/{parts}.png"


def agnostic_problem(spec: PlotSpec) -> str | None:
    """Why *spec* cannot be drawn by one variable-agnostic function, or None:
    it must be ONE layer, a one-variable type or a plot type."""
    drawn = drawn_layers(spec.layers)
    if len(drawn) != len(shown_layers(spec.layers)):
        return "it has axis lines"
    if len(drawn) != 1:
        return "it has several layers" if drawn else "it has no layers"
    if compile_spec(spec).joined_factor_variables:
        return "it is grouped by another variable"
    if drawn[0].kind is not PlotKind.CUSTOM and "x" in drawn[0].slots:
        return "it plots against an x variable"
    return None


def generate_figure_endpoint(
    spec: PlotSpec,
    table: LongTable,
    *,
    input_variable: str,
    function_name: str | None = None,
    path_template: str | None = None,
    output_name: str | None = None,
    tables: "dict[str, LongTable] | None" = None,
    import_from: str | None = None,
    first_slot: str = "df",
) -> EndpointCode:
    """The variable-agnostic ``plot_`` function and its ``for_each`` call.

    ``tables`` (``{variable: LongTable}``) and ``import_from`` are for a
    figure drawn by a user plot type: each of its data slots is an input,
    and the type is imported at module level so the endpoint's code hash
    follows it. ``first_slot`` names a one-variable type's input. Raises
    :class:`AgnosticExportError` for a spec it cannot draw.
    """
    problem = agnostic_problem(spec)
    if problem:
        raise AgnosticExportError(
            f"This figure cannot be one function for any variable yet: {problem}."
        )
    input_variable = base_variable(input_variable)
    (layer,) = drawn_layers(spec.layers)
    is_custom = layer.kind is PlotKind.CUSTOM and layer.custom is not None
    if is_custom:
        bare = layer.custom.function.rsplit(".", 1)[-1]
        # The plot type's own data parameters, each a slot.
        given = {param: slot for param, slot in layer.slots.items()}
        default_name = f"plot_{re.sub(r'[^0-9A-Za-z_]', '_', bare.lower())}_figure"
    else:
        bare = None
        (only,) = layer.slots.values()
        given = {first_slot: only}
        default_name = default_function_name(spec)
    slots = {param: base_variable(slot.variable) for param, slot in given.items()}
    name = function_name or default_name
    iterate_keys = endpoint_iterate_keys(spec, table)
    template = path_template or default_instance_template(iterate_keys)
    out_name = output_name or output_name_for(name)

    # The shared look: data and variable text out (make_template, the owner).
    from scistackplot import make_template

    look = make_template(spec)
    text_args = ", ".join(f"{f}=None" for f in CANVAS_TEXT_FIELDS)
    slot_args = ", ".join(slots)
    lines: list[str] = []
    if is_custom:
        lines.append(
            f"from {import_from} import {bare}"
            if import_from
            else f"# {bare} could not be imported by module name: import it here."
        )
        lines += ["", ""]
    lines += [
        f"{name.upper()}_LOOK = {look!r}",
        "",
        "",
        f"def {name}({slot_args}, filename, context=None, {text_args}):",
        '    """Generated by Plot Studio: the saved plot\'s shared look, drawn for',
        "    whichever variable this canvas instance is fed (context.inputs). The",
        "    title and axis labels come from the canvas; None keeps the look's own.",
        '    """',
        "    from scistackplotdb.figure_endpoint import draw",
        "",
        "    return draw(",
        f"        {name.upper()}_LOOK,",
        f"        {{{', '.join(f'{p!r}: {p}' for p in slots)}}},",
        "        context,",
        f"        fallback={slots!r},",
        f"        plot_types=[{bare}]," if is_custom else "        plot_types=(),",
        *(f"        {f}={f}," for f in CANVAS_TEXT_FIELDS),
        "    )",
        "",
        "",
        f"{name}.display_params = {tuple(CANVAS_TEXT_FIELDS)!r}",
    ]
    if not spec.hooks:
        lines.append(f"{name}.figure_hooks = False  # this figure turned the project's hooks off")
    function_source = "\n".join(lines)

    inputs: dict[str, EndpointInput] = {}
    # What each slot drew: the stacked table's own record when given one (the
    # GUI's), else every variant axis of the variable's table.
    resolved = (
        dict(table.layer_selections)
        if table.layer_selections
        else resolved_from_tables(layer.name, given, {input_variable: table, **(tables or {})})
    )
    for param, slot in given.items():
        expression = slot_expression(
            SlotInput(param, slot.variable, slot.pinned, ((layer.name, param),)), resolved
        )
        inputs[param] = EndpointInput(expression, variable=_bare(expression))
    inputs["filename"] = EndpointInput(
        f'PathOutput("{template}", name="{out_name}")', template=template
    )
    table_inputs = list(slots)
    foreach_lines = [
        "for_each(",
        f"    {name},",
        "    inputs={",
        *(f'        "{p}": {i.expression},' for p, i in inputs.items()),
        "    },",
        f"    as_table={table_inputs!r},",
        *(f"    {key}=[]," for key in iterate_keys),
        ")",
    ]
    Log.info(
        "[figure] generated variable-agnostic %s: slots %s, iterate %s, text %s, "
        "instance name %s, template %s",
        name, slots, iterate_keys or "none", CANVAS_TEXT_FIELDS, out_name, template,
        layer=LAYER,
    )
    return EndpointCode(
        function_name=name,
        function_source=function_source,
        foreach_source="\n".join(foreach_lines),
        iterate_keys=iterate_keys,
        path_template=template,
        output_variable="",
        inputs=inputs,
        as_table=table_inputs,
    )


# ---------------------------------------------------------------------------
# Run time
# ---------------------------------------------------------------------------


def _schema_keys() -> list[str]:
    """The dataset's schema keys, from the active scidb database (empty
    outside one: the frame's own columns then decide)."""
    try:
        from scidb.store.database import database_or_none

        db = database_or_none()
        return list(getattr(db, "dataset_schema_keys", None) or [])
    except Exception:  # never a reason not to draw
        return []


def table_from_frame(frame, variable: str, schema_keys: "list[str] | None" = None) -> LongTable:
    """The ``for_each`` input *frame* of *variable* as the long table the
    preview draws: schema keys as factors, the variable as the measure, and a
    several-column record melted into a ``ColName`` field factor (what
    ``ScidbSource.get_table`` does for the preview)."""
    import pandas as pd

    keys = [k for k in (schema_keys if schema_keys is not None else _schema_keys())]
    frame = pd.DataFrame(frame).copy()
    # A key the variable does not reach (all empty: a subject-level variable
    # loaded with its session column) is not one of its levels.
    levels = [k for k in keys if k in frame.columns and frame[k].notna().any()]
    frame = frame.drop(columns=[k for k in keys if k in frame.columns and k not in levels])
    data_cols = [c for c in frame.columns if c not in levels and not str(c).startswith("__")]
    field_factors: list[str] = []
    if len(data_cols) == 1:
        frame = frame.rename(columns={data_cols[0]: variable})
    elif data_cols:
        frame = frame.melt(id_vars=levels, value_vars=data_cols, var_name="ColName",
                           value_name=variable)
        field_factors = ["ColName"]
    frame = frame[[*levels, *field_factors, variable]]
    return LongTable.from_frame(
        frame,
        factors=[*levels, *field_factors],
        measures=[variable],
        name=variable,
        schema_levels=levels,
        field_factors=field_factors,
    )


def draw(
    look: dict,
    frames: "dict[str, Any]",
    context=None,
    *,
    fallback: "dict[str, str]",
    plot_types=(),
    **text: Any,
):
    """Draw *look* for the variables *frames* hold — the run-time half of a
    generated function.

    The variable of each input is ``context.inputs[param]`` (scidb resolved
    the edges), else the one the function was generated for (*fallback*,
    e.g. a script call without scidb). The look is fitted onto it by
    ``scistackplot.apply_preset`` (the owner of fitting; its notes are logged),
    then each non-None canvas text field (``CANVAS_TEXT_FIELDS``) overrides
    the style's. Auto text sizes are settled by ``render`` for the variable
    actually drawn.
    """
    from scistackplot import apply_preset, render

    wired = dict(getattr(context, "inputs", None) or {})
    variables = {p: wired.get(p) or fallback.get(p) or p for p in frames}
    first = next(iter(frames))
    tables = {variables[p]: table_from_frame(frames[p], variables[p]) for p in frames}
    if plot_types:
        # A plot type: one custom layer, each data parameter fed its slot
        # (the template's `slot_names` match these parameters).
        target = PlotSpec(layers=[Layer(
            variables[first], PlotKind.CUSTOM, {p: Slot(variables[p]) for p in frames},
        )])
    else:
        target = PlotSpec.of(variables[first])
    fitted = apply_preset(
        look,
        target,
        table=tables[variables[first]] if not plot_types else None,
        plot_types=None,
        name=f"figure for {variables[first]}",
    )
    spec = fitted.spec
    for note in fitted.notes:
        Log.info("[figure] fitting the shared look onto %s: %s", variables[first], note, layer=LAYER)
    overrides = {f: v for f, v in text.items() if f in CANVAS_TEXT_FIELDS and v is not None}
    if overrides:
        spec = replace(spec, style=replace(spec.style, **overrides))
    Log.info(
        "[figure] drawing %s for %s (from %s); canvas text %s",
        [str(layer.kind) for layer in spec.layers],
        variables,
        "context" if wired else "the generated default",
        overrides or "none",
        layer=LAYER,
    )
    data = tables if plot_types else tables[variables[first]]
    return render(data, spec, plot_types=list(plot_types))
