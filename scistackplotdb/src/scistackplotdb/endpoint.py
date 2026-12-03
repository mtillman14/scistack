"""
Turning a ``PlotSpec`` into a pipeline endpoint.

The GUI's "Add to pipeline" produces two things: a ``plot_`` function (generated
by ``scistackplot.export.codegen`` — literal seaborn, no runtime dependency on this
package) and the ``for_each`` call that runs it. This module owns the second
half, and with it the one translation that has to be exactly right:

    Role.ITERATE  ->  a for_each iteration keyword

Interactively, ITERATE fans out through a pandas ``groupby`` inside
``resolve()``. In the pipeline it fans out through ``for_each`` + ``PathOutput``.
If those two ever disagree, the exported pipeline is not what the user
previewed — the worst failure mode this layer has, and what
``tests/test_fanout_parity.py`` exists to prevent.

Everything else the endpoint needs already exists in scidb: artifact stamping, ``skip_computed`` and ``scidb report`` are untouched.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace

from scistacklog import Log
from scistackplot import LongTable, PlotSpec, default_function_name
from scistackplot import generate_plot_function
from scistackplot.export.codegen import group_param, variant_params
from scistackplot.model.roles import fanout_keys
from scistackplot.reduce.resolve import apply_filters
from scistackplot.reduce.variants import defined_sets

from .load import LATEST_COLUMN
from .text_fields import base_variable

LAYER = "scistackplotdb"


@dataclass
class EndpointCode:
    """Generated source for one plotting endpoint."""

    function_name: str
    function_source: str
    foreach_source: str
    iterate_keys: list[str] = field(default_factory=list)
    path_template: str = ""
    output_variable: str = ""
    #: ``{param: EndpointInput}`` — what the call is fed (:func:`endpoint_inputs`,
    #: the one owner the snippet and the canvas wiring both render from).
    inputs: "dict[str, EndpointInput]" = field(default_factory=dict)
    #: The ``as_table`` parameters of the call.
    as_table: list[str] = field(default_factory=list)

    @property
    def source(self) -> str:
        """Function and call together, ready to append to a pipeline module."""
        return f"{self.function_source}\n\n{self.foreach_source}"


class EndpointExportError(ValueError):
    """A figure the pipeline cannot reproduce as one ``plot_`` step, with the reason."""


def endpoint_iterate_keys(spec: PlotSpec, table: LongTable) -> list[str]:
    """The ``for_each`` iteration keys of an exported figure: its fan-out
    (:func:`fanout_keys`, the preview's own rule) without field factors.

    A field factor (``ColName``: the columns of a several-column variable such
    as ``GameStats``) lives INSIDE each record, so ``for_each`` cannot iterate
    it: ``ColName=[]`` was written into the call and every run failed with
    "'ColName' is not a schema column" (found 2026-12-03). The endpoint receives
    the whole record and melts its fields itself, so a field factor the
    filters narrow to ONE column is no fan-out at all. Several columns would
    need one figure each from one call, which a ``plot_`` step cannot return:
    that is refused, naming the columns."""
    keys = fanout_keys(spec, table)
    fields = {f.name for f in table.field_factors}
    if not fields & set(keys):
        return keys
    kept_rows = apply_filters(table.frame, spec)
    out = []
    for key in keys:
        if key not in fields:
            out.append(key)
            continue
        kept = list(dict.fromkeys(kept_rows[key].dropna().astype(str)))
        if len(kept) > 1:
            raise EndpointExportError(
                f"This figure makes one figure per {key} ({', '.join(kept)}), and a pipeline "
                f"step can only draw one figure per location. Filter {key} to the one "
                f"column to draw, then add it to the pipeline again (once per column)."
            )
        Log.info(
            "[endpoint] %s is narrowed to %s by the filters: not an iteration key "
            "(the step melts the record's fields itself)",
            key, kept or "nothing", layer="scistackplotdb",
        )
    return out


def generate_endpoint(
    spec: PlotSpec,
    table: LongTable,
    *,
    input_variable: str,
    function_name: str | None = None,
    path_template: str | None = None,
    x_variable: str | None = None,
) -> EndpointCode:
    """
    Generate the ``plot_`` function and its ``for_each`` call.

    ``input_variable`` is the scidb variable type supplying the data;
    ``x_variable`` is the optional second measure for an x–y scatter.
    """
    # A text measure (`Gait (text)`) is its variable's text fields: the
    # for_each input is the variable, and the plot function melts the fields.
    input_variable = base_variable(input_variable)
    name = function_name or default_function_name(spec)
    # NOT spec.iterate_factors: the fan-out includes schema keys promoted
    # because a nested key iterates, and runs in schema order. The preview and
    # the generated for_each have to agree on both — that is what
    # tests/test_fanout_parity.py checks.
    iterate_keys = endpoint_iterate_keys(spec, table)
    # A plot_ step declares no output variable: scidb records the figure
    # under its PathOutput's name (scidb.model.figure_identity).
    output = ""
    template = path_template or default_path_template(name, iterate_keys)

    function_source = generate_plot_function(spec, table, function_name=name)
    inputs, table_inputs = endpoint_inputs(
        spec=spec,
        table=table,
        input_variable=input_variable,
        x_variable=x_variable,
        path_template=template,
        output_name=output_name_for(name),
    )
    foreach_source = _foreach_call(
        function_name=name,
        inputs=inputs,
        table_inputs=table_inputs,
        iterate_keys=iterate_keys,
    )

    Log.info(
        "generated endpoint %s: input=%s iterate=%s",
        name,
        input_variable,
        iterate_keys or "none",
        layer=LAYER,
    )
    return EndpointCode(
        function_name=name,
        function_source=function_source,
        foreach_source=foreach_source,
        iterate_keys=iterate_keys,
        path_template=template,
        output_variable=output,
        inputs=inputs,
        as_table=table_inputs,
    )


def output_name_for(function_name: str) -> str:
    """The PathOutput name a generated step's first instance takes: the
    function's bare name (``plot_my_thing`` -> ``my_thing``, plan D8)."""
    return re.sub(r"^plot_", "", function_name)


def default_output_variable(input_variable: str) -> str:
    """``StepLength`` -> ``StepLengthFigure``."""
    return f"{input_variable}Figure"


def default_path_template(function_name: str, iterate_keys: list[str]) -> str:
    """
    Build a PathOutput template that cannot collide.

    Every ITERATE key goes into the filename. Omitting one would make two
    figures write the same file; for schema keys scidb treats that as
    pre-existing overwrite behavior (no error), and for variants its collision
    guard raises before anything renders. Including them all avoids both.
    """
    slug = re.sub(r"^plot_", "", function_name)
    parts = "".join(f"_{{{key}}}" for key in iterate_keys)
    return f"plots/{slug}{parts}.png"


def _pin_literal(value) -> str:
    """One pinned value as source. Tuples render as **lists**.

    ``scidb._match_branch_param`` accepts either for membership, so this is
    about the generated text rather than about behaviour: a ``FactorVariable``
    stores its selection as tuples (it must stay hashable for ``get_table``'s
    memo) while a ``VariantSet`` stores lists, and the same pin spelled two ways
    in exported code is a diff nobody should have to explain.
    """
    return repr(list(value) if isinstance(value, tuple) else value)


def row_expression(input_variable: str, variant_set, table=None) -> str:
    """One variant ROW as a ``Variant(...)`` load — through the row's
    EFFECTIVE selection (``scistackplot.reduce.variants.export_selection``), so the
    exported code loads what the preview drew: current code for a row that
    names none, the frozen version for a reopened saved plot.

    Grouping variables keep calling :func:`variant_expression` with their raw
    selection: an empty grouping pin means "nothing filtered", not "current".
    """
    from types import SimpleNamespace

    from scistackplot.reduce.variants import export_selection

    # The TABLE's default, exactly what the preview applied: a table with
    # none (nothing superseded) exports its rows as written.
    selection = export_selection(
        variant_set,
        latest_column=(table.latest_column if table is not None else None) or LATEST_COLUMN,
        default_pin=table.default_pin if table is not None else None,
    )
    return variant_expression(input_variable, SimpleNamespace(selection=selection))


def variant_expression(input_variable: str, variant_set) -> str:
    """A ``Variant(...)`` call selecting one named variant's records.

    The inverse of :func:`~scistackplotdb.variants.selection_for`, and the thing
    that makes a variant figure reproducible by hand: what the popup's
    checkboxes and version dropdowns produced comes back out as the same
    wrapper a scientist would have typed.

    Selections spanning two producing functions **nest** rather than resorting
    to dotted-string kwargs::

        Variant(Variant(EMG, fn="loadEMG", code_version="v1"), fn="bandpass", low_hz=20)

    Nesting is documented, merges the two filters (``scidb.model.variant.Variant``
    handles it explicitly), and keeps every keyword readable — where
    ``**{"__code__.loadEMG": "v1"}`` would leak a reserved namespace into code a
    user is meant to edit.
    """
    from scistackplot import CODE_FACTOR_PREFIX, LATEST, RUN_FACTOR_PREFIX

    by_function: dict[str, dict[str, object]] = {}
    for column, value in (variant_set.selection or {}).items():
        if column.startswith(CODE_FACTOR_PREFIX):
            fn_name = column[len(CODE_FACTOR_PREFIX) :]
            by_function.setdefault(fn_name, {})["code_version"] = value
        elif column.startswith(RUN_FACTOR_PREFIX):
            # A run-options pin: Variant(X, fn="loader", run_options="distribute=true").
            fn_name = column[len(RUN_FACTOR_PREFIX) :]
            by_function.setdefault(fn_name, {})["run_options"] = value
        elif column == LATEST_COLUMN:
            # The source's "these are the current records" recommendation. scidb
            # spells the same thing `code_version="latest"`, resolved per schema
            # location by the same rule — not "the highest ordinal".
            by_function.setdefault(None, {})["code_version"] = LATEST
        else:
            fn_name, _, param = column.rpartition(".")
            by_function.setdefault(fn_name or None, {})[param] = value

    expression = input_variable
    for fn_name in sorted(by_function, key=lambda n: (n is None, n or "")):
        arguments = []
        if fn_name:
            arguments.append(f"fn={fn_name!r}")
        arguments.extend(
            f"{key}={_pin_literal(value)}"
            for key, value in by_function[fn_name].items()
        )
        expression = f"Variant({expression}, {', '.join(arguments)})"
    return expression


def _single_variant_expression(input_variable: str, spec, table=None) -> str:
    """The lone variant's pin, or the bare variable when nothing is selected.

    The row may name its own variable, in which case that is what the endpoint
    loads — ``input_variable`` is only the default.
    """
    sets = defined_sets(spec.variant_sets)
    if len(sets) != 1:
        return input_variable
    return row_expression(sets[0].variable or input_variable, sets[0], table)


@dataclass(frozen=True)
class EndpointInput:
    """One ``for_each`` input of a generated endpoint.

    ``expression`` is its source text in the generated call. The other fields
    say what the CANVAS can express of it, and are filled only when it can:

    * ``variable`` (+ ``column``): a plain variable load, optionally one
      column (``Var["col"]``) — an edge from that variable node;
    * ``template``: an output path (``PathOutput(template)``) — the node's
      ``pathOutputs`` statement.

    Anything else (a ``Variant(...)`` pin) has neither, and
    :func:`why_not_wireable` names it.
    """

    expression: str
    variable: str | None = None
    column: str | None = None
    template: str | None = None

    @property
    def wireable(self) -> bool:
        return self.variable is not None or self.template is not None


def _bare(expression: str) -> str | None:
    """The variable an expression loads when it is a bare variable name."""
    return expression if expression.isidentifier() else None


def endpoint_inputs(
    *,
    spec: PlotSpec,
    table: LongTable | None = None,
    input_variable: str,
    x_variable: str | None,
    path_template: str,
    output_name: str = "figure",
) -> "tuple[dict[str, EndpointInput], list[str]]":
    """``({param: EndpointInput}, as_table params)`` — THE owner of what the
    generated endpoint is fed. The ``for_each`` snippet (:func:`_foreach_call`)
    and the canvas wiring (the GUI's ``endpoint_node_service``) are both
    rendered from this one map, so they cannot disagree."""
    inputs: dict[str, EndpointInput] = {}
    variant_inputs = variant_params(spec)
    if variant_inputs:
        # One input per named variant, each loaded through its own pin. See
        # `codegen.variant_params` for why this cannot be a single `df`.
        # Zipped against `defined_sets`, not `spec.variant_sets`: unfilled rows
        # produce no input, so indexing the raw list would pair a parameter with
        # the wrong variant's selection.
        for generated, variant in zip(
            variant_inputs, defined_sets(spec.variant_sets), strict=True
        ):
            inputs[generated.param] = EndpointInput(
                row_expression(generated.variable, variant, table)
            )
        table_inputs = [generated.param for generated in variant_inputs]
    else:
        pinned = _single_variant_expression(input_variable, spec, table)
        inputs["df"] = EndpointInput(pinned, variable=_bare(pinned))
        table_inputs = ["df"]
    if x_variable:
        inputs["df_x"] = EndpointInput(x_variable, variable=_bare(x_variable))
        table_inputs.append("df_x")
    for group in spec.joined_factor_variables:
        # A grouping variable arrives as its own input and is merged onto the
        # data inside the function: `as_table` hands a function schema keys and
        # data columns only, so a subject-level Condition cannot ride along on
        # the measure's frame. A column of the MEASURE itself (`Gait.Side`)
        # does ride along — it is already in `df` — so it is not an input
        # (`FactorVariable.is_own_column`).
        # One column of a wide table arrives as a ColumnSelection, which
        # `as_table` honours by keeping the schema keys alongside that column
        # (`scifor.foreach._prepare_input`) — so the merge in the generated body
        # is the same either way.
        expression = (
            group.variable
            if group.column is None
            else f"{group.variable}[{group.column!r}]"
        )
        wire = {"variable": group.variable, "column": group.column}
        if group.selection:
            # The grouping's own variant pin, exported so the generated figure
            # is stratified by the same version of the sheet the preview used.
            # `scidb.Variant` takes a ColumnSelection (see its `var_type` arg),
            # so the two wrappers compose in either order and this nests
            # cleanly: Variant(Demographics["InterventionGroup"], ...).
            #
            # `variant_expression` reads `.selection`, which FactorVariable and
            # VariantSet both provide — one translation from frame columns to
            # `Variant(...)` keywords, not two that can disagree.
            expression = variant_expression(expression, group)
            wire = {}
        inputs[group_param(group)] = EndpointInput(expression, **wire)
        table_inputs.append(group_param(group))
    inputs["filename"] = EndpointInput(
        f'PathOutput("{path_template}", name="{output_name}")', template=path_template
    )
    return inputs, table_inputs


def why_not_wireable(inputs: "dict[str, EndpointInput]") -> str | None:
    """Why the canvas cannot place a node fed by *inputs*, or ``None``.

    v1 places plain variable loads (optionally one column) and output paths.
    A ``Variant(...)`` pin — a saved plot frozen to an older code version, two
    or more variant rows, a pinned grouping variable — has no edge form yet,
    so the node is not placed and the reason is shown instead.
    """
    blocked = [f"{param} = {inp.expression}" for param, inp in inputs.items() if not inp.wireable]
    if not blocked:
        return None
    return (
        "the canvas cannot express a pinned variant load yet ("
        + "; ".join(blocked)
        + "). The function was written; wire it by hand or paste the for_each snippet."
    )


def _foreach_call(
    *,
    function_name: str,
    inputs: "dict[str, EndpointInput]",
    table_inputs: list[str],
    iterate_keys: list[str],
) -> str:
    lines = [
        "for_each(",
        f"    {function_name},",
        "    inputs={",
        *(f'        "{param}": {inp.expression},' for param, inp in inputs.items()),
        "    },",
        # A plot_ function receives the long-format table (schema keys as
        # columns) — as_table defaults ON only for stat_, so say it explicitly.
        f"    as_table={table_inputs!r},",
    ]
    for key in iterate_keys:
        # [] means "every value present" — the same all-values resolution
        # scifor applies to an empty iteration list.
        lines.append(f"    {key}=[],")
    lines.append(")")
    return "\n".join(lines)


def required_declarations(code: EndpointCode) -> list[str]:
    """
    Variable types the generated call needs that may not exist yet.

    The GUI declares these through the normal entity-declaration path before
    writing the code, so a generated endpoint never references an undeclared
    type.
    """
    return [code.output_variable] if code.output_variable else []


# ---------------------------------------------------------------------------
# A user plot type's endpoint (.claude/plan-plot-types-first-class.md, stage 5)
# ---------------------------------------------------------------------------


class PlotTypeExportError(EndpointExportError):
    """A plot-type figure the pipeline cannot reproduce yet, with the reason."""


def generate_plot_type_endpoint(
    spec: PlotSpec,
    tables: "dict[str, LongTable]",
    *,
    import_from: str | None,
    first_slot: str = "y",
    function_name: str | None = None,
    path_template: str | None = None,
) -> EndpointCode:
    """The ``plot_`` endpoint for a figure a user plot type draws.

    Not literal plotting code, unlike a built-in kind's: the plot type IS
    code, so the endpoint embeds the spec and calls ``scistackplot.render``
    with the type (user decision 2026-12-02). The preview and the pipeline
    then draw with one renderer, so they cannot drift. ``tables`` maps each
    slot's VARIABLE to the table the preview drew it from: the endpoint
    rebuilds each slot's table from its ``for_each`` frame with the same
    factors and schema levels.

    ``import_from`` is the module the plot type is imported from (``None``:
    it cannot be imported, and the generated source says so). The import is
    at module level, so the endpoint's code hash follows the type's
    (``scicanonicalhash`` recurses through module globals): editing the type
    marks the endpoint stale.
    """
    from scistackplot import inspect_function  # noqa: F401  (signature owner, documented)
    from scistackplot.export.custom import type_label

    if spec.custom is None:
        raise PlotTypeExportError("This figure is not drawn by a plot type.")
    if len(defined_sets(spec.variant_sets)) > 1:
        raise PlotTypeExportError(
            "A plot type's figure with several variant rows cannot be added to the "
            "pipeline yet: keep one row, or save the figure from Plot Studio."
        )
    if spec.joined_factor_variables:
        raise PlotTypeExportError(
            "A plot type's figure grouped by another variable cannot be added to the "
            "pipeline yet: remove the grouping variable, or save the figure from Plot Studio."
        )
    type_name = spec.custom.function
    bare = type_name.rsplit(".", 1)[-1]
    first_variable = base_variable(spec.y_measure)
    # The endpoint's parameters are the plot type's own slot names
    # (`first_slot` is its first data parameter, `custom.inputs` the rest).
    slots = {first_slot: first_variable}
    for param, variable in spec.custom.inputs.items():
        slots[param] = variable
    missing = [v for v in slots.values() if v not in tables]
    if missing:
        raise PlotTypeExportError(f"No table was given for {missing}.")

    slug = re.sub(r"[^0-9A-Za-z_]", "_", f"{bare}_{first_variable}".lower())
    name = function_name or (slug if slug.startswith("plot_") else f"plot_{slug}")
    if name == bare:
        name = f"{name}_figure"
    iterate_keys = endpoint_iterate_keys(spec, tables[first_variable])
    output = ""
    template = path_template or default_path_template(name, iterate_keys)

    # The data selection is the for_each input's (a Variant pin), so the
    # embedded spec carries no variant rows of its own.
    embedded = replace(spec, variant_sets=[]).to_dict()
    lines: list[str] = []
    if import_from:
        lines.append(f"from {import_from} import {bare}")
    else:
        lines.append(
            f"# {bare} could not be imported by module name: import it here so "
            f"this function can call it."
        )
    lines += [
        "",
        "",
        f"def {name}({', '.join(slots)}, filename):",
        f'    """{first_variable} drawn by the plot type {type_label(type_name)} ({type_name}).',
        "",
        "    Generated by Plot Studio. The settings below are the figure's; the plot",
        f"    type's own code is {bare}, so editing it re-draws this figure.",
        '    """',
        "    from scistackplot import LongTable, PlotSpec, render",
        "",
        f"    spec = PlotSpec.from_dict({embedded!r})",
        "    tables = {",
    ]
    melts: list[str] = []
    for param, variable in slots.items():
        table = tables[variable]
        factors = [f for f in table.factor_names]
        field_names = [f.name for f in table.field_factors]
        for info in table.field_factors:
            # A several-column variable arrives as one column per field;
            # ScidbSource.get_table melts it for the preview, so this does too.
            levels = [str(level) for level in info.levels]
            melts += [
                f"    {param} = {param}.melt(",
                f"        id_vars=[c for c in {param}.columns if c not in {levels!r}],",
                f"        value_vars=[c for c in {levels!r} if c in {param}.columns],",
                f"        var_name={info.name!r},",
                f"        value_name={variable!r},",
                "    )",
            ]
        extra = f", field_factors={field_names!r}" if field_names else ""
        lines.append(
            f"        {variable!r}: LongTable.from_frame({param}, factors={factors!r}, "
            f"measures=[{variable!r}], name={variable!r}, "
            f"schema_levels={list(table.schema_levels)!r}{extra}),"
        )
    if melts:
        at = lines.index("    tables = {")
        lines[at:at] = melts
    lines += [
        "    }",
        f"    return render(tables, spec, plot_types=[{bare}])",
    ]
    if not spec.hooks:
        lines += ["", "", f"{name}.figure_hooks = False  # this figure turned the project's hooks off"]
    function_source = "\n".join(lines)

    inputs: dict[str, EndpointInput] = {}
    for param, variable in slots.items():
        expression = (
            _single_variant_expression(variable, spec, tables[variable])
            if param == first_slot else variable
        )
        inputs[param] = EndpointInput(expression, variable=_bare(expression))
    inputs["filename"] = EndpointInput(
        f'PathOutput("{template}", name="{output_name_for(name)}")', template=template
    )
    table_inputs = list(slots)
    foreach_source = _foreach_call(
        function_name=name,
        inputs=inputs,
        table_inputs=table_inputs,
        iterate_keys=iterate_keys,
    )
    Log.info(
        "[plot-kinds] generated endpoint %s for plot type %s: slots %s, iterate %s, hooks %s",
        name, type_name, slots, iterate_keys or "none", "on" if spec.hooks else "off",
        layer=LAYER,
    )
    return EndpointCode(
        function_name=name,
        function_source=function_source,
        foreach_source=foreach_source,
        iterate_keys=iterate_keys,
        path_template=template,
        output_variable=output,
        inputs=inputs,
        as_table=table_inputs,
    )
