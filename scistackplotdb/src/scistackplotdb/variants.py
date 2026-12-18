"""
Variant selection, in scidb's vocabulary.

Two jobs, both translations rather than policy:

* :func:`variant_slot` turns a ``scidb.Variant`` — the selector a scientist
  already writes in ``for_each`` — into the column-keyed
  ``scistackplot.Slot`` a layer can serialize. Writing the selector once
  and having it mean the same thing in a run and in a figure is the whole point;
  a second, plotting-only dialect for "the 3f9c2ab records" would be one more thing
  to keep in sync and one more thing to get wrong.
* :func:`variant_graph` answers what a variant picker needs to draw itself:
  which axes exist for a variable, and every version each function in its chain
  has ever run under.

The translation lives here because it needs *both* halves: scidb's namespacing
(``__code__``, ``bandpass.low_hz``) and the plotting layer's column names
(``Code:bandpass``). scistackplot must not import scidb — the CSV path depends
on that — and scidb has no business knowing what a figure calls a column.
"""

from __future__ import annotations

from typing import Any

from scistacklog import Log
from scistackplot import (
    CODE_FACTOR_PREFIX,
    RUN_FACTOR_PREFIX,
    LongTable,
    Slot,
    natural_sort_key,
)

from .load import LATEST_COLUMN

LAYER = "scistackplotdb"


def _check_column_vocabulary() -> None:
    """Fail loudly if the two layers stop spelling the variant columns alike.

    ``scistackplot`` names the columns and ``scidb`` canonicalizes them back
    into pins, and neither may import the other (the CSV path depends on
    scistackplot staying scidb-free). This module imports both, so it is the
    only place the two spellings can be compared — and a silent divergence
    here would not raise anywhere: it would make every pin a no-op and quietly
    plot every variant at once.
    """
    from scidb.model.variant import (
        CODE_COLUMN_PREFIX,
        LATEST_COLUMN_NAME,
        RUN_COLUMN_PREFIX,
    )

    mismatches = [
        f"{name}: scistackplot {ours!r} vs scidb {theirs!r}"
        for name, ours, theirs in (
            ("code prefix", CODE_FACTOR_PREFIX, CODE_COLUMN_PREFIX),
            ("run prefix", RUN_FACTOR_PREFIX, RUN_COLUMN_PREFIX),
            ("latest column", LATEST_COLUMN, LATEST_COLUMN_NAME),
        )
        if ours != theirs
    ]
    if mismatches:
        raise RuntimeError(
            "variant column vocabulary has diverged between scistackplot and "
            "scidb — every variant pin would silently stop matching: "
            + "; ".join(mismatches)
        )


_check_column_vocabulary()


def variant_slot(variant: Any, table: LongTable | None = None) -> Slot:
    """
    A layer's :class:`~scistackplot.model.spec.Slot` from a ``scidb.Variant``:
    its variable, and the ONE variant it names (one level per axis).

    ::

        table = source.variant_table("StepLength")
        spec = PlotSpec(layers=[
            Layer("baseline",   PlotKind.BAR, {"value": variant_slot(Variant(StepLength, code_version="3f9c2ab"), table)}),
            Layer("new filter", PlotKind.BAR, {"value": variant_slot(Variant(StepLength, fn="bandpass", low_hz=20), table)}),
        ])

    Comparing two variants is two layers (each slot draws exactly one).

    ``table`` is what resolves the *abbreviations* scidb allows — a bare
    ``code_version=`` (which function?) and a bare branch-param name (which
    producing function's ``low_hz``?). Both are resolved exactly as scidb
    resolves them at load time: by looking at what actually exists, and raising
    rather than guessing when more than one candidate matches. Omit ``table``
    only when every key is already unambiguous (``fn=``-qualified, or a dotted
    name), and this raises if one is not — a variant that quietly selected the
    wrong function's version would be undetectable in the figure.
    """
    branch_params = getattr(variant, "branch_params", None)
    if branch_params is None:
        raise TypeError(
            f"variant_slot expects a scidb.Variant (or anything carrying "
            f"branch_params); got {type(variant).__name__}. For a selection you "
            f"have already written as columns, build "
            f"scistackplot.Slot(variable, variant) directly."
        )
    selection = selection_for(branch_params, table)
    many = sorted(column for column, value in selection.items() if isinstance(value, (list, tuple, set)))
    if many:
        raise ValueError(
            f"A slot draws exactly one variant; {many} name several values. "
            f"Make one layer per value."
        )
    # `Variant.var_type`: the variable class (scidb.model.variant). A wrapper
    # (`ColumnSelection`, a nested Variant) names no plain class: the table's.
    var_type = getattr(variant, "var_type", None)
    variable = var_type.__name__ if isinstance(var_type, type) else (table.name if table is not None else None)
    if not variable:
        raise ValueError("variant_slot cannot tell which variable this Variant is of; pass its table.")
    return Slot(variable, variant={column: str(value) for column, value in selection.items()})


def selection_for(
    branch_params: dict[str, Any], table: LongTable | None = None
) -> dict[str, Any]:
    """``Variant.branch_params`` → a column-keyed selection.

    ``__code__``/``__code__.fn`` become ``Code:fn``; ``__run__``/``__run__.fn``
    become ``Run:fn``; branch params keep their namespaced name, which is
    already the column name.
    """
    from scidb.model.variant import VariantAxes

    # The three dimensions, parsed by their owner (docs/claude/variant-space.md
    # §2) rather than by re-reading the prefixes here — this was the fourth
    # copy of that parse.
    dims = VariantAxes.of(branch_params)
    axes = _axes_of(table)
    code_axes = [a for a in axes if a["kind"] == "code"]
    run_axes = [a for a in axes if a["kind"] == "run"]

    selection: dict[str, Any] = {}
    for key, value in dims.constants.items():
        selection[_param_column(key, axes)] = value
    for fn_name, value in dims.code.items():
        column = (
            _bare_code_column(code_axes)
            if fn_name is None
            else f"{CODE_FACTOR_PREFIX}{fn_name}"
        )
        selection[column] = value
    for fn_name, value in dims.run.items():
        column = (
            _bare_run_column(run_axes)
            if fn_name is None
            else f"{RUN_FACTOR_PREFIX}{fn_name}"
        )
        selection[column] = value
    return selection


def branch_params_for(selection: dict[str, Any]) -> dict[str, Any]:
    """The inverse of :func:`selection_for`: a column-keyed selection →
    ``Variant.branch_params``.

    Needed because the schema location picker asks **scidb** a question about a
    variant the plotting layer is holding: "which locations have this one?"
    ``scidb.provenance.locations.location_states`` takes a ``branch_params_filter``, the
    same dict ``Variant`` builds and ``find_record_id`` matches on, so the
    picker's dots and a ``Variant(...).load()`` cannot disagree about which
    records a selection names.

    Three mappings, and the third is the one worth reading twice:

    * ``Code:<fn>`` → ``__code__.<fn>``, and ``Run:<fn>`` → ``__run__.<fn>``
      (a run-options pin, matched by ``database._filter_records_by_run_options``);
    * anything else is already ``fn.param``, scidb's own namespacing, and
      passes through — including a **list** value, which scidb already reads as
      membership (``database.py``'s list-valued branch params), so the picker's
      multi-checkbox needs no new scidb work;
    * the :data:`~scistackplotdb.load.LATEST_COLUMN` flag → ``__code__ =
      "latest"``. Both spell the same **per-location** rule (each schema
      location contributes its own newest record, rather than the global highest
      ordinal), which is exactly the meaning this picker needs: a location never
      re-run under the newest code must show up as the record it actually has,
      not as red.

    ``CodeIsLatest: False`` has no scidb spelling — "not the latest" is not a
    pin — so it is dropped with a warning rather than silently inverted.

    The mapping itself is **scidb's** (:func:`scidb.model.variant.normalize_selection`)
    rather than this module's, because three consumers now hand scidb a
    column-keyed selection — this picker, the GUI's provenance RPC and
    ``scidb trace --variant`` — and a second copy of the rule is how the two
    dialects start to disagree about what a pin means. What stays here is the
    *check* that the two layers still spell the columns the same way: this
    module is the only place that can see both sides.
    """
    from scidb.model.variant import normalize_selection

    return normalize_selection(selection)


def _axes_of(table: LongTable | None) -> list[dict]:
    if table is None:
        return []
    return [f.origin for f in table.variant_factors if f.origin]


def _bare_code_column(code_axes: list[dict]) -> str:
    """The column a bare ``code_version=`` means, or a message naming the choice.

    Same rule as ``scidb.store.database._filter_records_by_code_version``: exactly one
    versioned function is unambiguous, several are not.
    """
    if len(code_axes) == 1:
        return code_axes[0]["column"]
    if not code_axes:
        raise ValueError(
            "code_version= needs a table to resolve against (pass one), and "
            "that table must hold at least one versioned function. If you know "
            'the function, name it: Variant(X, fn="bandpass", code_version="3f9c2ab").'
        )
    names = sorted(a["function"] for a in code_axes)
    raise ValueError(
        f"code_version= is ambiguous: {len(names)} functions in this table hold "
        f"more than one version ({names}). Name one with "
        f'fn="{names[0]}", or add a variant per function.'
    )


def _bare_run_column(run_axes: list[dict]) -> str:
    """The column a bare ``run_options=`` means — same rule as the code pin."""
    if len(run_axes) == 1:
        return run_axes[0]["column"]
    if not run_axes:
        raise ValueError(
            "run_options= needs a table to resolve against (pass one), and that "
            "table must hold at least one function that ran under more than one "
            "run-option set. If you know the function, name it: "
            'Variant(X, fn="loader", run_options="distribute=true").'
        )
    names = sorted(a["function"] for a in run_axes)
    raise ValueError(
        f"run_options= is ambiguous: {len(names)} functions in this table ran "
        f"under more than one option set ({names}). Name one with "
        f'fn="{names[0]}", or add a variant per function.'
    )


def _param_column(key: str, axes: list[dict]) -> str:
    """Resolve a branch-param key to its column, suffix-matching a bare name."""
    columns = [a["column"] for a in axes if a["kind"] == "param"]
    if not columns or key in columns:
        # Already namespaced (or nothing to check it against — the caller passed
        # no table, having promised the key is exact).
        return key
    hits = [c for c in columns if c.rsplit(".", 1)[-1] == key]
    if len(hits) == 1:
        return hits[0]
    if not hits:
        raise ValueError(
            f"No variant axis matches branch param {key!r}. This table's axes "
            f"are {sorted(columns)}."
        )
    raise ValueError(
        f"Branch param {key!r} is ambiguous — {len(hits)} producing functions "
        f"use it ({sorted(hits)}). Disambiguate with fn=, e.g. "
        f'Variant(X, fn="{hits[0].rsplit(".", 1)[0]}", {key}=…).'
    )


def code_levels_oldest_first(axis: dict, values) -> list[str] | None:
    """A code axis's levels **oldest version first**, or None when ``axis``
    is not a code axis that knows its order.

    THE order of a code column's levels, for the panel, the variant graph and
    every "first/last level" default. The labels are code hashes (scidb
    ``code_version_labels``), so sorting them says nothing; the order is the
    axis's own ``"order"``, which ``attach_variants`` takes from scidb. Levels
    that are no version (``(n/a)``) lead, so the last level is the newest
    version.
    """
    order = axis.get("order")
    if not order:
        return None
    from scistackplot.reduce.variants import version_rank

    unique = list(dict.fromkeys(str(v) for v in values))
    return sorted(unique, key=lambda level: version_rank(level, order))


def variant_graph(db, variable_frame, functions: list[str] | None = None) -> dict:
    """
    Everything a variant picker needs for one variable.

    Returns ``{"axes": [...], "versions": {fn: [...]}, "latest_column": ...}``:

    ``axes``
        One entry per variant column — ``kind``/``function``/``param`` from
        :func:`~scistackplotdb.load.attach_variants`, plus the levels present.
    ``versions``
        Every recorded version of every function in this variable's upstream
        chain, **including functions that have only ever had one**. Single
        version functions are not an *axis* (they distinguish no two records),
        but they are still a legitimate thing to pick a version of, and a
        dropdown that omitted them would be empty for the common case.
        ``functions`` adds further names to look up — the GUI passes every
        function node on the canvas, so nodes outside this variable's chain can
        still say what they have run.
    """
    from scidb.provenance.query import code_versions_batch, function_versions

    frame = variable_frame.frame
    record_ids = frame["record_id"].tolist() if "record_id" in frame.columns else []
    chain: set[str] = set()
    if record_ids:
        for by_fn in code_versions_batch(db._duck, record_ids).values():
            chain.update(by_fn)

    wanted = sorted(chain | set(functions or ()))
    versions = function_versions(db._duck, wanted) if wanted else {}

    axes = []
    for axis in variable_frame.variant_axes:
        column = axis["column"]
        present = (
            [str(v) for v in frame[column].dropna().unique()]
            if column in frame.columns
            else []
        )
        levels = code_levels_oldest_first(axis, present)
        if levels is None:
            levels = sorted(set(present), key=natural_sort_key)
        axes.append({**axis, "levels": levels})

    Log.info(
        "variant_graph(%s): %d axis/axes, versions for %d function(s) "
        "(%d in this variable's chain)",
        variable_frame.name,
        len(axes),
        len(versions),
        len(chain),
        layer=LAYER,
    )
    # Each axis in the vocabulary the PICKER has to match on. `param` here is the
    # producing function's ARGUMENT name (scidb's `fn.param` namespacing) — not
    # the name of the Parameter entity feeding it, which is what the canvas node
    # is labelled with. The two coincide only until someone renames a Parameter
    # or wires the port from a glue node, and when they stop coinciding the axis
    # silently drops out of the graph. Logged so the popup's binding can be
    # checked against what it was actually given.
    for axis in axes:
        Log.info(
            "  axis %s: kind=%s function=%s param=%s, %d level(s) %s",
            axis["column"],
            axis["kind"],
            axis["function"],
            axis["param"],
            len(axis["levels"]),
            axis["levels"][:10],
            layer=LAYER,
        )
    return {
        "variable": variable_frame.name,
        "axes": axes,
        "versions": versions,
        "chain_functions": sorted(chain),
        "latest_column": variable_frame.latest_column or LATEST_COLUMN,
    }
