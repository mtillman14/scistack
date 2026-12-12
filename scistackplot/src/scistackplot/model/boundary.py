"""The layered-spec / compiled-spec boundary, as a decorator.

Kept apart from :mod:`.compiled`, and importing it only on first call,
because the pipeline modules that use the decorator (``reduce.compare``,
``reduce.diffbars`` …) are themselves imported by ``model.spec``: a
module-level import here would be a cycle.
"""

from __future__ import annotations

import functools

_compile = None
_stacked = None
_settle = None


def _is_table(value) -> bool:
    from .table import LongTable

    return isinstance(value, LongTable)


def takes_compiled(fn):
    """Decorate a pipeline function whose first argument is ``spec``: it
    receives the ``CompiledSpec`` whether its caller passed a layered
    ``PlotSpec`` (the GUI, a library user) or a compiled one (the pipeline
    itself, where this costs one ``isinstance``). The ONE place the boundary
    is crossed, so no reader sees the other shape.

    The same goes for a table argument (positional or ``table=``): a variable's own
    table (``source.get_table([v])``, a flat DataFrame's) is stacked for the
    spec's layers (``reduce.layers.ensure_layer_table``); a stacked table
    passes through untouched."""

    @functools.wraps(fn)
    def wrapper(spec, *args, **kwargs):
        global _compile, _stacked, _settle
        if _compile is None:
            from ..reduce.layers import ensure_layer_table
            from .compiled import compile_spec
            from .levels import settle

            _compile, _stacked, _settle = compile_spec, ensure_layer_table, settle
        compiled = _compile(spec)
        # The table, wherever it is passed (first after spec for most; later
        # for e.g. `data_export_options(spec, roles, table, shape)`).
        args = tuple(_stacked(compiled, a) if _is_table(a) else a for a in args)
        if "table" in kwargs and _is_table(kwargs["table"]):
            kwargs["table"] = _stacked(compiled, kwargs["table"])
        # Lines or a mean ± spread is the LEVEL's answer, and it needs the
        # table's keys (`levels.settle`, the one owner): settled here, where
        # spec and table first meet, so no reader sees the unsettled kind.
        table = kwargs.get("table") if _is_table(kwargs.get("table")) else next((a for a in args if _is_table(a)), None)
        if table is not None:
            compiled = _settle(compiled, table)
        return fn(compiled, *args, **kwargs)

    return wrapper
