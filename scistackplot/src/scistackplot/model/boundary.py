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
        global _compile, _stacked
        if _compile is None:
            from ..reduce.layers import ensure_layer_table
            from .compiled import compile_spec

            _compile, _stacked = compile_spec, ensure_layer_table
        compiled = _compile(spec)
        # The table, wherever it is passed (first after spec for most; later
        # for e.g. `data_export_options(spec, roles, table, shape)`).
        args = tuple(_stacked(compiled, a) if _is_table(a) else a for a in args)
        if "table" in kwargs and _is_table(kwargs["table"]):
            kwargs["table"] = _stacked(compiled, kwargs["table"])
        return fn(compiled, *args, **kwargs)

    return wrapper
