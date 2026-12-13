"""Glue extra inputs on the canvas: the GUI's one owner of two rules.

A glue node may take more than one parameter (``scidb.GlueSpec.extra_inputs``,
docs/claude/free-code-glue-nodes.md §4b). On the canvas each parameter is an
``in__<arg>`` handle. This module answers the two questions every GUI path
(edge resolution, the run, the call id, the exported script, the MATLAB
command) must answer the same way:

* **Which handle is piped?** The glue's FIRST parameter
  (:func:`piped_param`). The edge on that handle carries the table, constant
  or path flowing to the consumer; every other handle is an extra input.
  scidb defaults to the same rule (``GlueSpec.piped_parameter``), but the GUI
  always passes ``pipe_param`` explicitly, so scidb never has to infer it for
  a GUI run.
* **What value does an extra's binding stand for?** :func:`extra_input` (the
  object handed to ``GlueSpec.extra_inputs``) and :func:`extra_call_site_value`
  (the raw value the call id hashes, ``__glue_extras``).

What may feed an extra (a single-valued Parameter) is scidb's rule, not this
module's: anything else is passed through as the object it is (a variable
class, a PathInput) so that scidb's ``GlueExtraInputError`` names it. One
refusal, one message.

Plan of record: ``.claude/plan-glue-extra-inputs.md`` (Stage 2).
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

#: ``extra_call_site_value``'s answer when a binding has no single value
#: (a multi-valued or undeclared Parameter, a variable, a PathInput). The run
#: refuses such an extra, so the call id it would have is moot.
NO_VALUE = object()


def glue_params(glue_name: str) -> list[str]:
    """The glue body's non-private parameters, in signature order, or ``[]``
    when the registry does not know the function. The same reader the glue
    node's handles come from (``graph_service.fn_params_from_registry``), so a
    handle and the rule below can never disagree about the order."""
    from scistack_gui.services.graph_service import fn_params_from_registry

    return list(fn_params_from_registry(glue_name))


def piped_param(glue_name: str) -> "str | None":
    """The parameter the flowing input binds to: the glue's first one.
    ``None`` when the signature is unknown."""
    params = glue_params(glue_name)
    return params[0] if params else None


def extra_input(binding: dict) -> Any:
    """The object ``GlueSpec.extra_inputs`` gets for one extra's binding.

    A Parameter binding becomes a ``scidb.Parameter`` holding the values a
    function argument fed by that Parameter would get (:func:`_parameter`):
    scidb unwraps a single value, and refuses a multi-valued one by name. Any
    other kind is resolved to the object it names (a variable class, a
    PathInput) so scidb's refusal can say what was wired. ``None`` when the
    Parameter has no value anywhere, or the referenced declaration no longer
    exists, which leaves the glue parameter unbound: scidb then refuses with
    ``GlueUnboundParameterError``, naming it.
    """
    from scistack_gui.domain.edge_resolver import (
        BINDING_PARAMETER,
        BINDING_PATHINPUT,
        BINDING_VARIABLE,
        path_input_names,
    )
    from scistack_gui.project import registry

    kind, ref = binding.get("kind"), binding.get("ref")
    if kind == BINDING_PARAMETER:
        return _parameter(ref)
    if kind == BINDING_VARIABLE:
        names = ref if isinstance(ref, list) else [ref]
        return registry.get_variable_class(names[0]) if names else None
    if kind == BINDING_PATHINPUT:
        names = path_input_names(ref)
        return registry.get_path_inputs_registry().get(names[0]) if names else None
    logger.warning("[glue-extras] binding kind %r cannot feed a glue extra", kind)
    return None


def _parameter(decl_name: str) -> Any:
    """The Parameter *decl_name* as a glue extra gets it, or ``None``.

    Its values are the ones a function argument gets
    (``execution_service.wired_parameter_values``: pending, else stated, else
    declared). When those are the declaration's own, the declared object is
    returned as it is. With no database open only the declaration is known.
    """
    from scidb.model.parameter import Parameter

    from scistack_gui.project import registry

    declared = registry.get_parameters_registry().get(decl_name)
    try:
        from scistack_gui.runtime.db import get_db

        db = get_db()
    except RuntimeError:
        return declared
    from scistack_gui.services.execution_service import wired_parameter_values

    values = wired_parameter_values(db, decl_name, f"glue extra '{decl_name}'")
    if not values or (declared is not None and list(declared.values) == values):
        return declared
    logger.info(
        "[glue-extras] Parameter '%s': value(s) %r from the canvas (pending or "
        "stated), %s",
        decl_name,
        values,
        "not its declaration's" if declared is not None else "it has no declaration",
    )
    param = Parameter(*values)
    param.name = decl_name
    return param


def extra_call_site_value(binding: dict) -> Any:
    """The raw value the call id hashes for one extra (``__glue_extras``),
    or :data:`NO_VALUE`.

    Matches scidb's forward side byte for byte: scidb records
    ``parameter.single_value`` of what :func:`extra_input` hands it.
    """
    from scidb.model.parameter import Parameter, single_value

    obj = extra_input(binding)
    if not isinstance(obj, Parameter):
        return NO_VALUE
    value = single_value(obj)
    return NO_VALUE if value is obj else value


def call_site_extras(glue_extras: "dict | None") -> dict:
    """``{param: {glue: {arg: value}}}`` for ``CallSite.glue_extras``, from a
    target's ``glue_extras`` (``{param: {glue: {arg: binding}}}``). Extras
    with no single value are left out (the run refuses them)."""
    out: dict = {}
    for param, by_glue in (glue_extras or {}).items():
        for glue_name, args in (by_glue or {}).items():
            for arg, binding in (args or {}).items():
                value = extra_call_site_value(binding)
                if value is NO_VALUE:
                    continue
                out.setdefault(param, {}).setdefault(glue_name, {})[arg] = value
    return out
