"""
The GUI's output-path inputs: parameters that receive ``PathOutput(template)``.

In code, ``inputs={"df": StepLength, "filename": PathOutput("figures/{subject}.png")}``
hands ``filename`` a finished path per combo. On the canvas the same thing
is stated on a function node's Inputs section (an output-path text field on
the argument), or written there by Plot/Stat Studio's "Add to pipeline". The
statement is the ``pathoutput`` intent aspect
(``scidb.provenance.intent.ASPECT_PATHOUTPUT``, blob key ``pathOutputs``) and
rides on the run target as a ``pathoutput`` BINDING from here on
(``edge_resolver.BINDING_PATHOUTPUT``, ref = the template).

**The shape is not defined here.** ``scidb.provenance.intent.normalize_pathoutput_inputs``
owns it; this module is the binding-shaped adapter.

**Where the files go** is not decided here either: a relative template goes
under the project's ``[outputs] folder`` (``scifor.project.outputs``) when
scifor resolves it, and stays relative to the project root otherwise.

**The template is not identity; the NAME is** (2026-12-03, plan
``.claude/plan-plot-canvas-display-text.md``): editing a template never moves
a node id, while renaming the output makes a new figure. The name rides on the
binding (``name``) and is stated beside the template (``pathOutputNames``).

No I/O — plain dicts, so every rule is pinned by unit tests without a DB.
"""

from __future__ import annotations

import logging

from scidb.provenance.intent import normalize_pathoutput_inputs as normalize

logger = logging.getLogger(__name__)

__all__ = ["apply_to_target", "figure_output", "normalize"]


def figure_output(function_name: str, fn, arguments, filled, templates=None, names=None, formats=None) -> "dict | None":
    """Where a ``plot_`` node's figure goes: ``{"param", "template", "name",
    "formats", "stated"}``, or None when nothing may be passed yet.

    THE reading of the node's Output setting, for a run, the panel and the
    MATLAB command. The rules are scidb's (``figure_identity.with_figure_path``):

    * nothing stated: scidb's default template, under ``FIGURE_PATH_PARAM``.
      None while a required argument is unfilled, so a run refuses and names it;
    * stated for an argument the function has: that argument;
    * stated otherwise (the Output section writes it under
      ``FIGURE_PATH_PARAM``): the function's one unfilled argument when there
      is exactly one, such as ``filename``, else only used to save.

    *fn* is the Python function, or None for a MATLAB one, whose *arguments*
    (names) are all that is known. *filled* are the arguments something feeds.
    """
    from scidb import DEFAULT_FIGURE_TEMPLATE, FIGURE_PATH_PARAM, default_output_name, unfilled_arguments

    stated = normalize(templates)
    default_name = default_output_name(function_name)
    open_arguments = (
        unfilled_arguments(fn, filled) if fn is not None
        else [a for a in arguments if a not in set(filled)]
    )
    if not stated:
        if fn is not None and open_arguments:
            return None
        return {"param": FIGURE_PATH_PARAM, "template": DEFAULT_FIGURE_TEMPLATE,
                "name": default_name, "formats": [], "stated": False}
    key = next((p for p in stated if p in set(arguments)), next(iter(stated)))
    param = key
    if key not in set(arguments) and key == FIGURE_PATH_PARAM and len(open_arguments) == 1:
        param = open_arguments[0]
    return {"param": param, "template": stated[key],
            "name": (names or {}).get(key) or default_name,
            "formats": list((formats or {}).get(key) or []), "stated": True}


def apply_to_target(target: dict, templates, context: str = "", names=None, formats=None) -> dict:
    """A COPY of *target* whose stated parameters are bound to their output path.

    Copies rather than mutates (targets share a base dict; see
    ``colname_inputs.apply_to_target``).

    * An output path **replaces** a PathInput, Parameter, ColName or recorded
      constant binding of the same parameter, with a WARN naming it.
    * A variable-bound parameter is **not** replaced: the variable wins and
      the stale statement is dropped with a WARN, so a data input is never
      silently discarded.

    *names* (``{param: PathOutput name}``) name each output; a parameter with
    none is named by the function at run time. *formats* (``{param: [file
    type]}``) likewise; none: the template's own extension.
    """
    from scistack_gui.domain.edge_resolver import BINDING_VARIABLE, pathoutput_binding

    stated = normalize(templates)
    out = dict(target)
    if not stated:
        return out
    bindings = {p: dict(b) for p, b in (target.get("bindings") or {}).items()}
    constants = dict(target.get("constants") or {})
    prefix = f"[pathoutput] {context}: " if context else "[pathoutput] "

    for param, template in stated.items():
        previous = bindings.get(param)
        if previous is not None and previous.get("kind") == BINDING_VARIABLE:
            logger.warning(
                "%san output path is stated for %r, which is fed by variable %s — "
                "the variable wins and the output path is ignored. Clear it on "
                "the node's Inputs section.",
                prefix,
                param,
                previous.get("ref"),
            )
            continue
        if previous is not None:
            logger.warning(
                "%s%r: output path %r replaces its %s binding %r",
                prefix,
                param,
                template,
                previous.get("kind"),
                previous.get("ref"),
            )
        if param in constants:
            logger.warning(
                "%s%r: output path %r replaces its recorded constant %r",
                prefix,
                param,
                template,
                constants[param],
            )
            del constants[param]
        bindings[param] = pathoutput_binding(
            template, (names or {}).get(param), (formats or {}).get(param)
        )

    out["bindings"] = bindings
    out["constants"] = constants
    return out
