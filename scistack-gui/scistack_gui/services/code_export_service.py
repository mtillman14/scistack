"""
Translate a GUI pipeline into a standalone script (to-do #6,
plan-pipeline-to-code-export.md).

Never exports data/records — the generated script RECOMPUTES them by
running the same wiring against the same database. Language is detected
per the closure's function nodes: all-Python -> .py, all-MATLAB -> native
.m, mixed -> unsupported (explicit error; see plan doc for why this is a
generator-scope limitation, not an execution-level one).

Python generation reuses execution_service.build_backend_pipeline's
compiled scidb.Pipeline directly (Pipeline._composed_steps/_topo_order —
the same methods Pipeline.plan() itself calls internally). MATLAB
generation cannot do that (registry.get_function, which
build_backend_pipeline needs for a live callable, only ever resolves
Python functions) — but the underlying target/input RESOLUTION
(derive_target_for_node, filter_hidden_targets,
build_run_inputs) turns out to already be language-agnostic (see plan
doc), so the MATLAB path reuses all of that and only adds its own driving
loop, its own type-level topological sort, and a MATLAB-syntax
serializer for the same resolved values.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

from scidb.run.foreach_config import RunOptions
from scidb.provenance.graph import constants_identity_key
from scifor.distribute import distribute_option

from scistack_gui.domain.tabs import asked_from_its_tab

logger = logging.getLogger(__name__)

EXPORT_DIRNAME = "exports"


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


@asked_from_its_tab
def export_pipeline_to_code(db, pipeline_id: str) -> dict:
    """Detect language across the closure and generate a standalone
    script. Raises ValueError for a mixed-language closure (unsupported —
    see module docstring)."""
    from scistack_gui.project.registry import resolve_function
    from scistack_gui.services.pipeline_service import get_pipeline_graph
    from scistack_gui.services.portability_service import _closure_pipeline_ids

    pipeline_ids = _closure_pipeline_ids(db, pipeline_id)

    fn_labels: set[str] = set()
    fn_nodes: list[tuple[str, str]] = []
    for pid in pipeline_ids:
        graph = get_pipeline_graph(db, pid)
        for node in graph["nodes"]:
            if node["type"] == "functionNode":
                fn_labels.add(node["data"]["label"])
                fn_nodes.append((node["id"], node["data"]["label"]))

    # Every exported step gets a step name (Q6) if it has none, so the script
    # and the canvas agree on which node each for_each is from then on.
    from scistack_gui.project.step_names import ensure_step_names

    ensure_step_names(db, fn_nodes)

    # One owner of each name's language (registry.resolve_function, C4). A
    # name in neither registry is neither language: it is reported, never
    # counted as Python (as it was until 2026-12-07).
    resolved = {f: resolve_function(f) for f in fn_labels}
    matlab_fns = {f for f, r in resolved.items() if r.language == "matlab"}
    python_fns = {f for f, r in resolved.items() if r.language == "python"}
    missing = {f: r.reason for f, r in resolved.items() if r.language is None}
    if missing:
        logger.warning(
            "[code_export] export_pipeline_to_code(%s): function(s) in neither "
            "registry: %s",
            pipeline_id,
            missing,
        )

    if python_fns and matlab_fns:
        raise ValueError(
            "mixed-language pipelines aren't supported by code export yet "
            f"— Python function(s): {sorted(python_fns)}; "
            f"MATLAB function(s): {sorted(matlab_fns)}"
        )

    language = "matlab" if matlab_fns else "python"
    if language == "python":
        script, warnings = _generate_python_script(db, pipeline_id, pipeline_ids)
        ext = "py"
    else:
        script, warnings = _generate_matlab_script(db, pipeline_id, pipeline_ids)
        ext = "m"
    warnings = [
        *warnings,
        *(f"'{f}' skipped: {missing[f]}" for f in sorted(missing)),
    ]

    import re
    from pathlib import Path

    from scistack_gui.stores import pipeline_store as ps

    names_by_id = {p["pipeline_id"]: p["name"] for p in ps.list_pipelines(db)}
    root_name = names_by_id.get(pipeline_id, pipeline_id)
    safe_name = re.sub(r"[^\w.-]+", "_", root_name).strip("_") or "pipeline"
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    out_dir = Path(str(db.dataset_db_path)).resolve().parent / EXPORT_DIRNAME
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{safe_name}_{timestamp}.{ext}"
    out_path.write_text(script)

    logger.info(
        "[code_export] export_pipeline_to_code(%s): language=%s, %d warning(s) -> %s",
        pipeline_id, language, len(warnings), out_path,
    )
    return {
        "path": str(out_path),
        "language": language,
        "script": script,
        "warnings": warnings,
    }


# ---------------------------------------------------------------------------
# Shared: disconnected-wiring skip comments
# ---------------------------------------------------------------------------


def _skip_comments(db, pipeline_id: str, comment_prefix: str) -> tuple[list[str], list[str]]:
    """[comment_lines], [warning strings] for wirings that won't run
    because a required input is disconnected — reuses
    execution_service.disconnected_report_entries verbatim (language-
    agnostic: driven by hidden edges, not function language), per the
    warn-comment recommendation in gui-export-to-plain-python.md."""
    from scistack_gui.services.execution_service import disconnected_report_entries

    lines: list[str] = []
    warnings: list[str] = []
    for skipped in disconnected_report_entries(db, pipeline_id):
        reason = skipped.get("skip_reason", "disconnected wiring")
        lines.append(f"{comment_prefix} SKIPPED: '{skipped['step']}' — {reason}")
        warnings.append(f"{skipped['step']}: {reason}")
    return lines, warnings


# ---------------------------------------------------------------------------
# Python generator
# ---------------------------------------------------------------------------


def _each_of_cls():
    """``scifor.EachOf`` itself. Imported lazily for the same reason
    :func:`_column_selection_parts` is: this module is imported at server
    start, before a project's registry exists."""
    from scifor import EachOf

    return EachOf


def _column_selection_parts(value):
    """``(inner, column spec, iterate)`` for a ``scifor.ColumnSelection``, or
    ``None`` for anything else.

    Matched against the SCIFOR base class, not scidb's subclass: a bare
    ``scifor.ColumnSelection`` is a legal for_each input too, and every other
    isinstance check in this stack is written the same way (see
    docs/claude/column-selection.md).
    """
    try:
        from scifor import ColumnSelection
    except ImportError:  # pragma: no cover - scifor is a hard dependency
        return None
    if not isinstance(value, ColumnSelection):
        return None
    # column_spec: the flat list, or the column groups as written.
    return value.data, value.column_spec, bool(value.iterate)


def _is_deferred_colname(value) -> bool:
    """Is *value* a deferred ``ColName()`` (the current for_columns column)?

    ``build_run_inputs`` renders a ``colname`` binding as exactly this. It has
    no ``__repr__``, so without a branch the export would print an object
    address. A STATIC ``ColName(df)`` never comes out of the GUI.
    """
    try:
        from scifor import ColName
    except ImportError:  # pragma: no cover - scifor is a hard dependency
        return False
    return isinstance(value, ColName) and value.is_deferred


def _pooled_inner(value):
    """The spec a ``scidb.AcrossVariants`` wraps, or ``None`` for anything
    else — both renderers spell the wrapper around the inner literal."""
    try:
        from scidb import AcrossVariants
    except ImportError:  # pragma: no cover - scidb is a hard dependency
        return None
    return value.var_type if isinstance(value, AcrossVariants) else None


def _pin_parts(value) -> "tuple[str, object, dict] | None":
    """``(kind, inner, values)`` for a ``Fixed`` or ``Variant`` pin, else None."""
    from scifor import Fixed

    from scidb import Variant

    if isinstance(value, Fixed):
        return "Fixed", value.data, dict(value.fixed_metadata)
    if isinstance(value, Variant):
        return "Variant", value.var_type, dict(value.branch_params)
    return None


def _py_kwargs(values: dict) -> str:
    """``session='BL'``; a key that is not an identifier (a namespaced
    branch_param, ``bandpass.low_hz``) goes in ``**{...}``."""
    plain = {k: v for k, v in sorted(values.items()) if str(k).isidentifier()}
    dotted = {k: v for k, v in sorted(values.items()) if not str(k).isidentifier()}
    parts = [f"{k}={v!r}" for k, v in plain.items()]
    if dotted:
        parts.append(f"**{dotted!r}")
    return ", ".join(parts)


def _is_keep(value) -> bool:
    from scidb import Keep

    return isinstance(value, Keep)


def _is_merge(value) -> bool:
    from scifor import Merge

    return isinstance(value, Merge)


def _py_literal(value) -> str:
    """A bare class (BaseVariable subclass) -> its name; everything else
    -> repr(). EachOf/PathInput's own __repr__ already produce valid,
    readable Python constructor syntax (recursively, via this same rule),
    so no per-type branching is needed here — see plan doc.

    ``ColumnSelection`` is the exception that does need a branch: its
    ``__repr__`` is the default ``<...ColumnSelection object at 0x...>``, so
    without this the exported script renders an object address where a
    subscript belongs — a file that looks fine until it is run.
    """
    if _is_deferred_colname(value):
        return "ColName()"
    pooled = _pooled_inner(value)
    if pooled is not None:
        return f"AcrossVariants({_py_literal(pooled)})"
    if _is_keep(value):
        return f"Keep({_py_literal(value.var_type)}, {_py_kwargs(value.keys)})"
    pin = _pin_parts(value)
    if pin is not None:
        kind, inner, values = pin
        kw = _py_kwargs(values)
        return f"{kind}({_py_literal(inner)}{', ' + kw if kw else ''})"
    excl = list(getattr(value, "excl_columns", None) or [])
    if excl and _column_selection_parts(value) is not None:
        inner, columns, iterate = _column_selection_parts(value)
        return (
            f"ColumnSelection({_py_literal(inner)}, {list(columns) or None!r}, "
            f"iterate={iterate!r}, excl_columns={excl!r})"
        )
    parts = _column_selection_parts(value)
    if parts is not None:
        inner, columns, iterate = parts
        base = _py_literal(inner)
        if iterate:
            if columns:
                return f"{base}.for_columns({columns!r})"
            return f"{base}.for_columns()"
        if len(columns) == 1:
            return f"{base}[{columns[0]!r}]"
        return f"{base}[{columns!r}]"
    if _is_merge(value):
        items = ", ".join(_py_literal(t) for t in value.tables)
        how = "" if value.how == "exact" else f", how={value.how!r}"
        return f"Merge({items}, name={value.name!r}{how})"
    if isinstance(value, type):
        return value.__name__
    if type(value) is _each_of_cls():
        # A BARE EachOf only -- deliberately `type(...) is`, not isinstance.
        # `scidb.Parameter` IS an EachOf, and its own __repr__ spells
        # `Parameter(10, 20, description='')`, which is both the right
        # constructor and what the generated header imports. Catching
        # subclasses here rendered every exported Parameter as `EachOf(...)`,
        # losing the description and the type.
        #
        # The bare case needs the branch because EachOf.__repr__ renders each
        # alternative via ``__name__`` -- a DISPLAY name: ColumnSelection's
        # spells a multi-column iterate selection ``Trials["a", "b",
        # iterate]``, which is not Python. `build_run_inputs` produces exactly
        # this shape for a multi-type binding with a column selection.
        items = ", ".join(_py_literal(a) for a in value.alternatives)
        return f"EachOf({items})"
    return repr(value)


def _py_dict_literal(d: dict) -> str:
    if not d:
        return "{}"
    parts = [f"{k!r}: {_py_literal(v)}" for k, v in d.items()]
    return "{" + ", ".join(parts) + "}"


def _glue_comments(glue: "dict | None", comment_prefix: str) -> list[str]:
    """One comment line per glued parameter, above the step it belongs to.

    Glue appears **inline with the consuming step, never as a step of its
    own** — it has no saved output and is not a node in the compiled
    pipeline. The comment makes that visible in the exported script: the
    reader sees which reshaping happens on the way into this call, without
    a phantom ``for_each`` that produces nothing.
    """
    if not glue:
        return []
    out = []
    for param in sorted(glue):
        names = ", ".join(getattr(s, "name", str(s)) for s in glue[param])
        out.append(
            f"{comment_prefix} '{param}' is reshaped in memory by {names} "
            f"(glue: not saved, fused into this call)"
        )
    return out


def _py_glue_literal(glue: "dict | None") -> str:
    """``{'emg': [glue_drop_baseline]}`` — bare function names.

    The glue functions come into scope through the header's
    ``from <module> import *``, exactly as the pipeline functions do: a glue
    node is an ordinary named function in an ordinary file.

    Note what is NOT emitted: a bare ``df = glue_x(df)`` statement before the
    call. There is no ``df`` in scope at that point — the table only exists
    inside ``for_each``'s load step — so such a script would neither run nor
    reproduce the records it was exported from, which is the contract the
    export exists to keep. ``glue=`` is the faithful spelling of the same
    fusion.
    """
    if not glue:
        return ""
    parts = [
        f"{param!r}: [" + ", ".join(_py_glue_element(s) for s in chain) + "]"
        for param, chain in sorted(glue.items())
    ]
    return "{" + ", ".join(parts) + "}"


def _py_glue_element(spec) -> str:
    """One chain element: the bare function name, or, for a glue with extra
    inputs (constants), ``GlueSpec(name=..., fn=..., pipe_param=...,
    extra_inputs={...})`` so the exported call computes the same identity
    (the extras are part of the glue's hash and of the call site)."""
    name = getattr(spec, "name", str(spec))
    extras = dict(getattr(spec, "extra_inputs", None) or {})
    if not extras:
        return name
    pipe = getattr(spec, "pipe_param", None)
    pipe_src = f", pipe_param={pipe!r}" if pipe else ""
    return (
        f"GlueSpec(name={name!r}, fn={name}{pipe_src}, "
        f"extra_inputs={_py_dict_literal(extras)})"
    )


def _py_header(db) -> str:
    from scistack_gui.project import registry

    lines = [
        '"""',
        "Standalone export of a SciStack GUI pipeline.",
        "Generated by scistack-gui's pipeline-to-code export (to-do #6).",
        "Data/records are NOT included — running this script recomputes",
        "them against the same database (adjust the import/db path below",
        "if this file has been moved).",
        '"""',
        "",
        "from scidb import (",
        "    AcrossVariants,",
        "    Keep,",
        "    ColName,",
        "    ColumnSelection,",
        "    EachOf,",
        "    Fixed,",
        "    GlueSpec,",
        "    Merge,",
        "    Parameter,",
        "    PathInput,",
        "    Variant,",
        "    configure_database,",
        "    for_each,",
        ")",
        "",
    ]

    module_paths = []
    if registry._config is not None and registry._config.modules:
        module_paths = list(registry._config.modules)
    elif registry._module_path is not None:
        module_paths = [registry._module_path]

    if module_paths:
        lines.append("import sys")
        for p in module_paths:
            lines.append(f"sys.path.insert(0, {str(p.parent)!r})")
        for p in module_paths:
            lines.append(f"from {p.stem} import *  # noqa: F401,F403")
    else:
        lines.append("# TODO: import your own module (functions/variables) here")
    lines.append("")

    db_path = str(db.dataset_db_path)
    schema_keys = list(db.dataset_schema_keys)
    lines.append(f"configure_database({db_path!r}, {schema_keys!r})")
    return "\n".join(lines)


def _generate_python_script(db, pipeline_id: str, pipeline_ids: list) -> tuple[str, list[str]]:
    from scistack_gui.services.execution_service import (
        _discard_compiled,
        build_backend_pipeline,
        refuse_unrunnable_steps,
    )

    refuse_unrunnable_steps(db, pipeline_id)
    built: dict = {}
    try:
        pipe = build_backend_pipeline(db, pipeline_id, built)
        pairs = pipe._composed_steps()
        order = pipe._topo_order(pairs)
        steps = [pairs[i][1] for i in order]  # StepSpec, topological order
    finally:
        _discard_compiled(built)

    from scidb.model.filters import where_source
    from scifor.project.names import function_name, library_of

    lines = [_py_header(db), ""]
    # A library's function is called through its package (`preprocessing.
    # filter_emg`): the script then records the same qualified name a GUI run
    # records (scifor.project.names), and needs that package imported.
    libraries = sorted({lib for spec in steps if (lib := library_of(spec.fn))})
    if libraries:
        lines += [f"import {lib}" for lib in libraries] + [""]
    # The tab's key scope (`task = ROM`): the script's steps run inside it,
    # as the GUI's run does (scidb.within_key_scope).
    from scistack_gui.services import key_scope_service
    from scistack_gui.services.canvas_facts_service import CanvasFacts

    tab_scope = key_scope_service.pipeline_values(db, pipeline_id)
    header_len = len(lines)
    for spec in steps:
        fn_name = function_name(spec.fn)
        outputs = [o for o in spec.outputs if isinstance(o, type)]
        output_names = [o.__name__ for o in outputs]
        inputs_src = _py_dict_literal(spec.inputs)
        outputs_src = "[" + ", ".join(output_names) + "]"
        iterables_src = _py_dict_literal(spec.metadata_iterables)
        glue_src = _py_glue_literal(spec.options.get("glue"))
        lines.append(f"# {fn_name} -> {', '.join(output_names)}")
        for comment in _glue_comments(spec.options.get("glue"), "#"):
            lines.append(comment)
        call = f"for_each({fn_name}, {inputs_src}, {outputs_src}"
        if glue_src:
            call += f", glue={glue_src}"
        # Run options are identity-bearing: a script that omits them re-runs
        # the pipeline as a DIFFERENT call, writing a second record at every
        # location. `build_backend_pipeline` puts the step's own on the
        # StepSpec, so they are read here rather than re-derived.
        distribute = distribute_option(spec.options.get("distribute"))
        if distribute:
            # True, or the named target (`distribute="trial"`).
            call += f", distribute={distribute!r}"
        if spec.options.get("as_table"):
            call += f", as_table={spec.options['as_table']!r}"
        # The node's filters, written as the list they mean (scidb owns the
        # spelling). Their variable classes come from the header's imports.
        if spec.options.get("where") is not None:
            call += f", where={where_source(spec.options['where'])}"
        # Not identity, but an exported script must stop where the GUI run
        # would (the preview and the export behave alike).
        if spec.options.get("on_error", "continue") != "continue":
            call += f", on_error={spec.options['on_error']!r}"
        # The node's step name (Q6): a run of this script is attributed to
        # that node even if the script is later edited to wire it differently.
        if spec.options.get("step"):
            call += f", step={spec.options['step']!r}"
        if spec.metadata_iterables:
            call += f", **{iterables_src}"
        call += ")"
        lines.append(call)
        lines.append("")

    if tab_scope and len(lines) > header_len:
        body = [("    " + line if line else line) for line in lines[header_len:]]
        lines[header_len:] = [
            "import scidb",
            "",
            f"with scidb.within_key_scope({tab_scope!r}):",
            *body,
        ]
        logger.info("[export] %s: steps written within key scope %s", pipeline_id, tab_scope)

    # Values unticked on this canvas: the steps below leave their records out,
    # as the GUI's run does. (A script reads the declared values itself.)
    unused = CanvasFacts(db).on(pipeline_id).get("unused")
    if unused and len(lines) > header_len:
        body = [("    " + line if line else line) for line in lines[header_len:]]
        lines[header_len:] = [
            "import scidb",
            "",
            f"with scidb.within_canvas_facts({{'unused': {unused!r}}}):",
            *body,
        ]

    skip_lines, warnings = _skip_comments(db, pipeline_id, "#")
    lines.extend(skip_lines)

    return "\n".join(lines).rstrip() + "\n", warnings


# ---------------------------------------------------------------------------
# MATLAB generator
# ---------------------------------------------------------------------------


def _matlab_str(s) -> str:
    return '"' + str(s).replace('"', '""') + '"'


def _matlab_literal(value) -> str:
    """Same resolved values build_run_inputs already returns (classes,
    constants, EachOf, PathInput, ColumnSelection) — MATLAB syntax instead of
    Python's.

    MATLAB has no ``ColumnSelection`` wrapper: the columns go to the
    ``BaseVariable`` constructor and ``iterate`` comes from ``for_columns``
    (``+scidb/BaseVariable.m``), so the four spellings match
    ``matlab_command_format._format_variable_class`` exactly — two renderers, one
    syntax, and a test in each pins it.
    """
    if _is_deferred_colname(value):
        return "scidb.ColName()"
    if _is_keep(value):
        from scistack_gui.services.matlab_command_format import format_matlab_keep

        return format_matlab_keep(_matlab_literal(value.var_type), value.keys)
    if _pin_parts(value) is not None or getattr(value, "excl_columns", None):
        # Fixed / Variant pins and excluded columns: THE renderer of a
        # constituent spec (matlab_command_format.format_merge_constituent),
        # fed from the object's own key so the two spellings cannot drift.
        from scidb import constituent_spec_from_key
        from scistack_gui.services.matlab_command_format import format_merge_constituent

        spec = constituent_spec_from_key(value.to_key())
        if spec is None:
            raise ValueError(f"Cannot write {value.to_key()} as MATLAB.")
        return format_merge_constituent(spec)
    pooled = _pooled_inner(value)
    if pooled is not None:
        return f"scidb.AcrossVariants({_matlab_literal(pooled)})"
    parts = _column_selection_parts(value)
    if parts is not None:
        inner, columns, iterate = parts
        name = inner.__name__ if isinstance(inner, type) else str(inner)
        if iterate:
            from scistack_gui.services.matlab_command_format import format_matlab_column_spec

            return f"{name}().for_columns({format_matlab_column_spec(columns)})"
        if len(columns) == 1:
            return f"{name}({_matlab_str(columns[0])})"
        return f"{name}([" + ", ".join(_matlab_str(c) for c in columns) + "])"
    if _is_merge(value):
        items = ", ".join(_matlab_literal(t) for t in value.tables)
        return f'scidb.Merge({items}, name="{value.name}", how="{value.how}")'
    if isinstance(value, type):
        return f"{value.__name__}()"  # MATLAB convention: constructed instance
    alternatives = getattr(value, "alternatives", None)
    if alternatives is not None:  # scifor.EachOf
        items = ", ".join(_matlab_literal(a) for a in alternatives)
        return f"scifor.EachOf({items})"
    if type(value).__name__ == "PathInput":
        template = getattr(value, "path_template", "")
        root_folder = getattr(value, "root_folder", None)
        name_arg = f"'name', {_matlab_str(value.name)}"
        if root_folder is not None:
            return f"scifor.PathInput({_matlab_str(template)}, 'root_folder', {_matlab_str(root_folder)}, {name_arg})"
        return f"scifor.PathInput({_matlab_str(template)}, {name_arg})"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return _matlab_str(value)
    return repr(value)  # numbers


def _matlab_struct(inputs: dict) -> str:
    if not inputs:
        return "struct()"
    parts = [f"'{k}', {_matlab_literal(v)}" for k, v in inputs.items()]
    return "struct(" + ", ".join(parts) + ")"


def _matlab_glue_struct(glue: "dict | None") -> str:
    """``struct('emg', {{@glue_drop_baseline}})`` — handles, applied in order.

    The doubled braces are not a typo: ``struct('f', {c})`` with a cell value
    would build a struct ARRAY, one element per cell entry, so a two-node
    chain would silently become two structs. Wrapping once more makes the
    field hold the cell itself, which is what ``+scidb/for_each.m``'s glue
    option expects.
    """
    if not glue:
        return ""
    parts = []
    for param, chain in sorted(glue.items()):
        with_extras = [s.name for s in chain if getattr(s, "extra_inputs", None)]
        if with_extras:
            # A handle is called with one argument by +scidb/for_each.m, so a
            # glue's extra inputs cannot be written into a MATLAB export.
            # Refused here, by name, rather than exported as a script that
            # fails with "Not enough input arguments".
            raise ValueError(
                f"Cannot export '{param}' to MATLAB: glue {with_extras} has "
                f"extra inputs, which a MATLAB export cannot pass. Export to "
                f"Python, or run it from the GUI."
            )
        handles = ", ".join(f"@{getattr(s, 'name', str(s))}" for s in chain)
        parts.append(f"'{param}', {{{{{handles}}}}}")
    return "struct(" + ", ".join(parts) + ")"


def _matlab_iteration_args(schema_iterables: dict) -> str:
    parts = []
    for key, values in schema_iterables.items():
        arr = "[" + ", ".join(_matlab_str(v) for v in values) + "]"
        parts.append(f"'{key}', {arr}")
    return ", ".join(parts)


def _matlab_header(db) -> str:
    lines = [
        "% Standalone export of a SciStack GUI pipeline.",
        "% Generated by scistack-gui's pipeline-to-code export (to-do #6).",
        "% Data/records are NOT included — running this script recomputes",
        "% them against the same database (adjust the addpath/db path",
        "% below if this file has been moved).",
        "",
    ]

    try:
        import scimatlab

        from pathlib import Path

        scimatlab_matlab_dir = Path(scimatlab.__file__).parent / "matlab"
        lines.append(f"addpath({_matlab_str(str(scimatlab_matlab_dir))});")
    except ImportError:
        lines.append("% TODO: addpath('/path/to/scimatlab/matlab')")

    from scistack_gui.matlab import registry as matlab_registry

    addpaths = []
    if matlab_registry._config is not None:
        addpaths = list(matlab_registry._config.matlab_addpath)
    if addpaths:
        for p in addpaths:
            lines.append(f"addpath({_matlab_str(str(p))});")
    else:
        lines.append("% TODO: addpath your own .m function/variable files")
    lines.append("")

    db_path = str(db.dataset_db_path)
    schema_keys_src = "[" + ", ".join(_matlab_str(k) for k in db.dataset_schema_keys) + "]"
    lines.append(f"scidb.configure_database({_matlab_str(db_path)}, {schema_keys_src});")
    return "\n".join(lines)


def _matlab_steps(db, pipeline_ids: list) -> list:
    """[(fn_label, target), ...] across the whole closure — mirrors
    build_backend_pipeline's own per-node loop body (derive_target_for_node
    + filter_hidden_targets + dedup), minus the
    for_each(...) call, since there's no compiled Pipeline to walk for
    MATLAB (registry.get_function only resolves Python callables)."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.domain.variant_resolver import (
        filter_hidden_targets,
        hidden_call_ids_for_fn,
    )
    from scistack_gui.services.execution_service import (
        _scope_function_node_ids,
        derive_target_for_node,
    )

    from scistack_gui.services.run_failures import (
        on_error_from_config,
    )
    from scistack_gui.project.registry import resolve_function
    from scistack_gui.project.step_names import step_name_of
    from scistack_gui.services import where_service

    from scistack_gui.domain.visibility import Visibility

    vis = Visibility.load(db)
    steps: list = []
    for pid in pipeline_ids:
        for node_id, fn_label in _scope_function_node_ids(db, pid):
            if resolve_function(fn_label).language != "matlab":
                # A missing function is reported by export_pipeline_to_code;
                # it never becomes a MATLAB call.
                continue
            # The node's own canvas's hides (domain.visibility, the one owner).
            hidden_ids = vis.hidden_node_ids(vis.canvas_of_node(node_id))
            targets = derive_target_for_node(db, node_id)
            # The step's OWN run options: identity-bearing, so defaults here
            # filtered against the call_id of a call this script will never
            # make, and the emitted `scidb.for_each` ran non-distributed
            # whatever the node said.
            options = RunOptions.from_config(
                (ps.get_node_config(db, node_id) or {}).get("runOptions")
            )
            targets = filter_hidden_targets(
                targets, fn_label, hidden_call_ids_for_fn(hidden_ids, fn_label),
                options,
            )
            seen_keys: set = set()
            for target in targets:
                key = (constants_identity_key(target["constants"]), target["output_type"])
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                steps.append(
                    (
                        fn_label,
                        {
                            **target,
                            # Whose unticked Parameter values apply
                            # (build_run_inputs, domain.visibility).
                            "node_id": node_id,
                            "step": step_name_of(db, node_id),
                            "on_error": on_error_from_config(
                                (ps.get_node_config(db, node_id) or {}).get("runOptions")
                            ),
                            "where": where_service.matlab_where_for_node(
                                db, node_id, route="matlab export"
                            ),
                        },
                        options,
                    )
                )
    return steps


def _matlab_run_option_args(options, inputs: dict) -> str:
    """``, 'distribute', true, 'as_table', ["a"]`` for a step's run options,
    or ``""``.

    They are identity-bearing (``scidb.run.foreach_config.RunOptions``): a script
    that omits them re-runs the pipeline as a DIFFERENT call, writing a second
    record at every location. ``across_variants`` needs nothing here — it
    rides on the input expression as ``scidb.AcrossVariants(...)``.
    """
    from scistack_gui.services.matlab_command_format import format_matlab_string_array

    parts = ""
    if options.distribute_to:
        parts += f", 'distribute', '{options.distribute_to}'"
    elif options.distribute:
        parts += ", 'distribute', true"
    as_table = options.resolved_as_table(inputs)
    if as_table:
        parts += ", 'as_table', " + format_matlab_string_array(as_table)
    return parts


def _topo_sort_targets(steps: list) -> list:
    """Kahn's algorithm at the input/output-TYPE level — the MATLAB-side
    equivalent of scidb.Pipeline._topo_order, since there's no compiled
    Pipeline object to ask (see module docstring). Raises ValueError with
    the stuck steps' function names on a cycle."""
    def consumed_types(target: dict) -> set:
        types: set = set()
        for v in target["input_types"].values():
            if isinstance(v, list):
                types.update(v)
            else:
                types.add(v)
        return types

    producers: dict = {}
    for i, (_fn, target, _opts) in enumerate(steps):
        producers.setdefault(target["output_type"], []).append(i)

    deps = {i: set() for i in range(len(steps))}
    for i, (_fn, target, _opts) in enumerate(steps):
        for t in consumed_types(target):
            for p in producers.get(t, []):
                if p != i:
                    deps[i].add(p)

    order: list = []
    done: set = set()
    remaining = list(range(len(steps)))
    while remaining:
        ready = [i for i in remaining if deps[i] <= done]
        if not ready:
            stuck = [steps[i][0] for i in remaining]
            raise ValueError(f"dependency cycle detected among steps: {stuck}")
        order.extend(ready)
        done.update(ready)
        remaining = [i for i in remaining if i not in done]
    return order


def _generate_matlab_script(db, pipeline_id: str, pipeline_ids: list) -> tuple[str, list[str]]:
    from scistack_gui.project import registry
    from scistack_gui.services.execution_service import (
        build_run_glue,
        build_run_inputs,
    )

    steps = _matlab_steps(db, pipeline_ids)
    order = _topo_sort_targets(steps)

    schema_iterables = {
        key: db.distinct_schema_values(key) for key in db.dataset_schema_keys
    }
    iter_args = _matlab_iteration_args(schema_iterables)

    lines = [_matlab_header(db), ""]
    # The tab's key scope (`task = ROM`), entered before the steps and left
    # after them (MATLAB has no `with`; scidb.store.key_scope.set_ambient).
    import json

    from scistack_gui.services import key_scope_service

    tab_scope = key_scope_service.pipeline_values(db, pipeline_id) if order else {}
    if tab_scope:
        scope_text = json.dumps(tab_scope).replace("'", "''")
        lines += [f"py.scidb.store.key_scope.set_ambient('{scope_text}');", ""]
        logger.info("[export] %s: steps written within key scope %s", pipeline_id, tab_scope)
    from scistack_gui.services.canvas_facts_service import CanvasFacts

    unused = CanvasFacts(db).on(pipeline_id).get("unused") if order else None
    if unused:
        text = json.dumps({"unused": unused}).replace("'", "''")
        lines += [f"py.scidb.store.canvas_facts.set_ambient('{text}');", ""]
    for i in order:
        fn_label, target, options = steps[i]
        inputs = build_run_inputs(target, fn_label, db, node_id=target.get("node_id"))
        glue = build_run_glue(target, fn_label)
        output_cls = registry.get_variable_class(target["output_type"])
        inputs_src = _matlab_struct(inputs)
        outputs_src = "{" + _matlab_literal(output_cls) + "}"
        call = f"scidb.for_each(@{fn_label}, {inputs_src}, {outputs_src}"
        glue_src = _matlab_glue_struct(glue)
        if glue_src:
            call += f", 'glue', {glue_src}"
        call += _matlab_run_option_args(options, inputs)
        if target.get("step"):
            call += f", 'step', {_matlab_str(target['step'])}"
        if target.get("on_error", "continue") != "continue":
            call += f", 'on_error', {_matlab_str(target['on_error'])}"
        if target.get("where"):
            call += f", 'where', {target['where']}"
        if iter_args:
            call += f", {iter_args}"
        call += ");"
        lines.append(f"% {fn_label} -> {target['output_type']}")
        for comment in _glue_comments(glue, "%"):
            lines.append(comment)
        lines.append(call)
        lines.append("")

    if tab_scope:
        lines += ["py.scidb.store.key_scope.set_ambient(py.None);", ""]
    if unused:
        lines += ["py.scidb.store.canvas_facts.set_ambient(py.None);", ""]

    skip_lines, warnings = _skip_comments(db, pipeline_id, "%")
    from scistack_gui.services.matlab_command_service import unapplied_bindings

    # An export can be read and edited, so this warns where a run refuses.
    warnings = warnings + [
        f"{line}: this script does not apply that placement setting"
        for line in unapplied_bindings(db, pipeline_id)
    ]
    lines.extend(skip_lines)

    return "\n".join(lines).rstrip() + "\n", warnings
