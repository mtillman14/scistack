"""The calls MATLAB makes: ``py.scimatlab.bridge.<name>``.

The two-pass ``for_each`` (``for_each_prepare`` -> MATLAB's ``+scifor`` loop
-> ``for_each_save``), batch save and load, entity loading, the PathInput
project root, and the batch cache MATLAB reads converted values out of.
State that lives between two MATLAB calls (``_for_each_state_cache``, the
batch cache) is module state here, keyed by an integer handle.
"""

import functools
import inspect

from scifor.distribute import distribute_option

from .convert import is_datetime_value, split_flat_to_lists
from .crossing import datetime_keys_as_text, matlab_entry
from .wire import (
    _locations_from_matlab,
    _make_matlab_fn_sentinel,
    _parameter_names_from_matlab,
    _reconstruct_glue_chains,
    _reconstruct_input_for_keys,
    _rename_rid_columns_in_value,
    _sanitize_rid_key,
    get_surrogate_class,
)

# ---------------------------------------------------------------------------
# Two-pass for_each bridge: prepare → MATLAB scifor loop → save
#
# The MATLAB embedded Python interpreter only supports unidirectional
# MATLAB→Python calls, so the original "Python drives the loop with a
# MATLAB callback" design is not viable.  Instead, the bridge exposes
# two seam functions:
#
#   1. ``for_each_prepare`` runs scidb's pre-loop work in Python
#      (variant expansion, DB load, branch_params, __upstream prep).
#      Returns an integer ``handle`` that keys server-side state, plus
#      the loaded inputs and expanded combo list that MATLAB needs to
#      run the inner loop with the existing ``+scifor/for_each.m``.
#
#   2. ``for_each_save`` consumes the per-output result tables MATLAB
#      collected from that inner loop, merges them, and runs scidb's
#      save step (lineage-aware, with branch_params and ``__upstream``).
#
# State sits in ``_for_each_state_cache`` between the two calls so
# Python's scidb.run.foreach._ForEachState (built by the prepare step) is
# the source of truth — MATLAB never has to reconstruct any of it.
# ---------------------------------------------------------------------------


_for_each_state_cache: dict = {}
_for_each_state_id_counter = 0


def _recorded(prepare):
    """Record the run from its first line: its "started" row before anything
    that can fail, and, when *prepare* raises, its error and what it was going
    to cover (``scidb.for_each`` does the same in ``_run_concrete``)."""
    signature = inspect.signature(prepare)

    @functools.wraps(prepare)
    def wrapper(*args, **kwargs):
        call = signature.bind(*args, **kwargs)
        call.apply_defaults()
        a = call.arguments
        if a["dry_run"]:
            return prepare(*call.args, **call.kwargs)
        from scidb import with_key_scope
        from scidb.run import external_loop

        where = a["where"] if a["where"] not in ("", None) else None
        recorder = _new_run_recorder(
            a["fn_name"], with_key_scope(_locations_from_matlab(a["locations"])), where,
            external_loop.resolve_skip_computed(a["skip_computed"]), a["save"],
        )
        recorder.output_types = [str(n) for n in list(a["output_class_names"])]
        run_db = _run_db(a["db"])
        recorder.start(run_db)
        a["recorder"] = recorder
        try:
            return prepare(*call.args, **call.kwargs)
        except BaseException as exc:
            recorder.finish(run_db, output_types=recorder.output_types, error=exc)
            raise

    return wrapper


@matlab_entry
@_recorded
def for_each_prepare(
    fn_name: str,
    fn_hash: str,
    inputs_spec,
    output_class_names,
    metadata_iterables,
    where=None,
    distribute: "bool | str" = False,
    as_table=None,
    db=None,
    dry_run: bool = False,
    skip_computed: "bool | None" = None,
    save: bool = True,
    schema_keys=None,
    schema_filter=None,
    glue=None,
    locations=None,
    parameter_names=None,
    declared_values=None,
    source_text=None,
    schema_key_types=None,
    project_root=None,
    glued_constants=None,
    recorder=None,
):
    """Bridge entry: run scidb.for_each's prepare phase in Python.
    *recorder* is not MATLAB's to pass: :func:`_recorded` fills it.

    Parameters
    ----------
    fn_name : str
        Function name (e.g. ``"bandpass"``). Used for ``__fn`` and logging.
    fn_hash : str
        MATLAB-computed function source hash. Stored as ``__fn_hash`` in
        the resulting version_keys, overriding the auto-computed hash
        ``ForEachConfig`` derives from the no-op Python sentinel.
    inputs_spec : dict
        ``{param_name: kind-tagged spec}`` (see ``_reconstruct_input_for_keys``).
    output_class_names : list[str]
        MATLAB variable type names for each output, in declaration order.
        Each is resolved via ``get_surrogate_class``.
    metadata_iterables : dict[str, list]
        ``{key: [values...]}`` passed to scidb.for_each as ``**metadata_iterables``.
        Empty lists trigger DB-defaults resolution per scidb's usual rules.
    where : scidb.model.filters.Filter or None
        Actual Python Filter object (MATLAB passes ``where_filter.py_filter``).
        Python's ``ForEachConfig.to_config_keys`` calls ``.to_key()`` on
        it for ``__where`` stringification; ``_load_input`` consumes the
        same object directly when loading.
    distribute : bool or str (a schema key name states the target)
    as_table : bool, list, or None
    db : DatabaseManager or None
    schema_keys : list[str] or None
        Schema key names to iterate — structural sugar for seeding
        ``metadata_iterables`` with ``key: []`` for each one, via the same
        ``scifor.expand_schema_keys()`` scidb.for_each's pure-Python path
        uses. Mutually exclusive with an already-populated
        ``metadata_iterables``.
    locations : dict or None
        Schema location selection — ragged ``include`` prefixes plus a standing
        ``exclude_levels`` rule (docs/claude/location-filter-semantics.md).
        Applied to ``full_combos`` before they cross to MATLAB, because
        ``+scifor/for_each.m`` runs the loop and never sees Python's
        ``scifor.for_each(locations=)``.
    project_root : str or None
        ``for_each(project_root=)``: the folder rootless PathInputs resolve
        against. None: the root this process pinned
        (:func:`set_pathinput_project_root`).
    schema_filter : dict[str, list] or None
        ``{schema_key: [values]}`` overrides. A key also in schema_keys (or,
        if schema_keys is None, any schema key) gets these values instead of
        DB auto-resolution. A key NOT being iterated instead constrains
        which records load, via a SchemaKeyInFilter ANDed into ``where``.
    skip_computed : bool or None
        None (MATLAB left it unset) is scidb's default
        (``scidb.run.foreach_call.SKIP_COMPUTED_DEFAULT``). If True, build scidb's pre-combo skip hook (the same one
        ``scidb.for_each`` builds in its Step 1.6) and apply it during
        prepare, so combos whose outputs already exist with unchanged
        upstream provenance are dropped from ``full_combos`` and never run
        in MATLAB's loop. The hook is fed the MATLAB-computed ``fn_hash`` so
        its function-hash comparison matches what the save path stored.
        No-op (with a warning) when no database is available.
    save : bool
        MATLAB's ``save`` option. Prepare only needs it for the endpoint notice and
        policy (``_endpoint_policy``, shared with the Python path); the save
        phase itself is decided by ``for_each_save``'s own ``save``. stat_
        functions default ``as_table`` on. MATLAB does its own fn
        wrapping using the returned ``endpoint_kind``/``path_param``.
    glue : dict or None
        ``{param_name: [{name, language, source_text, source_file,
        whole_table}, ...]}`` — the glue chains wired to this call, in
        either language (docs/claude/free-code-glue-nodes.md §1, "Which
        language runs where"). Python chain bodies run here (prepare) or
        through :func:`apply_path_glue` (PathInput head); MATLAB chain bodies
        run in ``+scidb/for_each.m`` (a ``.m`` function cannot execute inside
        Python's prepare step). The *identity* half is always computed here,
        so one provenance recipe serves both languages. The returned
        ``iteration_glue`` / ``path_glue`` entries tell MATLAB which chains
        its loop runs, and in which language.
    glued_constants : dict or None
        ``{param_name: glued value}`` — MATLAB glue on a CONSTANT, which
        ``+scidb/for_each.m`` already ran (before this call) on the raw value
        it sent in ``inputs_spec``. Prepare records the raw value and hashes
        this one (``scidb.run.glue.apply_constant_glue``'s ``preglued``).
    schema_key_types : dict or None
        ``{key: "numeric" | "string"}`` from MATLAB's ``schema_key_types=``.
        Recorded in the database (``DatabaseManager.declare_schema_key_types``)
        before prepare, exactly like Python ``scidb.for_each``.

    Returns
    -------
    dict with keys:
        handle : int                — server-side cache id; pass back to for_each_save
        loaded_inputs : dict         — {param_name: DataFrame or constant}
        full_combos : list[dict]     — variant-expanded combos
        output_names : list[str]
        extended_metadata_iterables : dict
        fn_name : str
        fn_hash : str
        endpoint_kind : str          — "plot" | "stat" | "" (non-endpoint)
        path_param : str             — name of the PathOutput input, or ""
        path_is_for_saving_only : bool — the function is not passed the path
        more_figure_formats : list[str] — file types to write beside the path's
        as_table_effective : ...     — as_table after endpoint policy (stat_
                                       defaults it True); MATLAB forwards
                                       this to its scifor loop
        resolved_path_outputs : dict — {param: [path_per_combo]} aligned with
                                       full_combos; ``{ColName}`` tokens are
                                       left in the strings for MATLAB's
                                       for_columns loop to substitute
        iteration_glue : dict        — {param: "matlab" | "python"} the
                                       chains the MATLAB loop runs once per
                                       iteration, on the value the function
                                       is about to receive (scifor's
                                       _input_transforms). The only list of
                                       them: a param not named here has no
                                       per-iteration glue. Empty when none.
        path_glue : dict             — {param: "matlab" | "python"} for
                                       PathInput-fed chains, applied once per
                                       distinct resolved path in the loop
                                       (MATLAB glue by +scidb/for_each.m,
                                       Python glue via apply_path_glue).

    Raises
    ------
    NotImplementedError
        If any input resolves to a ``PerComboLoader`` (per-combo loading
        is not yet supported on the MATLAB path).
    """
    # JSON text from +scidb/for_each.m -> mapping (cleanup-audit F6).
    locations = _locations_from_matlab(locations)
    # The key scope this run is in (scidb.store.key_scope; a GUI command sets
    # it with set_ambient): narrows combos and loaded rows through
    # `locations`, exactly as scidb.for_each does for a Python run.
    from scidb import with_key_scope

    locations = with_key_scope(locations)
    from scidb.run.bindings import COMBO_KEY, RECORD_ID_COLUMN
    from scidb.run import external_loop
    from scidb.model.log import Log
    from scidb.run.per_combo import PerComboLoader, PerComboLoaderMerge

    # Reconstruct Python wrappers from the kind-tagged spec
    inputs = {
        name: _reconstruct_input_for_keys(spec)
        for name, spec in dict(inputs_spec).items()
    }

    # Normalize db to None or a live DatabaseManager (MATLAB may pass py.None).
    resolved_db = db if db is not None and not isinstance(db, type(None)) else None

    # schema_key_types=: recorded in the database, which owns it, exactly as
    # Python scidb.for_each does. Prepare below reads the stored declaration.
    if schema_key_types:
        from scidb.store.database import get_database

        decl_db = resolved_db if resolved_db is not None else get_database()
        decl_db.declare_schema_key_types(
            {str(k): str(v) for k, v in dict(schema_key_types).items()},
            dry_run=bool(dry_run),
            source="for_each (MATLAB)",
        )

    if recorder is not None:
        import scifor as _scifor

        iterated = dict(metadata_iterables)
        if not isinstance(schema_keys, type(None)):
            iterated = _scifor.expand_schema_keys(list(schema_keys), iterated)
        if not isinstance(schema_filter, type(None)):
            iterated.update({k: list(v) for k, v in dict(schema_filter).items() if k in iterated})
        recorder.covers = external_loop.covers_as_called(
            str(fn_name), inputs, [get_surrogate_class(str(n)) for n in list(output_class_names)],
            {k: [] if v is None else v for k, v in iterated.items()}, locations, resolved_db,
        )

    # scidb.Keep: its keys' current definitions, before anything reads the
    # inputs' identity (Python's own loop does the same in _run_concrete).
    inputs = external_loop.settle_keeps(inputs, resolved_db)

    # Step 1.5: Resolve for_columns (iterate-mode ColumnSelection) inputs.
    # The Python-only path does this in scidb.for_each before _for_each_prepare;
    # the MATLAB path calls _for_each_prepare directly, so resolve here so the
    # concrete column set drives version keys and the per-column MATLAB loop.
    from scifor import output_column_name as _output_column_name

    # Output names let it refuse a for_columns() split across outputs here,
    # before anything loads (the combine/split owner is scifor's
    # resolve_column_groups; MATLAB's loop asks its port again).
    inputs = external_loop.resolve_for_columns(
        inputs,
        resolved_db,
        [_output_column_name(get_surrogate_class(str(n))) for n in list(output_class_names)],
    )

    # Step 1.6: record each Parameter value as DECLARED. MATLAB passes every
    # number as a double, so a declared 6 arrives as 6.0. The skip hook below
    # predicts identities from these inputs, so the declared spelling must be
    # in place before it is built, not only inside prepare. One owner:
    # scidb.project.entities.declared_spelling.
    merged_parameter_names = _parameter_names_from_matlab(parameter_names)
    # A value the GUI declared outside the entities file (a submodule port
    # default) arrives as Python-literal TEXT, because MATLAB would turn a
    # declared 6 into 6.0 too: same owner, same rule.
    declared_values_arg = external_loop.declared_values_from_text(
        dict(declared_values) if declared_values else None
    )
    inputs = external_loop.declared_spelling(
        inputs, merged_parameter_names, declared_values=declared_values_arg
    )

    # Resolve output class names → surrogate classes
    outputs = [get_surrogate_class(str(n)) for n in list(output_class_names)]

    # Build the no-op Python sentinel for ForEachConfig
    fn = _make_matlab_fn_sentinel(fn_name, fn_hash, source_text)

    # Normalize metadata_iterables: each value must be a Python list of
    # values to iterate over.  MATLAB sends scalars (subject=1 →
    # py.float(1.0)), strings, numpy arrays, and lists — wrap scalars
    # and strings as single-element lists so Python's scidb.for_each
    # sees a uniform list-of-values contract regardless of how the user
    # spelled the iterable on the MATLAB side.
    meta = {}
    for key, val in dict(metadata_iterables).items():
        if val is None:
            meta[key] = []
        elif isinstance(val, str):
            meta[key] = [val]
        elif isinstance(val, (bool, int, float)):
            meta[key] = [val]
        elif hasattr(val, "tolist"):
            meta[key] = val.tolist()
        else:
            try:
                meta[key] = list(val)
            except TypeError:
                # Last-resort: treat as a single value
                meta[key] = [val]

    # Normalize as_table: accept True/False/list/None
    if as_table is None or isinstance(as_table, bool):
        as_table_arg = as_table
    else:
        as_table_arg = list(as_table)

    from scifor.options import reject_removed_options

    reject_removed_options(dict(metadata_iterables))

    # Endpoint policy (plot_/stat_ prefixes): shared with the Python path via
    # scidb's _endpoint_policy — detection, the plot-requires-PathOutput
    # contract, the stat_ as_table default, and the draft notice. MATLAB does
    # the language-specific fn wrapping itself from the returned kind.
    # A plot_ step that states no path gets scidb's default, as in Python.
    inputs = external_loop.with_figure_path(fn, inputs, meta)
    endpoint_kind, endpoint_path_param, as_table_arg = external_loop.endpoint_policy(
        str(fn_name), inputs, bool(save), as_table_arg
    )
    if endpoint_kind == "plot":
        # Figure hooks finish matplotlib figures; a MATLAB figure is saved in
        # MATLAB, so say so rather than leave it silently unbranded.
        from scidb import note_skipped_language

        note_skipped_language(str(fn_name), "MATLAB")

    # Glue chains: MATLAB structs → GlueSpec. MATLAB bodies stay unexecuted
    # here (a .m function cannot run in Python); only their source hashes
    # matter to prepare, which is all identity needs. Python bodies are
    # loaded from their files and run here or per path.
    glue_arg = _reconstruct_glue_chains(glue)
    glued_constants_arg = (
        {}
        if glued_constants is None or isinstance(glued_constants, type(None))
        else {str(k): v for k, v in dict(glued_constants).items()}
    )
    if glued_constants_arg:
        Log.info(
            f"[bridge] {fn_name}: MATLAB glue already applied to constant(s) "
            f"{sorted(glued_constants_arg)}"
        )

    # Where: accept None or a Filter object. (Empty string sometimes
    # arrives from MATLAB when no filter was supplied; treat it as None.)
    where_arg = where if where not in ("", None) else None

    # schema_keys/schema_filter: same Step-0-equivalent logic as
    # scidb.run.foreach.py's pure-Python path (foreach.py:~379), reused here so
    # MATLAB needs no DB-querying code of its own — the resulting []
    # placeholders resolve via _for_each_prepare's existing generic
    # empty-list-from-DB resolver, identical to the pure-Python path.
    py_schema_keys = None if isinstance(schema_keys, type(None)) else schema_keys
    py_schema_filter = None if isinstance(schema_filter, type(None)) else schema_filter
    if py_schema_filter is not None or py_schema_keys is not None:
        schema_db = resolved_db
        if schema_db is None:
            try:
                from scidb.store.database import get_database

                schema_db = get_database()
            except Exception:
                schema_db = None
        if schema_db is None:
            raise ValueError(
                "schema_filter/schema_keys require a database connection, but no db "
                "was provided and no global database is configured."
            )
        import scifor as _scifor

        iterate_keys = (
            list(py_schema_keys)
            if py_schema_keys is not None
            else schema_db.dataset_schema_keys
        )
        meta = _scifor.expand_schema_keys(iterate_keys, meta)

        if py_schema_filter:
            from scidb.model.filters import SchemaKeyInFilter

            for key, values in dict(py_schema_filter).items():
                if key in meta:
                    meta[key] = list(values)
                else:
                    constraint = SchemaKeyInFilter(key, list(values))
                    where_arg = constraint if where_arg is None else (where_arg & constraint)

    if endpoint_kind == "plot":
        # After the schema_keys expansion: `{auto}` names the iterated keys.
        inputs = external_loop.settle_figure_template(
            fn, inputs, endpoint_path_param, list(meta)
        )

    # On dry_run=True, Python's _for_each_prepare runs the dry-run
    # scifor.for_each call and returns None. The MATLAB caller likewise
    # returns early (no save phase). The scifor dry-run output prints
    # planned iterations using DB-resolved metadata values — something
    # MATLAB's scifor.for_each on its own cannot do.
    if dry_run:
        try:
            external_loop.prepare(
                fn=fn,
                fn_name=fn_name,
                inputs=inputs,
                outputs=outputs,
                dry_run=True,
                db=db if db is not None and not isinstance(db, type(None)) else None,
                options=external_loop.RunOptions(
                    distribute=distribute_option(distribute), as_table=as_table_arg
                ),
                # locations= so the preview counts the combos the real run will do.
                selection=external_loop.RunSelection(
                    where=where_arg, locations=locations, metadata_iterables=meta
                ),
                context=external_loop.RunContext(),
                glue=glue_arg,
                glue_language="matlab",
                glued_constants=glued_constants_arg,
                project_root=project_root,
            )
        except Exception:
            raise
        # No state to cache and no save phase needed.
        return {
            "handle": -1,
            "loaded_inputs": {},
            "full_combos": [],
            "output_names": [],
            "extended_metadata_iterables": {},
            "fn_name": fn_name,
            "fn_hash": fn_hash,
            "dry_run": True,
        }

    # skip_computed: build the same pre-combo skip hook scidb.for_each builds
    # in its Step 1.6 (which the MATLAB path bypasses by calling
    # _for_each_prepare directly). Feed it the MATLAB-computed fn_hash so the
    # function-hash comparison matches what the save path stored — the sentinel
    # fn's own hash would never match, forcing eternal recompute. The hook is
    # applied inside _for_each_prepare's Step 14 combo filter, so the returned
    # full_combos already exclude skippable combos.
    # An endpoint draft never skips (same rule as scidb.for_each).
    skip_explicit = skip_computed is not None
    skip_computed = external_loop.resolve_skip_computed(skip_computed)
    Log.debug(
        f"[bridge] skip_computed={skip_computed} "
        f"({'passed by MATLAB' if skip_explicit else 'scidb default'})"
    )
    pre_combo_hook = None
    if skip_computed and outputs and (endpoint_kind is None or save):
        skip_db = resolved_db
        if skip_db is None:
            try:
                from scidb.store.database import get_database

                skip_db = get_database()
            except Exception:
                skip_db = None
        if skip_db is None:
            (Log.warn if skip_explicit else Log.debug)(
                "[bridge] skip_computed=True ignored: no database available "
                "(pass db= or configure a global database)"
            )
        else:
            pre_combo_hook = external_loop.build_skip_hook(
                fn,
                outputs,
                skip_db,
                inputs,
                as_table=as_table_arg,
                distribute=distribute_option(distribute),
                fn_hash=fn_hash,
            )
            Log.info(
                f"[bridge] skip_computed=True: built skip hook for {fn_name} "
                f"(fn_hash={fn_hash[:12] if fn_hash else '<none>'})"
            )

    state = external_loop.prepare(
        fn=fn,
        fn_name=fn_name,
        inputs=inputs,
        outputs=outputs,
        dry_run=False,
        db=db if db is not None and not isinstance(db, type(None)) else None,
        options=external_loop.RunOptions(distribute=distribute_option(distribute), as_table=as_table_arg),
        # locations= here narrows the loaded rows (and so each call's Selection
        # and lineage); the combos are narrowed just below.
        selection=external_loop.RunSelection(
            where=where_arg, locations=locations, metadata_iterables=meta
        ),
        # {input: declared Parameter}. MATLAB expands its Parameters before
        # this call, so the names only arrive stated; the same owner as the
        # Python path merges them (scidb.model.parameter.declared_input_names).
        context=external_loop.RunContext(
            pre_combo_hook=pre_combo_hook,
            parameter_names=merged_parameter_names,
            declared_values=declared_values_arg,
        ),
        glue=glue_arg,
        glue_language="matlab",
        glued_constants=glued_constants_arg,
        project_root=project_root,
        # The save happens in a SECOND RPC, which reads this off the cached
        # state rather than being told again — one fact, one place.
        endpoint_kind=endpoint_kind or None,
        narrowing=recorder.trail() if recorder is not None else None,
    )

    if state is None:
        raise RuntimeError(
            "for_each_prepare returned None — dry_run is not supported "
            "on the MATLAB-driven path."
        )

    # Override the sentinel's auto-computed hash with the MATLAB hash so
    # the recorded version_keys identify the real MATLAB function source.
    state.config_keys["__fn_hash"] = fn_hash

    # Schema location selection. The Python path hands `locations=` to
    # scifor.for_each, which applies it to the combo list; MATLAB's loop is
    # `+scifor/for_each.m` and never sees that argument, so the SAME filter is
    # applied here to the combos this bridge is about to hand over. Full
    # parity, including the RAGGED half a generated `subject = [...]` value
    # list cannot express, without touching a .m file.
    #
    # Placed before the PathOutput pre-resolution below, which builds one
    # resolved path per combo and asserts the two lists are the same length.
    if locations is not None and not isinstance(locations, type(None)):
        from scifor.locations import filter_combos

        state.full_combos = filter_combos(
            state.full_combos, locations, context=f"matlab for_each({fn_name})"
        )

    # PathInput special case: scidb's _load_input wraps PathInput in a
    # PerComboLoader because PathInput's load() is template substitution,
    # not a DB lookup — it cannot be bulk-loaded. MATLAB's +scifor/for_each.m
    # natively handles scifor.PathInput when _resolve_pathinput=true is
    # set, so unwrap the sentinel back to the PathInput instance and let
    # MATLAB resolve it per-combo. Other per-combo loader kinds are not
    # yet supported on the MATLAB path; surface a clear error so the user knows.
    from scifor import Fixed as _Fixed
    from scifor.pathinput import PathInput as _SciforPathInput

    unsupported_per_combo = []
    for k, v in list(state.loaded_inputs.items()):
        if not isinstance(v, (PerComboLoader, PerComboLoaderMerge)):
            continue
        # Unwrap PerComboLoader to its underlying Fixed / PathInput / etc.
        spec = v.spec if isinstance(v, PerComboLoader) else v.merge_spec
        # Direct PathInput
        if isinstance(spec, _SciforPathInput):
            state.loaded_inputs[k] = spec
            continue
        # Fixed wrapping a PathInput: Fixed is the same class in scifor and
        # scidb now, so the spec already IS what MATLAB's resolve_data_spec
        # expects — pass it through unchanged.
        if isinstance(spec, _Fixed) and isinstance(spec.data, _SciforPathInput):
            state.loaded_inputs[k] = spec
            continue
        # Anything else (e.g. ColumnSelection over a var type with no load support)
        # is not yet supported on the MATLAB path.
        unsupported_per_combo.append(k)
    if unsupported_per_combo:
        raise NotImplementedError(
            f"MATLAB-driven scidb.for_each does not yet support per-combo "
            f"loaders for inputs: {unsupported_per_combo}. These arise when "
            f"a PathInput or Fixed(PathInput) is wrapped in a ColumnSelection "
            f"or Merge, or when a variable type cannot be bulk-loaded. "
            f"Call from Python instead, or restructure to use bulk-loadable types."
        )

    # --- The two internal names that cross the MATLAB boundary ---
    # The state cache keeps the original names so Python's save path
    # (_for_each_save_resolved → _save_results) reads the result table it
    # expects; only the MATLAB-facing copies are renamed. `__record_id` is
    # the frame column `for_each.m` selects rows by; `__combo` is the combo's
    # handle into `row_selection` below (and comes back on every result row,
    # which is how the save finds each row's Selection).
    _bindings = state.bindings
    rid_rename_map = {
        RECORD_ID_COLUMN: _sanitize_rid_key(RECORD_ID_COLUMN),
        COMBO_KEY: _sanitize_rid_key(COMBO_KEY),
    }

    # "Python decides, MATLAB applies": which rows of each input a
    # combination reads is its `Selection`, serialised here aligned with
    # full_combos — `{param: [rid, ...]}` per combo —
    # so `for_each.m` selects rows with ismember on x__record_id and never
    # needs Python per combo. Python's own loop reads the same selections
    # through scifor's `LoopHooks.select_rows` hook: one rule, two runtimes.
    #
    # Aligned by walking `state.full_combos` — NOT by dumping
    # `bindings.selections`: selections are registered for every combination
    # at expansion, and the skip hook removes combinations from
    # `full_combos` AFTERWARDS, so the two lists differ in length whenever
    # skip_computed skipped anything (the first bridge test run, 2026-09-20).
    row_selection = []
    for combo in state.full_combos:
        sel = _bindings.selection_of(combo)
        row_selection.append(
            {param: list(rids) for param, rids in sel.rids.items()} if sel else {}
        )

    # Merge variant refusals, the same "Python decides, MATLAB applies":
    # per combination, {merge param: message} for a Merge whose constituent
    # has several variant groups there and is not pooled
    # (scidb.run.merge_lineage.merge_refusal -- the rule Python's own loop
    # raises through LoadedMerge.check_combo). for_each.m raises the message
    # for that combination only. Aligned with full_combos like row_selection.
    from scidb import merge_refusals_at

    merge_refusals = [
        merge_refusals_at(state.loaded_inputs, combo) for combo in state.full_combos
    ]
    _n_refused = sum(1 for r in merge_refusals if r)
    if _n_refused:
        Log.info(
            f"[bridge] {fn_name}: {_n_refused} combination(s) refused for "
            f"ambiguous Merge variants (MATLAB raises them per combination)"
        )

    # Loaded inputs: rename DataFrame columns (and inside wrappers)
    matlab_loaded_inputs = {
        name: _rename_rid_columns_in_value(val, rid_rename_map)
        for name, val in state.loaded_inputs.items()
    }

    # Pre-resolve PathOutputs per combo Python-side (the PathInput
    # "Python decides, MATLAB applies" pattern): injected branch_param
    # placeholder keys (which may be dotted, e.g. ``bandpass.low_hz``) can
    # never cross as MATLAB struct fields, so the RESOLVED path strings
    # cross instead, aligned with full_combos. ``{ColName}`` tokens are left
    # unresolved for MATLAB's for_columns loop (literal replace composes).
    from scifor import PathOutput as _SciforPathOutput

    resolved_path_outputs = {}
    for _name, _spec in inputs.items():
        if isinstance(_spec, _SciforPathOutput):
            resolved_path_outputs[_name] = [
                str(_spec.resolve(combo, None)) for combo in state.full_combos
            ]
            assert len(resolved_path_outputs[_name]) == len(state.full_combos)

    # Full combos: rename keys (single pass with list comprehension), and
    # DROP injected PathOutput placeholder keys — MATLAB never needs them
    # (paths are pre-resolved above) and dotted names are invalid fields.
    _path_extras = state.path_extra_keys or set()
    matlab_full_combos = [
        {rid_rename_map.get(k, k): v for k, v in combo.items() if k not in _path_extras}
        for combo in state.full_combos
    ]

    # Extended metadata iterables: rename keys
    matlab_meta_iters = {
        rid_rename_map.get(k, k): v
        for k, v in state.extended_metadata_iterables.items()
    }

    # (scifor's schema is no longer extended for a run — MATLAB's
    # scifor.get_schema sees the dataset schema, and row selection travels
    # as `row_selection` instead.)

    # PathInput-fed glue: Python chains run per path through apply_path_glue
    # (the per-path cache lives in these runners, on the state, for this run
    # only); MATLAB chains run in +scidb/for_each.m with its own cache.
    from scidb.run import glue as _glue_mod

    # Per-iteration glue (glue.fuse_glue left it in state.per_combo_glue):
    # this loop is MATLAB's, which runs a MATLAB chain itself and calls a
    # Python one once per iteration through apply_iteration_glue. The runners
    # live on the state for this run only, and count calls and time.
    state.iteration_glue_runners = _glue_mod.per_iteration_glue(
        {
            p: chain
            for p, chain in (state.per_combo_glue or {}).items()
            if _glue_mod.chain_language(chain) == "python"
        },
        state.current_schema_keys,
        dict_params=state.mapping_inputs or (),
    )

    state.path_glue_runners = _glue_mod.per_path_glue(state.path_glue or {})
    path_glue_languages = {
        p: _glue_mod.chain_language(chain)
        for p, chain in sorted((state.path_glue or {}).items())
    }
    if path_glue_languages:
        Log.info(
            f"[bridge] {fn_name}: PathInput-fed glue applied per path in the "
            f"MATLAB loop: {path_glue_languages}"
        )

    # Cache state for the matching for_each_save call
    global _for_each_state_id_counter
    handle = _for_each_state_id_counter
    _for_each_state_id_counter += 1
    recorder.prepared(state)
    _for_each_state_cache[handle] = {
        "state": state,
        "inputs": inputs,
        "outputs": outputs,
        "db": db,
        "rid_rename_map": rid_rename_map,
        "where": where,
        "endpoint_kind": endpoint_kind,
        # The run's record (scidb.provenance.run_summary): for_each_save feeds
        # it the MATLAB loop's events and writes it. `loop_mark` is the newest
        # scifor plan token before this run's loop is planned.
        "run_recorder": recorder,
        "loop_mark": _loop_mark(),
    }
    # Its started row was written first thing (_recorded). Every way out of
    # +scidb/for_each.m ends it: for_each_save, or for_each_end from the .m's
    # onCleanup.
    Log.info(f"[bridge] for_each_prepare({fn_name}): handle={handle} run={recorder.run_id} prepared")

    from scidb.model.log import Log as _BridgeLog

    _BridgeLog.info(
        f"[bridge] for_each_prepare returning: full_combos={len(matlab_full_combos)}, "
        f"extended_metadata_iterables keys={list(matlab_meta_iters.keys())}, "
        f"meta sizes={[len(v) if hasattr(v, '__len__') else 'N/A' for v in matlab_meta_iters.values()]}"
    )
    return {
        "handle": handle,
        "loaded_inputs": matlab_loaded_inputs,
        "full_combos": matlab_full_combos,
        "row_selection": row_selection,
        "merge_refusals": merge_refusals,
        "record_id_column": rid_rename_map[RECORD_ID_COLUMN],
        "combo_key": rid_rename_map[COMBO_KEY],
        "output_names": state.output_names,
        "extended_metadata_iterables": matlab_meta_iters,
        "fn_name": state.fn_name,
        "fn_hash": fn_hash,
        "endpoint_kind": endpoint_kind or "",
        "path_param": endpoint_path_param or "",
        # The path is no argument of the function: MATLAB saves to it and
        # leaves it out of the call.
        "path_is_for_saving_only": endpoint_path_param == external_loop.FIGURE_PATH_PARAM,
        # A plot_ step's other file types (PathOutput.formats past the first,
        # which is the path itself): MATLAB exports the figure as each.
        "more_figure_formats": (
            list(inputs[endpoint_path_param].formats[1:]) if endpoint_kind == "plot" else []
        ),
        "as_table_effective": as_table_arg,
        "resolved_path_outputs": resolved_path_outputs,
        # {param_name: [data column names]} for inputs whose records are
        # MATLAB structs, stored one DuckDB column per field. MATLAB's
        # +scifor/for_each.m delivers them as a struct (one record) or a
        # struct array (several), never a table unless as_table asks for it.
        # See scidb._resolve_mapping_inputs.
        "mapping_inputs": {k: list(v) for k, v in (state.mapping_inputs or {}).items()},
        # Inputs a scidb.Keep filtered: a call with no row left of one does
        # not run, even as_table (scifor.matlab_loop._delivery).
        "kept_inputs": sorted(state.kept_inputs or ()),
        # {param: "matlab" | "python"} — the chains the MATLAB loop runs once
        # per iteration (glue.fuse_glue decided: GlueFusion.per_combo). The
        # provenance side is already done (state.glue_virtual); this is purely
        # "which bodies to call in the loop". MATLAB installs exactly these,
        # so a chain can never run both before the loop and in it.
        "iteration_glue": {
            param: _glue_mod.chain_language(chain)
            for param, chain in sorted((state.per_combo_glue or {}).items())
        },
        # {param: "matlab" | "python"} — PathInput-fed chains, run once per
        # distinct path in the loop through scifor's _input_transforms.
        "path_glue": path_glue_languages,
    }


@matlab_entry
def apply_path_glue(handle, param, value):
    """Bridge entry, called by MATLAB once per combo: run a **Python**
    PathInput-fed glue chain on this combo's resolved path.

    ``+scidb/for_each.m`` installs a ``_input_transforms`` handle for each
    param ``for_each_prepare`` reported in ``path_glue`` as Python; the
    handle calls this with the path MATLAB resolved, and converts the return
    with ``scidb.internal.from_python``. The per-path cache is the run's
    ``glue.PerPathGlue`` (on the cached prepare state), so the chain runs once
    per distinct path — the same owner the Python run uses.

    Raises (a ``GlueError`` or the glue's own error) rather than returning a
    sentinel: MATLAB's loop records it as that combo's failure.
    """
    cached = _for_each_state_cache.get(int(handle))
    if cached is None:
        raise ValueError(
            f"apply_path_glue: handle {handle} not found in cache (the run "
            f"was already saved or freed)"
        )
    runners = getattr(cached["state"], "path_glue_runners", None) or {}
    runner = runners.get(str(param))
    if runner is None:
        raise KeyError(
            f"apply_path_glue: no Python PathInput glue on '{param}' for this "
            f"run (have {sorted(runners)})"
        )
    # A pathlib.Path, as PathInput.load gives the Python run's glue: one
    # Python glue body sees one type whichever runtime drives the loop.
    from pathlib import Path

    return runner(Path(str(value)))


def apply_iteration_glue(handle, param, value):
    """Bridge entry, called by MATLAB once per iteration: run a **Python**
    per-iteration glue chain on the value the function is about to receive.

    ``+scidb/for_each.m`` installs a ``_input_transforms`` handle for each
    param ``for_each_prepare`` reported in ``iteration_glue`` as Python. The
    handle converts MATLAB's value with ``scidb.internal.to_python`` (the
    conversion a save uses), calls this, and converts the return with
    ``scidb.internal.from_python`` (the conversion a load uses). The chain is
    applied by the run's ``glue.PerIterationGlue``: the same
    ``apply_glue_chain`` call, with the same row and schema-key contract, the
    Python loop makes.

    Raises (a ``GlueError`` or the glue's own error) rather than returning a
    sentinel: MATLAB's loop records it as that iteration's failure.
    """
    cached = _for_each_state_cache.get(int(handle))
    if cached is None:
        raise ValueError(
            f"apply_iteration_glue: handle {handle} not found in cache (the "
            f"run was already saved or freed)"
        )
    runners = getattr(cached["state"], "iteration_glue_runners", None) or {}
    runner = runners.get(str(param))
    if runner is None:
        raise KeyError(
            f"apply_iteration_glue: no Python per-iteration glue on '{param}' "
            f"for this run (have {sorted(runners)})"
        )
    return runner(value)


def _merge_output_tables(dfs: list, output_names: list):
    """MATLAB's per-output result tables -> the ONE result table the save
    path reads, outer-merged on their shared metadata columns.

    A combination missing from one output's table was skipped for that
    output only (for_columns split: no data, or the group raised; the MATLAB
    loop already logged why). Its cell becomes ``scifor.outputs.NoOutput(
    "skipped")`` so the save writes no record there, rather than the NaN the
    merge would leave, which would save as a record. A None or empty table
    is an output skipped everywhere. Positions in ``dfs`` match
    ``output_names``.
    """
    import pandas as pd
    from scifor.outputs import NoOutput

    from scidb.model.log import Log as _Log

    present = [
        (i, df) for i, df in enumerate(dfs) if isinstance(df, pd.DataFrame) and len(df)
    ]
    if not present:
        return pd.DataFrame()
    flags = {i: f"__present_{i}" for i, _ in present}
    result = None
    for i, df in present:
        tagged = df.assign(**{flags[i]: True})
        if result is None:
            result = tagged
            continue
        shared = [
            c for c in result.columns if c in tagged.columns and c not in flags.values()
        ]
        if shared:
            result = result.merge(tagged, on=shared, how="outer")
        else:
            # No shared columns to merge on; fall back to row-wise concat.
            result = pd.concat([result, tagged], axis=1)
    for i, name in enumerate(output_names):
        if i in flags:
            absent = result[flags[i]].isna()
            if not absent.any() or name not in result.columns:
                continue
            col = result[name].astype(object)
            col[absent] = [NoOutput("skipped") for _ in range(int(absent.sum()))]
            result[name] = col
            _Log.info(
                f"[bridge] {name}: skipped at {int(absent.sum())} of "
                f"{len(result)} combination(s) (absent from MATLAB's table)"
            )
        else:
            result[name] = [NoOutput("skipped") for _ in range(len(result))]
            _Log.info(f"[bridge] {name}: skipped at every combination")
    return result.drop(columns=list(flags.values()))


@matlab_entry
def for_each_describe_loaded_input(val):
    """Describe one ``loaded_inputs`` value so MATLAB can rebuild the
    matching MATLAB-side scifor wrapper.

    Python's ``_for_each_prepare`` returns ``loaded_inputs`` with values
    that may be:
      - pandas DataFrame
      - scifor.Fixed (wrapping a DataFrame plus fixed_metadata)
      - scifor.ColumnSelection (wrapping a DataFrame plus column names)
      - scifor.Merge (wrapping multiple DataFrames or wrappers)
      - PerComboLoader / PerComboLoaderMerge (already rejected upstream)
      - any other constant value

    MATLAB's ``+scifor/for_each.m`` expects the MATLAB classdef versions
    of these wrappers (with MATLAB tables inside). This helper produces a
    kind-tagged dict that MATLAB can switch on, with DataFrames left as
    Python objects (so MATLAB's ``from_python`` converts them to MATLAB
    tables on the other side of the bridge crossing).
    """
    import pandas as pd
    from scifor.colname import ColName as _SciforColName
    from scifor.column_selection import ColumnSelection as _SciforColSel
    from scifor.fixed import Fixed as _SciforFixed
    from scifor.merge import Merge as _SciforMerge
    from scifor.pathinput import PathInput as _SciforPathInput

    if isinstance(val, pd.DataFrame):
        return {"kind": "dataframe", "data": val}
    if isinstance(val, _SciforColName):
        # _convert_inputs only ever leaves a deferred (no-arg) ColName in
        # loaded_inputs (static ColName(MyVar) was resolved to a string).
        # MATLAB rebuilds scifor.ColName() to substitute the current column.
        return {"kind": "colname"}
    if isinstance(val, _SciforFixed):
        return {
            "kind": "fixed",
            "inner": for_each_describe_loaded_input(val.data),
            "fixed_metadata": dict(val.fixed_metadata),
        }
    if isinstance(val, _SciforColSel):
        from scifor.column_selection import groups_to_wire

        desc = {
            "kind": "column_selection",
            "inner": for_each_describe_loaded_input(val.data),
            "columns": list(val.columns),
            "iterate": bool(getattr(val, "iterate", False)),
        }
        if val.groups is not None:
            desc["groups"] = groups_to_wire(val.groups)
        return desc
    if isinstance(val, _SciforMerge):
        return {
            "kind": "merge",
            "tables": [for_each_describe_loaded_input(t) for t in val.tables],
            "name": val.name,
            "how": val.how,
        }
    if isinstance(val, _SciforPathInput):
        # PathInput is resolved per-combo by MATLAB's +scifor/for_each.m
        # via _resolve_pathinput=true. Ship the whole to_spec() so MATLAB
        # rebuilds a matching scifor.PathInput — aliases and key_regex included.
        return {"kind": "pathinput", "spec": val.to_spec()}
    from scifor import PathOutput as _SciforPathOutput

    if isinstance(val, _SciforPathOutput):
        # PathOutput crosses as its template; the ACTUAL per-combo values
        # come from prepare's ``resolved_path_outputs`` (Python pre-resolves
        # so injected branch_param placeholder keys never cross the bridge).
        # MATLAB rebuilds scifor.PathOutput(template) as the fallback for
        # pure-MATLAB resolution.
        return {"kind": "path_output", "template": str(val.template), "name": val.name,
                "formats": list(val.formats)}
    return {"kind": "raw", "value": val}


def _new_run_recorder(fn_name, locations, where, skip_computed, save):
    from scidb.run import external_loop

    return external_loop.RunRecorder(
        str(fn_name),
        locations=locations,
        where=where,
        # on_error is MATLAB's own option; it never reaches prepare.
        on_error=None,
        skip_computed=bool(skip_computed),
        save=bool(save),
        language="matlab",
    )


def _loop_mark() -> int:
    from scifor import matlab_loop

    return matlab_loop.last_token()


def _observe_matlab_loop(recorder, loop_mark: int) -> bool:
    """Feed *recorder* the events of the MATLAB loop that ran since
    *loop_mark*. False when no loop reached its summary (nothing ran, or the
    loop raised): there is then no run to record."""
    from scifor import matlab_loop

    events = matlab_loop.take_run_events_after(int(loop_mark))
    for info in events:
        recorder.observe(info)
    return bool(events)


@matlab_entry
def for_each_save(
    handle,
    result_dataframes,
    save: bool = True,
    introspect: bool = False,
    loop_error=None,
    loop_error_id=None,
):
    """Bridge entry: run scidb.for_each's save phase, then end the run
    (its summary and its ended row, scidb.provenance.run_lifecycle).

    Parameters
    ----------
    handle : int
        Handle returned by ``for_each_prepare``. Consumed (cache entry is
        freed regardless of success or failure).
    result_dataframes : list[pandas.DataFrame]
        One DataFrame per output, in the same order as the
        ``output_class_names`` passed to ``for_each_prepare``. Each carries
        the metadata columns from MATLAB's ``+scifor/for_each.m`` plus
        one column named for that output.  When there is only one output,
        a single DataFrame may be passed (a length-1 list also works).
    save : bool
        If False, run the save phase with ``save=False`` (schema restore
        still happens; no records are written).
    introspect : bool
        If True, append introspection columns to the returned DataFrame
        (_record_id_*, _branch_params_*, _call_id, _config_keys, _where).
        _branch_params_* and _config_keys are JSON strings for MATLAB
        compatibility; all other introspect columns are plain strings.
    loop_error : str or None
        The message of the error MATLAB's loop raised, when this is the
        cleanup call after it: the run's ended row then says *failed*.
    loop_error_id : str or None
        That error's identifier. ``scifor:``, ``scidb:`` and ``scistack:``
        ones are refusals that say what to change (``classify_blame.m``).

    Returns
    -------
    pandas.DataFrame
        The merged result table, with one row per combo and metadata +
        output columns. Same shape Python's ``scidb.for_each`` returns.
    """
    cached = _for_each_state_cache.pop(int(handle), None)
    if cached is None:
        raise ValueError(
            f"for_each_save: handle {handle} not found in cache "
            f"(already freed or never registered)"
        )

    # The run's record. Its summary only when the MATLAB loop reached its
    # summary (a cleanup call after nothing ran, or after the loop raised,
    # writes none); its ended row always, whatever the save does. Written
    # after the save, like the Python path.
    recorder = cached.get("run_recorder")
    loop_ran = recorder is not None and _observe_matlab_loop(recorder, cached.get("loop_mark", 0))
    error: "BaseException | None" = None
    if loop_error:
        from scifor.failures import SetupError

        refused = str(loop_error_id or "").startswith(("scifor:", "scidb:", "scistack:"))
        error = (SetupError if refused else RuntimeError)(str(loop_error))
    try:
        return _save_matlab_results(
            handle, cached, recorder if loop_ran else None, result_dataframes, save, introspect
        )
    except BaseException as exc:
        error = exc
        raise
    finally:
        _end_matlab_run(handle, cached, recorder, loop_ran, error)


def _end_matlab_run(handle, cached: dict, recorder, loop_ran: bool, error) -> None:
    """Write a MATLAB run's summary and its ended row
    (scidb.provenance.run_lifecycle). Never raises."""
    from scidb.model.log import Log

    if recorder is None:
        return
    state = cached["state"]
    if not loop_ran and error is None and state.full_combos:
        Log.debug(f"[bridge] handle={handle}: no loop ran and nothing went wrong; no run summary")
        recorder.end(error)
        return
    # A loop that never reached its summary had 0 combinations to run, or was
    # cut short (it raised, Ctrl-C): each is a run that says what it did.
    Log.debug(
        f"[bridge] handle={handle}: ending run={recorder.run_id} loop_ran={loop_ran} "
        f"(error={type(error).__name__ if error else None})"
    )
    recorder.finish(
        _run_db(cached.get("db")),
        output_types=state.output_types,
        up_to_date=state.skip_computed_count,
        error=error,
    )


def for_each_end(handle) -> bool:
    """Bridge entry: end a prepared MATLAB run that never reached
    :func:`for_each_save`. ``+scidb/for_each.m`` calls it from an
    ``onCleanup``, so it runs on every way out of the function: after a
    normal save it finds the handle consumed and does nothing; after a
    Ctrl-C (or a MATLAB error before the save) it frees the prepared state
    and writes the run's ended row as **cancelled** — MATLAB cannot tell the
    cleanup which of the two it was, and the run stopped before its save
    either way. True when it ended a run. Never raises."""
    from scidb.model.log import Log

    try:
        cached = _for_each_state_cache.pop(int(handle), None)
        if cached is None:
            Log.debug(f"[bridge] for_each_end: handle={handle} already consumed by for_each_save")
            return False
        recorder = cached.get("run_recorder")
        Log.warn(
            f"[bridge] for_each_end: handle={handle} run="
            f"{getattr(recorder, 'run_id', None)}: for_each.m stopped before its save "
            f"(Ctrl-C, or an error before the save) — recording the run as cancelled"
        )
        _end_matlab_run(
            handle, cached, recorder, False,
            KeyboardInterrupt("for_each.m stopped before its save"),
        )
        return True
    except Exception as exc:  # a cleanup must never raise into MATLAB
        Log.warn(f"[bridge] for_each_end: handle={handle}: {type(exc).__name__}: {exc}")
        return False


def _run_db(db):
    """The database a MATLAB run records its lifecycle in: the one it was
    given, else the configured one (None when there is none)."""
    if db is not None:
        return db
    from scidb.store.database import database_or_none

    return database_or_none()


def _blank_keys_as_none(df, schema_keys):
    """*df* with every empty array in a schema-key column as ``None``.

    A combination that leaves a key blank goes to MATLAB as JSON ``null``,
    which MATLAB reads as ``[]`` and hands back. ``None`` is Python's one
    spelling of "not recorded" (``scidb.store.unrecorded``). 2026-12-26:
    ``RenamedEMG`` was saved at ``trial='[]'``."""
    import pandas as pd
    from scidb.model.log import Log as _Log

    def empty(value) -> bool:
        return not isinstance(value, (str, bytes)) and hasattr(value, "__len__") and len(value) == 0

    if not isinstance(df, pd.DataFrame):
        return df
    found = {}
    for key in schema_keys:
        if key in df.columns and df[key].dtype == object:
            blank = [empty(v) for v in df[key]]
            if any(blank):
                found[key] = pd.Series(
                    [None if b else v for v, b in zip(df[key], blank)], index=df.index, dtype=object
                )
    if found:
        _Log.info(f'[bridge] blank key value(s) from MATLAB read as "not recorded": {sorted(found)}')
        df = df.assign(**found)
    return df


def _save_matlab_results(handle, cached: dict, recorder, result_dataframes, save, introspect):
    """:func:`for_each_save`'s save phase. *recorder*: the run's, when its
    MATLAB loop reached its summary, else None."""
    import pandas as pd
    from scidb.run import external_loop
    from scifor.foreach import spread_nested_results as _spread_nested_results

    state = cached["state"]
    inputs = cached["inputs"]
    outputs = cached["outputs"]
    db = cached["db"]
    rid_rename_map = cached.get("rid_rename_map", {})
    # The loop is over: report each Python PathInput glue's paths vs combos.
    for _runner in (getattr(state, "path_glue_runners", None) or {}).values():
        _runner.log_summary()
    # ... and what each Python per-iteration glue cost.
    for _runner in (getattr(state, "iteration_glue_runners", None) or {}).values():
        _runner.log_summary()

    # Reverse the bridge-boundary sanitization on the way back: MATLAB
    # produced result tables whose columns include the sanitized combo handle
    # (``x__combo``); Python's save path (state.bindings, _save_results)
    # expects ``__combo`` to find each row's Selection.
    reverse_map = {v: k for k, v in rid_rename_map.items()}

    # Merge per-output DataFrames into the single result_tbl shape that
    # _for_each_save_resolved expects (matching what Python's scifor
    # returns when called with output_names).
    if isinstance(result_dataframes, pd.DataFrame):
        dfs = [result_dataframes]
    else:
        # Positions stay aligned with state.output_names: a None (nothing
        # returned for that output) is handled by _merge_output_tables.
        dfs = list(result_dataframes)
    dfs = [_blank_keys_as_none(df, state.current_schema_keys or []) for df in dfs]

    if reverse_map:
        dfs = [
            df.rename(
                columns={c: reverse_map[c] for c in df.columns if c in reverse_map}
            )
            if isinstance(df, pd.DataFrame)
            else df
            for df in dfs
        ]

    if not any(df is not None for df in dfs):
        result_tbl = pd.DataFrame()
    elif len(dfs) == 1:
        result_tbl = dfs[0]
    else:
        result_tbl = _merge_output_tables(dfs, list(state.output_names))

    from scidb.model.log import Log as _Log

    # MATLAB's loop always runs in nested mode (+scidb/for_each.m passes
    # _nest_table_outputs=true), so each output cell holds the combo's whole
    # return value. Python's loop would now decide whether a returned table's
    # ROWS are separately addressed (it carries a schema key the combo did
    # not pin) — that decision lives in scifor, and applying it here is what
    # keeps the two languages filing a labelled table identically. Before
    # this call a 73-row (subject, session) table saved as ONE dataset-level
    # record on the MATLAB path (scistack.log 2026-09-15 19:16).
    #
    # Single-output runs only. scifor's spread lays every output's columns
    # flat side by side, and _save_results then files ALL data columns under
    # EACH output — Python's multi-table-output limitation. The nested path
    # keeps each MATLAB output's table separate, so it stays in force there
    # rather than importing that limitation.
    nested_shape = result_tbl.shape
    # A custom-serialized (to_db/from_db) output's table is ONE record's
    # stored form, never rows to spread — whatever columns it has. Same rule
    # as BaseVariable.save's custom path, which never auto-distributes.
    from scidb.store.database import DatabaseManager as _DM

    codec_output = len(outputs) == 1 and _DM._has_custom_serialization(
        outputs[0] if isinstance(outputs[0], type) else type(outputs[0])
    )
    if codec_output:
        _Log.info(
            f"[bridge] for_each_save: {state.output_names[0]} has custom "
            f"to_db/from_db — each output table is one record, not spread"
        )
    if len(state.output_names) == 1 and not codec_output:
        result_tbl = _spread_nested_results(
            result_tbl,
            list(state.output_names),
            list(state.current_schema_keys or []),
        )
    elif len(state.output_names) > 1:
        _Log.info(
            f"[bridge] for_each_save: {len(state.output_names)} outputs — spread "
            f"rule not applied (single-output runs only); each output's table "
            f"is saved whole per combination"
        )

    _Log.info(
        f"[bridge] for_each_save: handle={handle}, "
        f"nested shape={nested_shape}, "
        f"result_tbl shape={result_tbl.shape}, "
        f"columns={list(result_tbl.columns)}"
    )

    # The run's recorder, when the MATLAB loop reached its summary: the save
    # writes `_run` under the run's id (scidb.run.foreach_save). for_each_save
    # writes the summary and the ended row afterwards (_end_matlab_run).
    if recorder is not None:
        state.run_recorder = recorder
    save_db = db if db is not None and not isinstance(db, type(None)) else None
    result_tbl = external_loop.save_resolved(
        state=state,
        result_tbl=result_tbl,
        # state.inputs, not the cached spec: prepare folded any constant-fed
        # glue chain into the values (the version keys keep the RAW value and
        # the glue's identity). Same rule as scidb.for_each's own save call.
        inputs=state.inputs if state.inputs is not None else inputs,
        outputs=outputs,
        save=bool(save),
        db=save_db,
    )

    if introspect and result_tbl is not None and not result_tbl.empty:
        import json as _json

        from scidb.run import external_loop

        cached_where = cached.get("where")
        result_tbl = external_loop.apply_introspect(result_tbl, state, cached_where)
        # Serialize dict-valued columns to JSON strings for MATLAB compatibility.
        for col in list(result_tbl.columns):
            if col.startswith("_branch_params_"):
                result_tbl[col] = result_tbl[col].apply(
                    lambda x: _json.dumps(x) if isinstance(x, dict) else str(x)
                )
        # _where is None when for_each ran without a where= filter. A Python
        # None crosses the bridge as an unconvertible cell, so MATLAB's
        # ``string(result.("_where")(1))`` raises MustBeConvertibleCellArray.
        # Coerce None -> "" so the column is a uniform string the empty-filter
        # introspect tests (and MATLAB consumers) can read directly.
        if "_where" in result_tbl.columns:
            result_tbl["_where"] = result_tbl["_where"].apply(
                lambda x: "" if x is None else str(x)
            )

    return result_tbl


def run_failure_group_json(exc, fn_name: str) -> str:
    """The run-level failure group (JSON) of a Python exception that escaped
    ``for_each_save`` into MATLAB, e.g. an ``OutputSaveError``.

    The MATLAB twin of the GUI's ``RunFailures.add_exception``: the same
    ``FailureGroup.to_dict`` shape with ``count=1``, so ``blame`` and any
    ``remedy`` (the GUI popup) reach a MATLAB run's ``.done`` marker exactly
    as they reach a Python run's ``run_done``. ``+scidb/for_each.m`` adds it
    to ``iteration_tally`` and rethrows the original error. Returns ``""``
    when *exc* is not a Python exception (nothing to describe).
    """
    import json

    from scidb.model.log import Log
    from scifor.failures import FailureGroup, run_failure

    if not isinstance(exc, BaseException):
        Log.debug(f"run_failure_group_json: {type(exc).__name__} is not an exception")
        return ""
    group = {**FailureGroup(example=run_failure(exc, fn_name=str(fn_name))).to_dict(), "count": 1}
    Log.debug(
        f"run_failure_group_json: {type(exc).__name__} in {fn_name} -> "
        f"blame={group['blame']} remedy={(group.get('remedy') or {}).get('kind')}"
    )
    return json.dumps(group, default=str)


@matlab_entry
def normalize_stat_result(
    json_str: str,
    report_path: str = "",
    fn_name: str = "stat_fn",
) -> str:
    """Bridge entry: canonicalize a MATLAB stat_ result into the stored
    JSON payload — the exact bytes the Python stat_ wrapper would store for
    the same result (``scidb.run.foreach.normalize_stat_payload``).

    MATLAB's ``jsonencode`` differs from Python's ``json.dumps`` (key order,
    float formatting), so the MATLAB stat_ wrapper jsonencode's the user's
    struct and routes it through here; skip_computed's content identity
    across the two languages depends on this single normalization point.
    ``report_path`` is "" for none (draft or no PathOutput).
    """
    from scidb.run.foreach import normalize_stat_payload

    return normalize_stat_payload(
        str(json_str),
        str(report_path) or None,
        fn_name=str(fn_name),
    )


def pathinput_project_root() -> str:
    """Return ``scifor.project_root()`` (the pinned root, else the cwd) as a
    string, so MATLAB reads the one owner of the project root rather than
    deriving its own."""
    from scifor.project.root import project_root

    return str(project_root())


def set_pathinput_project_root(root) -> str:
    """Bridge entry: pin the directory rootless PathInputs resolve against.

    A ``PathInput`` declared with no ``root_folder`` resolves relative paths
    against ``scifor.project_root()``, which is the **cwd** unless pinned.
    Under MATLAB the cwd is wherever the user's MATLAB is sitting -- for a
    GUI-generated command, a temp script directory -- so it names the wrong
    folder, and every relative template misses.

    The caller knows the project; the cwd does not. ``+scidb/entities.m``
    calls this with the project root it was given, and the GUI's generated
    command emits it in the preamble so the guarantee holds even for a
    project with no entities file.

    Note this pins *resolution* only -- it does NOT put the root into
    ``root_folder``, which is part of a PathInput's recorded identity. The
    GUI used to rewrite ``root_folder`` here instead, which made a run
    recorded from the GUI un-matchable against its own declaration and grew
    an ``__unresolved__`` ghost node on the canvas; see
    ``scifor.project.root.set_project_root``.
    """
    from scidb.model.log import Log
    from scifor.project.root import set_project_root

    resolved = set_project_root(str(root) if root is not None else None)
    Log.info(
        "[pathinput] MATLAB pinned the PathInput project root to %s",
        resolved,
        layer="matlab",
    )
    return str(resolved) if resolved is not None else ""


def load_entities(project_start=None) -> dict:
    """The project's TOML entities file, flattened for MATLAB marshaling.

    MATLAB has no TOML reader, so ``+scidb/entities.m`` gets the
    declarations through here and rebuilds them as MATLAB
    ``scidb.Parameter``/``scidb.PathInput`` objects. Only plain
    dicts/lists/scalars cross the bridge -- handing MATLAB the constructed
    Python objects would give it Python proxies, not the MATLAB classes
    ``scidb.for_each`` expects.

    ``root_folder`` is ``None`` when unset (MATLAB reads that as ``[]``),
    never ``""``, so "no root" stays distinguishable from "rooted at the
    empty string".

    Returns ``{path, variables, parameters, path_inputs, errors}``. Errors
    are pre-rendered strings: MATLAB shows them as warnings, and a rejected
    entry must be visible there too, not only in the GUI.
    """
    import json
    from pathlib import Path

    from scidb import entities
    from scidb.model.log import Log
    from scifor.project.root import project_root

    result = entities.load_for_project(project_start)

    # Loading a project's entities is also the moment MATLAB tells Python
    # which project is running, so pin scifor's PathInput resolution base
    # here. Any script that calls scidb.entities(PROJECT_ROOT) -- generated
    # or hand-written -- then resolves a rootless PathInput against that
    # project instead of MATLAB's cwd, with no second call to remember.
    # The folder MATLAB names IS the project root -- whether or not it holds a
    # config (scifor.project_root: no walking up to a pyproject.toml). With no
    # folder named there is nothing better than the cwd, which is what an
    # unpinned root already means, so nothing is pinned.
    if project_start is not None:
        set_pathinput_project_root(Path(str(project_start)))

    def _arms(obj):
        alternatives = getattr(obj, "alternatives", None)
        return list(alternatives) if alternatives is not None else [obj]

    path_inputs = {}
    for name, obj in result.path_inputs.items():
        path_inputs[name] = [
            {
                "template": getattr(arm, "path_template", ""),
                "root_folder": (
                    str(arm.root_folder)
                    if getattr(arm, "root_folder", None) is not None
                    else None
                ),
                # JSON text, not a dict: a dict crosses the bridge as a
                # struct, and a canonical such as "01" is not a field name.
                # +scifor/PathInput.m takes the text as-is ("" = none).
                "aliases_json": (
                    json.dumps(arm.aliases) if getattr(arm, "aliases", None) else ""
                ),
                # JSON text for symmetry with aliases ("" = none); MATLAB
                # jsondecodes it into the struct +scifor/PathInput.m takes
                # (its fields are placeholder names, so a struct is safe).
                "key_regex_json": (
                    json.dumps(arm.key_regex) if getattr(arm, "key_regex", None) else ""
                ),
            }
            for arm in _arms(obj)
        ]

    payload = {
        "path": str(result.path),
        "variables": list(result.variables),
        "parameters": {
            name: list(param.values) for name, param in result.parameters.items()
        },
        "path_inputs": path_inputs,
        "errors": [err.describe() for err in result.errors],
    }
    if not str(result.path):
        # ``EntitiesFile(path=Path())`` -- no project config was found from
        # the starting point, so nothing was loaded. This used to print as
        # "from ." at INFO, which is only legible if you know it is
        # str(Path()), and it is exactly what a generated script that
        # forgot to pass its project root produces.
        Log.warn(
            "[entities] MATLAB load found NO entities file: no project config "
            "at the project root %s (project_start=%r, cwd=%s). Declared "
            "Parameters/PathInputs will not be in scope; pass the project "
            "root as scidb.entities(PROJECT_ROOT).",
            Path(project_start) if project_start is not None else project_root(),
            project_start,
            Path.cwd(),
            layer="matlab",
        )
    else:
        Log.info(
            "[entities] MATLAB load: %d variable(s), %d parameter(s), %d path "
            "input(s), %d rejected, from %s",
            len(payload["variables"]),
            len(payload["parameters"]),
            len(payload["path_inputs"]),
            len(payload["errors"]),
            payload["path"],
            layer="matlab",
        )
    return payload


def ensure_variable_classdefs(names, project_start=None) -> dict:
    """Bridge entry: write MATLAB classdef stubs for declared variables that
    have none, and report where they went.

    ``+scidb/entities.m`` calls this with the names MATLAB itself could not
    resolve (``exist(name, 'class') ~= 8``) -- the decision of *which* names
    need a file is MATLAB's, because MATLAB's path is the only authority on
    what already resolves. See ``scimatlab.stubs``.

    ``names`` arrives from MATLAB as a cell of char/string; each entry is
    stringified here so both marshal correctly.
    """
    from scidb.model.log import Log
    from scimatlab.stubs import write_variable_classdefs

    raw = list(names) if names is not None else []
    wanted = [str(n) for n in raw]
    # Both sides of the marshalling boundary, because a MATLAB `string` vs
    # `char` mismatch mangles a name *here* and nowhere downstream can tell
    # that from a name that arrived wrong. Only logged when str() actually
    # changed something, so the common case stays quiet.
    changed = [(a, b) for a, b in zip(raw, wanted) if not isinstance(a, str) or a != b]
    if changed:
        Log.debug(
            "[bridge] ensure_variable_classdefs marshalled %s",
            "; ".join(f"{a!r} -> {b!r}" for a, b in changed),
            layer="matlab",
        )
    return write_variable_classdefs(wanted, project_start=project_start)



@matlab_entry
def save_batch_bridge(
    type_name,
    data_values,
    metadata_keys,
    metadata_columns,
    common_metadata=None,
    db=None,
    row_heights=None,
):
    """Bridge function for MATLAB save_from_table.

    Accepts columnar data (one list per column) from MATLAB and assembles
    the (data_value, metadata_dict) tuples that DatabaseManager.save_batch()
    expects.  This avoids per-row MATLAB↔Python round-trips.

    Parameters
    ----------
    type_name : str
        Variable class name (e.g. "StepLength").
    data_values : list, numpy array, or pandas DataFrame
        One data value per row, or a bulk DataFrame/array when row_heights
        is provided (Strategy A / vertcat mode from MATLAB).
    metadata_keys : list of str
        Metadata column names, same order as metadata_columns.
    metadata_columns : list of (list or numpy array)
        One inner list/array per metadata key, each with one value per row.
    common_metadata : dict or None
        Extra metadata applied to every row.
    db : DatabaseManager or None
        Optional database; uses global default when None.
    row_heights : numpy array or None
        When provided, data_values is a bulk structure (DataFrame or ndarray)
        and row_heights[i] is the number of rows that belong to record i.
        Python splits it back into N per-record slices (zero-copy views).
        None = legacy per-row list mode (backward-compatible).

    Returns
    -------
    list of str
        Record IDs for each saved row.
    """
    import time as _time

    import numpy as np
    import pandas as pd
    from scidb.store.database import get_database
    from scidb.model.log import Log
    from scidb.model.variable import BaseVariable

    cls = BaseVariable.get_subclass_by_name(type_name)
    if cls is None:
        raise ValueError(
            f"Variable type '{type_name}' is not registered. "
            f"Call scidb.register_variable('{type_name}') first."
        )

    t_start = _time.perf_counter()

    _db = db if db is not None and not isinstance(db, type(None)) else get_database()
    common = dict(common_metadata) if common_metadata else {}
    keys = list(metadata_keys)

    # Determine how to build data_list from data_values.
    t_split = 0.0
    bulk_mode = "list"

    heights_arr = None
    if row_heights is not None and not isinstance(row_heights, type(None)):
        heights_arr = np.asarray(row_heights, dtype=int).ravel()

    if heights_arr is not None and isinstance(data_values, pd.DataFrame):
        # Strategy A result: bulk DataFrame → split into N per-record DataFrames.
        # reset_index(drop=True) normalises the index to 0..height-1 on every
        # slice so canonical_hash produces the same result as the per-row path
        # (which always received a freshly constructed DataFrame with index [0]).
        offsets = np.concatenate([[0], np.cumsum(heights_arr)])
        _t = _time.perf_counter()
        data_list = [
            data_values.iloc[int(offsets[i]) : int(offsets[i + 1])].reset_index(
                drop=True
            )
            for i in range(len(heights_arr))
        ]
        t_split = _time.perf_counter() - _t
        bulk_mode = "vertcat_df"
    elif heights_arr is not None and isinstance(data_values, np.ndarray):
        # Strategy A result: bulk ndarray → split into N row-slice views.
        offsets = np.concatenate([[0], np.cumsum(heights_arr)])
        _t = _time.perf_counter()
        data_list = [
            data_values[int(offsets[i]) : int(offsets[i + 1])]
            for i in range(len(heights_arr))
        ]
        t_split = _time.perf_counter() - _t
        bulk_mode = "vertcat_arr"
    elif hasattr(data_values, "tolist"):
        # Numpy array (isnumeric fast path or Strategy B flatten result).
        # atleast_1d: a ONE-row MATLAB column crosses as a scalar, so
        # py.numpy.array makes a 0-d array whose tolist() is a bare number.
        data_list = np.atleast_1d(data_values).tolist()
        bulk_mode = "numpy_list"
    else:
        # Plain Python list (Strategy B split_flat_to_lists, Strategy C,
        # string/cellstr paths, or datetime_to_python's Timestamps — never
        # .item()'d: a datetime64's item() is a bare int).
        from scicanonicalhash import is_datetime_value as _is_dt

        data_list = [
            v.item() if hasattr(v, "item") and not _is_dt(v) else v
            for v in data_values
        ]

    meta_lists = []
    for j in range(len(keys)):
        col = metadata_columns[j]
        if isinstance(col, str):
            # Joined string from MATLAB (record-separator delimited)
            meta_lists.append(col.split("\x1e"))
        elif isinstance(col, (bool, int, float)):
            # One-row numeric column: number_to_python sends the scalar.
            meta_lists.append([col])
        elif hasattr(col, "tolist"):
            # atleast_1d: a one-row numeric column arrives as a 0-d array.
            meta_lists.append(np.atleast_1d(col).tolist())
        else:
            meta_lists.append([v.item() if hasattr(v, "item") else v for v in col])

    n = len(data_list)
    data_items = []
    for i in range(n):
        meta = dict(common)
        for j, key in enumerate(keys):
            meta[key] = meta_lists[j][i]
        data_items.append((data_list[i], meta))

    t_convert = _time.perf_counter()
    Log.debug(
        f"[timing] save_batch_bridge({type_name}): n={n}, mode={bulk_mode}, "
        f"split={t_split:.3f}s, assembly={t_convert - t_start - t_split:.3f}s"
    )

    # save_batch returns None in the slot of any record it skipped (schema-
    # incompatible). Emit an empty string for those so the newline-delimited
    # result stays row-aligned with the input on the MATLAB side.
    _rids = _db.save_batch(cls, data_items)
    result = "\n".join(r if isinstance(r, str) else "" for r in _rids)

    Log.info(
        f"[timing] save_batch_bridge({type_name}): n={n}, mode={bulk_mode}, "
        f"split={t_split:.3f}s, total={_time.perf_counter() - t_start:.3f}s"
    )
    return result


# ---------------------------------------------------------------------------
# Batch cache — keeps data/py_vars in Python so they never cross to MATLAB's
# proxy layer.  MATLAB accesses individual items via get_batch_item().
# ---------------------------------------------------------------------------

_batch_cache = {}
_batch_id_counter = 0


def _cache_batch(data_list, py_vars_list):
    """Store data and py_vars lists server-side, return an integer handle."""
    global _batch_id_counter
    bid = _batch_id_counter
    _batch_id_counter += 1
    _batch_cache[bid] = (data_list, py_vars_list)
    return bid


@matlab_entry
def get_batch_item(batch_id, index):
    """Return (data, py_var) for one element from a cached batch."""
    data_list, py_vars_list = _batch_cache[int(batch_id)]
    i = int(index)
    return data_list[i], py_vars_list[i]



def codec_storage_columns(type_name: str, db=None) -> list:
    """The stored data columns of a MATLAB codec variable (custom
    ``to_db``/``from_db``), in stored order.

    ``+scidb/for_each.m`` loads such an input as one row per STORED row (the
    surrogate's pass-through ``from_db`` returns the record's table, which the
    spread load lays out row by row). To hand each call the decoded object it
    groups rows by record id and calls ``from_db`` on these columns only —
    every other column of the loaded table is metadata. Owner of the column
    list: ``DatabaseManager.stored_data_columns``.
    """
    from scidb.store.database import get_database
    from scidb.model.variable import BaseVariable

    cls = BaseVariable.get_subclass_by_name(type_name)
    if cls is None:
        return []
    _db = db if db is not None and not isinstance(db, type(None)) else get_database()
    return _db.stored_data_columns(cls.table_name())



@matlab_entry
def get_batch_data_item(batch_id, index):
    """Return just the data for one element from a cached batch."""
    data_list, _ = _batch_cache[int(batch_id)]
    return data_list[int(index)]


def free_batch(batch_id):
    """Release a cached batch."""
    _batch_cache.pop(int(batch_id), None)


def _json_arrays(value):
    """``json.dumps(default=)`` for a struct (dict) cell on its way to MATLAB:
    a numpy array as a list, a numpy scalar as its Python value. MATLAB's
    ``jsondecode`` turns the list back into a numeric vector.

    Anything else is refused, as json would: a cell that reaches MATLAB as
    text it cannot decode becomes an empty struct there, without an error.
    """
    import numpy as np

    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, np.generic):
        return value.item()
    raise TypeError(
        f"Object of type {type(value).__name__} is not JSON serializable"
    )


@matlab_entry
def wrap_batch_bridge(py_vars_list):
    """Extract all fields from a list of BaseVariables into bulk format.

    Scalar fields are packed into newline-joined strings and metadata into
    a single JSON string.  The ``py_vars`` list is returned directly so
    MATLAB can convert it to a cell array in one call.  When all data
    values are scalars (int/float), they are packed into a numpy array
    (``scalar_data``) for single-crossing transfer; otherwise data is
    stored in a Python-side cache for per-item access.

    Parameters
    ----------
    py_vars_list : list of BaseVariable
        Python BaseVariable instances to extract.

    Returns
    -------
    dict with keys:
        n              : int
        py_vars        : list  — BaseVariable objects for MATLAB cell() conversion
        batch_id       : int   — handle for get_batch_data_item (non-scalar only)
        record_ids     : str   — newline-joined
        content_hashes : str   — newline-joined
        json_meta      : str   — JSON array of metadata dicts
        scalar_data    : numpy.ndarray (optional) — present when all data are scalars
    """
    import json

    import numpy as np

    py_vars = list(py_vars_list) if not isinstance(py_vars_list, list) else py_vars_list
    n = len(py_vars)

    record_ids = []
    content_hashes = []
    meta_dicts = []
    branch_params_list = []
    data = []

    for v in py_vars:
        record_ids.append(v.record_id or "")
        content_hashes.append(v.content_hash or "")
        meta = v.metadata
        # A date key reaches MATLAB as its exact schema-key text, never a
        # Timestamp (not JSON, and a MATLAB datetime would lose the named zone).
        meta_dicts.append(datetime_keys_as_text(meta) if meta is not None else {})
        branch_params_list.append(json.dumps(v.branch_params or {}))
        data.append(v.data)

    # Cache data for non-scalar fallback access
    batch_id = _cache_batch(data, py_vars)

    result = {
        "n": n,
        "py_vars": py_vars,
        "batch_id": batch_id,
        "record_ids": "\n".join(record_ids),
        "content_hashes": "\n".join(content_hashes),
        "json_meta": json.dumps(meta_dicts),
        "json_branch_params": "\n".join(branch_params_list),
    }

    # Scalar fast path: pack all data into a single numpy array. numpy
    # scalars count: an integer record loads back as np.int64 (a BIGINT
    # column's .iloc), and without them here it took the per-item path,
    # where MATLAB's double() on a py.numpy.int64 is not guaranteed.
    if n > 0 and all(
        isinstance(d, (int, float, np.integer, np.floating)) for d in data
    ):
        result["scalar_data"] = np.array(data, dtype=float)

    # DataFrame fast path: concatenate same-schema DataFrames into one
    # so MATLAB converts a single large table instead of N small ones
    if n > 0 and "scalar_data" not in result:
        import pandas as pd

        if all(isinstance(d, pd.DataFrame) for d in data):
            first_cols = list(data[0].columns)
            if all(list(d.columns) == first_cols for d in data):
                row_counts = [len(d) for d in data]
                concat_df = pd.concat(data, ignore_index=True)

                # Optimize object-dtype columns containing numpy arrays
                # For variable-length arrays, flatten all data into a single array
                # and send size/offset info separately. This avoids N boundary
                # crossings in MATLAB (one per cell) by doing bulk transfer.
                from scidb.model.log import Log

                optimized_cols = []
                flattened_data = {}
                json_columns = []
                object_cols = [
                    col for col in concat_df.columns if concat_df[col].dtype == object
                ]
                Log.debug(
                    f"wrap_batch_bridge: found {len(object_cols)} object-dtype columns to check"
                )

                for col_name in concat_df.columns:
                    col = concat_df[col_name]
                    if col.dtype == object and len(col) > 0:
                        # Check if first non-null value is a numpy array
                        first_val = None
                        for val in col:
                            if val is not None:
                                first_val = val
                                break

                        if first_val is not None:
                            first_val_type = type(first_val).__name__
                            Log.debug(
                                f'wrap_batch_bridge: column "{col_name}" first value type: {first_val_type}'
                            )

                            if isinstance(first_val, dict):
                                # JSON/dict columns - serialize to JSON strings for fast transfer
                                # MATLAB will parse these back to structs automatically
                                Log.debug(
                                    f'wrap_batch_bridge: column "{col_name}" contains dicts, serializing to JSON...'
                                )
                                import json

                                # A struct column's fields load as numpy
                                # arrays (a DOUBLE[] field column), which
                                # json cannot write without _json_arrays.
                                concat_df[col_name] = [
                                    json.dumps(val, default=_json_arrays)
                                    if isinstance(val, dict)
                                    else val
                                    for val in col
                                ]
                                json_columns.append(col_name)
                                optimized_cols.append(col_name + " (JSON)")
                                Log.debug(
                                    f'wrap_batch_bridge: column "{col_name}" serialized to JSON strings'
                                )
                            elif isinstance(first_val, np.ndarray):
                                # Flatten array column: concatenate all arrays and store sizes
                                # This allows MATLAB to convert the entire column in 2 operations
                                # (one for flat data, one for sizes) instead of N operations
                                Log.debug(
                                    f'wrap_batch_bridge: flattening column "{col_name}"...'
                                )
                                arrays = [
                                    arr
                                    if isinstance(arr, np.ndarray)
                                    else np.array(arr)
                                    for arr in col
                                ]

                                # Get array sizes and flatten
                                sizes = np.array(
                                    [len(arr) for arr in arrays], dtype=np.int32
                                )
                                flat_data = (
                                    np.concatenate(arrays)
                                    if len(arrays) > 0
                                    else np.array([])
                                )

                                # Store flattened representation
                                flattened_data[col_name] = {
                                    "flat": flat_data,
                                    "sizes": sizes,
                                    "dtype": str(first_val.dtype),
                                }

                                # Mark column for reconstruction in MATLAB
                                concat_df[col_name] = ["__flattened__"] * len(col)

                                optimized_cols.append(col_name)
                                Log.debug(
                                    f'wrap_batch_bridge: column "{col_name}" flattened: '
                                    f"{len(flat_data)} total elements in {len(sizes)} arrays"
                                )

                if optimized_cols:
                    Log.info(
                        f"wrap_batch_bridge: optimized {len(optimized_cols)} array columns for MATLAB transfer: {optimized_cols[:5]}"
                    )
                    if flattened_data:
                        result["flattened_arrays"] = flattened_data
                    if json_columns:
                        result["json_columns"] = json_columns
                else:
                    Log.debug("wrap_batch_bridge: no array columns found to optimize")

                result["concat_df"] = concat_df
                result["concat_df_row_counts"] = np.array(row_counts, dtype=np.int64)

    return result


@matlab_entry
def load_and_extract(py_class, metadata_dict, version_id="latest", db=None, where=None):
    """Load all matching variables and extract fields in bulk.

    Combines load -> list -> wrap_batch_bridge in one Python call.
    The intermediate BaseVariable list and data arrays stay in Python
    (accessed later via get_batch_item).  Only lightweight strings/JSON
    cross back to MATLAB.

    Parameters
    ----------
    py_class : type
        BaseVariable subclass to load.
    metadata_dict : dict
        Metadata filter (values can be lists for "match any").
    version_id : str or int
        Version filter ('latest', 'all', or an integer).
    db : DatabaseManager or None
        Optional database; uses global default when None.
    where : Filter or None
        Optional where= filter (scidb.model.filters.Filter instance).

    Returns
    -------
    dict
        Same format as wrap_batch_bridge (with batch_id, no data/py_vars).
    """
    from scidb.store.database import get_database
    from scidb.model.exceptions import NotFoundError

    _db = db if db is not None and not isinstance(db, type(None)) else get_database()

    # scidb's load() raises NotFoundError when nothing matches. The MATLAB
    # caller (+scidb/BaseVariable.m) detects the no-match case via the n==0
    # sentinel in the returned dict and raises a clean ``scidb:NotFoundError``
    # itself. If the Python exception is allowed to cross the bridge it surfaces
    # in MATLAB as the opaque, generic ``MATLAB:Python:PyException`` instead,
    # breaking the documented error contract (and every verifyError test that
    # expects ``scidb:NotFoundError``). Convert it back to the empty-result
    # sentinel so MATLAB's n==0 branch fires.
    try:
        gen = _db.load(
            py_class, dict(metadata_dict), version_id=version_id, where=where
        )
        py_vars = list(gen)  # materializes entirely in Python
    except NotFoundError:
        py_vars = []
    return wrap_batch_bridge(py_vars)


@matlab_entry
def to_csv_bridge(type_name, filename, **kwargs):
    """Export a variable to CSV on behalf of MATLAB ``BaseVariable.to_csv``.

    MATLAB cannot dispatch the inherited ``to_csv`` *classmethod* on a Python
    surrogate **class object**: ``methods(py_class)`` omits it (it reflects only
    the metaclass's own methods, not classmethods accessible via the MRO) even
    though Python ``hasattr(py_class, 'to_csv')`` is True. So rather than calling
    ``py_class.to_csv(...)`` from MATLAB, MATLAB calls this module-level bridge —
    the same delegation pattern ``save``/``load`` already use (they route through
    ``save_batch_bridge``/``load_and_extract`` instead of the surrogate's
    classmethods).

    ``filename`` is positional; all load options (``where=``, ``version=``,
    ``db=``, and schema-key metadata filters) arrive as ``**kwargs`` and are
    forwarded verbatim to ``to_csv`` → ``export_csv``. Column selection
    (``MyVar["col"].to_csv``) is dispatched on a ``ColumnSelection`` *instance*
    in MATLAB, which works without this bridge.
    """
    cls = get_surrogate_class(type_name)
    cls.to_csv(str(filename), **kwargs)



# ---------------------------------------------------------------------------
# Calls MATLAB used to make straight into scidb with a converted value.
# They come through the bridge so the value arrives unboxed (.crossing): a
# datetime scalar from to_python.m is a DatetimeCrossing, which scidb does
# not know.
# ---------------------------------------------------------------------------


@matlab_entry
def save_variable_bridge(db, py_class, data, **kwargs):
    """``db.save_variable(py_class, data, **kwargs)`` for ``BaseVariable.save``
    (MATLAB); ``db`` None means the configured database."""
    from scidb.store.database import get_database

    _db = db if db is not None else get_database()
    return _db.save_variable(py_class, data, **kwargs)


@matlab_entry
def variable_filter(py_class, column, op, value):
    """The filter ``MyVar == value`` / ``MyVar("col") < value`` builds in MATLAB:
    a ``ColumnFilter`` when ``column`` is non-empty, else a ``VariableFilter``."""
    from scidb.model.filters import ColumnFilter, VariableFilter

    if column:
        return ColumnFilter(py_class, str(column), str(op), value)
    return VariableFilter(py_class, str(op), value)


@matlab_entry
def schema_key_filter(key, op, value):
    """``scidb.schema_key(KEY) <op> VALUE`` (MATLAB ``SchemaKey``)."""
    from scidb.model.filters import SchemaKeyCompareFilter

    return SchemaKeyCompareFilter(str(key), str(op), value)


@matlab_entry
def variable_data(py_var):
    """``py_var.data`` for ``BaseVariable.wrap_py_var`` (MATLAB); reading the
    attribute in MATLAB would convert a datetime scalar unboxed."""
    return py_var.data
