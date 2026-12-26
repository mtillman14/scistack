function result_tbl = for_each(fn, inputs, outputs, varargin)
%SCIDB.FOR_EACH  DB-backed for_each — delegates prepare + save to Python.
%
%   scidb.for_each(@FN, INPUTS, OUTPUTS, Name, Value, ...)
%
%   Two-pass design (see .claude/matlab-for-each-redesign-plan.md Phase 3):
%
%     1. Python ``scimatlab.bridge.for_each_prepare`` does all pre-loop
%        work (DB-load inputs, __rid_* variant expansion, version-key
%        build, persist expected combos for the GUI).
%     2. MATLAB's existing ``+scifor/for_each.m`` runs the inner loop
%        with the prepared inputs and combo list, calling the user
%        function once per combo.
%     3. Python ``scimatlab.bridge.for_each_save`` saves the results
%        (recording the bipartite provenance graph from each output's
%        save metadata) with branch_params / ``__upstream``.
%
%   MATLAB owns only step 2 and the bridge plumbing. All correctness-
%   sensitive logic (variant tracking, lineage save, version keys) lives
%   in Python so MATLAB-driven and Python-driven pipelines stay in sync.
%
%   Arguments:
%       fn      - Function handle (plain). Lineage is recorded automatically.
%       inputs  - Struct mapping parameter names to BaseVariable instances,
%                 scidb.Fixed wrappers, scidb.Variant wrappers,
%                 scidb.Merge wrappers, scifor.PathInput instances, or
%                 constant values.
%       outputs - Cell array of BaseVariable instances for output types.
%                 May also be passed as outputs={...} (scifor.for_each
%                 style). A class's Constant property column_name, if
%                 set, names its result column (scifor.output_column_name).
%
%   Name-Value Arguments:
%       dry_run       - If true, preview without executing (default: false)
%       save          - If true, save outputs (default: true)
%       distribute    - If true, split outputs by element/row (default: false).
%                       A schema key name ("trial") states the target key.
%       db            - Optional DatabaseManager for load/save operations
%       where         - Optional scidb.Filter for input loading
%       as_table      - Controls which inputs are passed as full tables
%       glue          - struct: input name -> a NAMED glue_ function handle
%                       (or a cell array of them, applied in order) that
%                       reshapes that input's loaded table in memory before
%                       fn sees it. The result is never saved; only a
%                       provenance node is recorded, so editing a glue body
%                       still invalidates downstream results. A glue node may
%                       change the column space but NOT the row set. Either
%                       language works here: a MATLAB handle, or a Python
%                       glue struct (name, language='python', source_file).
%                       A PathInput-fed input is glued once per distinct
%                       resolved path. See docs/claude/free-code-glue-nodes.md.
%       step          - string: a name for this pipeline STEP, recorded on
%                       the run (`_run_step`). Not identity. The GUI uses it to
%                       attribute this run to the canvas node of the same step
%                       name, even when the wiring changed. See
%                       scidb.provenance.intent.run_step (Python).
%       parameter_names - struct: input name -> the DECLARED Parameter name
%                       that fed it (e.g. struct('gaitRiteConfig',
%                       'gaitrite_config')). Recorded on the constant's
%                       provenance edge so the GUI shows ONE Parameter node
%                       after a run; never part of identity. See
%                       scidb.model.parameter.declared_input_names (Python),
%                       which also names PathInputs (cleanup-audit F38).
%       declared_values - struct: input name -> a value declared for it
%                       outside the entities file, as Python-literal TEXT
%                       (e.g. struct('low_hz', '6')). The GUI writes it for a
%                       submodule port default. MATLAB has no integers, so a
%                       default of 6 arrives as 6.0; the passed value is
%                       recorded in the declared spelling, as for a declared
%                       Parameter. Never identity itself. See
%                       scidb.project.entities.declared_spelling (Python).
%       locations     - JSON text: the schema location selection
%                       {"include": [[[key, value], ...], ...],
%                        "exclude_levels": {key: [values]}} — ragged prefixes
%                       a per-key value list cannot say. Applied by the bridge
%                       to the combos it hands this loop (same filter as
%                       Python's for_each(locations=)).
%       project_root  - Folder rootless PathInputs resolve against (default:
%                       the pinned project root). Passed to Python prepare
%                       and to the scifor.for_each loop.
%       share_limits  - struct: input name -> string array of schema keys to
%                       hold fixed; each group's [min max] is appended as a
%                       trailing positional arg (declare `<input>_limits`
%                       trailing parameters in share_limits field order).
%       schema_key_types - struct: schema key -> 'numeric' | 'string'.
%                       Recorded in the DATABASE, which owns it: a key with
%                       no stored type gets this one, the same type is a
%                       no-op, a different one is an error. Accepted so a
%                       scifor.for_each call runs here unchanged.
%       categorical   - If true, convert metadata columns of the RETURNED
%                       table to categorical (scifor.categorize_metadata),
%                       after saving. (default: false)
%       (any other)   - Metadata iterables (numeric or string arrays)
%
%   Returns:
%       result_tbl - MATLAB table with metadata + output columns.
%                    Returns [] for dry_run.

    % Default return value
    result_tbl = [];

    % --- outputs= as a name-value pair (scifor.for_each style): MATLAB's
    %     name=value syntax lands 'outputs' in the OUTPUTS slot and the value
    %     in varargin{1}. Accepted so a scifor call runs here unchanged. ---
    if (ischar(outputs) || (isstring(outputs) && isscalar(outputs))) ...
            && strcmpi(string(outputs), "outputs") && ~isempty(varargin)
        outputs = varargin{1};
        varargin = varargin(2:end);
    end
    if isobject(outputs) && ~iscell(outputs)
        outputs = num2cell(outputs);   % one object (or object array) -> cell
    end

    % --- Parse options vs metadata name-value pairs ---
    [meta_args, opts] = split_options(varargin{:});
    % --- step: ambient in Python for this call (read where the run is
    % recorded); cleared when this function exits, however it exits. ---
    if strlength(opts.step) > 0
        py.scidb.provenance.intent.set_ambient_step(char(opts.step));
        step_cleanup = onCleanup(@() py.scidb.provenance.intent.set_ambient_step(py.None)); %#ok<NASGU>
        scifor.Log.info('for_each step: %s', char(opts.step));
    end

    dry_run = opts.dry_run;
    do_save = opts.save;
    as_table_raw = opts.as_table;
    where_filter = scidb.all_of(opts.where);  % a cell means AND

    % --- Resolve function name + source hash (needed by Step 0's log
    %     lines and error messages, so this runs ahead of everything else,
    %     including the historical position further below) ---
    if isa(fn, 'function_handle')
        fn_name = func2str(fn);
        hash_fn = fn;
    else
        fn_name = 'unknown';
        hash_fn = [];
    end
    if ~isempty(opts.fn_name_override)
        fn_name = opts.fn_name_override;
    end

    % --- Step 0: EachOf expansion — must be first, before any other logic.
    %     Mirrors Python scidb/src/scidb/run/foreach.py's own EachOf expansion
    %     (see docs/claude/each-of-variant-expansion.md): each alternative
    %     becomes an independent recursive scidb.for_each() call (own
    %     prepare/save/lineage), and results are vertcat'd. This recursion
    %     cannot delegate to +scifor/for_each.m's own EachOf handling —
    %     each branch needs its own save/skip_computed/lineage treatment.
    input_names_eo = fieldnames(inputs);
    each_of_axes = {};   % {kind, field_name, alternatives_cell}
    for p = 1:numel(input_names_eo)
        name = input_names_eo{p};
        if isa(inputs.(name), 'scifor.EachOf')
            scifor.require_alternatives(inputs.(name), 'input', name);
            each_of_axes{end+1} = {'input', name, inputs.(name).alternatives}; %#ok<AGROW>
        end
    end
    if isa(where_filter, 'scifor.EachOf')
        scifor.require_alternatives(where_filter, 'where');
        each_of_axes{end+1} = {'where', '', where_filter.alternatives}; %#ok<AGROW>
    end

    if ~isempty(each_of_axes)
        scifor.Log.debug('EachOf expansion detected - %d axis(es), making recursive calls', ...
            numel(each_of_axes));
        value_cells = cellfun(@(ax) ax{3}, each_of_axes, 'UniformOutput', false);
        combos = scidb.internal.cartesian_product(value_cells);
        branch_results = {};
        for ci = 1:numel(combos)
            combo = combos{ci};
            concrete_inputs = inputs;
            concrete_varargin = varargin;
            for a = 1:numel(each_of_axes)
                axis = each_of_axes{a};
                if strcmp(axis{1}, 'input')
                    concrete_inputs.(axis{2}) = combo{a};
                else
                    concrete_varargin = replace_name_value(concrete_varargin, ...
                        'where', combo{a});
                end
            end
            branch_tbl = scidb.for_each(fn, concrete_inputs, outputs, concrete_varargin{:});
            if ~isempty(branch_tbl)
                branch_results{end+1} = branch_tbl; %#ok<AGROW>
            end
        end
        result_tbl = vertcat_each_of_results(branch_results, fn_name);
        scifor.Log.debug('EachOf expansion complete - concatenated %d branch result(s)', ...
            numel(branch_results));
        return;
    end

    % --- Resolve source hash (fn_name/hash_fn already resolved above,
    %     ahead of Step 0) ---
    % fn_source is the .m text behind fn_hash, sent with prepare so the save
    % can store the code under that hash (cleanup-audit F35). None for an
    % override: the text would not be what that hash names.
    fn_source = '';
    if ~isempty(opts.fn_hash_override)
        fn_hash = opts.fn_hash_override;
    elseif ~isempty(hash_fn)
        try
            [fn_hash, fn_source] = scidb.internal.hash_function(hash_fn);
        catch
            fn_hash = '';
            fn_source = '';
        end
    else
        fn_hash = '';
    end

    scifor.Log.info('===== for_each(%s) start =====', fn_name);

    % Dry-run is handled below by passing dry_run=true through the bridge
    % so Python's _for_each_prepare can resolve empty [] iterables from
    % the database before invoking scifor.for_each(dry_run=true) itself.

    % --- Parse metadata iterables into a Python dict for the bridge ---
    if mod(numel(meta_args), 2) ~= 0
        error('scidb:for_each', 'Metadata arguments must be name-value pairs.');
    end
    % Track which metadata keys arrived numeric / logical so we can
    % coerce the result table's metadata columns back to MATLAB-native
    % types after save. Python's _for_each_prepare Step 5 stringifies
    % schema-key values for DataFrame-side filtering consistency, but
    % MATLAB callers expect numeric inputs to round-trip as numeric.
    py_meta = py.dict();
    meta_original_classes = containers.Map('KeyType', 'char', 'ValueType', 'char');
    for i = 1:2:numel(meta_args)
        key = char(string(meta_args{i}));
        val = meta_args{i+1};
        meta_original_classes(key) = class(val);
        py_meta{key} = scidb.internal.to_python(val);
    end

    % F10 diagnostic (plan stage 5, temporary): SCISTACK_NO_KEY_COERCE=1 skips
    % both MATLAB-side casts of schema-key columns back to the classes the
    % caller passed, so TestSchemaKeyRoundTrip can show what a function and
    % the result table get without them. Delete once the test has decided.
    skip_key_coerce = strcmp(getenv('SCISTACK_NO_KEY_COERCE'), '1');
    if skip_key_coerce
        scifor.Log.warn('[key_coerce] SCISTACK_NO_KEY_COERCE=1: schema-key columns are NOT cast back (diagnostic)');
    end

    % --- Build kind-tagged inputs spec for the bridge ---
    input_names = fieldnames(inputs);
    py_inputs_spec = py.dict();
    for p = 1:numel(input_names)
        name = input_names{p};
        py_inputs_spec{name} = describe_input_for_python(inputs.(name));
    end

    % --- Build output class names list ---
    n_outputs = numel(outputs);
    output_class_names = cell(1, n_outputs);
    for o = 1:n_outputs
        % outputs may be cell of instances or cell of classes; class()
        % handles both
        if iscell(outputs)
            out_obj = outputs{o};
        else
            out_obj = outputs(o);
        end
        output_class_names{o} = class(out_obj);
        % Ensure each output type is registered Python-side before prepare
        scidb.internal.ensure_registered(output_class_names{o});
        % Mirror the class's column_name (Constant property, or none) onto
        % its Python surrogate, so Python's scifor.output_column_name -- which
        % names the result columns this call hands back -- agrees with
        % MATLAB's scifor.output_column_name for the same class.
        custom_col = py.None;
        if isobject(out_obj) && isprop(out_obj, 'column_name')
            custom_col = char(string(out_obj.column_name));
        end
        py.scimatlab.bridge.sync_output_column_name( ...
            output_class_names{o}, custom_col);
    end
    py_output_classes = py.list(output_class_names);

    % --- where filter: ship the Python Filter object directly.
    %     ForEachConfig.to_config_keys handles the .to_key() stringification
    %     for __where; _load_input also expects the live Filter object.
    if isempty(where_filter)
        py_where = py.None;
    else
        py_where = where_filter.py_filter;
    end

    % --- as_table: pass through to bridge as bool / list / None ---
    if islogical(as_table_raw) && isscalar(as_table_raw) && as_table_raw
        py_as_table = true;
    elseif isstring(as_table_raw) && ~isempty(as_table_raw)
        py_as_table = py.list(cellstr(as_table_raw(:)'));
    else
        py_as_table = py.None;
    end

    % --- db: passthrough ---
    if isempty(opts.db)
        py_db = py.None;
    else
        py_db = opts.db;
    end

    % --- schema_keys: string array -> py.list, or py.None ---
    % Mirrors scidb.for_each: NOT GIVEN -> py.None -> one call over the whole
    % dataset; GIVEN EMPTY ({} / string.empty) -> py.list() -> every schema
    % key, the same reading as subject=[] meaning every subject. isempty()
    % alone cannot tell those two apart, hence the schema_keys_given flag.
    if ~opts.schema_keys_given
        py_schema_keys = py.None;
    else
        py_schema_keys = py.list(cellstr(opts.schema_keys(:)'));
    end

    % --- schema_filter: struct (field -> value list) -> py.dict, or py.None ---
    schema_filter_fields = fieldnames(opts.schema_filter);
    if isempty(schema_filter_fields)
        py_schema_filter = py.None;
    else
        py_schema_filter = py.dict();
        for sf_i = 1:numel(schema_filter_fields)
            sf_key = schema_filter_fields{sf_i};
            py_schema_filter{sf_key} = scidb.internal.to_python(opts.schema_filter.(sf_key));
        end
    end

    % --- parameter_names: struct (input -> declared Parameter) -> py.dict ---
    py_parameter_names = parameter_names_to_python(opts.parameter_names);
    % --- declared_values: struct (input -> literal text) -> py.dict ---
    py_declared_values = declared_values_to_python(opts.declared_values);

    % --- locations: JSON text, parsed by the bridge (or py.None) ---
    if isempty(opts.locations) || strlength(string(opts.locations)) == 0
        py_locations = py.None;
    else
        py_locations = char(opts.locations);
    end
    if isempty(opts.skip_computed)
        py_skip_computed = py.None;
    else
        py_skip_computed = logical(opts.skip_computed);
    end

    % --- Pipeline registration seam (deferred execution, stage 4) ---
    % Reuses the marshalled py objects above; registration must have zero
    % side effects, so this runs BEFORE prepare (no loads, no DB writes).
    % Dry-run always stays eager (preview intent beats deferral).
    % Glue chains are normalized ahead of registration too: glue names are
    % part of the call-site identity, so a step registered without them would
    % be a different call site than the same step run eagerly.
    [glue_handles, py_glue] = build_glue_chains(opts.glue, inputs);

    if ~dry_run
        target_pipe = [];
        if isa(opts.pipeline, 'scidb.Pipeline')
            target_pipe = opts.pipeline;
        elseif ~(ischar(opts.pipeline) || isstring(opts.pipeline)) ...
                || ~strcmpi(char(string(opts.pipeline)), 'none')
            active_name = char(py.scimatlab.bridge.pipeline_active_name());
            if ~isempty(active_name)
                target_pipe = scidb.internal.pipeline_registry('get', active_name);
            end
        end
        if ~isempty(target_pipe)
            step_index = double(py.scimatlab.bridge.pipeline_register_step( ...
                target_pipe.py_handle, fn_name, fn_hash, py_inputs_spec, ...
                py_output_classes, py_meta, ...
                pyargs('where', py_where, ...
                       'distribute', opts.distribute, ...
                       'as_table', py_as_table, ...
                       'save', logical(do_save), ...
                       'skip_computed', py_skip_computed, ...
                       'schema_keys', py_schema_keys, ...
                       'schema_filter', py_schema_filter, ...
                       'glue', py_glue, ...
                       'parameter_names', py_parameter_names, ...
                       'declared_values', py_declared_values, ...
                       'locations', py_locations)));
            target_pipe.store_step(step_index, fn, inputs, outputs, opts);
            scifor.Log.info(['pipeline_step_registered (MATLAB): %s -> ' ...
                'pipeline %s (deferred)'], fn_name, target_pipe.name);
            result_tbl = struct('deferred', true, ...
                                'pipeline', target_pipe.name, ...
                                'step_index', step_index, ...
                                'fn_name', fn_name);
            return;
        end
    end

    % --- MATLAB glue on a CONSTANT runs here, before prepare: prepare is
    %     Python and cannot run a .m body, but the glued value has to be
    %     hashed into identity before the version keys are built. The RAW
    %     value stays in py_inputs_spec (what __constants records); the glued
    %     one travels as glued_constants. Step 0 has already expanded every
    %     EachOf, so each value here is concrete.
    %     docs/claude/free-code-glue-nodes.md §1. ---
    py_glued_constants = glue_constants_before_prepare( ...
        glue_handles, inputs, py_inputs_spec);

    % --- Call #1: Python prepare ---
    % glue_handles / py_glue were built above (before pipeline registration,
    % which needs the same chain identity). Python hashes each body into the
    % consumer's identity here, and decides which chains run per iteration
    % (prep{'iteration_glue'}); those and PathInput glue run in the loop.
    prep_t0 = tic;
    prep = py.scimatlab.bridge.for_each_prepare( ...
        fn_name, fn_hash, py_inputs_spec, py_output_classes, py_meta, ...
        pyargs('where', py_where, ...
               'distribute', opts.distribute, ...
               'as_table', py_as_table, ...
               'db', py_db, ...
               'dry_run', logical(dry_run), ...
               'skip_computed', py_skip_computed, ...
               'save', logical(do_save), ...
               'schema_keys', py_schema_keys, ...
               'schema_filter', py_schema_filter, ...
               'glue', py_glue, ...
               'parameter_names', py_parameter_names, ...
               'declared_values', py_declared_values, ...
               'locations', py_locations, ...
               'schema_key_types', scifor.key_types_to_py(opts.schema_key_types), ...
               'project_root', project_root_to_py(opts.project_root), ...
               'source_text', fn_source, ...
               'glued_constants', py_glued_constants));
    scifor.Log.info('for_each_prepare returned in %.3fs', toc(prep_t0));

    % Dry-run: Python ran the scifor.for_each(dry_run=true) call itself
    % and returned a stub (handle=-1). Nothing else to do.
    if dry_run
        return;
    end

    handle = int64(prep{'handle'});
    % Prepare wrote the run's "started" row. Every way out of this function
    % must end it: for_each_save does on the normal paths; this cleanup
    % covers Ctrl-C and any error before the save (it does nothing once
    % for_each_save has consumed the handle).
    run_end_cleanup = onCleanup(@() end_prepared_run(handle)); %#ok<NASGU>

    % --- Endpoint policy results (computed Python-side by _endpoint_policy,
    %     shared with the Python path). MATLAB does the fn WRAPPING below;
    %     draft save-suppression happens Python-side in for_each_save. ---
    endpoint_kind = char(prep{'endpoint_kind'});
    endpoint_path_param = char(prep{'path_param'});

    % as_table after endpoint policy (stat_ defaults it on): forward the
    % effective value to MATLAB's scifor loop, which does its own table
    % delivery independent of Python's.
    as_table_eff = as_table_raw;
    try
        v_at = prep{'as_table_effective'};
        if isa(v_at, 'py.bool') || islogical(v_at)
            as_table_eff = logical(v_at);
        elseif isa(v_at, 'py.list')
            at_cells = cell(v_at);
            at_strs = strings(1, numel(at_cells));
            for ati = 1:numel(at_cells)
                at_strs(ati) = string(char(at_cells{ati}));
            end
            as_table_eff = at_strs;
        end
    catch
        % leave as user-supplied on any conversion surprise
    end

    % Inputs whose records are structs, stored one DuckDB column per field
    % (sciduckdb multi_column mode). Python resolves this from the stored
    % dtype metadata -- MATLAB cannot tell a struct record apart from a
    % one-row table once the spread columns arrive, so scidb states it and
    % the scifor loop delivers a struct (one record) or struct array. See
    % scidb._resolve_mapping_inputs / DatabaseManager.mapping_data_columns.
    mapping_inputs = struct();
    try
        py_mi = prep{'mapping_inputs'};
        mi_keys = cell(py.list(py_mi.keys()));
        for mi = 1:numel(mi_keys)
            k_mi = char(mi_keys{mi});
            col_cells = cell(py.list(py_mi{k_mi}));
            cols = strings(1, numel(col_cells));
            for ci_mi = 1:numel(col_cells)
                cols(ci_mi) = string(char(col_cells{ci_mi}));
            end
            mapping_inputs.(k_mi) = cols;
        end
    catch mi_err
        % An older bridge without the key, or a conversion surprise: fall
        % back to the previous (table) delivery rather than failing the run.
        scifor.Log.debug('for_each: mapping_inputs unavailable (%s)', mi_err.message);
        mapping_inputs = struct();
    end
    if ~isempty(fieldnames(mapping_inputs))
        mi_names = fieldnames(mapping_inputs);
        mi_parts = cell(1, numel(mi_names));
        for mi = 1:numel(mi_names)
            mi_parts{mi} = sprintf('%s (%d field(s))', mi_names{mi}, ...
                numel(mapping_inputs.(mi_names{mi})));
        end
        scifor.Log.info(sprintf( ...
            'struct-valued input(s), delivered as structs unless as_table: %s', ...
            strjoin(mi_parts, ', ')));
    end

    % Everything from here to the scifor loop is pure Python->MATLAB
    % conversion, and it used to be silent: the last INFO before it is
    % 'struct-valued input(s), delivered as structs ...' and the next one comes from
    % +scifor/for_each.m once the loop is already running.  A slow
    % conversion -- a GB-scale array input crossing the bridge -- therefore
    % looked exactly like a hang, with no way to tell which phase owned the
    % time.  Time every phase, and report each converted input's SIZE next
    % to its duration so a slow conversion says how much it converted.
    convert_t0 = tic;

    % Pre-resolved PathOutput paths, aligned with full_combos (Python
    % resolves branch_param placeholders whose dotted names cannot cross
    % as MATLAB struct fields; {ColName} stays for the for_columns loop).
    % They stay a py.dict: scifor's plan (py.scifor.matlab_loop) reads them
    % in Python, so they never become MATLAB values.
    py_resolved_paths = prep{'resolved_path_outputs'};

    % --- Convert prepared inputs to a MATLAB struct for scifor.
    %     Each loaded value may be a DataFrame, a Python scifor.Fixed /
    %     scifor.ColumnSelection / scifor.Merge wrapper, or a constant.
    %     The bridge describes it as a kind-tagged dict; MATLAB rebuilds
    %     the matching MATLAB classdef wrapper so MATLAB's scifor inner
    %     loop sees the same types a pure-MATLAB call would.
    t0_inputs = tic;
    py_loaded_inputs = prep{'loaded_inputs'};
    scifor_inputs = struct();
    loaded_keys = cell(py.list(py_loaded_inputs.keys()));
    for ki = 1:numel(loaded_keys)
        k = char(loaded_keys{ki});
        t0_one = tic;
        desc = py.scimatlab.bridge.for_each_describe_loaded_input(py_loaded_inputs{k});
        scifor_inputs.(k) = build_scifor_input_from_desc(desc);
        % Python's Step 5 stringifies schema-key columns in loaded
        % DataFrames so DataFrame-side filtering can match user-supplied
        % string-form values. MATLAB user functions that receive the
        % table (as_table=true) expect the original metadata types.
        % Coerce schema-key columns back based on the originally-supplied
        % MATLAB classes tracked in meta_original_classes.
        if ~skip_key_coerce
            scifor_inputs.(k) = coerce_meta_columns( ...
                scifor_inputs.(k), meta_original_classes);
        end
        % One line per input: this is the phase that hung on a 1.7e8-sample
        % EMG variable, and per-input granularity is what names the culprit.
        scifor.Log.info('for_each: converted input ''%s'' in %.3fs (%s)', ...
            k, toc(t0_one), describe_converted_input(scifor_inputs.(k)));
    end
    t_inputs = toc(t0_inputs);

    % --- Glue on a loaded table is NOT applied here. Python's prepare
    %     decided which chains run per iteration (prep{'iteration_glue'});
    %     they are installed as per-input transforms for the loop below
    %     (build_glue_transforms), so each body gets the value its function
    %     is about to receive. ---
    % --- Custom to_db/from_db inputs: one row per record, from_db applied
    %     to every record in one batch, so each call receives the object.
    %     Per-iteration glue runs after this, in the loop, on the object. ---
    scifor_inputs = decode_codec_inputs(scifor_inputs, inputs, py_db, ...
        char(prep{'record_id_column'}));

    % --- Convert extended_metadata_iterables to scifor name-value pairs ---
    t0_meta = tic;
    py_meta_iters = prep{'extended_metadata_iterables'};
    scifor_meta_nv = {};
    meta_iter_keys = cell(py.list(py_meta_iters.keys()));
    for ki = 1:numel(meta_iter_keys)
        k = char(meta_iter_keys{ki});
        v_py = py_meta_iters{k};
        scifor_meta_nv{end+1} = k; %#ok<AGROW>
        scifor_meta_nv{end+1} = scidb.internal.from_python(v_py); %#ok<AGROW>
    end
    t_meta = toc(t0_meta);

    % --- full_combos stay a py.list: scifor's plan reads them in Python and
    %     sends MATLAB one index matrix (no per-combo conversion). ---
    py_full_combos = prep{'full_combos'};
    n_combos = int64(py.len(py_full_combos));

    scifor.Log.info(['[timing] for_each_convert_inputs: %d input(s), ' ...
        '%d combo(s), TOTAL=%.3fs (loaded_inputs=%.3fs, ' ...
        'metadata_iterables=%.3fs; combos, row selection and ' ...
        'PathOutput paths pass to the plan as Python objects)'], ...
        numel(loaded_keys), n_combos, toc(convert_t0), ...
        t_inputs, t_meta);

    % --- Output names returned by Python prepare ---
    py_output_names = prep{'output_names'};
    output_names_cell = cell(py.list(py_output_names));
    output_names = cell(1, numel(output_names_cell));
    for o = 1:numel(output_names_cell)
        output_names{o} = char(output_names_cell{o});
    end

    % --- No combos to run: short-circuit before the scifor loop. ---
    % prepare returns the authoritative combo set in full_combos; an empty set
    % means there is nothing to iterate (every combo was filtered out, e.g. by
    % skip_computed or non-existent-schema pruning). We must NOT fall through to
    % scifor.for_each here: it would treat an empty _all_combos as "unset" and
    % rebuild the full Cartesian product from the metadata iterables, re-running
    % exactly the combos prepare deliberately removed. Free the prepare-side
    % cache and return an empty result instead. With save on, the save phase
    % records this run on the outputs skip_computed skipped (step name,
    % Parameter names, PathInput specs; no data row), as Python's does.
    if n_combos == 0
        scifor.Log.info(['for_each(%s): 0 combos to run (all filtered/skipped); ' ...
            'skipping scifor loop'], fn_name);
        try
            py.scimatlab.bridge.for_each_save(handle, py.list(), pyargs('save', logical(do_save)));
        catch free_err
            scifor.Log.warn('for_each: failed to free prepare cache: %s', free_err.message);
        end
        result_tbl = table();
        return;
    end

    % --- Row selection: which record ids each combination reads ---
    % Python decided (each combo's Selection, aligned with full_combos);
    % scifor.for_each applies it after its schema filter, by the sanitized
    % record-id column, and drops that column. The same rule Python's own
    % loop applies through scifor's _select_rows hook. Replaces the schema
    % extension with x__rid_*/x__vsig_* keys (2026-09-20).
    py_row_sel = prep{'row_selection'};
    record_id_column = string(prep{'record_id_column'});

    % --- Build scifor options for the inner loop ---
    scifor_opts = {};
    scifor_opts{end+1} = '_all_combos';
    scifor_opts{end+1} = py_full_combos;
    scifor_opts{end+1} = '_row_selection';
    scifor_opts{end+1} = py_row_sel;
    % Merge variant refusals, aligned like _row_selection (Python decides,
    % MATLAB raises per combination; docs/claude/merge-node.md).
    scifor_opts{end+1} = '_merge_refusals';
    scifor_opts{end+1} = prep{'merge_refusals'};
    scifor_opts{end+1} = '_record_id_column';
    scifor_opts{end+1} = record_id_column;
    scifor_opts{end+1} = '_nest_table_outputs';
    scifor_opts{end+1} = true;
    scifor_opts{end+1} = 'outputs';
    scifor_opts{end+1} = output_names;
    % Failed iterations never throw; the run tally is how a GUI-dispatched
    % script learns of them (+scidb/+internal/iteration_tally.m).
    scifor_opts{end+1} = '_summary_fn';
    scifor_opts{end+1} = @(s) scidb.internal.iteration_tally('add', s);
    % on_error='stop': scifor returns the completed combos instead of
    % rethrowing (_defer_stop); they are saved below, THEN the original error
    % is rethrown from the tally. A stale stop from an earlier call is dropped.
    scidb.internal.iteration_tally('take_stop');
    if strcmp(opts.on_error, 'stop')
        scifor_opts{end+1} = 'on_error';
        scifor_opts{end+1} = 'stop';
        scifor_opts{end+1} = '_defer_stop';
        scifor_opts{end+1} = true;
    end
    if ~isempty(find_pathinput(inputs))
        scifor_opts{end+1} = '_resolve_pathinput';
        scifor_opts{end+1} = true;
        % Schema-key-type policy for per-combo PathInput loads (Python owns
        % it: scidb.run.foreach.pathinput_*; the MATLAB loop resolves
        % PathInput itself, so the policy callback is injected here and
        % scifor stays policy-free). string keys: exact only; undeclared
        % keys needing a spelling bridge: scidb:SchemaKeyTypeError.
        if isempty(opts.db)
            py_db_kt = py.scidb.store.database.get_database();
        else
            py_db_kt = opts.db;
        end
        kt_struct = scidb.internal.pydict_to_struct( ...
            py_db_kt.dataset_schema_key_types);
        sk_strings = string(cellfun(@char, ...
            cell(py.list(py_db_kt.dataset_schema_keys)), ...
            'UniformOutput', false));
        scifor_opts{end+1} = '_pathinput_loader';
        scifor_opts{end+1} = @(pi_obj, meta_nv) ...
            scidb.internal.load_pathinput_checked( ...
                pi_obj, meta_nv, kt_struct, sk_strings);
    end
    if ~isempty(as_table_eff)
        scifor_opts{end+1} = 'as_table';
        scifor_opts{end+1} = as_table_eff;
    end
    if ~isempty(fieldnames(mapping_inputs))
        scifor_opts{end+1} = '_mapping_inputs';
        scifor_opts{end+1} = mapping_inputs;
    end
    % Inputs a scidb.Keep filtered (Python has already blanked their frames).
    kept_inputs = cellfun(@char, cell(prep{'kept_inputs'}), 'UniformOutput', false);
    if ~isempty(kept_inputs)
        scifor_opts{end+1} = '_kept_inputs';
        scifor_opts{end+1} = kept_inputs;
    end
    if ~isequal(opts.distribute, false)
        scifor_opts{end+1} = 'distribute';
        scifor_opts{end+1} = opts.distribute;  % true, or the named target
    end
    if double(py.len(py_resolved_paths)) > 0
        scifor_opts{end+1} = '_resolved_path_outputs';
        scifor_opts{end+1} = py_resolved_paths;
    end
    if ~isempty(fieldnames(opts.share_limits))
        scifor_opts{end+1} = 'share_limits';
        scifor_opts{end+1} = opts.share_limits;
    end
    if strlength(opts.project_root) > 0
        scifor_opts{end+1} = 'project_root';
        scifor_opts{end+1} = opts.project_root;
    end
    % Glue that runs in the loop, through scifor's per-input transform hook:
    % per-iteration glue on the value the function is about to receive, and
    % PathInput-fed glue once per distinct resolved path.
    [input_transforms, path_glue_stats, iteration_glue_stats] = ...
        build_glue_transforms(prep{'path_glue'}, prep{'iteration_glue'}, ...
        glue_handles, handle);
    if ~isempty(fieldnames(input_transforms))
        scifor_opts{end+1} = '_input_transforms';
        scifor_opts{end+1} = input_transforms;
    end

    % --- Endpoint fn wrapping (MATLAB side of Step 1.55/1.56) ---
    % plot_: a returned graphics handle is exported to the combo's resolved
    % path and closed (memory bound across combos); the effective return is
    % the path char, which flows through the bridge save path exactly like
    % Python's _make_plot_wrapper output (record/lineage/stamping all happen
    % Python-side). stat_: the returned struct/JSON is canonicalized by the
    % bridge (normalize_stat_result) so MATLAB- and Python-run stats store
    % byte-identical payloads.
    if strcmp(endpoint_kind, 'plot') || strcmp(endpoint_kind, 'stat')
        endpoint_path_idx = [];
        if ~isempty(endpoint_path_param)
            % scifor_inputs, not the caller's inputs: prepare adds the path
            % of a plot_ step that states none.
            endpoint_path_idx = find(strcmp(fieldnames(scifor_inputs), ...
                endpoint_path_param), 1);
        end
        user_fn = fn;
        if strcmp(endpoint_kind, 'plot')
            saving_only = logical(prep{'path_is_for_saving_only'});
            more_formats = cellfun(@char, cell(prep{'more_figure_formats'}), ...
                'UniformOutput', false);
            fn = @(varargin) plot_endpoint_call(user_fn, endpoint_path_idx, ...
                saving_only, more_formats, fn_name, varargin{:});
        else
            fn = @(varargin) stat_endpoint_call(user_fn, endpoint_path_idx, ...
                logical(do_save), fn_name, varargin{:});
        end
        scifor.Log.info('for_each(%s): wrapped as %s endpoint (save=%d)', ...
            fn_name, endpoint_kind, do_save);
    end

    % --- MATLAB inner loop: scifor.for_each ---
    scifor.Log.debug('scifor.for_each: %d combo(s), %d input(s), %d output(s)', ...
        n_combos, numel(fieldnames(scifor_inputs)), n_outputs);
    n_out = max(n_outputs, 1);
    result_tables = cell(1, n_out);
    try
        [result_tables{1:n_out}] = scifor.for_each(fn, scifor_inputs, ...
            scifor_opts{:}, scifor_meta_nv{:});
    catch err
        % Surface the error but still attempt to free the prepare-side
        % cache so we don't leak state on partial failures.
        try
            py.scimatlab.bridge.for_each_save(handle, py.list(), pyargs('save', false, ...
                'loop_error', err.message, 'loop_error_id', err.identifier));
        catch
            % best-effort cleanup
        end
        % Re-tag scifor-layer configuration errors as scidb errors so
        % callers can catch them with a single identifier.  The scifor
        % message is preserved verbatim; only the identifier changes.
        if startsWith(err.identifier, 'scifor:')
            new_id = strrep(err.identifier, 'scifor:', 'scidb:');
            err_to_throw = MException(new_id, '%s', err.message);
            throw(err_to_throw);
        end
        rethrow(err);
    end

    log_path_glue_stats(path_glue_stats);
    log_iteration_glue_stats(iteration_glue_stats);

    % --- Convert each result table to a Python DataFrame for the save call.
    %     Outputs are plain values; the bipartite provenance graph is
    %     recorded by the bridge save path from each output's save metadata.
    %
    %     Timed as for_each_result_transfer: this used to be an unlogged gap
    %     between scifor's "done in" and "for_each_save returned" (~4.3 s for
    %     a 450x59 table, cleanup-audit F31). Per output: shape, bytes,
    %     seconds and the slowest columns with the strategy to_python used. ---
    transfer_t0 = tic;
    transfer_parts = {};
    py_result_dfs = py.list();
    for o = 1:n_out
        if n_outputs == 0
            scifor.Log.info('scifor output %d: Skipping storing output, 0 outputs specified', o)
            break; % Don't store outputs if 0 outputs are specified, e.g. {}
        end
        tbl = result_tables{o};
        if isempty(tbl)
            scifor.Log.warn('scifor output %d (%s): empty table; nothing to save', ...
                o, output_names{o});
            py_result_dfs.append(py.None);
            continue;
        end
        scifor.Log.debug('scifor output %d (%s): table %dx%d cols=%s', ...
            o, output_names{o}, height(tbl), width(tbl), ...
            strjoin(string(tbl.Properties.VariableNames), ', '));
        t_out = tic;
        % Custom to_db/from_db output: every value becomes its to_db table.
        out_codec = scidb.internal.codec(output_class_names{o});
        if out_codec.has_codec
            tbl = scidb.internal.encode_codec_output(tbl, output_names{o}, out_codec);
        end
        % Whole-number metadata crosses as int64, as save() and Python's
        % for_each send it (scidb.internal.metadata_number). The returned
        % table still holds doubles: from_python converts every numpy
        % numeric dtype to double.
        [tbl, cast_cols] = scidb.internal.whole_metadata_columns(tbl, output_names);
        if ~isempty(cast_cols)
            scifor.Log.debug('scifor output %d (%s): metadata sent as int64: %s', ...
                o, output_names{o}, strjoin(cast_cols, ', '));
        end
        [py_df, col_stats] = scidb.internal.to_python(tbl);
        py_result_dfs.append(py_df);
        w = whos('tbl');
        transfer_parts{end + 1} = sprintf('%s %dx%d %d bytes %.3fs%s', ...
            output_names{o}, height(tbl), width(tbl), w.bytes, toc(t_out), ...
            describe_slowest_columns(col_stats, 3)); %#ok<AGROW>
    end
    scifor.Log.info('[timing] for_each_result_transfer: %d output(s), TOTAL=%.3fs (%s)', ...
        numel(transfer_parts), toc(transfer_t0), strjoin(transfer_parts, '; '));

    % --- Call #2: Python save ---
    save_t0 = tic;
    try
        py_result_df = py.scimatlab.bridge.for_each_save( ...
            handle, py_result_dfs, pyargs('save', logical(do_save), ...
                                          'introspect', logical(opts.introspect)));
    catch save_err
        % A save refused on purpose (e.g. OutputSaveError around a
        % DuplicateLocationError) becomes a run-level failure group with its
        % blame and remedy, so the GUI shows it as for a Python run.
        note_run_failure(save_err, fn_name);
        rethrow(save_err);
    end
    scifor.Log.info('for_each_save returned in %.3fs', toc(save_t0));
    stop_err = scidb.internal.iteration_tally('take_stop');
    if ~isempty(stop_err)
        scifor.Log.info(['for_each(%s): on_error=stop — completed combos saved; ' ...
            'rethrowing %s'], fn_name, stop_err.identifier);
        rethrow(stop_err);
    end

    % --- Post-save result marshalling ---
    %
    % GATED ON nargout. Converting the returned DataFrame is the single most
    % expensive phase of a payload-heavy MATLAB run: from_python walks the
    % result element-by-element, and for a 419-row table carrying a RawEMG
    % struct per row it measured ~385s of a 641s run (2026-09-13,
    % .claude/matlab-run-timing-and-phantom-combos-plan.md). When the caller
    % discarded the result — the shape the GUI generates, a bare
    % `scidb.for_each(...)` statement — every second of that is spent on data
    % nothing reads. The records are already persisted by for_each_save above;
    % the result table is a convenience return, not part of saving.
    %
    % Everything skipped here is pure conversion (from_python, the nested-table
    % flatten, the metadata type restore, the introspect JSON parse). No DB
    % write, no lineage, no side effect depends on this block — which is what
    % makes skipping it safe.
    %
    % NOTE: nargout is the arity of the IMMEDIATE caller. A wrapper that writes
    % `result_tbl = scidb.for_each(...)` unconditionally reports nargout=1 here
    % and defeats the gate, so a wrapper must forward arity
    % (`if nargout > 0 ... else ... end`).
    post_t0 = tic;
    t_from_python = 0;
    t_flatten = 0;
    t_type_restore = 0;
    t_introspect = 0;
    result_bytes = 0;

    if nargout == 0
        % Caller wants nothing back. Assign the declared output explicitly
        % rather than leaving it unset — do not rely on MATLAB tolerating an
        % unassigned output on a statement call.
        result_tbl = table();
        scifor.Log.info(['for_each(%s): caller requested no output (nargout=0) — ' ...
            'skipping post-save result conversion (records are already saved)'], ...
            fn_name);
    elseif isa(py_result_df, 'py.NoneType')
        result_tbl = table();
    else
        t0_fp = tic;
        result_tbl = scidb.internal.from_python(py_result_df);
        t_from_python = toc(t0_fp);
        try
            w_info = whos('result_tbl');
            result_bytes = w_info.bytes;
        catch
            result_bytes = 0;  % size reporting is best-effort only
        end
    end

    scifor.Log.debug('post-save result: %dx%d cols=%s', ...
        height(result_tbl), width(result_tbl), ...
        strjoin(string(result_tbl.Properties.VariableNames), ', '));

    % Flatten any nested-table output columns: when scifor was called with
    % _nest_table_outputs=true, the returned table has one row per combo
    % with each output column carrying a cell containing the per-combo
    % inner table. Users expect a flat result where each row of an inner
    % table becomes its own row in the result, with metadata replicated.
    if ~isempty(result_tbl) && istable(result_tbl)
        t0_fl = tic;
        result_tbl = flatten_nested_table_outputs(result_tbl, output_names);
        t_flatten = toc(t0_fl);
        scifor.Log.debug('post-flatten result: %dx%d cols=%s', ...
            height(result_tbl), width(result_tbl), ...
            strjoin(string(result_tbl.Properties.VariableNames), ', '));
    end

    % --- Restore original MATLAB types for metadata columns. Python's
    %     Step 5 stringifies schema-key values so DataFrame-side filtering
    %     is consistent (numeric DB values vs. user-supplied strings); we
    %     reverse that here so numeric inputs round-trip as numeric.
    t0_tr = tic;
    if ~skip_key_coerce && ~isempty(result_tbl) && istable(result_tbl)
        meta_keys_tracked = keys(meta_original_classes);
        for mi = 1:numel(meta_keys_tracked)
            k = meta_keys_tracked{mi};
            if ~ismember(k, result_tbl.Properties.VariableNames)
                continue;
            end
            orig_class = meta_original_classes(k);
            col = result_tbl.(k);
            try
                switch orig_class
                    case {'double', 'single', 'int8', 'int16', 'int32', ...
                          'int64', 'uint8', 'uint16', 'uint32', 'uint64'}
                        if isstring(col) || iscellstr(col) || ischar(col)
                            num = str2double(string(col));
                            if all(~isnan(num) | ismissing(string(col)))
                                result_tbl.(k) = cast(num, orig_class);
                            end
                        elseif isnumeric(col) && ~isa(col, orig_class)
                            % Already numeric (the loop restores a key to the
                            % iterable's own class, always double): a key the
                            % caller passed as int32 must not come back double.
                            % Only when the cast loses nothing.
                            cast_col = cast(col, orig_class);
                            if isequaln(double(cast_col), double(col))
                                result_tbl.(k) = cast_col;
                            end
                        end
                    case 'logical'
                        if isstring(col) || iscellstr(col)
                            s = lower(string(col));
                            result_tbl.(k) = s == "true" | s == "1";
                        end
                end
            catch
                % Best-effort coercion only; leave column as-is on failure.
            end
        end
    end
    t_type_restore = toc(t0_tr);

    % --- Parse introspect dict columns from JSON strings to structs ---
    % Python's for_each_save serializes _branch_params_* as JSON strings for
    % MATLAB compatibility. Convert them back to structs here.
    t0_in = tic;
    if opts.introspect && ~isempty(result_tbl) && istable(result_tbl)
        col_names = string(result_tbl.Properties.VariableNames);
        bp_cols = col_names(startsWith(col_names, "_branch_params_"));
        for ci = 1:numel(bp_cols)
            col = char(bp_cols(ci));
            json_col = result_tbl.(col);
            struct_col = cell(height(result_tbl), 1);
            for ri = 1:height(result_tbl)
                val = json_col(ri);
                if isstring(val) || ischar(val)
                    try
                        struct_col{ri} = jsondecode(char(val));
                    catch
                        struct_col{ri} = struct();
                    end
                else
                    struct_col{ri} = struct();
                end
            end
            result_tbl.(col) = struct_col;
        end
        % _config_keys is also a JSON string — parse to struct.
        if ismember("_config_keys", col_names)
            ck_col = result_tbl.("_config_keys");
            ck_struct = cell(height(result_tbl), 1);
            for ri = 1:height(result_tbl)
                try
                    ck_struct{ri} = jsondecode(char(ck_col(ri)));
                catch
                    ck_struct{ri} = struct();
                end
            end
            result_tbl.("_config_keys") = ck_struct;
        end
    end
    t_introspect = toc(t0_in);

    % --- categorical=true: scifor's conversion, applied to the RETURNED table
    %     only. The inner loop runs with categorical=false because its tables
    %     go back to Python to be saved, and categorical metadata must not
    %     cross that boundary. ---
    if opts.categorical && ~isempty(result_tbl) && istable(result_tbl)
        meta_cols = intersect( ...
            unique([reshape(string(scifor.get_schema()), 1, []), ...
                    reshape(string(keys(meta_original_classes)), 1, [])], 'stable'), ...
            string(result_tbl.Properties.VariableNames), 'stable');
        result_tbl = scifor.categorize_metadata(result_tbl, meta_cols, ...
            scifor.get_schema());
        scifor.Log.debug('categorical: converted %d metadata column(s): %s', ...
            numel(meta_cols), strjoin(meta_cols, ', '));
    end

    % Named-operation timing for the phase that used to be a silent gap between
    % 'for_each_save returned' and 'for_each done'. bytes is the size of the
    % converted MATLAB table (0 when the conversion was skipped or unmeasurable),
    % so a slow conversion reports HOW MUCH it converted, not just how long.
    scifor.Log.info(['[timing] for_each_postsave: TOTAL=%.3fs (from_python=%.3fs, ' ...
        'flatten=%.3fs, type_restore=%.3fs, introspect_parse=%.3fs, bytes=%d)'], ...
        toc(post_t0), t_from_python, t_flatten, t_type_restore, t_introspect, ...
        result_bytes);

    scifor.Log.info('===== for_each(%s) done =====', fn_name);
end


% =========================================================================
% Helpers (kept):
%   - describe_slowest_columns: the for_each_result_transfer timing detail
%   - note_run_failure: a save error's run-level failure group for the GUI
%   - find_pathinput: used by the bridge spec builder and the
%     _resolve_pathinput option
%   - is_loadable / is_metadata_compatible: classification for spec building
%   - describe_input_for_python: kind-tagged spec serializer for Python
%   - split_options: name-value vs option splitter
% =========================================================================

function end_prepared_run(handle)
%END_PREPARED_RUN  onCleanup body: end a prepared run that never reached
%   for_each_save (scimatlab.bridge.for_each_end). A no-op after a save.
    try
        py.scimatlab.bridge.for_each_end(handle);
    catch end_err
        scifor.Log.warn('for_each: could not end the prepared run: %s', end_err.message);
    end
end

function note_run_failure(err, fn_name)
%NOTE_RUN_FAILURE  Add the run-level failure group of an error that escaped
%   for_each_save to iteration_tally (scimatlab.bridge.run_failure_group_json).
%   Never throws: describing an error must not replace it.
    try
        if ~isa(err, 'matlab.exception.PyException') || ~isprop(err, 'ExceptionObject')
            scifor.Log.debug('note_run_failure: %s is not a Python error; no group', class(err));
            return;
        end
        txt = char(py.scimatlab.bridge.run_failure_group_json(err.ExceptionObject, fn_name));
        if isempty(txt), return; end
        scidb.internal.iteration_tally('add_group', jsondecode(txt));
        scifor.Log.debug('note_run_failure: run-level group recorded for %s', fn_name);
    catch note_err
        scifor.Log.warn('note_run_failure: could not describe the save error of %s: %s', ...
            fn_name, note_err.message);
    end
end


function txt = describe_slowest_columns(col_stats, k)
%DESCRIBE_SLOWEST_COLUMNS  ", slowest: col=1.20s (element_by_element, 450)"
%   for the K slowest columns of a to_python conversion; '' when there are
%   none. Names the column AND the strategy, since the fix differs: an
%   element_by_element column wants a flattenable type, a table_concat one
%   is already the fast path.
    txt = '';
    if isempty(col_stats)
        return;
    end
    [~, order] = sort([col_stats.seconds], 'descend');
    parts = {};
    for j = order(1:min(k, numel(order)))
        c = col_stats(j);
        parts{end + 1} = sprintf('%s=%.3fs (%s, %d)', c.name, c.seconds, c.strategy, c.n); %#ok<AGROW>
    end
    txt = [', slowest: ' strjoin(parts, ', ')];
end


function out = flatten_nested_table_outputs(result_tbl, output_names)
%FLATTEN_NESTED_TABLE_OUTPUTS  Expand nested-table output columns to flat rows.
%   For each row of result_tbl, if an output column's cell holds a table,
%   replicate that row's metadata across the inner table's rows and
%   concat the inner table's data columns. Non-table outputs pass
%   through unchanged. Output columns that contain a mix of tables and
%   non-tables are left as-is on a per-row basis.

    if isempty(result_tbl) || ~istable(result_tbl) || height(result_tbl) == 0
        out = result_tbl;
        return;
    end

    % Identify nested-table output columns (output_names columns that
    % contain at least one inner table).
    nested_cols = string.empty;
    for o = 1:numel(output_names)
        oname = output_names{o};
        if ~ismember(oname, result_tbl.Properties.VariableNames)
            continue;
        end
        col = result_tbl.(oname);
        if iscell(col)
            any_table = false;
            for r = 1:numel(col)
                if istable(col{r})
                    any_table = true;
                    break;
                end
            end
            if any_table
                nested_cols(end+1) = string(oname); %#ok<AGROW>
            end
        end
    end

    if isempty(nested_cols)
        out = result_tbl;
        return;
    end

    meta_cols = setdiff( ...
        string(result_tbl.Properties.VariableNames), ...
        [nested_cols, string(output_names)], 'stable');

    % Metadata column names are constant across every row (meta_block is
    % always repmat of these), so resolve them once instead of re-reading
    % meta_block.Properties.VariableNames per inner column.
    meta_var_names = cellstr(meta_cols);

    % Accumulate expanded rows as parallel meta/nested blocks (concatenated
    % once at the end) and pass-through rows separately. Deferring the
    % horizontal concat avoids paying table metadata reconciliation per row.
    meta_pieces = {};
    nested_pieces = {};
    passthrough_pieces = {};

    for r = 1:height(result_tbl)
        % Find the first non-empty nested table in this row to determine
        % how many rows this combo expands to. All nested columns are
        % expected to share the same height per combo.
        inner_h = 0;
        for nc = 1:numel(nested_cols)
            cell_val = result_tbl.(char(nested_cols(nc))){r};
            if istable(cell_val)
                inner_h = height(cell_val);
                break;
            end
        end
        if inner_h == 0
            % Pass the row through unchanged (no expansion needed).
            passthrough_pieces{end+1} = result_tbl(r, :); %#ok<AGROW>
            continue;
        end

        % Build the metadata block (replicated)
        meta_row = result_tbl(r, meta_var_names);
        meta_block = repmat(meta_row, inner_h, 1);

        % Fold each nested output column in. Work with whole inner tables
        % rather than decomposing into individual columns: pop any
        % meta-override columns into meta_block, prefix name collisions,
        % then horizontally concat the (usually single) inner table.
        nested_block = [];
        seen_names = meta_var_names;  % names already in use (meta + nested)

        for nc = 1:numel(nested_cols)
            nc_name = char(nested_cols(nc));
            cell_val = result_tbl.(nc_name){r};
            if istable(cell_val)
                inner = cell_val;
                innames = inner.Properties.VariableNames;

                % Inner columns matching a metadata column: prefer the
                % inner value (per-row data the user put in their output)
                % and drop them from the inner block.
                meta_hit = ismember(innames, meta_var_names);
                if any(meta_hit)
                    hit_names = innames(meta_hit);
                    for k = 1:numel(hit_names)
                        meta_block.(hit_names{k}) = inner.(hit_names{k});
                    end
                    inner(:, meta_hit) = [];
                    innames = inner.Properties.VariableNames;
                end

                % Disambiguate name collisions across nested outputs by
                % prefixing with the output name.
                coll = ismember(innames, seen_names);
                if any(coll)
                    for k = find(coll)
                        innames{k} = sprintf('%s_%s', nc_name, innames{k});
                    end
                    inner.Properties.VariableNames = innames;
                end

                seen_names = [seen_names, innames]; %#ok<AGROW>
                if isempty(nested_block)
                    nested_block = inner;
                else
                    nested_block = [nested_block, inner]; %#ok<AGROW>
                end
            else
                % Non-table cell — wrap in a cell column of inner_h
                % copies so widths line up.
                col = table(repmat({cell_val}, inner_h, 1), 'VariableNames', {nc_name});
                seen_names = [seen_names, {nc_name}]; %#ok<AGROW>
                if isempty(nested_block)
                    nested_block = col;
                else
                    nested_block = [nested_block, col]; %#ok<AGROW>
                end
            end
        end

        meta_pieces{end+1} = meta_block; %#ok<AGROW>
        if isempty(nested_block)
            nested_pieces{end+1} = table(); %#ok<AGROW>
        else
            nested_pieces{end+1} = nested_block; %#ok<AGROW>
        end
    end

    % Assemble. Expanded rows share a uniform schema, so stack meta and
    % nested blocks independently then horzcat once. Pass-through rows have
    % a different (full-output) schema and cannot be vertcat'd with expanded
    % rows, matching the original behavior (datasets are all-expanded or
    % all-passthrough in practice).
    have_expanded = ~isempty(meta_pieces);
    have_passthrough = ~isempty(passthrough_pieces);
    if have_expanded
        expanded = [vertcat(meta_pieces{:}), vertcat(nested_pieces{:})];
        if have_passthrough
            out = vertcat(expanded, vertcat(passthrough_pieces{:}));
        else
            out = expanded;
        end
    elseif have_passthrough
        out = vertcat(passthrough_pieces{:});
    else
        out = result_tbl;
    end
end


function val = coerce_meta_columns(val, meta_original_classes)
%COERCE_META_COLUMNS  Restore original MATLAB types on schema-key columns
%   inside a loaded input.  Handles plain tables and scifor wrappers
%   recursively.  Returns a fresh wrapper because scifor's wrappers
%   have read-only properties.

    if istable(val)
        val = coerce_table_columns(val, meta_original_classes);
        return;
    end
    if isa(val, 'scifor.Fixed')
        if istable(val.data)
            new_data = coerce_table_columns(val.data, meta_original_classes);
        else
            new_data = val.data;
        end
        % Flatten fixed_metadata struct to name-value pairs
        fnames = fieldnames(val.fixed_metadata);
        nv = cell(1, 2 * numel(fnames));
        for i = 1:numel(fnames)
            nv{2*i - 1} = fnames{i};
            nv{2*i} = val.fixed_metadata.(fnames{i});
        end
        val = scifor.Fixed(new_data, nv{:});
        return;
    end
    if isa(val, 'scifor.ColumnSelection')
        if istable(val.data)
            new_data = coerce_table_columns(val.data, meta_original_classes);
        else
            new_data = val.data;
        end
        val = val.with_data(new_data);
        return;
    end
    if isa(val, 'scifor.Merge')
        n = numel(val.tables);
        new_tables = cell(1, n);
        for i = 1:n
            inner = val.tables{i};
            if istable(inner)
                new_tables{i} = coerce_table_columns(inner, meta_original_classes);
            else
                % Recurse so nested wrappers also rebuild
                new_tables{i} = coerce_meta_columns(inner, meta_original_classes);
            end
        end
        val = scifor.Merge(new_tables{:}, name=val.name, how=val.how);
        return;
    end
end


function tbl = coerce_table_columns(tbl, meta_original_classes)
%COERCE_TABLE_COLUMNS  For each column whose name matches a metadata key
%   we tracked the original MATLAB class for, convert string values back
%   to that numeric / logical type.  Strings the user originally passed
%   stay strings (the tracked class will be 'string' or 'char').
    keys_tracked = keys(meta_original_classes);
    for i = 1:numel(keys_tracked)
        k = keys_tracked{i};
        if ~ismember(k, tbl.Properties.VariableNames)
            continue;
        end
        orig_class = meta_original_classes(k);
        col = tbl.(k);
        try
            switch orig_class
                case {'double', 'single', 'int8', 'int16', 'int32', ...
                      'int64', 'uint8', 'uint16', 'uint32', 'uint64'}
                    if isstring(col) || iscellstr(col)
                        num = str2double(string(col));
                        if all(~isnan(num) | ismissing(string(col)))
                            tbl.(k) = cast(num, orig_class);
                        end
                    end
                case 'logical'
                    if isstring(col) || iscellstr(col)
                        s = lower(string(col));
                        tbl.(k) = s == "true" | s == "1";
                    end
            end
        catch
            % Leave column as-is on any failure
        end
    end
end


function val = build_scifor_input_from_desc(desc)
%BUILD_SCIFOR_INPUT_FROM_DESC  Rebuild a MATLAB scifor wrapper (or table)
%   from a kind-tagged description produced by
%   ``py.scimatlab.bridge.for_each_describe_loaded_input``.
%
%   ``desc`` is a py.dict with a ``kind`` field. Cases:
%     'dataframe'         -> MATLAB table  (via from_python)
%     'fixed'             -> scifor.Fixed(inner, name, value, ...)
%     'column_selection'  -> scifor.ColumnSelection(inner_table, cols)
%     'merge'             -> scifor.Merge(inner1, inner2, ..., name=, how=)
%     'raw'               -> from_python(value) (constants, etc.)

    kind = char(desc{'kind'});
    switch kind
        case 'dataframe'
            val = scidb.internal.from_python(desc{'data'});

        case 'fixed'
            inner_val = build_scifor_input_from_desc(desc{'inner'});
            % fixed_metadata is a py.dict; flatten to name-value pairs
            py_meta = desc{'fixed_metadata'};
            keys_cell = cell(py.list(py_meta.keys()));
            nv = {};
            for ki = 1:numel(keys_cell)
                k = char(keys_cell{ki});
                nv{end+1} = k; %#ok<AGROW>
                nv{end+1} = scidb.internal.from_python(py_meta{k}); %#ok<AGROW>
            end
            val = scifor.Fixed(inner_val, nv{:});

        case 'column_selection'
            inner_val = build_scifor_input_from_desc(desc{'inner'});
            cols_py = cell(py.list(desc{'columns'}));
            cols = cellfun(@char, cols_py, 'UniformOutput', false);
            iter_flag = false;
            desc_keys = cellfun(@char, cell(py.list(desc.keys())), 'UniformOutput', false);
            if any(strcmp('iterate', desc_keys))
                iter_flag = logical(desc{'iterate'});
            end
            if any(strcmp('groups', desc_keys))
                % Column groups, in scifor's wire form (groups_to_wire).
                cols = column_spec_from_wire(desc{'groups'});
            end
            val = scifor.ColumnSelection(inner_val, cols, iter_flag);

        case 'merge'
            py_tables = desc{'tables'};
            n = int64(py.len(py_tables));
            tables_cell = cell(1, n);
            for ti = 1:n
                inner = build_scifor_input_from_desc(py_tables{ti});
                % Drop schema key columns that are entirely {0×0 double} cells.
                % These arise when a constituent was saved at a coarser granularity
                % (e.g. subject-level only): the spread layout fills unused schema
                % key columns with NaN/None, which from_python converts to empty
                % doubles.  Removing them before the merge lets filter_table_for_combo
                % skip those dimensions naturally, giving correct broadcast semantics.
                if istable(inner)
                    inner = drop_all_empty_cell_columns(inner);
                end
                tables_cell{ti} = inner;
            end
            val = scifor.Merge(tables_cell{:}, name=string(desc{'name'}), ...
                how=string(desc{'how'}));

        case 'pathinput'
            % The whole to_spec() JSON — aliases and key_regex included.
            val = scifor.PathInput.from_spec(char(desc{'spec'}));

        case 'colname'
            % Deferred ColName() marker — rebuild the MATLAB-side scifor
            % wrapper so +scifor/for_each.m substitutes the current
            % for_columns column name per iteration.
            val = scifor.ColName();

        case 'path_output'
            % Output-path template. The actual per-combo values come from
            % prepare's resolved_path_outputs (Python pre-resolves so
            % branch_param placeholder keys never cross the bridge); the
            % MATLAB scifor.PathOutput is the native-resolution fallback.
            val = scifor.PathOutput(char(desc{'template'}), name=char(desc{'name'}), ...
                formats=string(cellfun(@char, cell(desc{'formats'}), 'UniformOutput', false)));

        case 'raw'
            val = scidb.internal.from_python(desc{'value'});

        otherwise
            error('scidb:for_each:UnknownInputKind', ...
                'Unrecognized loaded-input kind from bridge: "%s"', kind);
    end
end


function tbl = drop_all_empty_cell_columns(tbl)
%DROP_ALL_EMPTY_CELL_COLUMNS  Remove columns whose every cell is an empty numeric.
%   Used to clean Merge constituent tables coming from the spread layout:
%   schema key columns for dimensions the variable was never saved with arrive
%   as cell arrays of {0×0 double} (NaN/None → [] via from_python).  Dropping
%   them lets filter_table_for_combo skip those dimensions automatically,
%   giving the correct broadcast semantics for coarse-level variables.
    col_names = tbl.Properties.VariableNames;
    drop = false(1, numel(col_names));
    for ci = 1:numel(col_names)
        col = tbl.(col_names{ci});
        if iscell(col) && ~isempty(col) && ...
                all(cellfun(@(x) isnumeric(x) && isempty(x), col))
            drop(ci) = true;
        end
    end
    if any(drop)
        tbl = tbl(:, col_names(~drop));
    end
end


function pi = find_pathinput(inputs)
%FIND_PATHINPUT  Find the first PathInput in inputs, unwrapping Fixed if needed.
    pi = [];
    fnames = fieldnames(inputs);
    for i = 1:numel(fnames)
        v = inputs.(fnames{i});
        if isa(v, 'scifor.PathInput')
            pi = v; return;
        end
        if isa(v, 'scidb.Fixed') && isa(v.var_type, 'scifor.PathInput')
            pi = v.var_type; return;
        end
    end
end


function tf = is_loadable(var_spec) %#ok<DEFNU>
%IS_LOADABLE  Check if an input spec is loadable (var type, Fixed, Merge, etc.).
    tf = isa(var_spec, 'scidb.BaseVariable') ...
      || isa(var_spec, 'scidb.Fixed') ...
      || isa(var_spec, 'scidb.Variant') ...
      || isa(var_spec, 'scidb.Keep') ...
      || isa(var_spec, 'scifor.PathInput') ...
      || isa(var_spec, 'scidb.Merge') ...
      || istable(var_spec) ...
      || (isa(var_spec, 'scidb.Fixed') && istable(var_spec.var_type));
end


function tf = is_metadata_compatible(val) %#ok<DEFNU>
%IS_METADATA_COMPATIBLE  Return true if val can be used as a save metadata key.
    tf = (isnumeric(val) && isscalar(val)) ...
      || (islogical(val) && isscalar(val)) ...
      || (isstring(val) && isscalar(val)) ...
      || ischar(val) ...
      || isstruct(val);
end


function out = plot_endpoint_call(user_fn, path_idx, saving_only, more_formats, fn_name, varargin)
%PLOT_ENDPOINT_CALL  MATLAB side of the plot_ endpoint wrapper.
%   Mirrors Python's _make_plot_wrapper: a returned graphics handle is
%   exported to the combo's resolved PathOutput path and closed; a returned
%   char/string passes through (the fn saved it itself). The effective
%   return is always the path char — records, lineage, skip_computed, and
%   artifact stamping all happen Python-side from that string.
%
%   The path is left out of the call when the function does not take it:
%   SAVING_ONLY (no path argument was stated, so scidb added its default),
%   or the function declares fewer arguments than it would be passed.
%
%   MORE_FORMATS: the other file types to export (PathOutput formats=), next
%   to the path. A function that saved its own file cannot have them.
    args = varargin;
    if ~isempty(path_idx) && path_idx <= numel(varargin)
        n_declared = nargin(user_fn);   % negative: the function takes varargin
        if saving_only || (n_declared >= 0 && numel(varargin) > n_declared)
            args(path_idx) = [];
        end
    end
    r = user_fn(args{:});
    if ischar(r) || isstring(r)
        if ~isempty(more_formats)
            error('scidb:for_each', ...
                ['Plotting function ''%s'' saves its own file, so SciStack ' ...
                 'cannot also save it as %s. Return the figure instead of a ' ...
                 'path, or choose one file type.'], fn_name, strjoin(more_formats, ', '));
        end
        out = char(string(r));
        py.scidb.run.pictures.note_picture(out);   % what is drawn, before the file is reused
        return;
    end
    if ~isempty(path_idx) && path_idx <= numel(varargin)
        out_path = char(string(varargin{path_idx}));
    else
        out_path = '';
    end
    if isempty(out_path)
        error('scidb:for_each', ...
            ['Plotting function ''%s'' returned a figure but no PathOutput ' ...
             'path was resolved for this combo.'], fn_name);
    end
    if ~isempty(r) && all(isgraphics(r))
        fig = ancestor(r(1), 'figure');
        export_endpoint_figure(fig, out_path);
        [folder, stem] = fileparts(out_path);
        written = {out_path};
        for k = 1:numel(more_formats)
            written{end+1} = fullfile(folder, [stem '.' more_formats{k}]); %#ok<AGROW>
            export_endpoint_figure(fig, written{end});
        end
        py.scidb.run.pictures.note_picture(written{:});
        close(fig);
        out = out_path;
        return;
    end
    error('scidb:for_each', ...
        ['Plotting function ''%s'' must return a graphics handle (figure/' ...
         'axes) or a path char; got %s.'], fn_name, class(r));
end


function export_endpoint_figure(fig, out_path)
%EXPORT_ENDPOINT_FIGURE  Save a figure by target extension.
%   exportgraphics covers raster + PDF; it cannot write SVG, so .svg routes
%   through print -dsvg.
    [~, ~, ext] = fileparts(out_path);
    switch lower(ext)
        case '.svg'
            print(fig, '-dsvg', out_path);
        otherwise
            exportgraphics(fig, out_path);
    end
end


function out = stat_endpoint_call(user_fn, path_idx, do_save, fn_name, varargin)
%STAT_ENDPOINT_CALL  MATLAB side of the stat_ endpoint wrapper.
%   Mirrors Python's _make_stat_wrapper: in DRAFT mode the resolved
%   PathOutput arg is replaced with [] (report writers should skip their
%   artifact) and the result is pretty-printed; the result struct (or JSON
%   char) is canonicalized by the bridge (normalize_stat_payload) so MATLAB
%   and Python runs of the same stat store BYTE-IDENTICAL payloads —
%   skip_computed's cross-language identity depends on that single
%   normalization point.
    report_path = '';
    if ~isempty(path_idx) && path_idx <= numel(varargin)
        if do_save
            report_path = char(string(varargin{path_idx}));
        else
            varargin{path_idx} = [];
        end
    end
    r = user_fn(varargin{:});
    if isstruct(r) || isa(r, 'containers.Map')
        json_str = jsonencode(r);
    elseif ischar(r) || isstring(r)
        json_str = char(string(r));
    else
        error('scidb:for_each', ...
            ['Statistics function ''%s'' must return a struct (e.g. a stats ' ...
             'result) or a JSON char; got %s.'], fn_name, class(r));
    end
    out = char(py.scimatlab.bridge.normalize_stat_result( ...
        json_str, report_path, fn_name));
    if ~do_save
        try
            pretty = jsonencode(jsondecode(out), 'PrettyPrint', true);
        catch
            pretty = out;  % PrettyPrint requires R2021a+; fall back to compact
        end
        fprintf('[stat draft] %s:\n%s\n', fn_name, pretty);
    end
end


function spec = describe_input_for_python(val)
%DESCRIBE_INPUT_FOR_PYTHON  Build a kind-tagged Python dict describing one
%   for_each input, for the for_each_prepare bridge.

    if isa(val, 'scidb.Merge')
        sub_specs = cell(1, numel(val.var_specs));
        for i = 1:numel(val.var_specs)
            sub_specs{i} = describe_input_for_python(val.var_specs{i});
        end
        spec = py.dict(pyargs('kind', 'merge', 'specs', py.list(sub_specs), ...
            'name', char(val.name), 'how', char(val.how)));

    elseif isa(val, 'scidb.Fixed')
        inner_desc = describe_input_for_python(val.var_type);
        fmeta_py = py.dict();
        fnames = fieldnames(val.fixed_metadata);
        for i = 1:numel(fnames)
            fmeta_py{fnames{i}} = scidb.internal.to_python( ...
                val.fixed_metadata.(fnames{i}));
        end
        spec = py.dict(pyargs('kind', 'fixed', ...
            'inner', inner_desc, ...
            'fixed_metadata', fmeta_py));

    elseif isa(val, 'scidb.AcrossVariants')
        % AcrossVariants is a prepare-time pooling marker (D1 opt-out):
        % ship the inner spec; the Python bridge rebuilds
        % scidb.AcrossVariants(inner), and all pooling/bp-column behavior
        % happens in Python's Step 12.
        inner_desc = describe_input_for_python(val.var_type);
        spec = py.dict(pyargs('kind', 'across_variants', 'inner', inner_desc));

    elseif isa(val, 'scifor.PathOutput')
        % Output-path template. Python prepare reconstructs a real
        % scifor.PathOutput so endpoint detection, branch_param placeholder
        % injection, and the collision guard all run; the finished per-combo
        % paths come back via resolved_path_outputs.
        spec = py.dict(pyargs('kind', 'path_output', ...
            'template', char(val.template), 'name', char(val.name), ...
            'formats', py.list(cellstr(val.formats))));

    elseif isa(val, 'scidb.Variant')
        % Variant is an orthogonal, load-time branch_params filter. Ship the
        % inner spec plus the pinned branch_params; the Python bridge rebuilds
        % scidb.Variant(inner, **branch_params), which injects the filter into
        % its subtree at load time.
        inner_desc = describe_input_for_python(val.var_type);
        bp_py = py.dict();
        bpnames = fieldnames(val.branch_params);
        for i = 1:numel(bpnames)
            bp_py{bpnames{i}} = scidb.internal.to_python( ...
                val.branch_params.(bpnames{i}));
        end
        spec = py.dict(pyargs('kind', 'variant', ...
            'inner', inner_desc, ...
            'branch_params', bp_py));

    elseif isa(val, 'scidb.Keep')
        % A derived-key filter. Python rebuilds scidb.Keep(inner, **keys),
        % reads the keys' definitions and blanks the loaded data in prepare.
        keys_py = py.dict();
        for i = 1:numel(val.key_names)
            keys_py{char(val.key_names(i))} = char(val.key_values(i));
        end
        spec = py.dict(pyargs('kind', 'keep', ...
            'inner', describe_input_for_python(val.var_type), ...
            'keys', keys_py));

    elseif isa(val, 'scidb.BaseVariable') && ...
            (~isempty(val.selected_columns) || (isprop(val, 'iterate') && val.iterate))
        scidb.internal.ensure_registered(class(val));
        is_iter = isprop(val, 'iterate') && val.iterate;
        % An iterate (for_columns) selection may have no explicit columns,
        % meaning "all data columns" — ship None so Python resolves them.
        if isempty(val.selected_columns)
            cols_py = py.None;
        else
            cols = val.selected_columns;
            cols_py = py.list(cellstr(cols(:)'));
        end
        spec = py.dict(pyargs('kind', 'column_selection', ...
            'type_name', class(val), ...
            'columns', cols_py, ...
            'iterate', logical(is_iter)));
        if isprop(val, 'column_groups') && ~isempty(val.column_groups)
            spec{'groups'} = column_groups_to_wire(val.column_groups);
        end

    elseif isa(val, 'scidb.BaseVariable')
        scidb.internal.ensure_registered(class(val));
        spec = py.dict(pyargs('kind', 'var_type', 'type_name', class(val)));

    elseif isa(val, 'scifor.PathInput')
        % Ship the Python object's own to_spec(): a field-by-field copy
        % here dropped aliases and key_regex until 2026-10-21, so a MATLAB
        % run discovered 0 files that a Python run found.
        spec = py.dict(pyargs('kind', 'pathinput', ...
            'spec', char(val.py_obj.to_spec())));

    elseif isa(val, 'scidb.ColName')
        % Deferred ColName() ships with no type_name; the Python bridge
        % resolves it to a scifor.ColName() marker (current for_columns
        % column). Static ColName(MyVar()) ships its type_name and is
        % resolved to a column-name string during Python prepare.
        if val.is_deferred()
            spec = py.dict(pyargs('kind', 'colname', 'deferred', true));
        else
            scidb.internal.ensure_registered(class(val.var_type));
            spec = py.dict(pyargs('kind', 'colname', 'deferred', false, ...
                'type_name', class(val.var_type)));
        end

    elseif istable(val)
        % A literal MATLAB table input: ship as a constant DataFrame so
        % Python's _is_loadable classifies it. Today's MATLAB scidb path
        % wraps tables in scifor.Fixed before reaching for_each; raw
        % tables are atypical here.
        spec = py.dict(pyargs('kind', 'constant', ...
            'value', scidb.internal.to_python(val)));

    else
        spec = py.dict(pyargs('kind', 'constant', ...
            'value', scidb.internal.to_python(val)));
    end
end


function [handles, py_glue] = build_glue_chains(glue_opt, inputs)
%BUILD_GLUE_CHAINS  Normalize the glue= option for MATLAB and for Python.
%
%   Returns HANDLES, a struct mapping each glued input name to a cell array
%   of MATLAB function handles (applied in order), and PY_GLUE, the matching
%   Python dict of {name, language, source_text, source_file, whole_table}
%   entries.
%
%   Python needs the SOURCE TEXT, not the handle: the glue's content hash is
%   what the virtual record id — and therefore the consuming function's
%   invocation identity — is derived from. Without it an edited glue body
%   would leave every downstream record green and stale.
%
%   A chain element may be EITHER:
%     * a MATLAB function handle — the body runs here: on a constant before
%       prepare (glue_constants_before_prepare), on a variable input once
%       per iteration and on a PathInput once per path, both in the loop
%       (build_glue_transforms);
%     * a struct with fields NAME, LANGUAGE ('python') and SOURCE_FILE — the
%       body runs in Python: in for_each_prepare (a constant, or a table
%       when the struct says whole_table = true), or through the bridge from
%       the loop (apply_iteration_glue once per iteration on a variable
%       input, apply_path_glue once per path on a PathInput). Such an
%       element contributes NO handle: MATLAB must not apply it again.
%   A chain must be single-language (scidb.run.glue._validate_chain).

    handles = struct();
    py_glue = py.dict();
    if isempty(glue_opt) || ~isstruct(glue_opt)
        return;
    end

    params = fieldnames(glue_opt);
    for pi = 1:numel(params)
        param = params{pi};
        entry = glue_opt.(param);
        if isa(entry, 'function_handle') || isstruct(entry)
            entry = {entry};
        elseif ~iscell(entry)
            error('scidb:glue:badChain', ...
                ['glue.%s must be a function handle, a python-glue struct, ' ...
                 'or a cell array of those; got %s.'], param, class(entry));
        end
        if isempty(entry)
            continue;
        end
        if ~isfield(inputs, param)
            scifor.Log.warn(['[glue] ''%s'': chain declared but there is no ' ...
                'such input on this call — glue not applied'], param);
            continue;
        end

        chain_list = py.list();
        matlab_handles = {};
        labels = {};
        for ci = 1:numel(entry)
            h = entry{ci};
            if isstruct(h)
                % Python glue: named and located by the GUI. On a variable
                % input it runs once per iteration, in the loop, through
                % scimatlab.bridge.apply_iteration_glue
                % (build_glue_transforms). The mode's default is scidb's
                % (GlueSpec): it is sent only when the struct states
                % whole_table, the library opt-in for a body that reads
                % across rows, applied by Python's prepare.
                % No handle to collect.
                if ~isfield(h, 'name') || ~isfield(h, 'source_file')
                    error('scidb:glue:badChain', ...
                        ['glue.%s element %d is a struct but has no name/' ...
                         'source_file fields.'], param, ci);
                end
                py_entry = py.dict(pyargs( ...
                    'name', h.name, ...
                    'language', 'python', ...
                    'source_text', '', ...
                    'source_file', h.source_file));
                if isfield(h, 'whole_table')
                    py_entry{'whole_table'} = logical(h.whole_table);
                end
                % Extra inputs (constants) for a Python glue: the piped
                % argument and argument -> value, built by the GUI
                % (matlab_command_format._format_glue_struct). Python's
                % GlueSpec unwraps and hashes them (scidb.run.glue).
                if isfield(h, 'extra_inputs') && isstruct(h.extra_inputs)
                    py_extras = py.dict();
                    extra_names = fieldnames(h.extra_inputs);
                    for ei = 1:numel(extra_names)
                        py_extras{extra_names{ei}} = scidb.internal.to_python( ...
                            h.extra_inputs.(extra_names{ei}));
                    end
                    py_entry{'extra_inputs'} = py_extras;
                    if isfield(h, 'pipe_param') && strlength(string(h.pipe_param)) > 0
                        py_entry{'pipe_param'} = char(h.pipe_param);
                    end
                end
                chain_list.append(py_entry);
                labels{end+1} = sprintf('%s (python)', h.name); %#ok<AGROW>
                continue;
            end
            if ~isa(h, 'function_handle')
                error('scidb:glue:badChain', ...
                    ['glue.%s element %d is a %s, not a function handle or ' ...
                     'a python-glue struct.'], param, ci, class(h));
            end
            name = func2str(h);
            if startsWith(name, '@')
                error('scidb:glue:badChain', ...
                    ['glue.%s element %d is an anonymous function. A glue ' ...
                     'node must be a NAMED function in its own file, so it ' ...
                     'can be hashed, exported and shown in the graph.'], ...
                    param, ci);
            end
            src = read_function_source(name);
            chain_list.append(py.dict(pyargs( ...
                'name', name, ...
                'language', 'matlab', ...
                'source_text', src, ...
                'source_file', which(name))));
            matlab_handles{end+1} = h; %#ok<AGROW>
            labels{end+1} = name; %#ok<AGROW>
        end
        py_glue{param} = chain_list;
        if ~isempty(matlab_handles)
            handles.(param) = matlab_handles;
        end
        scifor.Log.info('[glue] ''%s'': chain = [%s]', param, ...
            strjoin(labels, ', '));
    end
end


function src = read_function_source(name)
%READ_FUNCTION_SOURCE  Full .m source of a named function, for hashing.
%   Falls back to the bare name when the file cannot be read, so a glue node
%   still has a stable (if coarse) identity rather than failing the run.
    src = name;
    try
        path = which(name);
        if ~isempty(path) && exist(path, 'file') == 2
            src = fileread(path);
        else
            scifor.Log.warn(['[glue] could not locate source for ''%s'' on the ' ...
                'MATLAB path; hashing its name only, so edits to its body ' ...
                'will NOT invalidate downstream results.'], name);
        end
    catch err
        scifor.Log.warn('[glue] could not read source for ''%s'': %s', name, err.message);
    end
end


function scifor_inputs = decode_codec_inputs(scifor_inputs, inputs, py_db, rid_col)
%DECODE_CODEC_INPUTS  from_db on every loaded input whose class has custom storage.
%   Plain variable inputs and scidb.Fixed(variable) only: a column
%   selection, for_columns or Merge input hands the function the stored
%   columns themselves, so those stay tables (documented limitation).
    names = fieldnames(scifor_inputs);
    for i = 1:numel(names)
        k = names{i};
        if ~isfield(inputs, k)
            continue;
        end
        spec = inputs.(k);
        if isa(spec, 'scidb.Keep')
            spec = spec.var_type;  % a filter does not change the stored form
        end
        type_name = '';
        if isa(spec, 'scidb.BaseVariable') && isempty(spec.selected_columns) ...
                && ~(isprop(spec, 'iterate') && spec.iterate)
            type_name = class(spec);
        elseif isa(spec, 'scidb.Fixed') && isa(spec.var_type, 'scidb.BaseVariable')
            type_name = class(spec.var_type);
        end
        if isempty(type_name)
            continue;
        end
        codec = scidb.internal.codec(type_name);
        if ~codec.has_codec
            continue;
        end
        data_cols = string(cellfun(@char, ...
            cell(py.scimatlab.bridge.codec_storage_columns(type_name, py_db)), ...
            'UniformOutput', false));
        parts = strsplit(type_name, '.');
        scifor_inputs.(k) = scidb.internal.decode_codec_input( ...
            scifor_inputs.(k), codec, parts{end}, data_cols, rid_col);
        scifor.Log.info('for_each: input ''%s'' (%s) decoded with from_db', k, type_name);
    end
end


function value = apply_one_glue(value, h, param, schema_keys)
%APPLY_ONE_GLUE  One glue node against one loaded input value.
    name = func2str(h);

    % Wrappers (scifor.Fixed / scifor.ColumnSelection) carry the table on
    % .data — glue sees the table, never the wrapper. Named explicitly, as
    % Python's _unwrap_frame does: a duck-typed isobject/isprop test is true
    % for a MATLAB string too, and reading .data off the resolved path a
    % PathInput-fed glue receives threw MATLAB:class:GetProhibited (issue #21).
    wrapper = [];
    tbl = value;
    if (isa(value, 'scifor.Fixed') || isa(value, 'scifor.ColumnSelection')) ...
            && istable(value.data)
        wrapper = value;
        tbl = value.data;
    end

    if ~istable(tbl)
        % A scalar / array / struct: nothing to preserve, just apply.
        t0 = tic;
        out = h(tbl);
        scifor.Log.debug('[glue] ''%s'': applied %s (non-table) in %.3fs', ...
            param, name, toc(t0));
        if ~isempty(wrapper)
            value = rewrap_glued(wrapper, out, param);
        else
            value = out;
        end
        return;
    end

    all_cols = string(tbl.Properties.VariableNames);
    % Both spellings of an internal column. Python's are ``__``-prefixed, but
    % the bridge renames every one to ``x__`` on the way over because MATLAB
    % struct fields cannot start with an underscore (see
    % scimatlab.bridge._sanitize_rid_key). Matching only ``__`` here would
    % hand the record-id discriminator to the glue as an ordinary column —
    % where dropping or reordering it silently severs per-row provenance.
    hidden_mask = startsWith(all_cols, "__") | startsWith(all_cols, "x__");
    hidden = tbl(:, hidden_mask);
    visible = tbl(:, ~hidden_mask);

    present_keys = string.empty;
    before = {};
    for si = 1:numel(schema_keys)
        key = string(schema_keys{si});
        if ismember(key, string(visible.Properties.VariableNames))
            present_keys(end+1) = key; %#ok<AGROW>
            before{end+1} = visible.(char(key)); %#ok<AGROW>
        end
    end
    n_before = height(visible);

    t0 = tic;
    out = h(visible);
    elapsed = toc(t0);

    if ~istable(out)
        error('scidb:glue:rowsChanged', ...
            ['glue ''%s'' on parameter ''%s'' was given a %d-row table and ' ...
             'returned a %s. A glue node may change the column space but not ' ...
             'the row set — use a function node with a saved output for ' ...
             'anything that reduces rows.'], name, param, n_before, class(out));
    end
    if height(out) ~= n_before
        error('scidb:glue:rowsChanged', ...
            ['glue ''%s'' on parameter ''%s'' changed the row set: %d row(s) ' ...
             'in, %d row(s) out. Filtering, aggregating and exploding must be ' ...
             'an ordinary function node with a saved output.'], ...
            name, param, n_before, height(out));
    end

    for si = 1:numel(present_keys)
        key = char(present_keys(si));
        if ~ismember(string(key), string(out.Properties.VariableNames))
            error('scidb:glue:schemaKeysAltered', ...
                ['glue ''%s'' on parameter ''%s'' dropped schema-key column ' ...
                 '''%s''. Schema-key columns are visible to glue so it can ' ...
                 'group by them, but they drive per-combo slicing and must ' ...
                 'come back unchanged.'], name, param, key);
        end
        if ~isequal(out.(key), before{si})
            error('scidb:glue:schemaKeysAltered', ...
                ['glue ''%s'' on parameter ''%s'' altered schema-key column ' ...
                 '''%s''. Schema values are matched as strings during ' ...
                 'per-combo slicing, so even a type change makes every combo ' ...
                 'filter miss.'], name, param, key);
        end
    end

    % Re-attach the hidden bookkeeping columns by row position (safe exactly
    % because the row set is preserved). A glue that invented a __-prefixed
    % column loses to scidb's own.
    if width(hidden) > 0
        collisions = intersect(string(out.Properties.VariableNames), ...
                               string(hidden.Properties.VariableNames));
        if ~isempty(collisions)
            scifor.Log.warn(['[glue] ''%s'': %s produced internal column(s) %s ' ...
                '— overwritten by scidb''s own bookkeeping'], ...
                param, name, strjoin(cellstr(collisions), ', '));
            out(:, cellstr(collisions)) = [];
        end
        out = [out hidden];
    end

    scifor.Log.debug('[glue] ''%s'': applied %s (%d -> %d cols) in %.3fs', ...
        param, name, width(visible), width(out) - width(hidden), elapsed);

    if ~isempty(wrapper)
        value = rewrap_glued(wrapper, out, param);
    else
        value = out;
    end
end


function value = rewrap_glued(wrapper, out, param)
%REWRAP_GLUED  The wrapper the glue's input arrived in, around its output.
%
%   ColumnSelection and Fixed keep .data read-only (SetAccess = private), so
%   assigning wrapper.data from here threw (found 2026-12-10). A
%   ColumnSelection is rebuilt with with_data. Python's prepare already
%   applied the selection before the glue and set columns=[] ("all data
%   columns", scidb.run.glue._deliver_glue_output), so the consumer gets
%   every column the glue returned. Column groups are kept as they were.
%   A Fixed is rebuilt with its metadata, as coerce_input does.
    if isa(wrapper, 'scifor.ColumnSelection')
        value = wrapper.with_data(out);
        scifor.Log.debug(['[glue] ''%s'': ColumnSelection rebuilt around the ' ...
            'glue output (columns=[%s], %d cols)'], param, ...
            strjoin(cellstr(value.columns), ', '), width(out));
    else
        fnames = fieldnames(wrapper.fixed_metadata);
        nv = cell(1, 2 * numel(fnames));
        for i = 1:numel(fnames)
            nv{2*i - 1} = fnames{i};
            nv{2*i} = wrapper.fixed_metadata.(fnames{i});
        end
        value = scifor.Fixed(out, nv{:});
    end
end


function py_glued = glue_constants_before_prepare(handles, inputs, py_inputs_spec)
%GLUE_CONSTANTS_BEFORE_PREPARE  Run MATLAB glue on CONSTANT inputs, before prepare.
%
%   Returns a py.dict {param: glued value} for every constant-valued input
%   with a MATLAB chain. Python's prepare records the RAW value (still in
%   py_inputs_spec) and hashes this one into the __constant_glue__ hop
%   (scidb.run.glue.apply_constant_glue's preglued) — the same identity a
%   Python body would have produced. Python glue on a constant contributes no
%   handle and runs in prepare itself.
    py_glued = py.dict();
    params = fieldnames(handles);
    for i = 1:numel(params)
        param = params{i};
        if ~isfield(inputs, param)
            continue;
        end
        kind = string(py_inputs_spec{param}{'kind'});
        if kind ~= "constant"
            continue;   % a variable / PathInput head: applied later
        end
        value = inputs.(param);
        t0 = tic;
        for ci = 1:numel(handles.(param))
            value = apply_one_glue(value, handles.(param){ci}, param, {});
        end
        py_glued{param} = scidb.internal.to_python(value);
        scifor.Log.info(['[glue] ''%s'': MATLAB glue applied to the constant ' ...
            'before prepare (%s -> %s) in %.3fs; the raw value is what ' ...
            '__constants records'], param, class(inputs.(param)), class(value), toc(t0));
    end
end


function [transforms, stats, iter_stats] = build_glue_transforms(py_path_glue, py_iteration_glue, handles, prep_handle)
%BUILD_GLUE_TRANSFORMS  scifor _input_transforms for the glue that runs in the loop.
%
%   PY_ITERATION_GLUE is prepare's {param: 'matlab' | 'python'}: the chains
%   that run ONCE PER ITERATION, on the value the function is about to
%   receive (scidb.run.glue.fuse_glue decides; this installs exactly what it
%   lists, so no chain runs both before the loop and in it). A MATLAB chain
%   is applied here (ITERATION_GLUE_MATLAB); a Python chain through
%   scimatlab.bridge.apply_iteration_glue. ITER_STATS holds each MATLAB
%   chain's call count and time for LOG_ITERATION_GLUE_STATS (Python counts
%   its own).
%
%   PY_PATH_GLUE is prepare's {param: 'matlab' | 'python'}. Each transform
%   runs the chain ONCE PER DISTINCT RESOLVED PATH (the PathInput's level,
%   not the function's — docs/claude/free-code-glue-nodes.md §1) and returns
%   the cached result for every later combo with the same path:
%     * MATLAB glue: a containers.Map keyed by the path text, here — the
%       same key as Python's scidb.run.glue.PerPathGlue;
%     * Python glue: scimatlab.bridge.apply_path_glue, whose PerPathGlue owns
%       the cache; the result comes back through scidb.internal.from_python.
%   STATS holds the MATLAB caches so the run can log paths vs combos.
    transforms = struct();
    stats = struct();
    iter_stats = struct();
    try
        params = cell(py.list(py_path_glue.keys()));
    catch
        params = {};
    end
    for i = 1:numel(params)
        param = char(params{i});
        language = char(py_path_glue{param});
        if strcmp(language, 'python')
            transforms.(param) = @(v) scidb.internal.from_python( ...
                py.scimatlab.bridge.apply_path_glue(prep_handle, param, v));
            scifor.Log.info(['[glue] ''%s'': fed by a PathInput — Python ' ...
                'chain applied once per distinct path, through the bridge'], param);
        else
            if ~isfield(handles, param)
                error('scidb:glue:badChain', ['glue on ''%s'' is MATLAB ' ...
                    'but no MATLAB handle was collected for it.'], param);
            end
            cache = containers.Map('KeyType', 'char', 'ValueType', 'any');
            calls = containers.Map({'n'}, {0});
            chain = handles.(param);
            transforms.(param) = @(v) path_glue_cached(v, chain, param, cache, calls);
            stats.(param) = struct('cache', cache, 'calls', calls);
            scifor.Log.info(['[glue] ''%s'': fed by a PathInput — MATLAB ' ...
                'chain applied once per distinct path'], param);
        end
    end

    try
        iter_params = cell(py.list(py_iteration_glue.keys()));
    catch
        iter_params = {};
    end
    schema_keys = scifor.get_schema();
    for i = 1:numel(iter_params)
        param = char(iter_params{i});
        language = char(py_iteration_glue{param});
        if isfield(transforms, param)
            % One handle per input: a PathInput-fed chain and a per-iteration
            % chain on the same input would silently lose one of them.
            error('scidb:glue:badChain', ['glue on ''%s'' is listed both as ' ...
                'PathInput-fed and as per-iteration.'], param);
        end
        if strcmp(language, 'python')
            % The value crosses as a save does (to_python) and returns as a
            % load does (from_python); the chain, its contract and its call
            % count are Python's (scidb.run.glue.PerIterationGlue).
            transforms.(param) = @(v) restack_structs(v, scidb.internal.from_python( ...
                py.scimatlab.bridge.apply_iteration_glue( ...
                prep_handle, param, scidb.internal.to_python(v))));
            continue;
        end
        if ~isfield(handles, param)
            error('scidb:glue:badChain', ['glue on ''%s'' is MATLAB ' ...
                'but no MATLAB handle was collected for it.'], param);
        end
        counter = containers.Map({'n', 'seconds'}, {0, 0});
        chain = handles.(param);
        transforms.(param) = @(v) iteration_glue_matlab( ...
            v, chain, param, schema_keys, counter);
        iter_stats.(param) = struct('counter', counter, ...
            'names', {cellfun(@func2str, chain, 'UniformOutput', false)});
    end
end


function out = iteration_glue_matlab(value, chain, param, schema_keys, counter)
%ITERATION_GLUE_MATLAB  One iteration's value through a MATLAB glue chain.
%   COUNTER is a containers.Map (a handle), so calls and time add up across
%   the loop. A table value keeps apply_one_glue's contract (row set and
%   schema-key columns unchanged); anything else is simply passed through
%   the bodies.
    t0 = tic;
    out = value;
    for ci = 1:numel(chain)
        out = apply_one_glue(out, chain{ci}, param, schema_keys);
    end
    counter('n') = counter('n') + 1;
    counter('seconds') = counter('seconds') + toc(t0);
    % Several struct records arrive as a struct array: one result each, the
    % same contract a table's rows have (Python: PerIterationGlue).
    if isstruct(value) && ~isscalar(value)
        if istable(out)
            n_out = height(out);
        else
            n_out = numel(out);
        end
        if n_out ~= numel(value)
            error('scidb:glue:rowsChanged', ['glue on ''%s'' was given %d ' ...
                'records and returned %d. A glue node may change the fields ' ...
                'but not the number of records; use a function node with a ' ...
                'saved output for anything that reduces them.'], ...
                param, numel(value), n_out);
        end
    end
end


function out = restack_structs(value, out)
%RESTACK_STRUCTS  A struct array crosses to Python as a list of dicts and
%   returns as a cell of structs: make it a struct array again, so Python glue
%   hands the function the form it would have had without the glue.
    if isstruct(value) && ~isscalar(value) && iscell(out) ...
            && all(cellfun(@(x) isstruct(x) && isscalar(x), out(:)))
        try
            out = vertcat(out{:});
        catch
            % Records with different fields have no struct array; keep the cell.
        end
    end
end


function log_iteration_glue_stats(iter_stats)
%LOG_ITERATION_GLUE_STATS  INFO per MATLAB per-iteration chain: calls and
%   total time, in scidb's words (scidb.run.glue.iteration_summary_line, the
%   owner; the Python loop logs the same line).
    params = fieldnames(iter_stats);
    for i = 1:numel(params)
        st = iter_stats.(params{i});
        if st.counter('n') > 0
            scifor.Log.info('%s', char(py.scidb.run.glue.iteration_summary_line( ...
                params{i}, py.list(st.names), ...
                py.int(st.counter('n')), st.counter('seconds'))));
        end
    end
end


function out = path_glue_cached(value, chain, param, cache, calls)
%PATH_GLUE_CACHED  One combo's PathInput value through its glue chain, cached
%   by path text (containers.Map is a handle: the cache outlives the call).
    calls('n') = calls('n') + 1;
    key = char(string(value));
    if isKey(cache, key)
        out = cache(key);
        scifor.Log.debug('[glue] ''%s'': path %s glued (cached)', param, key);
        return;
    end
    t0 = tic;
    out = value;
    for ci = 1:numel(chain)
        out = apply_one_glue(out, chain{ci}, param, {});
    end
    cache(key) = out;
    scifor.Log.debug('[glue] ''%s'': path %s glued (miss) -> %s in %.3fs', ...
        param, key, class(out), toc(t0));
end


function log_path_glue_stats(stats)
%LOG_PATH_GLUE_STATS  INFO per MATLAB PathInput glue: distinct paths vs combos.
%   N == M on a coarse PathInput means the cache is not doing its job.
    params = fieldnames(stats);
    for i = 1:numel(params)
        s = stats.(params{i});
        if s.calls('n') > 0
            scifor.Log.info('[glue] ''%s'': %d distinct path(s) glued for %d combo(s)', ...
                params{i}, s.cache.Count, s.calls('n'));
        end
    end
end


function [meta_args, opts] = split_options(varargin)
%SPLIT_OPTIONS  Separate known option flags from metadata name-value pairs.
    opts.dry_run = false;
    opts.save = true;
    opts.as_table = string.empty;
    opts.db = [];
    opts.distribute = false;
    opts.where = [];
    opts.introspect = false;
    opts.on_error = 'continue';  % scifor owns it; validated there (Python)
    % [] = not given: Python decides (scidb.run.foreach_call.SKIP_COMPUTED_DEFAULT,
    % the one owner of this default; a pipeline step follows its run's option).
    opts.skip_computed = [];
    opts.categorical = false;   % scifor option; applied to the returned table
    opts.share_limits = struct();
    opts.schema_keys = string.empty;
    opts.schema_keys_given = false;
    % struct key -> 'numeric' | 'string'; recorded in the database (see help).
    opts.schema_key_types = struct();
    opts.schema_filter = struct();
    % Glue chains: struct mapping an INPUT name to a function handle, or a
    % cell array of handles applied in order, reshaping that input's loaded
    % table in memory before fn sees it. Never saved. See
    % docs/claude/free-code-glue-nodes.md.
    opts.glue = struct();
    % Input name -> declared Parameter name (see the parameter_names help).
    opts.parameter_names = struct();
    % Input name -> declared value as literal text (see the declared_values help).
    opts.declared_values = struct();
    % The step name ('' = none). See the step help.
    opts.step = "";
    % Schema location selection as JSON text ('' = none). See the help.
    opts.locations = '';
    opts.fn_name_override = '';
    opts.project_root = "";
    opts.fn_hash_override = '';
    % Deferred pipeline registration: '' = ambient (register into the
    % active pipeline if any), 'none' = force eager, or a scidb.Pipeline
    % to register into a non-ambient pipeline.
    opts.pipeline = '';

    % Which names are options is Python's call (scifor.option_pairs ->
    % scifor.options.classify_for_each_args, which also warns about a
    % misspelled option). This function only turns each value into the
    % MATLAB type the rest of for_each reads.
    [names, values, roles] = scifor.option_pairs(varargin, 'scidb');
    meta_args = {};
    for k = 1:numel(names)
        if strcmp(roles{k}, 'axis')
            meta_args(end+1:end+2) = {names{k}, values{k}}; %#ok<AGROW>
            continue;
        end
        val = values{k};
        switch string(names{k})
            case "dry_run"
                opts.dry_run = logical(val);
            case "save"
                opts.save = logical(val);
            case "preload"
                % Accepted and ignored (Python owns prepare).
            case "as_table"
                if islogical(val) || isstring(val)
                    opts.as_table = val;
                elseif ischar(val) || iscell(val)
                    opts.as_table = string(val);
                end
            case "db"
                opts.db = val;
            case "parallel"
                % Accepted and ignored (there is no parallel loop).
                if logical(val)
                    scifor.Log.warn('parallel=true ignored: for_each has no parallel loop');
                end
            case "distribute"
                opts.distribute = scifor.distribute_arg(val);
            case "on_error"
                opts.on_error = char(string(val));
                py.scifor.validate_on_error(opts.on_error);
            case "where"
                opts.where = val;
            case "introspect"
                opts.introspect = logical(val);
            case "skip_computed"
                opts.skip_computed = logical(val);
            case "categorical"
                opts.categorical = logical(val);
            case "share_limits"
                opts.share_limits = val;
            case "schema_keys"
                % Schema key names to iterate — structural sugar for
                % key=[] on each. Forwarded to for_each_prepare, which
                % seeds metadata_iterables via scifor.expand_schema_keys
                % (same function scidb.for_each's Python path uses).
                opts.schema_keys = string(val);
                opts.schema_keys_given = true;
            case "schema_key_types"
                % struct: schema key -> 'numeric' | 'string'. The
                % database owns it; for_each_prepare records it there.
                opts.schema_key_types = val;
            case "schema_filter"
                % struct: schema key -> explicit value list, overriding
                % auto-resolution (or constraining a non-iterated key
                % via where=). See Python scidb.for_each's schema_filter.
                opts.schema_filter = val;
            case "glue"
                % struct: input name -> glue function handle, or a cell
                % array of handles applied in order.
                opts.glue = val;
            case "parameter_names"
                opts.parameter_names = val;
            case "declared_values"
                opts.declared_values = val;
            case "step"
                opts.step = string(val);
            case "locations"
                opts.locations = val;
            case "project_root"
                opts.project_root = string(val);
            case "pipeline"
                opts.pipeline = val;
            case "_fn_name"
                opts.fn_name_override = char(val);
            case "_fn_hash"
                opts.fn_hash_override = char(val);
            otherwise
                if strcmp(roles{k}, 'option')
                    % Python declares an option this file cannot read yet.
                    error('scidb:for_each', ['for_each option "%s" has no ' ...
                        'MATLAB handling in +scidb/for_each.m split_options.'], names{k});
                end
                % An unknown leading-underscore name stays an iteration
                % axis, as it always has.
                meta_args(end+1:end+2) = {names{k}, val}; %#ok<AGROW>
        end
    end
end


function py_names = parameter_names_to_python(names)
%PARAMETER_NAMES_TO_PYTHON  struct (input -> declared Parameter name) ->
%   py.dict of str -> str, or py.None when empty. Values must be text: a
%   declared name is an identifier, and anything else is a caller bug worth
%   stopping on rather than recording a garbled name.
    if isempty(names) || ~isstruct(names) || isempty(fieldnames(names))
        py_names = py.None;
        return;
    end
    py_names = py.dict();
    fns = fieldnames(names);
    for k = 1:numel(fns)
        v = names.(fns{k});
        if ~(ischar(v) || (isstring(v) && isscalar(v)))
            error('scidb:for_each:parameterNames', ...
                ['parameter_names.%s must be the declared Parameter name ' ...
                 '(text), got a %s'], fns{k}, class(v));
        end
        py_names{fns{k}} = char(v);
    end
    scifor.Log.debug('parameter_names (input -> declared): %s', ...
        char(py.str(py_names)));
end


function py_values = declared_values_to_python(values)
%DECLARED_VALUES_TO_PYTHON  struct (input -> Python-literal text) -> py.dict
%   of str -> str, or py.None when empty. Text, not a value: a value would
%   cross as a double and lose the very spelling it states. Python parses it
%   (scidb.project.entities.declared_values_from_text).
    if isempty(values) || ~isstruct(values) || isempty(fieldnames(values))
        py_values = py.None;
        return;
    end
    py_values = py.dict();
    fns = fieldnames(values);
    for k = 1:numel(fns)
        v = values.(fns{k});
        if ~(ischar(v) || (isstring(v) && isscalar(v)))
            error('scidb:for_each:declaredValues', ...
                ['declared_values.%s must be the value as Python-literal ' ...
                 'text (e.g. ''6''), got a %s'], fns{k}, class(v));
        end
        py_values{fns{k}} = char(v);
    end
    scifor.Log.debug('declared_values (input -> literal): %s', ...
        char(py.str(py_values)));
end


function out_varargin = replace_name_value(in_varargin, name, new_value)
%REPLACE_NAME_VALUE  Replace a name-value pair's value in a varargin cell
%   array (case-insensitive on the name). Used by Step 0's EachOf
%   expansion to substitute a concrete filter for a where=EachOf(...) axis
%   before the recursive scidb.for_each() call — otherwise the recursive
%   call would see the same EachOf object in its own opts.where and expand
%   forever.
    out_varargin = in_varargin;
    for i = 1:2:numel(out_varargin)
        key = out_varargin{i};
        if (ischar(key) || isstring(key)) && strcmpi(string(key), name)
            out_varargin{i+1} = new_value;
            return;
        end
    end
    out_varargin{end+1} = name;
    out_varargin{end+1} = new_value;
end


function result_tbl = vertcat_each_of_results(branch_results, fn_name)
%VERTCAT_EACH_OF_RESULTS  Concatenate EachOf branch tables, with a clear
%   error (instead of a raw MATLAB vertcat failure) when branches disagree
%   on columns — which happens when the EachOf alternatives (e.g. two
%   scifor.PathInput templates) don't share the same placeholder/schema-key
%   names. MATLAB's table vertcat has no pandas-style NaN-union leniency,
%   so mismatched columns must be a hard, clearly-explained error.
    if isempty(branch_results)
        result_tbl = table();
        return;
    end
    first_vars = sort(string(branch_results{1}.Properties.VariableNames));
    for i = 2:numel(branch_results)
        these_vars = sort(string(branch_results{i}.Properties.VariableNames));
        if ~isequal(first_vars, these_vars)
            error('scidb:for_each:EachOfColumnMismatch', ...
                ['for_each(%s): EachOf branches produced result tables with ' ...
                 'different columns (branch 1: %s; branch %d: %s). Every ' ...
                 'EachOf alternative must resolve to the same schema-key/' ...
                 'metadata columns — e.g. two scifor.PathInput templates ' ...
                 'must use the same {placeholder} names even if root_folder ' ...
                 'differs.'], ...
                fn_name, strjoin(first_vars, ', '), i, strjoin(these_vars, ', '));
        end
    end
    result_tbl = vertcat(branch_results{:});
end


function s = describe_converted_input(val)
%DESCRIBE_CONVERTED_INPUT  One-line size summary of a converted input.
%   Reported next to the conversion's duration so a slow conversion in the
%   log is attributable to data volume rather than guessed at: '6.4s' alone
%   says nothing, '6.4s (table 419x17, 1.30GB)' names the cause.
%   Size reporting is best-effort — never fail a run over a log line.
    try
        w = whos('val');
        bytes_str = format_input_bytes(w.bytes);
    catch
        bytes_str = 'size unknown';
    end
    try
        if istable(val)
            s = sprintf('table %dx%d, %s', height(val), width(val), bytes_str);
        elseif isobject(val)
            s = sprintf('%s, %s', class(val), bytes_str);
        else
            s = sprintf('%s [%s], %s', class(val), ...
                strjoin(string(size(val)), 'x'), bytes_str);
        end
    catch
        s = bytes_str;
    end
end


function s = format_input_bytes(n)
%FORMAT_INPUT_BYTES  Human-readable byte count for conversion log lines.
    if n >= 1024^3
        s = sprintf('%.2fGB', n / 1024^3);
    elseif n >= 1024^2
        s = sprintf('%.1fMB', n / 1024^2);
    else
        s = sprintf('%.1fKB', n / 1024);
    end
end


function wire = column_groups_to_wire(groups)
%COLUMN_GROUPS_TO_WIRE  Column groups in scifor's wire form (Python
%   scifor.column_selection.groups_to_wire, the owner): a list of dicts with
%   'columns' and, for a named group, 'name'. Order is meaning.
    wire = py.list();
    for i = 1:numel(groups)
        g = py.dict(pyargs('columns', py.list(cellstr(groups(i).columns(:)'))));
        if strlength(groups(i).name) > 0
            g{'name'} = char(groups(i).name);
        end
        wire.append(g);
    end
end


function spec = column_spec_from_wire(wire)
%COLUMN_SPEC_FROM_WIRE  scifor's wire form back into a MATLAB column spec:
%   a dictionary when every group is named, else a cell array of string
%   arrays (scifor.ColumnSelection.parse_groups reads either).
    items = cell(py.list(wire));
    names = strings(1, numel(items));
    cols = cell(1, numel(items));
    all_named = ~isempty(items);
    for i = 1:numel(items)
        g = items{i};
        cols{i} = string(cellfun(@char, cell(py.list(g{'columns'})), 'UniformOutput', false));
        keys_i = cellfun(@char, cell(py.list(g.keys())), 'UniformOutput', false);
        if any(strcmp('name', keys_i))
            names(i) = string(char(g{'name'}));
        else
            all_named = false;
        end
    end
    if all_named
        spec = dictionary(names, cols);
    else
        spec = cols;
    end
end


function py_root = project_root_to_py(root)
%PROJECT_ROOT_TO_PY  project_root= as the bridge takes it ("" -> py.None).
    if strlength(root) == 0
        py_root = py.None;
    else
        py_root = char(root);
    end
end
