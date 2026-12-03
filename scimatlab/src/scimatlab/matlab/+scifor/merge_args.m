function [tables, name, how] = merge_args(args, err_id)
%SCIFOR.MERGE_ARGS  Split a Merge constructor's arguments into constituents
%   and the trailing name= / how= pairs, validated as Python's scifor.Merge
%   does (count, nesting, name, how). Used by scifor.Merge and scidb.Merge.
    name = "";
    how = "exact";
    while numel(args) >= 2 && (ischar(args{end - 1}) || isstring(args{end - 1})) ...
            && any(strcmpi(string(args{end - 1}), ["name" "how"]))
        key = lower(string(args{end - 1}));
        if key == "name"
            name = strtrim(string(args{end}));
        else
            how = string(args{end});
        end
        args(end - 1:end) = [];
    end
    tables = args;
    if numel(tables) < 2
        error(err_id, 'Merge requires at least 2 inputs, got %d.', numel(tables));
    end
    for i = 1:numel(tables)
        if isa(tables{i}, 'scifor.Merge') || isa(tables{i}, 'scidb.Merge')
            error(err_id, 'Cannot nest Merge inside another Merge.');
        end
        refuse_iterating_constituent(tables{i}, err_id);
    end
    if ~isscalar(name) || strlength(name) == 0
        error(err_id, ['Merge requires a non-empty name= (e.g. name="gait_force"); ' ...
            'it identifies the Merge node on the canvas and in history.']);
    end
    if ~any(how == scifor.merge_hows())
        error(err_id, 'Merge how="%s" is not one of %s.', how, ...
            strjoin(scifor.merge_hows(), ', '));
    end
end


function refuse_iterating_constituent(spec, err_id)
%REFUSE_ITERATING_CONSTITUENT  for_columns (iterate / column groups) is not
%   applied inside a Merge; it used to be silently ignored while still
%   changing the key (Python: scifor.merge._refuse_iterating_constituent,
%   decided 2026-12-03). Looks through Fixed / Variant / AcrossVariants.
    for depth = 1:10
        if isa(spec, 'scifor.ColumnSelection') || isa(spec, 'scidb.BaseVariable')
            iterating = isprop(spec, 'iterate') && spec.iterate;
            if ~iterating && isprop(spec, 'column_groups')
                iterating = ~isempty(spec.column_groups);
            end
            if iterating
                error(err_id, ['A Merge constituent runs once per column (for_columns), ' ...
                    'which a Merge does not apply. Pass a plain column list ' ...
                    '(MyVar(["a", "b"])), or pass the other variable as a second ' ...
                    'argument next to MyVar().for_columns(...), or loop over the ' ...
                    'merged columns inside the function.']);
            end
            return;
        elseif isobject(spec) && isprop(spec, 'var_type')
            spec = spec.var_type;
        elseif isobject(spec) && isprop(spec, 'data') && isprop(spec, 'fixed_metadata')
            spec = spec.data;
        else
            return;
        end
    end
end
