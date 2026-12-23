classdef Keep
%SCIDB.KEEP  Give a for_each input only the data with a derived-key value.
%
%   K = scidb.Keep(TYPE, KEY=VALUE, ...)
%
%   The derived keys are the project's (the Derived keys window, or
%   scidb.set_derived_key and its relatives). Several keys: all must match.
%
%       scidb.for_each(@aggTableData, ...
%           struct('structVector', ...
%               scidb.Keep(SegmentedXSENS(), joint_laterality="Ipsi")), ...
%           {AggIpsi()}, subject=[], session=[]);
%
%   What the function receives:
%     - A field (column) whose key value is another one is filled with NaN at
%       the same size. Its name stays, so struct arrays keep their fields.
%       Text becomes empty.
%     - A record with nothing left is not passed.
%     - A call with no record left does not run.
%
%   TYPE is a variable, a column selection (MyVar("col")), or a
%   scidb.Fixed / Variant / AcrossVariants; the order of the wrappers does
%   not matter. Not a scidb.Merge or an EachOf.
%
%   Python does all of it (scidb/src/scidb/run/keep_input.py): this class only
%   carries the pairs over. Editing a key's definition makes the results that
%   used it out of date.
%
%   Properties:
%       var_type - what is filtered
%       key_names, key_values - the derived keys and the value kept of each
%                  (strings; a key name need not be a valid MATLAB name)

    properties (SetAccess = private)
        var_type
        key_names  string
        key_values string
    end

    methods
        function obj = Keep(var_type, varargin)
            if isa(var_type, 'scidb.Merge')
                error('scidb:Keep', ...
                    ['Keep cannot wrap a Merge: its columns come from several ', ...
                     'variables. Save the merged table as a variable first, ', ...
                     'then Keep that.']);
            end
            if isa(var_type, 'scifor.EachOf')
                error('scidb:Keep', ...
                    ['Keep cannot wrap an EachOf, which must stay outermost: ', ...
                     'EachOf(Keep(A, side="L"), Keep(A, side="R")).']);
            end
            if isempty(varargin) || mod(numel(varargin), 2) ~= 0
                error('scidb:Keep', ...
                    ['Keep needs name-value pairs of a derived key and its ', ...
                     'value, e.g. scidb.Keep(Angles(), joint_side="L").']);
            end
            names = strings(1, 0);
            values = strings(1, 0);
            for i = 1:2:numel(varargin)
                key = char(varargin{i});
                value = string(varargin{i+1});
                if ~isscalar(value) || ismissing(value)
                    error('scidb:Keep', ...
                        'Keep takes one value per key; %s was given %d.', key, numel(value));
                end
                names(end+1) = string(key); %#ok<AGROW>
                values(end+1) = value; %#ok<AGROW>
            end
            obj.var_type = var_type;
            obj.key_names = names;
            obj.key_values = values;
        end

        function disp(obj)
            parts = obj.key_names + "=""" + obj.key_values + """";
            fprintf('  scidb.Keep(%s, %s)\n', class(obj.var_type), strjoin(parts, ', '));
        end
    end
end
