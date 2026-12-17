classdef PathOutput < handle
%SCIFOR.PATHOUTPUT  Output-path template for for_each.
%
%   Unlike scifor.PathInput — which locates EXISTING input files — a
%   PathOutput is a pure output-path template: for_each substitutes the
%   current combo's metadata into {key} placeholders and hands the
%   resolved path to the user function as a plain argument. There is no
%   discovery, no regex, and no file reading; the function decides what
%   to write where.
%
%   PO = scifor.PathOutput(TEMPLATE, name=NAME)
%
%   NAME is required (like scifor.PathInput): it is the output's
%   identity, and the template is only where the file goes. A {name}
%   token in the template resolves to it. Identity is computed
%   Python-side; MATLAB only carries the name across the bridge.
%
%   FORMATS (optional), e.g. formats=["png" "svg" "eps"], are the file types
%   scidb.for_each saves a plot_ function's figure as: one file each, the
%   same path but for the extension.
%
%   Substitution is a literal string replacement of each {key}:
%     - Combo metadata: {subject}, {session}, ... (schema keys).
%     - {ColName}: the current for_columns column (inside a for_columns
%       iteration).
%     - On the scidb.for_each path additionally branch_param placeholders
%       ({low_hz}, {bandpass.low_hz}, {variant}) — those are resolved
%       PYTHON-side during prepare (dotted names cannot be MATLAB struct
%       fields), and the finished per-combo paths cross the bridge; this
%       class's native resolve() covers only the pure-MATLAB scifor path
%       (schema keys + {ColName}).
%
%   A plot_* function does not need one: scidb names and saves the figure it
%   returns (under plots/, or [outputs] folder in scistack.toml). Give one
%   to choose the file. It is passed only to a function that declares it.
%
%   Example:
%       scidb.for_each(@plot_timeseries, ...
%           struct('signal', RawSignal(), ...
%                  'filename', scifor.PathOutput("plots/{subject}_{trial}.png", name="timeseries")), ...
%           {PlotFigure()}, ...
%           subject=["1" "2"], trial=["1" "2" "3"]);

    properties (SetAccess = private)
        template  string   % Path template with {key} placeholders
        name      string   % Identity of this output (required)
        formats   string   % File types a plot_ figure is saved as; empty: the template's
    end

    methods
        function obj = PathOutput(template, opts)
        %PATHOUTPUT  Construct a named output-path template.
            arguments
                template  string
                opts.name string = ""
                opts.formats string = strings(1, 0)
            end
            if strlength(template) == 0
                error('scifor:PathOutput', 'PathOutput template must be non-empty.');
            end
            if strlength(strtrim(opts.name)) == 0
                error('scifor:PathOutput', ['PathOutput requires name=, e.g. ' ...
                    'scifor.PathOutput("plots/{name}/{subject}.png", name="step_length"). ' ...
                    'The name is the output''s identity; the template is only where the file goes.']);
            end
            obj.template = template;
            obj.name = opts.name;
            obj.formats = reshape(opts.formats, 1, []);
        end

        function resolved = resolve(obj, metadata, column)
        %RESOLVE  Substitute combo metadata (and optionally the current
        %   for_columns column) into the template. Literal strrep per key;
        %   keys missing from the metadata are left untouched (mirrors the
        %   Python scifor.PathOutput.resolve contract).
            arguments
                obj
                metadata  struct = struct()
                column    string = ""
            end
            resolved = strrep(char(obj.template), '{name}', char(obj.name));
            fields = fieldnames(metadata);
            for i = 1:numel(fields)
                key = fields{i};
                val = metadata.(key);
                if isnumeric(val)
                    val_str = char(string(val));
                else
                    val_str = char(string(val));
                end
                resolved = strrep(resolved, ['{' key '}'], val_str);
            end
            if strlength(column) > 0
                resolved = strrep(resolved, '{ColName}', char(column));
            end
        end

        function tf = has_column_token(obj)
        %HAS_COLUMN_TOKEN  True if the template references {ColName}.
            tf = contains(obj.template, "{ColName}");
        end
    end
end
