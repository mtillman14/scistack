classdef TestDistributeCases < matlab.unittest.TestCase
%TESTDISTRIBUTECASES  Where distribute=true files a returned table's rows,
%   against docs/claude/distribute-cases.json.
%
%   Owner: scifor.distribute (Python). This drives it end to end through
%   scifor.for_each over a MATLAB table (Python's
%   scifor/tests/test_distribute_cases.py reads the same file).

    methods (TestMethodSetup)
        function resetSchema(~)
            scifor.set_schema(string.empty(1, 0));
        end
    end

    methods (TestMethodTeardown)
        function clearSchema(~)
            scifor.set_schema(string.empty(1, 0));
        end
    end

    methods (Test)
        function test_shared_distribute_cases(tc)
            root = fullfile(fileparts(mfilename('fullpath')), '..', '..', '..', '..');
            spec = jsondecode(fileread(fullfile(root, 'docs', 'claude', 'distribute-cases.json')));
            cases = spec.cases;
            if ~iscell(cases)
                cases = num2cell(cases);
            end
            for i = 1:numel(cases)
                c = cases{i};
                scifor.set_schema(string(c.schema));
                frame = table_of(c.frame);
                args = iterate_args(c.iterate);
                target = true;
                if isfield(c, 'distribute')
                    target = string(c.distribute);  % a named target (the key)
                end
                run = @() scifor.for_each(@() frame, struct(), args{:}, distribute=target);
                if isfield(c, 'error')
                    % The case's error is a message substring, as in
                    % Python's test_distribute_cases.py. Not an identifier:
                    % plan-time refusals arrive as scifor:for_each
                    % (matlab_loop.refusal_id), refusals while distributing
                    % the returned table as MATLAB:Python:PyException.
                    try
                        run();
                        tc.verifyFail(sprintf('%s: expected an error containing "%s"', ...
                            c.name, c.error));
                    catch err
                        tc.verifySubstring(err.message, c.error, c.name);
                    end
                    continue
                end
                result = run();
                addresses = c.addresses;
                if ~iscell(addresses)
                    addresses = num2cell(addresses);
                end
                tc.verifyEqual(height(result), numel(addresses), c.name);
                for r = 1:numel(addresses)
                    keys = fieldnames(addresses{r});
                    for k = 1:numel(keys)
                        got = string(result.(keys{k})(r));
                        tc.verifyEqual(got, string(addresses{r}.(keys{k})), ...
                            sprintf('%s: row %d, %s', c.name, r, keys{k}));
                    end
                end
            end
        end
    end
end


function t = table_of(frame)
%TABLE_OF  A table from the case's columns. A JSON null in a text column is a
%   missing string.
    t = table();
    names = fieldnames(frame);
    for n = 1:numel(names)
        values = frame.(names{n});
        if iscell(values)
            column = strings(numel(values), 1);
            for v = 1:numel(values)
                if isempty(values{v})
                    column(v) = missing;
                else
                    column(v) = string(values{v});
                end
            end
            t.(names{n}) = column;
        else
            t.(names{n}) = values(:);
        end
    end
end


function args = iterate_args(iterate)
    args = {};
    if ~isstruct(iterate)
        return
    end
    names = fieldnames(iterate);
    for n = 1:numel(names)
        args = [args, {char(names{n}), string(iterate.(names{n}))}]; %#ok<AGROW>
    end
end
