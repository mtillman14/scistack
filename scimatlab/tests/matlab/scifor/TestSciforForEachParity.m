classdef TestSciforForEachParity < matlab.unittest.TestCase
%TESTSCIFORFOREACHPARITY  scifor.for_each accepts a scidb.for_each call.
%
%   Mirrors Python scifor/tests/test_outputs_parity.py:
%   - OUTPUTS as the third positional argument (as in scidb.for_each)
%   - scidb-only options (save, db, ...) accepted, logged and ignored
%   - objects in outputs= name their column by column_name / class name,
%     checked against the shared docs/claude/output-column-name-cases.json
%   - locations= (JSON text) narrows the combos via Python's owner

    methods (TestMethodSetup)
        function resetSchema(~)
            scifor.set_schema(string.empty(1, 0));
        end
    end

    methods (Test)

        % --- positional OUTPUTS ------------------------------------------

        function test_outputs_as_third_positional(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10.0;20.0], 'VariableNames', {'subject','value'});
            result = scifor.for_each(@(x) x * 2, struct('x', tbl), ...
                {"doubled"}, subject=[1 2]);
            tc.verifyEqual(result.doubled, [20.0; 40.0]);
        end

        function test_positional_and_named_outputs_agree(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10.0;20.0], 'VariableNames', {'subject','value'});
            a = scifor.for_each(@(x) x * 2, struct('x', tbl), {"y"}, subject=[1 2]);
            b = scifor.for_each(@(x) x * 2, struct('x', tbl), outputs={"y"}, subject=[1 2]);
            tc.verifyEqual(a, b);
        end

        % --- scidb-only options --------------------------------------------

        function test_db_only_options_are_ignored(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10.0;20.0], 'VariableNames', {'subject','value'});
            baseline = scifor.for_each(@(x) x * 2, struct('x', tbl), ...
                {"y"}, subject=[1 2]);
            result = scifor.for_each(@(x) x * 2, struct('x', tbl), {"y"}, ...
                save=false, db=[], introspect=true, skip_computed=true, ...
                schema_filter=struct(), glue=struct(), ...
                parameter_names=struct(), declared_values=struct(), ...
                pipeline='', preload=true, ...
                parallel=false, subject=[1 2]);
            tc.verifyEqual(result, baseline);
            names = ["save" "db" "introspect" "skip_computed" "schema_filter" ...
                "glue" "parameter_names" "declared_values" "pipeline" ...
                "preload" "parallel"];
            tc.verifyEmpty(intersect(names, string(result.Properties.VariableNames)));
        end

        function test_db_only_options_ignored_through_each_of(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10.0;20.0], 'VariableNames', {'subject','value'});
            result = scifor.for_each(@(x, k) x * k, ...
                struct('x', tbl, 'k', scifor.EachOf(2, 3)), {"y"}, ...
                save=true, subject=[1 2]);
            tc.verifyEqual(height(result), 4);
            tc.verifyFalse(ismember('save', result.Properties.VariableNames));
        end

        % --- objects in outputs --------------------------------------------

        function test_object_output_names_column_by_class(tc)
            scifor.set_schema(["subject"]);
            result = scifor.for_each(@() 42, struct(), {OcnPlain()}, subject=[1]);
            tc.verifyEqual(result.OcnPlain, 42);
        end

        function test_column_name_property_renames_column(tc)
            scifor.set_schema(["subject"]);
            result = scifor.for_each(@() 42, struct(), {OcnRenamed()}, subject=[1]);
            tc.verifyTrue(ismember('step_len', result.Properties.VariableNames));
            tc.verifyFalse(ismember('OcnRenamed', result.Properties.VariableNames));
        end

        function test_shared_output_column_name_cases(tc)
            path = fullfile(repo_root(), 'docs', 'claude', ...
                'output-column-name-cases.json');
            spec = jsondecode(fileread(path));
            cases = spec.cases;
            if ~iscell(cases)
                cases = num2cell(cases);
            end
            for i = 1:numel(cases)
                c = cases{i};
                if isfield(c, 'string') && ~isempty(c.string)
                    output = c.string;
                    label = c.string;
                else
                    output = feval(c.class);
                    label = c.class;
                end
                tc.verifyEqual(scifor.output_column_name(output), c.expected, ...
                    sprintf('case %s', label));
            end
        end

        % --- locations= ---------------------------------------------------

        function test_locations_json_narrows_combos(tc)
            scifor.set_schema(["subject", "trial"]);
            sel = '{"include": [[["subject", "1"]], [["subject", "2"], ["trial", "2"]]]}';
            result = scifor.for_each(@() 1, struct(), {"n"}, ...
                subject=[1 2], trial=[1 2], locations=sel);
            got = sortrows([result.subject, result.trial]);
            tc.verifyEqual(got, [1 1; 1 2; 2 2]);
        end

        function test_empty_locations_is_inert(tc)
            scifor.set_schema(["subject"]);
            result = scifor.for_each(@() 1, struct(), {"n"}, ...
                subject=[1 2], locations='');
            tc.verifyEqual(height(result), 2);
        end

        % --- frame_origin (delegates to scifor.failures.frame_origin) ------

        function test_frame_origin_framework_library_user(tc)
            fw = which('scifor.for_each');
            tc.verifyEqual(scifor.frame_origin(fw), 'framework');
            tc.verifyEqual(scifor.frame_origin(which('strjoin')), 'library');
            tc.verifyEqual(scifor.frame_origin(''), 'user');
            tc.verifyEqual(scifor.frame_origin(mfilename('fullpath')), 'user');
        end

        function test_broken_classifier_never_masks_the_user_error(tc)
            % 2026-11-03: under MATLAB R2023b's embedded Python 3.11,
            % os.__file__ was missing; classifying a frame raised, and that
            % error replaced the user's own in for_each. Break the
            % classifier's library lookup and check the record still
            % carries the user's message and frame_origin does not throw.
            pyrun(['import scifor.failures as f' newline ...
                'f._saved_library_dirs = f._library_dirs' newline ...
                'def _broken():' newline ...
                '    raise AttributeError("module os has no attribute __file__")' newline ...
                'f._library_dirs = _broken' newline ...
                'f.frame_origin.cache_clear()']);
            tc.addTeardown(@() pyrun(['import scifor.failures as f' newline ...
                'f._library_dirs = f._saved_library_dirs' newline ...
                'f.frame_origin.cache_clear()']));

            tc.verifyEqual(scifor.frame_origin(which('strjoin')), 'user');
            try
                error('user:boom', 'the user error');
            catch err
            end
            record = scifor.failure_from_mexception(err, 'fn', 'subject=1', 'call', false);
            tc.verifyEqual(record.message, 'the user error');
            tc.verifyEqual(record.exc_type, 'user:boom');
        end

        % --- scidb.Log is scifor.Log ------------------------------------

        function test_scidb_log_inherits_scifor_log(tc)
            tc.verifyEqual(scidb.Log.DEBUG, scifor.Log.DEBUG);
            tc.verifyEqual(scidb.Log.get_level(), scifor.Log.get_level());
        end

    end

end

function root = repo_root()
%REPO_ROOT  The monorepo root (four levels above tests/matlab/scifor).
    root = fullfile(fileparts(mfilename('fullpath')), '..', '..', '..', '..');
end
