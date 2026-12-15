classdef TestSciforPythonFailures < matlab.unittest.TestCase
%TESTSCIFORPYTHONFAILURES  A Python exception that reaches MATLAB's loop is
%   classified by Python (scifor.matlab_loop.failure_json), so the user's
%   Python line is found. Before 2026-12-14 a user's Python glue that raised
%   read "SciStack internal error, not caused by your code" and "failed to
%   filter <param>" (run=c94d0f1b): MATLAB's stack ends at the py. call.

    properties
        ModDir
        ModName
    end

    methods (TestMethodSetup)
        function write_user_module(tc)
            % A module outside SciStack and site-packages: a "user" frame.
            tc.ModDir = tempname;
            mkdir(tc.ModDir);
            [~, stem] = fileparts(tc.ModDir);
            tc.ModName = ['user_glue_' stem];
            fid = fopen(fullfile(tc.ModDir, [tc.ModName '.py']), 'w');
            fprintf(fid, 'def glue(df):\n    return df["seconds"]\n');
            fclose(fid);
            py.sys.path.insert(int32(0), tc.ModDir);
            tc.addTeardown(@() rmdir(tc.ModDir, 's'));
        end
    end

    methods (Test)

        function test_a_python_error_is_blamed_on_the_users_python_line(tc)
            mod = py.importlib.import_module(tc.ModName);
            err = [];
            try
                mod.glue(py.dict(pyargs('L', 1)));
            catch err
            end
            tc.assertClass(err, 'matlab.exception.PyException');

            record = scifor.failure_from_mexception(err, 'fn', 'subject=1', 'prepare_inputs', false);

            tc.verifyEqual(record.exc_type, 'KeyError');
            tc.verifyEqual(record.blame, 'user_code');
            tc.verifyEqual(record.combo, 'subject=1');
            tc.verifyEqual(record.stage, 'prepare_inputs');
            tc.verifyNotEmpty(record.user_frame);
            tc.verifySubstring(record.user_frame.file, tc.ModName);
            tc.verifyEqual(record.user_frame.line, 2);
        end

        function test_a_failing_python_transform_is_reported_as_glue(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10;20], 'VariableNames', {'subject','value'});
            mod = py.importlib.import_module(tc.ModName);
            transform = @(v) mod.glue(py.dict(pyargs('L', v)));

            log_text = evalc(['result = scifor.for_each(@(x) x, struct(''x'', tbl), ' ...
                '''_input_transforms'', struct(''x'', transform), ''subject'', [1 2]);']); %#ok<NASGU>

            tc.verifySubstring(log_text, 'glue on x failed');
            tc.verifyFalse(contains(log_text, 'failed to filter x'));
        end

        function test_a_matlab_error_keeps_the_matlab_classifier(tc)
            err = MException('MATLAB:test', 'plain');
            record = scifor.failure_from_mexception(err, 'fn', 'subject=1', 'call', false);
            tc.verifyEqual(record.exc_type, 'MATLAB:test');
        end

    end
end
