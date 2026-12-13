classdef TestGlueColumnSelection < matlab.unittest.TestCase
%TESTGLUECOLUMNSELECTION  MATLAB glue on a column-selected input.
%
%   Glue runs once per iteration, on the value the function is about to
%   receive (.claude/plan-glue-per-iteration-in-matlab-runs.md, stage 2).
%   So the input's column selection is the loop's, as without glue: the
%   glue is handed the selected column's values for one combo, never the
%   whole loaded table and never an unselected column. The Python half is
%   scimatlab/tests/test_bridge_glue.py TestColumnSelectionWithMatlabGlue.

    properties
        test_dir
    end

    methods (TestClassSetup)
        function addPaths(~)
            this_dir = fileparts(mfilename('fullpath'));
            run(fullfile(this_dir, 'setup_paths.m'));
        end
    end

    methods (TestMethodSetup)
        function setupDatabase(testCase)
            testCase.test_dir = tempname;
            mkdir(testCase.test_dir);
            scidb.configure_database( ...
                fullfile(testCase.test_dir, 'test.duckdb'), ...
                ["subject", "session"]);
            global GLUE_TEST_SEEN %#ok<GVMIS>
            GLUE_TEST_SEEN = {};
            for subj = [1 2]
                RawSignal().save(table([1.0; 2.0] * subj, [0.5; 0.5], ...
                    'VariableNames', {'signal', 'baseline'}), ...
                    'subject', subj, 'session', 'A');
            end
        end
    end

    methods (TestMethodTeardown)
        function cleanup(testCase)
            try
                scidb.get_database().close();
            catch
            end
            if isfolder(testCase.test_dir)
                rmdir(testCase.test_dir, 's');
            end
        end
    end

    methods (Test)
        function test_matlab_glue_gets_each_combos_selected_values(testCase)
            global GLUE_TEST_SEEN %#ok<GVMIS>
            scidb.for_each(@sum_array, ...
                struct('x', RawSignal("signal")), ...
                {ProcessedSignal()}, ...
                'subject', [1 2], 'session', "A", ...
                'glue', struct('x', @glue_test_times_ten));

            testCase.verifyEqual(numel(GLUE_TEST_SEEN), 2, ...
                'MATLAB glue runs once per iteration');
            for i = 1:numel(GLUE_TEST_SEEN)
                testCase.verifyFalse(istable(GLUE_TEST_SEEN{i}), ...
                    'the glue gets the selected column''s values, as the function does');
                testCase.verifyEqual(numel(GLUE_TEST_SEEN{i}), 2, ...
                    'one combo''s two rows, not all four');
            end

            % The function gets the glue's output: (1+2)*10 and (2+4)*10.
            r1 = ProcessedSignal().load('subject', 1, 'session', 'A');
            r2 = ProcessedSignal().load('subject', 2, 'session', 'A');
            testCase.verifyEqual(double(r1.data), 30, 'AbsTol', 1e-10);
            testCase.verifyEqual(double(r2.data), 60, 'AbsTol', 1e-10);
        end
    end
end
