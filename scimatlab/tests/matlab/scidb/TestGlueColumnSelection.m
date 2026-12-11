classdef TestGlueColumnSelection < matlab.unittest.TestCase
%TESTGLUECOLUMNSELECTION  MATLAB glue on a column-selected input (2026-12-10).
%
%   The input's column selection applies BEFORE the glue, and the consumer
%   receives every column the glue returned
%   (docs/claude/free-code-glue-nodes.md §4c). Python's prepare restricts
%   the table and sets columns=[] (scidb.run.glue); +scidb/for_each.m
%   rebuilds the ColumnSelection around the glue output (rewrap_glued).
%   Before this, apply_one_glue assigned the read-only ColumnSelection.data
%   and threw. The Python half is scimatlab/tests/test_bridge_glue.py
%   TestColumnSelectionBeforePythonGlueInAMatlabRun.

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
            global GLUE_TEST_COLUMNS %#ok<GVMIS>
            GLUE_TEST_COLUMNS = {};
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
        function test_matlab_glue_sees_only_the_selection(testCase)
            global GLUE_TEST_COLUMNS %#ok<GVMIS>
            scidb.for_each(@sum_array, ...
                struct('x', RawSignal("signal")), ...
                {ProcessedSignal()}, ...
                'subject', [1 2], 'session', "A", ...
                'glue', struct('x', @glue_test_rename_signal));

            testCase.verifyEqual(numel(GLUE_TEST_COLUMNS), 1, ...
                'MATLAB glue runs once, on the whole table');
            seen = GLUE_TEST_COLUMNS{1};
            testCase.verifyFalse(ismember("baseline", seen), ...
                'the unselected column must be gone before the glue');
            testCase.verifyTrue(ismember("signal", seen));

            % The consumer gets the glue's renamed column: 1+2 and 2+4.
            r1 = ProcessedSignal().load('subject', 1, 'session', 'A');
            r2 = ProcessedSignal().load('subject', 2, 'session', 'A');
            testCase.verifyEqual(double(r1.data), 3, 'AbsTol', 1e-10);
            testCase.verifyEqual(double(r2.data), 6, 'AbsTol', 1e-10);
        end
    end
end
