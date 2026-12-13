classdef TestGlueIteration < matlab.unittest.TestCase
%TESTGLUEITERATION  Glue on a variable input runs once per iteration.
%
%   A glue node receives the same slice its consuming function receives,
%   one call per iteration, in a MATLAB run as in a Python one
%   (.claude/plan-glue-per-iteration-in-matlab-runs.md). Before 2026-12-12
%   a MATLAB run handed every variable-fed glue the whole loaded table.
%   Found on afl.duckdb: a seconds-to-samples glue converted only the first
%   trial, and the other trials were segmented with seconds used as sample
%   indices, without an error.
%   Python halves: scidb/tests/test_glue.py, scimatlab/tests/test_bridge_glue.py.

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
            global GLUE_TEST_SEEN CAPTURED_VALUES %#ok<GVMIS>
            GLUE_TEST_SEEN = {};
            CAPTURED_VALUES = {};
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

        function test_matlab_glue_converts_every_iterations_own_value(testCase)
            global GLUE_TEST_SEEN %#ok<GVMIS>
            save_scalars([1 2 3]);

            scidb.for_each(@sum_array, struct('x', ScalarVar()), ...
                {ProcessedSignal()}, ...
                'subject', [1 2 3], 'session', "A", ...
                'glue', struct('x', @glue_test_times_ten));

            testCase.verifyEqual(numel(GLUE_TEST_SEEN), 3, ...
                'one glue call per iteration, not one for the whole table');
            testCase.verifyEqual(sort(cellfun(@double, GLUE_TEST_SEEN)), [1 2 3], ...
                'each call gets one iteration''s value');
            for subj = [1 2 3]
                r = ProcessedSignal().load('subject', subj, 'session', 'A');
                testCase.verifyEqual(double(r.data), 10 * subj, 'AbsTol', 1e-10, ...
                    sprintf('subject %d must be converted, not only the first', subj));
            end
        end

        function test_a_failing_glue_fails_that_iteration_only(testCase)
            save_scalars([1 2 3]);

            scidb.for_each(@sum_array, struct('x', ScalarVar()), ...
                {ProcessedSignal()}, ...
                'subject', [1 2 3], 'session', "A", ...
                'glue', struct('x', @glue_test_fail_on_two));

            testCase.verifyTrue(was_saved(1));
            testCase.verifyFalse(was_saved(2), ...
                'the iteration whose glue raised saves nothing');
            testCase.verifyTrue(was_saved(3));
        end

        function test_an_identity_glue_leaves_the_value_unchanged(testCase)
        %   Class, size and orientation: what the function gets with an
        %   identity glue is exactly what it gets without glue.
            global CAPTURED_VALUES GLUE_TEST_SEEN %#ok<GVMIS>
            values = {5, [1; 2; 3], struct('hs', [1.5; 2.5; 3.5], 'n', 3)};
            for k = 1:numel(values)
                ScalarVar().save(values{k}, 'subject', k, 'session', 'A');
            end
            args = {struct('x', ScalarVar()), {ProcessedSignal()}, ...
                'subject', [1 2 3], 'session', "A", 'save', false};

            CAPTURED_VALUES = {};
            scidb.for_each(@capture_value, args{:});
            plain = CAPTURED_VALUES;

            CAPTURED_VALUES = {};
            scidb.for_each(@capture_value, args{:}, ...
                'glue', struct('x', @glue_test_identity));
            glued = CAPTURED_VALUES;

            testCase.verifyEqual(numel(plain), 3);
            testCase.verifyEqual(glued, plain, ...
                'an identity glue must not change what the function receives');
            testCase.verifyEqual(GLUE_TEST_SEEN, plain, ...
                'the glue is handed the function''s own value');
        end

        function test_an_unchanged_rerun_skips_and_an_edit_recomputes(testCase)
            global GLUE_TEST_SEEN %#ok<GVMIS>
            save_scalars([1 2]);
            args = {@sum_array, struct('x', ScalarVar()), {ProcessedSignal()}, ...
                'subject', [1 2], 'session', "A", 'skip_computed', true};

            scidb.for_each(args{:}, 'glue', struct('x', @glue_test_times_ten));
            testCase.verifyEqual(numel(GLUE_TEST_SEEN), 2);

            scidb.for_each(args{:}, 'glue', struct('x', @glue_test_times_ten));
            testCase.verifyEqual(numel(GLUE_TEST_SEEN), 2, ...
                'an unchanged rerun must skip every iteration');

            % A new subject computes only that subject: per-iteration glue
            % does not fold the whole input set into its identity.
            ScalarVar().save(3, 'subject', 3, 'session', 'A');
            scidb.for_each(@sum_array, struct('x', ScalarVar()), {ProcessedSignal()}, ...
                'subject', [1 2 3], 'session', "A", 'skip_computed', true, ...
                'glue', struct('x', @glue_test_times_ten));
            testCase.verifyEqual(numel(GLUE_TEST_SEEN), 3, ...
                'adding a subject runs the glue for that subject only');
        end
    end
end


function save_scalars(values)
    for subj = 1:numel(values)
        ScalarVar().save(values(subj), 'subject', subj, 'session', 'A');
    end
end


function tf = was_saved(subj)
    try
        ProcessedSignal().load('subject', subj, 'session', 'A');
        tf = true;
    catch
        tf = false;
    end
end
