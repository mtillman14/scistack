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
            global GLUE_TEST_SEEN %#ok<GVMIS>
            [plain, glued] = with_and_without_glue( ...
                struct('x', @glue_test_identity));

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

        % --- Python glue in a MATLAB run (stage 3) ---

        function test_python_glue_converts_every_trial_not_only_the_first(testCase)
        %   The afl.duckdb case: gait events in seconds, one struct per
        %   location, a Python glue with an extra input (fs) converting them
        %   to samples for a MATLAB function. Every location must be
        %   converted; before 2026-12-12 only the first row was.
            global CAPTURED_VALUES %#ok<GVMIS>
            seconds = {[1.5; 2.5], [3.5; 4.5], [5.5; 6.5]};
            for subj = 1:3
                ScalarVar().save(struct('hs', seconds{subj}), ...
                    'subject', subj, 'session', 'A');
            end
            py_file = write_py(testCase.test_dir, 'glue_py_to_samples', ...
                ['def glue_py_to_samples(events, fs):\n' ...
                 '    events["hs"] = events["hs"] * fs\n' ...
                 '    return events\n']);
            glue = struct('x', struct('name', 'glue_py_to_samples', ...
                'language', 'python', 'source_file', py_file, ...
                'pipe_param', 'events', 'extra_inputs', struct('fs', 2000)));

            scidb.for_each(@capture_value, struct('x', ScalarVar()), ...
                {ProcessedSignal()}, ...
                'subject', [1 2 3], 'session', "A", 'save', false, ...
                'glue', glue);

            testCase.verifyEqual(numel(CAPTURED_VALUES), 3);
            got = sort(cellfun(@(v) double(v.hs(1)), CAPTURED_VALUES));
            testCase.verifyEqual(got, [3000 7000 11000], 'AbsTol', 1e-6, ...
                'every location''s events must be in samples');
            for i = 1:3
                testCase.verifyEqual(numel(CAPTURED_VALUES{i}.hs), 2, ...
                    'the glue gets one location''s events, not the table');
            end
        end

        function test_an_identity_python_glue_leaves_the_value_unchanged(testCase)
        %   The value crosses to Python and back (to_python / from_python,
        %   the conversions a save and a load use). What the function gets
        %   must be what it gets without glue.
            py_file = write_py(testCase.test_dir, 'glue_py_same', ...
                'def glue_py_same(x):\n    return x\n');
            [plain, glued] = with_and_without_glue(struct('x', ...
                struct('name', 'glue_py_same', 'language', 'python', ...
                'source_file', py_file)));

            testCase.verifyEqual(numel(plain), 3);
            testCase.verifyEqual(glued, plain, ...
                'an identity Python glue must not change what the function receives');
        end

        function test_several_struct_records_are_a_struct_array(testCase)
        %   One call over two sessions' structs gets a 2x1 struct array with
        %   each field in its saved shape, with or without Python glue, and
        %   a glue that drops a record fails instead of losing it.
            global CAPTURED_VALUES %#ok<GVMIS>
            StructVar().save(struct('hs', [1; 2; 3], 'n', 3), ...
                'subject', 1, 'session', 'A');
            StructVar().save(struct('hs', [4; 5; 6], 'n', 4), ...
                'subject', 1, 'session', 'B');
            same = write_py(testCase.test_dir, 'glue_py_same', ...
                'def glue_py_same(x):\n    return x\n');
            first = write_py(testCase.test_dir, 'glue_py_first', ...
                'def glue_py_first(x):\n    return x[:1]\n');
            args = {@capture_value, struct('x', StructVar()), ...
                {ProcessedSignal()}, 'subject', 1, 'save', false};
            glue = @(name, file) struct('x', struct('name', name, ...
                'language', 'python', 'source_file', file));

            scidb.for_each(args{:});
            scidb.for_each(args{:}, 'glue', glue('glue_py_same', same));
            testCase.verifyEqual(numel(CAPTURED_VALUES), 2);
            for i = 1:2
                s = CAPTURED_VALUES{i};
                testCase.verifyTrue(isstruct(s));
                testCase.verifyEqual(size(s), [2 1]);
                testCase.verifyEqual(double(s(2).hs), [4; 5; 6]);
                testCase.verifyEqual(double([s.n]), [3 4]);
            end

            scidb.for_each(args{:}, 'glue', glue('glue_py_first', first));
            testCase.verifyEqual(numel(CAPTURED_VALUES), 2, ...
                'the function must not run on a glue that dropped a record');
        end

        function test_a_python_glue_that_mutates_its_input_does_not_compound(testCase)
        %   One subject-level value feeds two sessions. A glue that changes
        %   its argument in place must give both sessions x * 2, never x * 4.
            global CAPTURED_VALUES %#ok<GVMIS>
            ScalarVar().save(struct('hs', [1; 2]), 'subject', 1);
            for sess = ["A" "B"]
                RawSignal().save(1, 'subject', 1, 'session', sess);
            end
            py_file = write_py(testCase.test_dir, 'glue_py_double_in_place', ...
                ['def glue_py_double_in_place(events):\n' ...
                 '    events["hs"] *= 2\n' ...
                 '    return events\n']);

            scidb.for_each(@capture_first, ...
                struct('x', ScalarVar(), 'y', RawSignal()), ...
                {ProcessedSignal()}, ...
                'subject', 1, 'session', ["A" "B"], 'save', false, ...
                'glue', struct('x', struct('name', 'glue_py_double_in_place', ...
                'language', 'python', 'source_file', py_file)));

            testCase.verifyEqual(numel(CAPTURED_VALUES), 2);
            for i = 1:2
                testCase.verifyEqual(double(CAPTURED_VALUES{i}.hs(:)), [2; 4], ...
                    'AbsTol', 1e-10, 'each session gets the value doubled once');
            end
        end

        function test_a_failing_python_glue_fails_that_iteration_only(testCase)
            save_scalars([1 2 3]);
            py_file = write_py(testCase.test_dir, 'glue_py_fail_on_two', ...
                ['def glue_py_fail_on_two(x):\n' ...
                 '    if x == 2:\n' ...
                 '        raise ValueError("glue refused the value 2")\n' ...
                 '    return x\n']);

            scidb.for_each(@sum_array, struct('x', ScalarVar()), ...
                {ProcessedSignal()}, ...
                'subject', [1 2 3], 'session', "A", ...
                'glue', struct('x', struct('name', 'glue_py_fail_on_two', ...
                'language', 'python', 'source_file', py_file)));

            testCase.verifyTrue(was_saved(1));
            testCase.verifyFalse(was_saved(2), ...
                'the iteration whose glue raised saves nothing');
            testCase.verifyTrue(was_saved(3));
        end
    end
end


function [plain, glued] = with_and_without_glue(glue)
%   What capture_value receives for a scalar, a column vector and a struct,
%   without glue and with GLUE. One variable type per shape: a variable's
%   data column has one type, so the three cannot share one.
    global CAPTURED_VALUES %#ok<GVMIS>
    vars = {ScalarVar(), RawSignal(), StructVar()};
    values = {5, [1; 2; 3], struct('hs', [1.5; 2.5; 3.5], 'n', 3)};
    plain = {};
    glued = {};
    for k = 1:numel(vars)
        vars{k}.save(values{k}, 'subject', 1, 'session', 'A');
        args = {struct('x', vars{k}), {ProcessedSignal()}, ...
            'subject', 1, 'session', "A", 'save', false};

        CAPTURED_VALUES = {};
        scidb.for_each(@capture_value, args{:});
        plain = [plain, CAPTURED_VALUES]; %#ok<AGROW>

        CAPTURED_VALUES = {};
        scidb.for_each(@capture_value, args{:}, 'glue', glue);
        glued = [glued, CAPTURED_VALUES]; %#ok<AGROW>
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


function py_file = write_py(folder, name, body)
    py_file = fullfile(folder, [name '.py']);
    fid = fopen(py_file, 'w');
    fprintf(fid, body);
    fclose(fid);
end
