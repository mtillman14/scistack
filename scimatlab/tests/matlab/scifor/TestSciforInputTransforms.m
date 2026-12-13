classdef TestSciforInputTransforms < matlab.unittest.TestCase
%TESTSCIFORINPUTTRANSFORMS  The loop's per-input transform, on every input shape.
%
%   '_input_transforms' (name -> handle) is the one per-iteration site of the
%   MATLAB loop: the handle is applied to the value the function is about to
%   receive. scidb installs its per-iteration glue there
%   (.claude/plan-glue-per-iteration-in-matlab-runs.md, stage 1). No shape
%   may drop a transform silently: a plain data input gets it per combo, a
%   for_columns (iterate) input per column group.

    methods (TestMethodSetup)
        function resetSchema(~)
            scifor.set_schema(string.empty(1, 0));
        end
    end

    methods (Test)

        function test_a_data_input_is_transformed_once_per_combo(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2;3], [10;20;30], 'VariableNames', {'subject','value'});
            calls = 0;
            function out = times_two(v)
                calls = calls + 1;
                out = v * 2;
            end

            result = scifor.for_each(@(x) x, struct('x', tbl), ...
                '_input_transforms', struct('x', @times_two), ...
                'subject', [1 2 3]);

            tc.verifyEqual(calls, 3, 'one call per combo');
            tc.verifyEqual(result.output, [20;40;60], ...
                'each combo''s own value is transformed, not the first one only');
        end

        function test_the_transform_receives_what_the_function_would(tc)
        %   Not the whole table: one combo's value, already extracted.
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10;20], 'VariableNames', {'subject','value'});
            seen = {};
            function out = peek(v)
                seen{end+1} = v;
                out = v;
            end

            scifor.for_each(@(x) x, struct('x', tbl), ...
                '_input_transforms', struct('x', @peek), ...
                'subject', [1 2]);

            tc.verifyEqual(seen, {10, 20});
        end

        function test_an_as_table_input_is_transformed_as_its_table(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;1;2], [1;2;3], 'VariableNames', {'subject','value'});
            heights = [];
            function out = peek(t)
                heights(end+1) = height(t);
                out = t;
            end

            scifor.for_each(@(x) sum(x.value), struct('x', tbl), ...
                '_input_transforms', struct('x', @peek), ...
                'as_table', true, 'subject', [1 2]);

            tc.verifyEqual(heights, [2 1], 'each combo''s rows, not all three');
        end

        function test_a_for_columns_input_is_transformed_per_group(tc)
        %   Before stage 1 an iterate input skipped its transform silently.
            scifor.set_schema(["subject"]);
            tbl = table([1;1;2;2], [1;2;3;4], [10;20;30;40], ...
                'VariableNames', {'subject','a','b'});
            calls = 0;
            all_vectors = true;
            function out = times_two(v)
                calls = calls + 1;
                all_vectors = all_vectors && ~istable(v);
                out = v * 2;
            end

            result = scifor.for_each(@(v) max(v), ...
                struct('v', scifor.ColumnSelection(tbl, ["a" "b"], true)), ...
                '_input_transforms', struct('v', @times_two), ...
                'subject', [1 2]);

            tc.verifyEqual(calls, 4, '2 combos x 2 column groups');
            tc.verifyTrue(all_vectors, 'the group''s bare vector, as the function gets it');
            tc.verifyEqual(result.a, [4;8]);
            tc.verifyEqual(result.b, [40;80]);
        end

        function test_a_failing_transform_fails_that_combo_only(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10;20], 'VariableNames', {'subject','value'});

            result = scifor.for_each(@(x) x, struct('x', tbl), ...
                '_input_transforms', struct('x', @fail_on_ten), ...
                'subject', [1 2]);

            tc.verifyEqual(height(result), 1);
            tc.verifyEqual(result.output, 20);
        end

        function test_an_input_with_no_transform_is_untouched(tc)
            scifor.set_schema(["subject"]);
            tbl = table([1;2], [10;20], 'VariableNames', {'subject','value'});
            other = table([1;2], [1;2], 'VariableNames', {'subject','value'});

            result = scifor.for_each(@(x, y) x + y, ...
                struct('x', tbl, 'y', other), ...
                '_input_transforms', struct('x', @(v) v * 2), ...
                'subject', [1 2]);

            tc.verifyEqual(result.output, [21;42]);
        end
    end
end


function out = fail_on_ten(v)
    if v == 10
        error('test:transform', 'transform refused 10');
    end
    out = v;
end
