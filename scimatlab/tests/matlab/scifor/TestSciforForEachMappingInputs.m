classdef TestSciforForEachMappingInputs < matlab.unittest.TestCase
%TESTSCIFORFOREACHMAPPINGINPUTS  Tests for the '_mapping_inputs' option.
%
%   A variable whose records are STRUCTS is stored one database column per
%   field and loaded spread, so by the time the columns arrive here a single
%   record is indistinguishable from a one-row table. '_mapping_inputs' is
%   how scidb states which inputs are struct records; without it the user
%   function received a 1xN table and every field access returned a 1x1 cell
%   ("Undefined function 'isnan' for input arguments of type 'cell'").
%
%   The mark cannot be inferred from shape: "one row, N data columns" is
%   also exactly what a genuine table-valued variable looks like. That is
%   what test_unmarked_table_input_is_unchanged pins.
%
%   See .claude/plan-matlab-struct-and-iteration-26-09-02.md defect 3.

    methods (TestMethodSetup)
        function resetSchema(~)
            scifor.set_schema(string.empty(1, 0));
        end
    end

    methods (Static)
        function tbl = emgTable()
        %EMGTABLE  Three pass-level records, two struct fields each.
            tbl = table([1; 2; 3], ...
                {[1; 2]; [3; 4]; [5; 6]}, ...
                {7; 8; 9}, ...
                'VariableNames', {'pass', 'RHAM', 'RVL'});
        end
    end

    methods (Test)

        function test_marked_single_row_is_a_struct(testCase)
        %   One record per combo arrives as the struct that was saved.
            scifor.set_schema("pass");
            received = {};

            function result = consumer(emg)
                received{end+1} = emg; %#ok<AGROW>
                result = 0;
            end

            scifor.for_each(@consumer, ...
                struct('emg', TestSciforForEachMappingInputs.emgTable()), ...
                '_mapping_inputs', struct('emg', ["RHAM", "RVL"]), ...
                'pass', [1 2 3]);

            testCase.verifyEqual(numel(received), 3);
            for k = 1:3
                testCase.verifyTrue(isstruct(received{k}));
                testCase.verifyTrue(isscalar(received{k}));
                testCase.verifyEqual(sort(fieldnames(received{k})), ...
                    {'RHAM'; 'RVL'});
            end
            testCase.verifyEqual(received{1}.RHAM, [1; 2]);
            testCase.verifyEqual(received{3}.RVL, 9);
        end

        function test_marked_field_keeps_its_saved_column_shape(testCase)
        %   When several records load together, from_python stacks their
        %   vectors as ROWS of a matrix; filtering to one row gives 1xN
        %   where the saved value was Nx1. The field must come back Nx1.
            scifor.set_schema("pass");
            tbl = table([1; 2], [10 20; 30 40], [1; 2], ...
                'VariableNames', {'pass', 'RHAM', 'RVL'});
            received = {};

            function result = consumer(emg)
                received{end+1} = emg; %#ok<AGROW>
                result = 0;
            end

            scifor.for_each(@consumer, struct('emg', tbl), ...
                '_mapping_inputs', struct('emg', ["RHAM", "RVL"]), ...
                'pass', [1 2]);

            testCase.verifyEqual(received{1}.RHAM, [10; 20]);
            testCase.verifyEqual(received{2}.RHAM, [30; 40]);
        end

        function test_marked_multi_row_slice_is_a_struct_array(testCase)
        %   Several records are a struct array, one element per row, each
        %   field in its saved shape: equal-length vectors (stacked as matrix
        %   rows by the load), unequal ones (a cell), logicals, matrices
        %   (stacked as pages) and text.
            scifor.set_schema(["pass", "cycle"]);
            pages = zeros(3, 2, 2);
            pages(1, :, :) = [1 2; 3 4];
            pages(2, :, :) = [5 6; 7 8];
            tbl = table([1; 1; 2], [1; 2; 1], [10 20; 30 40; 50 60], ...
                {[1; 2]; 3; 4}, [true false; false false; true true], ...
                pages, ["L"; "R"; "L"], 'VariableNames', ...
                {'pass', 'cycle', 'RHAM', 'RVL', 'ok', 'M', 'side'});
            received = {};

            function result = consumer(emg)
                received{end+1} = emg; %#ok<AGROW>
                result = 0;
            end

            scifor.for_each(@consumer, struct('emg', tbl), ...
                '_mapping_inputs', ...
                struct('emg', ["RHAM", "RVL", "ok", "M", "side"]), ...
                'pass', [1 2]);

            s = received{1};
            testCase.verifyTrue(isstruct(s));
            testCase.verifyEqual(size(s), [2 1]);
            testCase.verifyEqual(fieldnames(s), {'RHAM'; 'RVL'; 'ok'; 'M'; 'side'});
            testCase.verifyEqual(s(2).RHAM, [30; 40]);
            testCase.verifyEqual(s(1).RVL, [1; 2]);
            testCase.verifyEqual(s(2).RVL, 3);
            testCase.verifyEqual(s(1).ok, [true; false]);
            testCase.verifyEqual(s(2).M, [5 6; 7 8]);
            testCase.verifyEqual(s(2).side, "R");
            % The combination with one record: a scalar struct, same fields.
            testCase.verifyTrue(isscalar(received{2}));
            testCase.verifyEqual(received{2}.RHAM, [50; 60]);
        end

        function test_column_of_whole_structs_is_not_wrapped(testCase)
        %   Nested struct records are stored whole in one column.
            scifor.set_schema(["pass", "cycle"]);
            recs = [struct('L', struct('peak', 1)); struct('L', struct('peak', 2))];
            received = {};

            function result = consumer(v)
                received{end+1} = v; %#ok<AGROW>
                result = 0;
            end

            for col = {recs, num2cell(recs)}
                tbl = table([1; 1], [1; 2], col{1}, ...
                    'VariableNames', {'pass', 'cycle', 'V'});
                scifor.for_each(@consumer, struct('v', tbl), ...
                    '_mapping_inputs', struct('v', "V"), 'pass', 1);
            end
            testCase.verifyEqual(received, {recs, recs});
        end

        function test_struct_saved_at_no_location_is_a_struct(testCase)
            scifor.set_schema("pass");
            received = {};

            function result = consumer(emg)
                received{end+1} = emg; %#ok<AGROW>
                result = 0;
            end

            scifor.for_each(@consumer, ...
                struct('emg', table(1, 2, 'VariableNames', {'RHAM', 'RVL'})), ...
                '_mapping_inputs', struct('emg', ["RHAM", "RVL"]), 'pass', 1);

            testCase.verifyEqual(received{1}, struct('RHAM', 1, 'RVL', 2));
        end

        function test_as_table_still_wins(testCase)
        %   as_table is an explicit request for the table.
            scifor.set_schema("pass");
            received = {};

            function result = consumer(emg)
                received{end+1} = emg; %#ok<AGROW>
                result = 0;
            end

            scifor.for_each(@consumer, ...
                struct('emg', TestSciforForEachMappingInputs.emgTable()), ...
                '_mapping_inputs', struct('emg', ["RHAM", "RVL"]), ...
                'as_table', true, 'pass', 1);

            testCase.verifyTrue(istable(received{1}));
        end

        function test_unmarked_table_input_is_unchanged(testCase)
        %   Without the mark a multi-column single row stays a table --
        %   the reason this cannot be inferred from shape alone.
            scifor.set_schema("pass");
            received = {};

            function result = consumer(emg)
                received{end+1} = emg; %#ok<AGROW>
                result = 0;
            end

            scifor.for_each(@consumer, ...
                struct('emg', TestSciforForEachMappingInputs.emgTable()), ...
                'pass', 1);

            testCase.verifyFalse(isstruct(received{1}));
        end

        function test_stale_column_names_fall_back_to_a_table(testCase)
        %   A renamed/dropped column must degrade to the previous behavior
        %   rather than handing the function an empty struct.
            scifor.set_schema("pass");
            received = {};

            function result = consumer(emg)
                received{end+1} = emg; %#ok<AGROW>
                result = 0;
            end

            scifor.for_each(@consumer, ...
                struct('emg', TestSciforForEachMappingInputs.emgTable()), ...
                '_mapping_inputs', struct('emg', ["gone", "also_gone"]), ...
                'pass', 1);

            testCase.verifyFalse(isstruct(received{1}));
        end

    end
end
