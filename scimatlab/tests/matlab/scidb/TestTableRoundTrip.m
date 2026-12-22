classdef TestTableRoundTrip < matlab.unittest.TestCase
%TESTTABLEROUNDTRIP  Round-trip tests for table (DataFrame) variables.
%
%   Verifies that MATLAB tables with various column types survive a full
%   save → load cycle with correct DuckDB column types and values:
%
%     * Multi-row, scalar numeric    → DOUBLE[]   round-trip
%     * Multi-row, scalar string     → VARCHAR[]  round-trip
%     * 1-row, scalar numeric        → DOUBLE     round-trip
%     * 1-row, scalar string         → VARCHAR    round-trip
%     * Multi-row, matrix column     → DOUBLE[][] round-trip
%
%   Also verifies for_each(distribute=false) behaves identically to .save()
%   and for_each(distribute=true) saves each row as a separate record with
%   scalar (DOUBLE / VARCHAR) columns.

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

        % =================================================================
        % Direct .save() / .load() round-trip tests
        % =================================================================

        function test_save_multirow_scalar_double(testCase)
            %% Multi-row table, scalar double columns → DOUBLE[] round-trip.
            t = table([1.0; 2.0; 3.0], [4.0; 5.0; 6.0], ...
                'VariableNames', {'A', 'B'});
            TableVar().save(t, 'subject', 1, 'session', 'A');

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('A'), "DOUBLE");
            testCase.verifyEqual(types('B'), "DOUBLE");

            result = TableVar().load('subject', 1, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);
            testCase.verifyEqual(result.data.A, [1;2;3], 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.B, [4;5;6], 'AbsTol', 1e-10);
        end

        function test_save_multirow_cell_ragged_vectors(testCase)
            %% Multi-row table, cell array column containing numeric vectors of varying length.
            % Should store as DOUBLE[]
            t = table;
            t.a{1} = [1 2 3]';
            t.a{2} = 1;
            t.a{3} = [2 3]';
            t.b = [2 4 6]';

            CellTableVar().save(t, 'subject', 1, 'session', 'A');
            types = testCase.getColumnTypes('CellTableVar_data');
            testCase.verifyEqual(types('a'), "DOUBLE[]");
            testCase.verifyEqual(types('b'), "DOUBLE");

            result = CellTableVar().load('subject', 1, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);
            testCase.verifyEqual(result.data.a, t.a, 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.b, t.b, 'AbsTol', 1e-10);

        end

        function test_save_multirow_cell_ragged_logical_vectors(testCase)
            %% Multi-row table, cell array column containing numeric vectors of varying length.
            % Should store as DOUBLE[]
            t = table;
            t.a{1} = true(3,1);
            t.a{2} = true;
            t.a{3} = true(2,1);
            t.b = [2 4 6]';

            CellTableVar().save(t, 'subject', 1, 'session', 'A');
            types = testCase.getColumnTypes('CellTableVar_data');
            testCase.verifyEqual(types('a'), "BOOLEAN[]");
            testCase.verifyEqual(types('b'), "DOUBLE");

            result = CellTableVar().load('subject', 1, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);
            testCase.verifyEqual(result.data.a, t.a, 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.b, t.b, 'AbsTol', 1e-10);

        end

        function test_save_columnar_dict(testCase)
            %% Columnar dict should save to one row as DOUBLE[]
            s = struct;
            s.a = [1 2 3];
            s.b = [4 5 6];
            ColumnarStructVar().save(s, 'subject', 1, 'session', 'A');

            types = testCase.getColumnTypes('ColumnarStructVar_data');
            testCase.verifyEqual(types('a'), "DOUBLE[]");
            testCase.verifyEqual(types('b'), "DOUBLE[]");

            result = ColumnarStructVar().load('subject', 1, 'session', 'A');
            testCase.verifyTrue(isstruct(result.data));
            testCase.verifyEqual(length(result.data.a), 3);
            testCase.verifyEqual(length(result.data.b), 3);
            testCase.verifyEqual(result.data.a, [1;2;3], 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.b, [4;5;6], 'AbsTol', 1e-10);
        end

        function test_save_2D_columnar_dict(testCase)
            %% Columnar dict should save to one row as DOUBLE[][]
            s = struct;
            s.a = [1 2 3; 1.1 2.1 3.1];
            s.b = [4 5 6; 4.1 5.1 6.1];
            ColumnarStructVar2D().save(s, 'subject', 1, 'session', 'A');

            types = testCase.getColumnTypes('ColumnarStructVar2D_data');
            testCase.verifyEqual(types('a'), "DOUBLE[][]");
            testCase.verifyEqual(types('b'), "DOUBLE[][]");

            result = ColumnarStructVar2D().load('subject', 1, 'session', 'A');
            testCase.verifyTrue(isstruct(result.data));
            testCase.verifyEqual(size(result.data.a), [2, 3]);
            testCase.verifyEqual(size(result.data.b), [2, 3]);
            testCase.verifyEqual(result.data.a, [1 2 3; 1.1 2.1 3.1], 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.b, [4 5 6; 4.1 5.1 6.1], 'AbsTol', 1e-10);
        end

        function test_save_multirow_scalar_string(testCase)
            %% Multi-row table, string column → VARCHAR[] round-trip.
            t = table(["alice"; "bob"; "carol"], ...
                'VariableNames', {'name'});
            TableVar().save(t, 'subject', 2, 'session', 'A');

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('name'), "VARCHAR");

            result = TableVar().load('subject', 2, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);
            testCase.verifyEqual(result.data.name, ["alice"; "bob"; "carol"]);
        end

        function test_save_onerow_scalar_double(testCase)
            %% 1-row table, scalar double → DOUBLE (not DOUBLE[]) round-trip.
            t = table(42.0, 'VariableNames', {'x'});
            TableVar().save(t, 'subject', 3, 'session', 'A');

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('x'), "DOUBLE");

            result = TableVar().load('subject', 3, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 1);
            testCase.verifyEqual(result.data.x, 42.0, 'AbsTol', 1e-10);
        end

        function test_save_onerow_scalar_string(testCase)
            %% 1-row table, scalar string → VARCHAR (not VARCHAR[]) round-trip.
            t = table("hello", 'VariableNames', {'label'});
            TableVar().save(t, 'subject', 4, 'session', 'A');

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('label'), "VARCHAR");

            result = TableVar().load('subject', 4, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 1);
            testCase.verifyEqual(result.data.label, "hello");
        end

        function test_save_multirow_matrix_column(testCase)
            %% Multi-row table, NxM matrix column → DOUBLE[][] round-trip.
            %  Each row of the table contains a 1×3 row vector; stored as
            %  DOUBLE[] and loaded back as a 3×3 matrix column.
            t = table([1,2,3; 4,5,6; 7,8,9], 'VariableNames', {'vec'});
            TableVar().save(t, 'subject', 5, 'session', 'A');

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('vec'), "DOUBLE[]");

            result = TableVar().load('subject', 5, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);
            testCase.verifyEqual(result.data.vec, [1,2,3; 4,5,6; 7,8,9], 'AbsTol', 1e-10);
        end

        function test_save_multirow_mixed_columns(testCase)
            %% Multi-row table with both double and string columns round-trips.
            t = table([10.0; 20.0; 30.0], ["x"; "y"; "z"], ...
                'VariableNames', {'val', 'tag'});
            TableVar().save(t, 'subject', 6, 'session', 'A');

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('val'), "DOUBLE");
            testCase.verifyEqual(types('tag'), "VARCHAR");

            result = TableVar().load('subject', 6, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);
            testCase.verifyEqual(result.data.val, [10;20;30], 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.tag, ["x"; "y"; "z"]);
        end

        % =================================================================
        % for_each(distribute=false) — whole table saved as one DuckDB row
        % =================================================================

        function test_foreach_false_multirow_scalar(testCase)
            %% for_each(distribute=false) behaves identically to .save():
            %  a 3-row table is stored as 3 DuckDB rows with DOUBLE/VARCHAR columns.
            t = table([10.0; 20.0; 30.0], ["x"; "y"; "z"], ...
                'VariableNames', {'val', 'tag'});

            scidb.for_each(@noop_func, ...
                struct('x', t), ...
                {TableVar()}, ...
                'subject', 10, 'session', 'B', ...
                distribute=false);

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('val'), "DOUBLE");
            testCase.verifyEqual(types('tag'), "VARCHAR");

            result = TableVar().load('subject', 10, 'session', 'B');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);
            testCase.verifyEqual(result.data.val, [10;20;30], 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.tag, ["x"; "y"; "z"]);
        end

        % =================================================================
        % for_each(distribute=true) — each row saved as a separate record
        % =================================================================

        function test_foreach_true_scalar_double_rows(testCase)
            %% for_each(distribute=true) with scalar numeric columns:
            %  each row of the output table is saved as a separate session
            %  record, giving DOUBLE columns per record (1-row table).
            t = table([1.0; 2.0; 3.0], [4.0; 5.0; 6.0], ...
                'VariableNames', {'A', 'B'});

            scidb.for_each(@noop_func, ...
                struct('x', t), ...
                {TableVar()}, ...
                'subject', 20, ...
                distribute="session");

            % Row k → session k; each record is a 1-row table.
            for sess = 1:3
                result = TableVar().load('subject', 20, 'session', sess);
                testCase.verifyTrue(istable(result.data));
                testCase.verifyEqual(height(result.data), 1);
                testCase.verifyEqual(result.data.A, t.A(sess), 'AbsTol', 1e-10);
                testCase.verifyEqual(result.data.B, t.B(sess), 'AbsTol', 1e-10);
            end
        end

        function test_foreach_true_scalar_string_rows(testCase)
            %% for_each(distribute=true) with a string column:
            %  each row goes to a separate session record with VARCHAR column.
            t = table(["alice"; "bob"; "carol"], ...
                'VariableNames', {'name'});

            scidb.for_each(@noop_func, ...
                struct('x', t), ...
                {TableVar()}, ...
                'subject', 21, ...
                distribute="session");

            expected = ["alice", "bob", "carol"];
            for sess = 1:3
                result = TableVar().load('subject', 21, 'session', sess);
                testCase.verifyTrue(istable(result.data));
                testCase.verifyEqual(height(result.data), 1);
                testCase.verifyEqual(result.data.name, expected(sess));
            end
        end

        function test_foreach_true_idempotent(testCase)
            %% Running for_each(distribute=true) twice with identical data
            %  must not create duplicate records.
            t = table([1.0; 2.0; 3.0], 'VariableNames', {'val'});

            for run = 1:2
                scidb.for_each(@noop_func, ...
                    struct('x', t), ...
                    {TableVar()}, ...
                    'subject', 22, ...
                    distribute="session");
            end

            all_results = TableVar().load('version', 'all');
            testCase.verifyEqual(numel(all_results), 3);

            for sess = 1:3
                result = TableVar().load('subject', 22, 'session', sess);
                testCase.verifyEqual(result.data.val, t.val(sess), 'AbsTol', 1e-10);
            end
        end

        function test_nan_in_ragged_vector_column_survives(testCase)
            %% NaN inside a cell vector must come back as NaN, never as 0.
            %  DuckDB stores a NaN list element as NULL and returns the list as
            %  a masked array; numpy's asarray drops the mask and exposes the
            %  fill buffer (zeros), so GAITRiteLoaded.L_StepLengths_GR reached
            %  the next function with a leading 0 where the loader wrote NaN
            %  (2026-09-15). The Python-side guard is
            %  sciduckdb._array_from_storage; this is the MATLAB end of it.
            t = table;
            t.a{1} = [NaN 0.49146 0.45202]';   % leading NaN: the real shape
            t.a{2} = [0.51156 NaN]';
            t.a{3} = [1 2 3]';                 % no NaN: must be untouched
            t.b = [2 4 6]';

            CellTableVar().save(t, 'subject', 30, 'session', 'A');
            result = CellTableVar().load('subject', 30, 'session', 'A');

            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 3);

            first = result.data.a{1};
            testCase.verifyTrue(isnan(first(1)), ...
                sprintf('leading NaN came back as %g', first(1)));
            testCase.verifyEqual(first(2:3), [0.49146; 0.45202], 'AbsTol', 1e-10);

            second = result.data.a{2};
            testCase.verifyEqual(second(1), 0.51156, 'AbsTol', 1e-10);
            testCase.verifyTrue(isnan(second(2)));

            testCase.verifyEqual(result.data.a{3}, [1 2 3]', 'AbsTol', 1e-10);
            testCase.verifyEqual(result.data.b, t.b, 'AbsTol', 1e-10);
        end

        function test_real_zero_stays_zero(testCase)
            %% The NaN restoration must not turn a genuine 0 into NaN.
            t = table;
            t.a{1} = [0 0.49146]';
            t.b = 2;

            CellTableVar().save(t, 'subject', 31, 'session', 'A');
            result = CellTableVar().load('subject', 31, 'session', 'A');

            first = result.data.a{1};
            testCase.verifyFalse(isnan(first(1)));
            testCase.verifyEqual(first(1), 0, 'AbsTol', 1e-12);
        end

        function test_nan_roundtrip_is_hash_stable(testCase)
            %% Re-saving what came back must reproduce the same record, i.e.
            %  the round trip is a fixed point. Before the fix NaN went out and
            %  0 came back, so a no-op re-save wrote a SECOND record at the
            %  same location.
            t = table;
            t.a{1} = [NaN 0.49146]';
            t.b = 2;

            CellTableVar().save(t, 'subject', 32, 'session', 'A');
            first = CellTableVar().load('subject', 32, 'session', 'A');

            CellTableVar().save(first.data, 'subject', 32, 'session', 'A');
            again = CellTableVar().load('subject', 32, 'session', 'A');

            testCase.verifyEqual(again.record_id, first.record_id);
        end

        % =================================================================
        % Struct-valued column: one DuckDB column per field
        % (.claude/plan-flatten-struct-table-columns.md, stage 5)
        % =================================================================

        function test_save_struct_column_one_duckdb_column_per_field(testCase)
            %% A table column holding a struct per row is stored as one
            %  column per field (segmented_data.RHAM: DOUBLE[]), not as JSON,
            %  and loads back as a struct column.
            t = table(["L"; "R"], 'VariableNames', {'side'});
            t.segmented_data = [ ...
                struct('RHAM', [1 2 3]', 'RRF', [4 5]'); ...
                struct('RHAM', [6 7]',   'RRF', [8 9 10]')];

            StructTableVar().save(t, 'subject', 1, 'session', 'A');

            types = testCase.getColumnTypes('StructTableVar_data');
            testCase.verifyEqual(types('side'), "VARCHAR");
            testCase.verifyEqual(types('segmented_data.RHAM'), "DOUBLE[]");
            testCase.verifyEqual(types('segmented_data.RRF'), "DOUBLE[]");
            testCase.verifyFalse(isKey(types, 'segmented_data'));

            result = StructTableVar().load('subject', 1, 'session', 'A');
            testCase.verifyTrue(istable(result.data));
            testCase.verifyEqual(height(result.data), 2);
            testCase.verifyEqual(result.data.side, ["L"; "R"]);
            testCase.verifyEqual( ...
                string(result.data.Properties.VariableNames), ...
                ["side", "segmented_data"]);
            for k = 1:2
                got = testCase.structRow(result.data.segmented_data, k);
                testCase.verifyEqual(got.RHAM(:), t.segmented_data(k).RHAM, 'AbsTol', 1e-10);
                testCase.verifyEqual(got.RRF(:), t.segmented_data(k).RRF, 'AbsTol', 1e-10);
            end
        end

        function test_struct_fields_of_one_row_and_of_several(testCase)
            %% scistack-debug.log 2026-12-22 (SPM_EMG_6MWT): clusters x 2 per
            %  muscle, one cluster for TA. TA is a matrix like the others and
            %  loads back as 1x2; it was a DOUBLE[] and came back 2x1.
            first = struct('HAM', [1 2; 3 4; 5 6], 'TA', [7.5 8.5], 'peak', 3.2);
            second = struct('HAM', [1 2; 3 4], 'TA', [1 2; 3 4], 'peak', 4.5);
            TableVar().save(first, 'subject', 1, 'session', 'A');
            TableVar().save(second, 'subject', 2, 'session', 'A');

            types = testCase.getColumnTypes('TableVar_data');
            testCase.verifyEqual(types('HAM'), "DOUBLE[][]");
            testCase.verifyEqual(types('TA'), "DOUBLE[][]");
            testCase.verifyEqual(types('peak'), "DOUBLE");

            result = TableVar().load('subject', 1, 'session', 'A');
            testCase.verifyEqual(result.data.TA, first.TA, 'AbsTol', 1e-10);
            result = TableVar().load('subject', 2, 'session', 'A');
            testCase.verifyEqual(result.data.TA, second.TA, 'AbsTol', 1e-10);
        end

        function test_foreach_distribute_struct_column_with_one_sample_row(testCase)
            %% The case from scistack-debug.log 2026-12-11: each row is one
            %  gait cycle filed by distribute, and a one-sample cycle puts a
            %  scalar beside the other rows' vectors in the same field. The
            %  field is still one DOUBLE[] column.
            t = table(["L"; "R"; "L"], 'VariableNames', {'side'});
            t.segmented_data = [ ...
                struct('RHAM', 0.5); ...
                struct('RHAM', [1 2 3]'); ...
                struct('RHAM', 0.25)];

            scidb.for_each(@noop_func, ...
                struct('x', t), ...
                {StructTableVar()}, ...
                'subject', 40, ...
                distribute="session");

            types = testCase.getColumnTypes('StructTableVar_data');
            testCase.verifyEqual(types('segmented_data.RHAM'), "DOUBLE[]");

            for sess = 1:3
                result = StructTableVar().load('subject', 40, 'session', sess);
                testCase.verifyTrue(istable(result.data));
                testCase.verifyEqual(height(result.data), 1);
                got = testCase.structRow(result.data.segmented_data, 1);
                testCase.verifyEqual(got.RHAM(:), t.segmented_data(sess).RHAM(:), 'AbsTol', 1e-10);
            end
        end

    end

    methods (Access = private)
        function s = structRow(~, column, k)
            %% Row k of a struct-valued table column, whether it arrived as
            %  a struct array or as a cell array of structs.
            if iscell(column)
                s = column{k};
            else
                s = column(k);
            end
        end

        function types = getColumnTypes(testCase, table_name)
            %% Query DuckDB information_schema for column data types.
            db = scidb.get_database();
            duck = py.getattr(db, '_duck');
            rows = duck.fetchall( ...
                "SELECT column_name, data_type FROM information_schema.columns " + ...
                "WHERE table_name = ? ORDER BY ordinal_position", ...
                py.list({table_name}));

            types = containers.Map();
            rows_cell = cell(rows);
            for i = 1:numel(rows_cell)
                row = cell(rows_cell{i});
                col_name = string(row{1});
                col_type = string(row{2});
                if col_name ~= "record_id"
                    types(col_name) = col_type;
                end
            end
        end
    end
end
