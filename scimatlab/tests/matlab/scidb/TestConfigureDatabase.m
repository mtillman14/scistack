classdef TestConfigureDatabase < matlab.unittest.TestCase
%TESTCONFIGUREDATABASE  Integration tests for scidb.configure_database.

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
        function createTempDir(testCase)
            testCase.test_dir = tempname;
            mkdir(testCase.test_dir);
        end
    end

    methods (TestMethodTeardown)
        function cleanup(testCase)
            try
                db = scidb.get_database();
                db.close();
            catch
            end
            if isfolder(testCase.test_dir)
                rmdir(testCase.test_dir, 's');
            end
        end
    end

    methods (Test)
        function test_returns_database_object(testCase)
            db_path = fullfile(testCase.test_dir, 'test.duckdb');            
            db = scidb.configure_database(db_path, ["subject", "session"]);
            testCase.verifyNotEmpty(db);
        end

        function test_get_database_returns_same_instance(testCase)
            db_path = fullfile(testCase.test_dir, 'test.duckdb');            
            scidb.configure_database(db_path, ["subject", "session"]);
            db = scidb.get_database();
            testCase.verifyNotEmpty(db);
        end

        function test_single_schema_key(testCase)
            db_path = fullfile(testCase.test_dir, 'test.duckdb');            
            db = scidb.configure_database(db_path, "subject");
            testCase.verifyNotEmpty(db);
        end

        function test_schema_keys_column_vector(testCase)
            % Column vectors should be transposed internally
            db_path = fullfile(testCase.test_dir, 'test.duckdb');            
            keys = ["subject"; "session"];  % Column vector
            db = scidb.configure_database(db_path, keys);
            testCase.verifyNotEmpty(db);
            % Verify it works by saving data
            RawSignal().save([1 2 3], 'subject', 1, 'session', 'A');
        end

        function test_relative_paths(testCase)
            old_dir = pwd;
            cleanup_obj = onCleanup(@() cd(old_dir));
            cd(testCase.test_dir);
            db = scidb.configure_database('test.duckdb', ["subject"]);
            testCase.verifyNotEmpty(db);
            % Verify database is functional
            RawSignal().save(42, 'subject', 1);
            result = RawSignal().load('subject', 1);
            testCase.verifyEqual(result.data, 42);
        end

        function test_absolute_paths(testCase)
            db_path = fullfile(testCase.test_dir, 'test.duckdb');
            scidb.configure_database(db_path, ["subject"]);
            RawSignal().save([1 2 3], 'subject', 1);
            result = RawSignal().load('subject', 1);
            testCase.verifyEqual(result.data, [1; 2; 3]);
        end

        function test_mismatched_schema_keys_error_names_both_lists(testCase)
            % A reopened database with other keys must say which keys it has.
            db_path = fullfile(testCase.test_dir, 'mismatch.duckdb');
            scidb.configure_database(db_path, ["subject", "visit"]);
            scidb.get_database().close();
            try
                scidb.configure_database(db_path, ["subject"]);
                testCase.verifyFail('expected a schema key mismatch error');
            catch err
                testCase.verifySubstring(err.message, 'Schema key mismatch');
                testCase.verifySubstring(err.message, "['subject', 'visit']");
            end
        end

        function test_branched_schema_declared_per_branch(testCase)
            % One string array per branch: the database stores the tree.
            db_path = fullfile(testCase.test_dir, 'branched.duckdb');
            branches = {["brand","category","item"], ["brand","location","person"]};
            db = scidb.configure_database(db_path, branches);
            testCase.verifyNotEmpty(db);
            py_db = py.scidb.store.database.get_database();
            keys = cellfun(@string, cell(py.list(py_db.dataset_schema_keys)));
            testCase.verifyEqual(keys, ...
                ["brand","category","item","location","person"]);
            parents = py_db.schema_tree.parent_of;
            testCase.verifyEqual(string(parents.get('location')), "brand");
            testCase.verifyEqual(string(parents.get('person')), "location");
            scidb.get_database().close();

            % Reopening with the same branches works; so does a plain list of
            % the same keys since 2026-12-06 (plan-order-free-keys stage D):
            % the stored tree is the dataset's and is kept (Python pins it in
            % test_schema_tree_store.py).
            scidb.configure_database(db_path, branches);
            scidb.get_database().close();
            scidb.configure_database(db_path, ...
                ["brand","category","item","location","person"]);
            parents = py.scidb.store.database.get_database().schema_tree.parent_of;
            testCase.verifyEqual(string(parents.get('location')), "brand");
            scidb.get_database().close();
        end

        function test_branched_schema_save_and_load_across_branches(testCase)
            db_path = fullfile(testCase.test_dir, 'branched2.duckdb');
            scidb.configure_database(db_path, ...
                {["brand","category","item"], ["brand","location","person"]});
            RawSignal().save(1, 'brand', "B1", 'category', "c1", 'item', "i1");
            RawSignal().save(2, 'brand', "B1", 'location', "l1", 'person', "p1");
            a = RawSignal().load('brand', "B1", 'category', "c1", 'item', "i1");
            b = RawSignal().load('brand', "B1", 'location', "l1", 'person', "p1");
            testCase.verifyEqual(a.data, 1);
            testCase.verifyEqual(b.data, 2);
        end

        function test_reconfigure_database(testCase)
            % Configuring twice should work (replaces global singleton)
            db_path1 = fullfile(testCase.test_dir, 'test1.duckdb');            
            scidb.configure_database(db_path1, ["subject"]);
            RawSignal().save([1 2 3], 'subject', 1);

            % Close and reconfigure
            scidb.get_database().close();

            db_path2 = fullfile(testCase.test_dir, 'test2.duckdb');          
            scidb.configure_database(db_path2, ["subject"]);

            % Old data should not be accessible in new database
            testCase.verifyError(@() RawSignal().load('subject', 1), ...
                'scidb:NotFoundError');
        end

        function test_multiple_simultaneous_databases(testCase)
            % Configuring twice should work (replaces global singleton)
            db_path1 = fullfile(testCase.test_dir, 'test1.duckdb');            
            db1 = scidb.configure_database(db_path1, ["subject"]);
            RawSignal().save([1 2 3], 'subject', 1);

            db_path2 = fullfile(testCase.test_dir, 'test2.duckdb');            
            db2 = scidb.configure_database(db_path2, ["subject"]);
            % Old data should not be accessible in new database
            testCase.verifyError(@() RawSignal().load('subject', 1), ...
                'scidb:NotFoundError');
            % New data should be accessible in new database
            RawSignal().save([4 5 6], 'subject', 1);
            loaded = RawSignal().load('subject', 1);

            db1.close();
            db2.close();

        end

        function test_swapping_multiple_simultaneous_databases(testCase)
            % Configuring twice should work (replaces global singleton)
            db_path1 = fullfile(testCase.test_dir, 'test1.duckdb');            
            db1 = scidb.configure_database(db_path1, ["subject"]);
            RawSignal().save([1 2 3], 'subject', 1);

            db_path2 = fullfile(testCase.test_dir, 'test2.duckdb');            
            db2 = scidb.configure_database(db_path2, ["subject"]);
            RawSignal().save([4 5 6], 'subject', 1);

            db1.set_current_db();
            loaded = RawSignal().load('subject', 1);
            testCase.verifyEqual(loaded.data, [1; 2; 3]);

            db2.set_current_db();
            loaded = RawSignal().load('subject', 1);
            testCase.verifyEqual(loaded.data, [4; 5; 6]);

            db1.close();
            db2.close();

        end
    end
end
