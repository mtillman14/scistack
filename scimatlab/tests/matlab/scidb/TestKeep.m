classdef TestKeep < matlab.unittest.TestCase
%TESTKEEP  scidb.Keep: one input filtered by a derived key.
%   Python does the filtering (scidb.run.keep_input); this checks what the
%   MATLAB function receives.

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
                fullfile(testCase.test_dir, 'test.duckdb'), ["subject", "session"]);
            s = struct('LHIP', [1 2 3], 'RHIP', [4 5 6]);
            RawSignal().save(s, 'subject', 1, 'session', "A");
            RawSignal().save(s, 'subject', 1, 'session', "B");
            py.scidb.set_derived_key('joint_side', ...
                py.dict(pyargs('LHIP', 'L', 'RHIP', 'R')));
            py.scidb.set_derived_key('visit', py.dict(pyargs('A', 'first', 'B', 'second')), ...
                pyargs('source', 'session'));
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
        function testOtherFieldsAreNaNAtTheSameSize(testCase)
            scidb.for_each(@count_nan_fields, ...
                struct('s', scidb.Keep(RawSignal(), joint_side="L")), ...
                {ProcessedSignal()}, subject=1);
            % Two records, RHIP all NaN in both: 2 x 3 values, LHIP none.
            testCase.verifyEqual(double(ProcessedSignal().load(subject=1).data), 6);
        end

        function testRecordsWithNothingLeftAreNotPassed(testCase)
            scidb.for_each(@numel, ...
                struct('s', scidb.Keep(RawSignal(), visit="first")), ...
                {ProcessedSignal()}, subject=1);
            testCase.verifyEqual(double(ProcessedSignal().load(subject=1).data), 1);
        end

        function testUnknownValueIsRefused(testCase)
            testCase.verifyError(@() scidb.for_each(@numel, ...
                struct('s', scidb.Keep(RawSignal(), joint_side="left")), ...
                {ProcessedSignal()}, subject=1), ?MException);
        end

        function testConstructorRefusals(testCase)
            testCase.verifyError(@() scidb.Keep(RawSignal()), 'scidb:Keep');
            testCase.verifyError(@() scidb.Keep(RawSignal(), joint_side=["L" "R"]), 'scidb:Keep');
            testCase.verifyError(@() scidb.Keep( ...
                scidb.Merge(RawSignal(), ProcessedSignal(), name="m"), joint_side="L"), 'scidb:Keep');
        end
    end
end
