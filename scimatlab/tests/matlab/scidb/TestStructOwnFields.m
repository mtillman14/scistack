classdef TestStructOwnFields < matlab.unittest.TestCase
%TESTSTRUCTOWNFIELDS  Struct records of one variable with different fields.
%   User report 2026-12-31: participants recorded with different EMG muscles.
%   Python decides the fields (scidb/tests/test_struct_own_fields.py); this
%   checks what MATLAB loads and what a MATLAB function receives.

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
            one = struct('RVL', [1 2 3], 'RHAM', [4 5 6]);
            RawSignal().save(one, 'subject', 1, 'session', "A");
            RawSignal().save(one, 'subject', 1, 'session', "B");
            RawSignal().save(struct('RGM', [7 8 9], 'RHAM', [4 5 6]), ...
                'subject', 2, 'session', "A");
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
        function testLoadGivesEachRecordItsOwnFields(testCase)
            loaded = RawSignal().load();
            testCase.verifyNumElements(loaded, 3);
            testCase.verifyEqual(fieldnames(loaded(1).data), {'RVL'; 'RHAM'});
            testCase.verifyEqual(fieldnames(loaded(3).data), {'RGM'; 'RHAM'});
            testCase.verifyEqual(loaded(3).data.RGM(:)', [7 8 9]);
        end

        function testFunctionGetsOwnFields(testCase)
            scidb.for_each(@(s) double(isstruct(s) && isfield(s, 'RGM')) + 10 * numel(fieldnames(s)), ...
                struct('s', RawSignal()), {ProcessedSignal()}, subject=[], session=[]);
            testCase.verifyEqual(double(ProcessedSignal().load(subject=1, session="A").data), 20);
            testCase.verifyEqual(double(ProcessedSignal().load(subject=2, session="A").data), 21);
        end

        function testSelectedFieldASubjectLacksIsNoData(testCase)
            scidb.for_each(@(x) sum(x(:)), ...
                struct('x', RawSignal("RVL")), {ProcessedSignal()}, subject=[], session=[]);
            testCase.verifyNumElements(ProcessedSignal().load(), 2);
        end

        function testSharedLimitsCoverEveryRecord(testCase)
            scidb.for_each(@(s, s_limits) s_limits(2), ...
                struct('s', RawSignal()), {ProcessedSignal()}, ...
                share_limits=struct('s', "session"), subject=[], session=[]);
            testCase.verifyEqual(double(ProcessedSignal().load(subject=1, session="A").data), 9);
        end
    end
end
