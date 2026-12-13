function out = glue_test_fail_on_two(x)
%GLUE_TEST_FAIL_ON_TWO  Test glue that raises for the value 2 and passes
%   anything else through: one iteration's glue failing must fail that
%   iteration only.
    if isequal(x, 2)
        error('test:glueFailOnTwo', 'glue refused the value 2');
    end
    out = x;
end
