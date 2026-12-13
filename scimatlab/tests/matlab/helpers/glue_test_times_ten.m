function out = glue_test_times_ten(x)
%GLUE_TEST_TIMES_TEN  Test glue for a variable input: multiplies it by ten.
%   Records every value it was given in GLUE_TEST_SEEN, so a test can assert
%   that the glue ran once per iteration, on the value the function was
%   about to receive (not once, on the whole loaded table).
    global GLUE_TEST_SEEN %#ok<GVMIS>
    GLUE_TEST_SEEN{end+1} = x;
    out = x * 10;
end
