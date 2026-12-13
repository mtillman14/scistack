function out = glue_test_identity(x)
%GLUE_TEST_IDENTITY  Test glue that returns its input unchanged, recording it
%   in GLUE_TEST_SEEN. An identity glue must leave the function's value
%   exactly as it is without glue (class, size, orientation).
    global GLUE_TEST_SEEN %#ok<GVMIS>
    GLUE_TEST_SEEN{end+1} = x;
    out = x;
end
