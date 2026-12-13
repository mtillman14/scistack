function out = capture_first(x, y) %#ok<INUSD>
%CAPTURE_FIRST  Test function with two inputs: stores the first in
%   CAPTURED_VALUES and returns 1.
    global CAPTURED_VALUES %#ok<GVMIS>
    CAPTURED_VALUES{end+1} = x;
    out = 1;
end
