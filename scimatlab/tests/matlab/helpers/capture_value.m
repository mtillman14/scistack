function y = capture_value(x)
%CAPTURE_VALUE  Test function: stores the value it received in
%   CAPTURED_VALUES and returns 1.
    global CAPTURED_VALUES %#ok<GVMIS>
    CAPTURED_VALUES{end+1} = x;
    y = 1;
end
