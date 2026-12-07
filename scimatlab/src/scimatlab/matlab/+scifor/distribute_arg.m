function value = distribute_arg(val)
%DISTRIBUTE_ARG  The 'distribute' name-value argument as given: a schema key
%   name (the stated target, e.g. "trial") stays text; anything else is
%   logical. MATLAB never decides what the text means: Python's
%   scifor.distribute.distribute_option is the one owner of the spelling
%   ("true" / "false" / a key name), for both for_each entry points.
    if ischar(val) || isstring(val)
        value = char(string(val));
    else
        value = logical(val);
    end
end
