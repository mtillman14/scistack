function n = count_nan_fields(s)
%COUNT_NAN_FIELDS  NaN values in RHIP over a struct array; -1 if LHIP has any.
    if any(isnan([s.LHIP]))
        n = -1;
    else
        n = sum(isnan([s.RHIP]));
    end
end
