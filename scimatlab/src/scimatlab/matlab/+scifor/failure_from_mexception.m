function failure = failure_from_mexception(err, fn_name, metadata_str, stage, no_data)
%SCIFOR.FAILURE_FROM_MEXCEPTION  The per-combo failure record, from an MException.
%
%   FAILURE = scifor.failure_from_mexception(ERR, FN_NAME, METADATA_STR, STAGE, NO_DATA)
%
%   The MATLAB twin of Python's scifor.failures.failure_from_exception, in
%   the SAME wire shape (ComboFailure.to_dict), so the GUI reads failures
%   from either language without knowing which ran:
%
%     fn_name, metadata (struct), combo (char), stage ('prepare_inputs' |
%     'call'), exc_type (the MException identifier, or 'MException' when it
%     has none), message, reason ("exc_type: message"), frames (struct array,
%     OUTERMOST first like Python), user_frame (struct or []), no_data.
%
%   ERR.stack is innermost-first; it is reversed. Frames classify through
%   scifor.frame_origin (the one MATLAB classifier). The SciStack frames
%   that lead INTO the user's function are trimmed, as in Python; a stack
%   with no user frame is kept whole.
%
%   Pinned against the Python shape by
%   scimatlab/tests/test_matlab_failure_record_shape.py.

    MESSAGE_MAX_CHARS = 2000;
    FRAMES_MAX = 50;

    % A Python exception (e.g. a Python glue in _input_transforms) is
    % classified by Python: MATLAB's stack ends at the py. call and never
    % holds the user's Python line, so the rule below would read every one
    % as 'internal' (run=c94d0f1b, 2026-12-14). Python's traceback is still
    % on the exception object.
    failure = python_failure(err, fn_name, metadata_str, stage, no_data);
    if ~isempty(failure)
        return;
    end

    exc_type = char(err.identifier);
    if isempty(exc_type)
        exc_type = 'MException';
    end
    message = char(err.message);
    if numel(message) > MESSAGE_MAX_CHARS
        message = [message(1:MESSAGE_MAX_CHARS - 1) char(8230)];
    end

    stack = err.stack;
    frames = struct('file', {}, 'line', {}, 'function', {}, 'code', {}, 'origin', {});
    for k = numel(stack):-1:1
        frames(end + 1) = struct( ...
            'file', char(stack(k).file), ...
            'line', double(stack(k).line), ...
            'function', char(stack(k).name), ...
            'code', '', ...
            'origin', scifor.frame_origin(stack(k).file)); %#ok<AGROW>
    end
    [blame, probable, rule] = scifor.classify_blame(char(err.identifier), frames, no_data);
    scifor.Log.debug('failure_from_mexception: %s in %s -> blame=%s via %s', ...
        exc_type, char(fn_name), blame, rule);

    first_user = find(~strcmp({frames.origin}, 'framework'), 1);
    if ~isempty(first_user)
        frames = frames(first_user:end);
    end
    if numel(frames) > FRAMES_MAX
        frames = frames(end - FRAMES_MAX + 1:end);
    end
    user_idx = find(strcmp({frames.origin}, 'user'), 1, 'last');
    if isempty(user_idx)
        user_frame = [];
        if ~no_data
            scifor.Log.debug('failure_from_mexception: no user frame in %s (%d frame(s))', ...
                exc_type, numel(frames));
        end
    else
        user_frame = frames(user_idx);
    end

    failure = struct( ...
        'fn_name', char(fn_name), ...
        'metadata', struct(), ...
        'combo', char(metadata_str), ...
        'stage', char(stage), ...
        'exc_type', exc_type, ...
        'message', message, ...
        'reason', sprintf('%s: %s', exc_type, message), ...
        'frames', frames, ...
        'user_frame', user_frame, ...
        'no_data', logical(no_data), ...
        'blame', blame, ...
        'probable', probable, ...
        'remedy', [], ...
        'received', '');
    % 'received' (what the function was handed) is filled by Python's
    % scifor loop only; MATLAB sends '' (plan-setup-blame-and-received.md).
end


function failure = python_failure(err, fn_name, metadata_str, stage, no_data)
%PYTHON_FAILURE  The record Python's scifor.failures builds for a Python
%   exception (scifor.matlab_loop.failure_json), or [] for a MATLAB error
%   or when that call fails (logged; the native record is used instead).
    failure = [];
    if ~isa(err, 'matlab.exception.PyException') || ~isprop(err, 'ExceptionObject')
        return;
    end
    try
        txt = char(py.scifor.matlab_loop.failure_json(err.ExceptionObject, ...
            char(fn_name), char(metadata_str), char(stage), logical(no_data)));
        if isempty(txt)
            return;
        end
        failure = jsondecode(txt);
        if isempty(failure.metadata)
            failure.metadata = struct();
        end
        scifor.Log.debug('failure_from_mexception: Python %s in %s classified by Python -> blame=%s', ...
            failure.exc_type, char(fn_name), failure.blame);
    catch py_err
        failure = [];
        scifor.Log.warn(['failure_from_mexception: could not classify the Python error ' ...
            'in %s through Python (%s: %s); using MATLAB''s stack'], ...
            char(fn_name), py_err.identifier, py_err.message);
    end
end
