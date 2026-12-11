function out = glue_test_rename_signal(tbl)
%GLUE_TEST_RENAME_SIGNAL  Test glue for a column-selected table input.
%   Records the columns it was given in GLUE_TEST_COLUMNS, then renames
%   signal -> sig. Since 2026-12-10 the input's column selection is applied
%   BEFORE the glue (docs/claude/free-code-glue-nodes.md §4c), so it must
%   never see the unselected 'baseline' column, and the consumer must get
%   'sig' (the glue's output) rather than fail looking for 'signal'.
    global GLUE_TEST_COLUMNS %#ok<GVMIS>
    GLUE_TEST_COLUMNS{end+1} = string(tbl.Properties.VariableNames);
    out = renamevars(tbl, 'signal', 'sig');
end
