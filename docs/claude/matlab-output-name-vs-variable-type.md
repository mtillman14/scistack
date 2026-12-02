# MATLAB Output Names vs Variable Types

## The Distinction

MATLAB functions have **output parameter names** declared in their function signature (e.g., `extracted_data`). These are the names of the variables in MATLAB workspace that receive the function's return values. They are NOT the same as **variable types** (e.g., `XSENSLoaded`), which are the scidb `BaseVariable` subclass names that data is saved as in the database.

The mapping between the two is established by edges in the GUI: the user connects a function node's output handle (labeled with the MATLAB output name) to a variable node (labeled with the variable type).

## Where Each Is Used

| Context | Uses Output Parameter Name | Uses Variable Type |
|---------|---------------------------|-------------------|
| Function node output handles (UI ports) | `extracted_data` | |
| MATLAB command generation (`generate_matlab_command`) | | `XSENSLoaded` (inferred from edges) |
| Database saves (`save(XSENSLoaded)`) | | `XSENSLoaded` |
| `_record_metadata` table | | `XSENSLoaded` (as `variable_name`) |
| `_lineage` table | | `XSENSLoaded` (as output type) |
| `BaseVariable._all_subclasses` lookup | | `XSENSLoaded` |
| State computation (`_own_state_for_function`) | | `XSENSLoaded` |
| Step verdict chip (`step_status_service.attach_step_verdicts` → scidb `step_status`) | | `XSENSLoaded` (from `data.output_classes`) |
| Function node `data.output_types` | `extracted_data` (handle order) | |
| Function node `data.output_classes` | | `XSENSLoaded` (same order) |

## The Bug (Fixed)

In `scistack-gui/scistack_gui/api/pipeline.py`, there was code that overrode `resolved_output_types` for MATLAB functions to use the declared output parameter names (for handle rendering). This same variable was then passed to `_own_state_for_function()`, which tried to look up the output parameter name (e.g., `extracted_data`) in `BaseVariable._all_subclasses`. Since output parameter names are not variable class names, the lookup always failed, `output_classes` was empty, and the function returned `"red"` unconditionally.

### Before (broken)
```python
resolved_output_types = resolved.output_types  # ['XSENSLoaded']
if _mr.is_matlab_function(fn_label):
    resolved_output_types = list(info.output_names)  # ['extracted_data'] -- OVERWRITES
# State computation uses 'extracted_data' -- WRONG
manual_fn_state = _own_state_for_function(db, fn_label, set(resolved_output_types))
```

### After (fixed)
```python
resolved_output_types = resolved.output_types  # ['XSENSLoaded']
state_output_types = resolved_output_types      # preserve for state computation
if _mr.is_matlab_function(fn_label):
    resolved_output_types = list(info.output_names)  # ['extracted_data'] -- only for handles
# State computation uses 'XSENSLoaded' -- CORRECT
manual_fn_state = _own_state_for_function(db, fn_label, set(state_output_types))
```

## The owner: `data.output_classes` (2026-12-02)

The fix above was local to one consumer, so the same confusion came back in the
next one. On 2026-12-02 the step verdict chip (`attach_step_verdicts`) passed
`data.output_types` to scidb's `step_status`. For a MATLAB node those are
handle names, so scidb counted records of a type `loaded_data` that never
exists: `0 of 2 present · ○ 2 not run` on a node that run state (correctly)
painted green. The two log lines that show it:

```
[scidb] pathinput node loadDelsysEMGOneFile: green (discovered=2, should=2, up_to_date=2, missing=0)
[scidb] [status] loadDelsysEMGOneFile call_id=-: outputs=['loaded_data'] ... last_run=None
```

`last_run=None` on a function that just ran, or `outputs=[...]` naming a
lowercase signature param, is the tell.

The fix gave the mapping one owner instead of another local workaround.
`graph_builder.build_function_nodes` already holds `matlab_param_to_class` while
it picks the handles, so it now writes both lists onto every DB-derived
function node:

| Field | Name space | Read by |
|---|---|---|
| `data.output_types` | handle names (MATLAB params; Python class names) | the frontend's handles, `build_edges`, `mark_output_groups` |
| `data.output_classes` | Variable class names, same order as the handles | anything that asks **scidb** about the outputs (the step verdict) |

For Python nodes the two lists are the same. An unmapped MATLAB param stays
itself in `output_classes`, which is harmless because a param with no class has
never run. Manual nodes that never ran do not carry `output_classes`, so the
verdict falls back to `output_types`. That fallback is correct for them, since a
never-run node really is "not run".

**Rule:** code that hands a node's outputs to scidb (`step_status`, record
counts, `BaseVariable._all_subclasses`, `load`) reads `data.output_classes`.
Code that names a port or an edge handle reads `data.output_types`. Do not
re-derive the mapping in a consumer: that is how this bug happened twice.

Diagnostics: `attach_step_verdicts` logs
`[step_status] <node> (<fn>): handles [...] -> classes [...]` at DEBUG whenever
the two lists differ. Tests:
`tests/test_graph_builder.py::TestMatlabParamNameHandles::test_output_classes_name_the_stored_type_per_handle`,
`test_python_output_classes_equal_handles`, and
`test_step_verdict_asks_scidb_about_classes_not_handles`.

## Multi-Output Functions

A MATLAB function can have multiple outputs (e.g., `[peak, trough] = analyzeCurve(...)`). Each output parameter name maps to a different variable type via separate edges:
- `peak` handle -> edge -> `PeakData` variable node
- `trough` handle -> edge -> `TroughData` variable node

The handle names (`peak`, `trough`) must match the MATLAB signature so the GUI can wire them correctly. The state computation must use the variable types (`PeakData`, `TroughData`) so it can find the actual records in the database.

## Key Invariant

**Handle rendering** uses MATLAB output parameter names (must match the function signature).
**State computation** uses edge-resolved variable types (must match `BaseVariable` subclass names in the database).

These two name spaces must never be conflated. On a built node, `output_types` is the first and `output_classes` is the second.

## See Also

[matlab-output-handle-contract.md](matlab-output-handle-contract.md) — the third
consumer of this distinction: **edges**. An edge's `sourceHandle` must speak the
output-parameter name space (so it matches the node's rendered handle), but
`build_edges` only knows the variable type, so it needs `matlab_param_to_class`
to translate. When that map is empty the edge falls back to the variable type,
disagrees with the node, and React Flow silently drops the wire — while state
computation still marks the output green, because it walks node ids rather than
handles. That note also documents the placement-id (`::{scope}`) normalization
rule that emptied the map in the first place.
