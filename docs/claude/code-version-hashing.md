# How a function's code version is hashed

The "↻ <fn>'s code changed since this was made" badge compares two hashes:

- **stored**: `_invocation.function_hash`, written when the record was made.
- **current**: `scidb.run.foreach_config.function_hash_for(fn)`, computed now
  (`scidb/provenance/status.py`, `code_changed = ...`).

They must come from the same recipe. Otherwise the badge stays on forever.

## Python functions: AST hash
`function_hash_for` → `_compute_fn_hash` → `scicanonicalhash.compute_function_hash`.
This hashes the parsed code of the function and the helpers it calls.
Whitespace, comments and line endings don't affect it. `plot_` functions also
mix in the figure-hooks digest.

## MATLAB functions: file bytes
A MATLAB function reaches Python carrying an explicit `source_hash`, and
`function_hash_for` returns that value as-is. Its one owner is
`scimatlab/src/scimatlab/source_hash.py::hash_source_bytes`:
**SHA-256 of the `.m` file's bytes, with CRLF folded to LF.**

All of these call it, so they can't disagree:
- MATLAB at run time: `+scidb/+internal/hash_function.m` → `matlab_function_source`.
- The GUI parser / registry: `scistack_gui/matlab/parser.py`.
- The bridge, deciding whether captured text may be filed under the hash:
  `text_hashes_to`.

Why bytes and not text: MATLAB's `fileread` decodes differently by platform
(code pages, BOM). That used to make the two readers disagree (C-Brace,
2026-10-14).

Why CRLF is folded: git checks `.m` files out CRLF on Windows and LF on a Mac.
Moving a project between machines marked every MATLAB record "code changed"
(afl_from_PC.duckdb, 2026-12-06). A BOM and the encoding are NOT normalised.

## Diagnosing a false "code changed"
1. Stored hash: `select function_hash from _invocation where function_name = '<fn>'`.
2. Stored source (if captured): `_function_source` rows for that hash. Re-hash
   `unit_source.encode()` and compare it with the stored hash.
3. Current file: `read_matlab_source(path).describe()` prints the hash plus
   `crlf / bom / non_ascii / utf8`. The same line appears in run logs as
   `[source_hash] <fn>: ...`, and `[status] <fn> ... hash=` logs the current hash.
4. If the hashes differ only in those facts, the change is cosmetic.

Records stamped before the CRLF fold keep their old hash. They read "code
changed" until they're re-run once.
