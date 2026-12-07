# Plan: a MATLAB function's code hash ignores line endings

## Problem
Moving a project from a Windows PC to a Mac marked every MATLAB-produced record
"↻ <fn>'s code changed since this was made" with nothing edited.

Diagnosed on `afl_from_PC.duckdb`, `loadDelsysEMGOneFile`:
- stored `_invocation.function_hash` = `8ed6c969…` = SHA-256 of the captured
  source **with CRLF** (PC checkout).
- the Mac file is LF, hashing to `9ff9cc187509161b…`.
- Cause: `scimatlab.source_hash.hash_source_bytes` hashes raw bytes, with no
  line-ending normalisation. Git checks `.m` files out CRLF on Windows, LF on Mac.

## Scope: MATLAB only
- Python functions hash their AST (`scicanonicalhash.compute_function_hash`, via
  `scidb.run.foreach_config._compute_fn_hash`): already blind to line endings,
  whitespace and comments.
- No other code-identity hash reads raw file bytes. (`artifact_stamp` hashes
  output files; library `archive_sha256` hashes a bundle, a different concept.)

## Change (one owner: `scimatlab/src/scimatlab/source_hash.py`)
- `hash_source_bytes(raw)`: hash `raw.replace(b"\r\n", b"\n")`. Every reader goes
  through it: MATLAB `hash_function.m` → `matlab_function_source`, the GUI parser
  (`scistack_gui/matlab/parser.py`), the bridge's `text_hashes_to`. So they still
  agree, and the agreement the module exists for still holds.
- `text_hashes_to`: unchanged code. LF text now matches a CRLF file's hash. That's
  correct: it's the same code, so capturing it under that hash is right.
- Chesterton's fence: the docstring says "no line-ending normalisation". That was
  so two readers couldn't decode differently. Normalising *bytes* inside the one
  owner keeps that guarantee. Update the docstring to say why CRLF is folded.
- BOM / encoding: left alone (80/20). Only line endings change between checkouts.

## Logging
- `MatlabSource.describe()` already reports `crlf=`. Add `(CRLF folded to LF for
  the hash)` when `crlf` is set, so a run log shows that normalisation happened.

## Tests
- `scimatlab/tests/test_source_hash.py`:
  - new: the same function with CRLF and LF bytes hashes the same, via
    `hash_source_bytes`, `read_matlab_source` and `matlab_function_source`.
  - update `test_the_recipe_is_sha256_of_the_raw_bytes` → the recipe is SHA-256
    of the bytes with CRLF folded (BOM / latin1 cases still raw).
  - flip `test_text_that_is_not_the_files_text_does_not_match`: use a real content
    change instead of a line-ending change.
- `scistack-gui/tests/test_matlab_source_freshness.py`: add a case where a CRLF
  file runs, the file is rewritten LF, and the node stays fresh. (Integration test
  of the exact bug.)
- Run only those test files (targeted pytest).

## Existing data (beta: no migration)
Records already stamped with a CRLF raw hash keep their old value, so they show
"code changed" until they're re-run once. After that, runs from either machine agree.
For `afl_from_PC.duckdb`: re-run, or (if wanted) a one-off copy-paste script that
rewrites the stored hash `8ed6c969…` → `9ff9cc18…`.
