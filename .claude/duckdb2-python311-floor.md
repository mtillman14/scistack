# Plan: Python floor follows the DuckDB 2.0 floor (3.10 → 3.11)

## Diagnosis (verified 2026-12-08)

CI matrix is `['3.10', '3.12', '3.13']`. `dev-install.sh` installs every package
`--no-deps`, so sciduckdb's `duckdb>=2.0` floor is never applied in CI; the
workflow runs a bare `pip install duckdb`. DuckDB 2.0.x declares
`requires_python >= 3.11`, so on the 3.10 leg pip silently resolves **1.5.6**.

Reproduced locally against duckdb 1.5.6 vs 2.0.1:

| CI failure | 1.5.6 | 2.0.1 |
|---|---|---|
| `USING KEY (record_id, min(depth))` (provenance/query.py:435, B2 `1287c583`) | `syntax error at or near "("` | OK |
| modifying CTE in test_append_only_guard | `A CTE needs a SELECT` | OK (guard refuses it) |
| test_append_log 200k `assert 999 == 0` | fails | passes |

Every one of the ~300 GUI/plotdb/statsdb/scidb errors goes through
`_build_upstream_closure`, so they are all the first row.

## Fix

1. **Python floor is 3.11** in every package: `requires-python = ">=3.11"`,
   drop the `Python :: 3.10` classifier, `ruff target-version = "py311"`,
   `mypy python_version = "3.11"` where present. Owner of the *reason*:
   sciduckdb's pyproject comment next to `duckdb>=2.0` (DuckDB 2 needs 3.11).
2. **CI matrix** → `['3.11', '3.12', '3.13']`; drop the 3.10-only tomli line
   (tomli fallback no longer reachable; leave the runtime fallback code alone
   unless trivially dead).
3. **CI installs `"duckdb>=2.0"`** in both the test job and gui-e2e job, with a
   comment pointing at sciduckdb/pyproject.toml as the owner, and add `duckdb`
   to the `pip list | grep` diagnostics line so the resolved version is in the log.
4. **Fail fast + log in sciduckdb** (NOTE 2): on import of `sciduckdb.connection`,
   if `duckdb.__version__ < 2.0`, raise `ImportError` naming the installed
   version, the floor, and `sys.version`, so a wrong environment fails with one
   legible error instead of hundreds of parser errors.
5. **Regression test** in sciduckdb/tests: monkeypatch the version check helper
   with "1.5.6" → raises with a message naming 2.0 and 3.11; real install → passes.
6. **Docs**: update docs/claude/package-distribution.md "Python version floor"
   (3.10 → 3.11, why) and docs/getting-started/installation.md.

## Not doing

- Rewriting the queries to support DuckDB 1.x (contradicts the storage-v69 floor).

## Addendum: 3.13 leg failures (separate cause)

`test_api` run tests ("for_each was never called", `0 == 1`) waited for the
run thread with `_wait_for_threads("Thread-", timeout=2.0)`, which gave up
silently, so on a slow runner the test asserted before the run ran. Six copies
of that helper plus test_export_round_trip's `_wait_for_runs` were replaced by
one owner, `scistack-gui/tests/run_wait.py::wait_for_runs` (waits on
run_service `_active_runs`, 60 s, raises naming the unfinished runs, warns
when a wait passes 2 s). The tomli markers were left inert, not removed.
