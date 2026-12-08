"""CI grep: no forbidden SQL in the non-test source of the repository
(plan-duckdb-owned-state WP A11; D1, D4).

The guard (``sciduckdb.append_only``) refuses forbidden statements at run
time, but only on paths a test exercises. This test reads every string
literal in the source (comments and docstrings are not code and are
skipped; identifiers such as ``updated_at`` never match) and fails on
``UPDATE``, ``DELETE FROM``, ``TRUNCATE``, ``ON CONFLICT DO UPDATE``,
``INSERT OR REPLACE`` and ``bulk_update(``.

Allowed: the ``allow_data_delete`` sites (``ALLOWED`` below, with the number
of literals each may hold) and the guard itself, which names the forms it
refuses. Adding a delete site means adding it here, on purpose.
"""

import ast
import re
import warnings
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]

# Source roots of the packages that share one project database.
SOURCE_ROOTS = [
    "scidb/src", "sciduckdb/src", "scifor/src", "scimatlab/src",
    "scicanonicalhash/src", "scistack/src", "scistacklog/src",
    "scistackplot/src", "scistackplotdb/src", "scistackstats/src",
    "scistackstatsdb/src", "scistack-gui/scistack_gui",
]

FORBIDDEN = re.compile(
    r"\bDO\s+UPDATE\b|\bINSERT\s+OR\s+REPLACE\b|\bUPDATE\s+[\"\w{]"
    r"|\bDELETE\s+FROM\b|\bTRUNCATE\s+[\"\w]|\bbulk_update\(",
)

#: The ``allow_data_delete`` sites (A9): variable data only (D2).
ALLOWED = {
    "scidb/src/scidb/store/variant_delete.py": 1,
    "scidb/src/scidb/store/clear_data.py": 1,
}
#: The guard names every form it refuses.
SKIPPED = {"sciduckdb/src/sciduckdb/append_only.py"}


def _docstring_ids(tree) -> set[int]:
    ids = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            body = node.body
            if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
                ids.add(id(body[0].value))
    return ids


def _forbidden_literals(path: Path) -> list[tuple[int, str]]:
    with warnings.catch_warnings():  # a module's own escape warnings are not ours
        warnings.simplefilter("ignore")
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    docstrings = _docstring_ids(tree)
    hits = []
    for node in ast.walk(tree):
        if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                and id(node) not in docstrings and FORBIDDEN.search(node.value)):
            hits.append((node.lineno, " ".join(node.value.split())[:120]))
    return hits


def _source_files():
    for root in SOURCE_ROOTS:
        base = REPO / root
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.py")):
            rel = path.relative_to(REPO).as_posix()
            if "/tests/" in rel or rel in SKIPPED or "node_modules" in rel:
                continue
            yield rel, path


@pytest.mark.skipif(not (REPO / "scidb" / "src").is_dir(),
                    reason="needs the scistack repository checkout")
def test_no_forbidden_sql_in_non_test_source():
    found = {rel: hits for rel, path in _source_files() if (hits := _forbidden_literals(path))}
    print("forbidden-SQL literals found:",
          {rel: len(hits) for rel, hits in found.items()} or "none")
    unexpected = {
        rel: hits for rel, hits in found.items() if len(hits) > ALLOWED.get(rel, 0)
    }
    assert not unexpected, (
        "Forbidden SQL in non-test source (the database is append-only: "
        "docs/claude/duckdb-owned-state.md). Append a row or a tombstone "
        f"instead: {unexpected}"
    )


def test_the_scan_sees_sql_in_f_strings_and_skips_docstrings(tmp_path):
    """The scan itself: an f-string DELETE is caught, a docstring is not."""
    src = tmp_path / "m.py"
    src.write_text(
        'def f(duck, t):\n'
        '    """DELETE FROM in a docstring is prose."""\n'
        '    # UPDATE t SET x = 1 in a comment is prose too\n'
        '    duck.execute(f\'DELETE FROM "{t}" WHERE k = 1\')\n'
        '    duck.execute("SELECT updated_at FROM t")\n'
    )
    assert [line for line, _ in _forbidden_literals(src)] == [4]
