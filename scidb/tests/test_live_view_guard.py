"""Readers show the live database; history is an explicit choice.

docs/claude/live-vs-history.md. "Is this still live?" was five rules applied
reader by reader, and every recorded bug in that family was a reader that
started from the lineage tables and forgot one (2026-09-22 node state,
2026-12-08 the cleared loader, 2026-12-17 the chips after a clear). Two
guards, both source scans:

1. Raw SQL against the lineage tables lives only in the modules listed here,
   each with the scope it reads in. A NEW module doing it fails: read through
   ``scidb_current_record()`` / the ``provenance.query`` readers, or add the
   module with its scope.
2. Every caller of the variant listing says which scope it wants
   (``include_history=``), so "unfiltered because nobody thought about it"
   cannot come back.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SOURCE_ROOTS = sorted(
    p
    for p in [*REPO.glob("*/src"), REPO / "scistack-gui" / "scistack_gui"]
    if p.is_dir()
)

LINEAGE_SQL = re.compile(
    r"(?:FROM|JOIN)\s+\"?(?:_record|_invocation[a-z_]*|_run[a-z_]*)\"?\b"
    r"|scidb_invocation\(\)"
)

LIVE = "live: applies the current-record or has-data rule itself"
ALL = "all together: identity, naming, allocation or structure"
HISTORY = "history: audit, lineage or reports about past runs"
WRITE = "write path, or the owner of a delete/rename"

#: module (relative to the repo) -> the scope it reads the lineage tables in.
ALLOWED: dict[str, str] = {
    "scidb/src/scidb/provenance/query.py": "THE owner of every scope's readers",
    "scidb/src/scidb/provenance/graph.py": "the lineage macros",
    "scidb/src/scidb/store/tables.py": "table and macro declarations",
    "scidb/src/scidb/store/deleted_records.py": "THE owner of data-gone",
    "scidb/src/scidb/store/variant_delete.py": WRITE,
    "scidb/src/scidb/store/rename.py": WRITE,
    "scidb/src/scidb/store/db_save.py": WRITE,
    "scidb/src/scidb/store/record_store.py": WRITE,
    "scidb/src/scidb/provenance/save.py": WRITE,
    "scidb/src/scidb/run/foreach.py": WRITE,
    "scidb/src/scidb/store/db_load.py": LIVE,
    "scidb/src/scidb/store/emptiness.py": LIVE,
    "scidb/src/scidb/provenance/done.py": LIVE,
    "scidb/src/scidb/provenance/expectation.py": LIVE,
    "scidb/src/scidb/provenance/status.py": LIVE,
    "scidb/src/scidb/provenance/locations.py": LIVE,
    "scidb/src/scidb/provenance/data_view.py": LIVE,
    "scidb/src/scidb/model/filters.py": LIVE,
    "scidb/src/scidb/store/sciduck.py": ALL,
    "scidb/src/scidb/store/db_versions.py": ALL,
    "scidb/src/scidb/store/variant_pins.py": ALL,
    "scidb/src/scidb/store/key_order_suggest.py": ALL,
    "scidb/src/scidb/store/unrecorded.py": LIVE,
    "scidb/src/scidb/inspect/graph.py": ALL,
    "scidb/src/scidb/inspect/variant_cards.py": ALL,
    "scidb/src/scidb/inspect/api.py": "status totals (labelled), structure, audit",
    "scidb/src/scidb/inspect/report.py": HISTORY,
    "scidb/src/scidb/project/path_redaction.py": "history: an export removes the folders of every run",
    "scidb/src/scidb/project/verify.py": HISTORY,
    "scidb/src/scidb/provenance/findings.py": HISTORY,
    "scidb/src/scidb/provenance/run_report.py": HISTORY,
    "scistack-gui/scistack_gui/services/variable_service.py": (
        "live: joins the variable's data table, which a delete empties"
    ),
}

VARIANT_READERS = {"list_pipeline_variants", "get_aggregated_variants", "pipeline_variants"}


def _sources():
    for root in SOURCE_ROOTS:
        for path in sorted(root.rglob("*.py")):
            if "static" in path.parts or "__pycache__" in path.parts:
                continue
            yield path.relative_to(REPO).as_posix(), path


def test_raw_lineage_sql_stays_in_its_owner_modules():
    found = {
        rel for rel, path in _sources() if LINEAGE_SQL.search(path.read_text(encoding="utf-8"))
    }
    assert found, "the scan found nothing: SOURCE_ROOTS or the pattern is wrong"
    new = sorted(found - set(ALLOWED))
    assert not new, (
        f"{new} read the lineage tables with raw SQL. Read through "
        "scidb_current_record() or a provenance.query reader, or add the module "
        "to ALLOWED with the scope it reads in (docs/claude/live-vs-history.md)."
    )
    gone = sorted(set(ALLOWED) - found)
    assert not gone, f"{gone} no longer read the lineage tables: remove them from ALLOWED"


def test_every_variant_listing_caller_states_its_scope():
    silent = []
    seen = 0
    for rel, path in _sources():
        text = path.read_text(encoding="utf-8")
        if not any(name in text for name in VARIANT_READERS):
            continue
        for node in ast.walk(ast.parse(text)):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if name not in VARIANT_READERS:
                continue
            seen += 1
            if not any(kw.arg == "include_history" for kw in node.keywords):
                silent.append(f"{rel}:{node.lineno} {name}()")
    assert seen >= 10, f"only {seen} call(s) found: the scan is not seeing the callers"
    assert not silent, (
        f"{silent} do not pass include_history=. Say whether the reader shows the "
        "live database (False) or needs every recorded call (True), and why."
    )
