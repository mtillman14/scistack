"""Does the GUI show what the database holds?

    python tools/check_gui_against_db.py my.duckdb --project path/to/project

Close the GUI first. The database is COPIED to a temporary folder and only the
copy is opened. Your code is imported, exactly as opening the GUI does; pass
``--no-code`` to skip that (outdated-code states then can't be judged).

The records are read with plain SQL that shares no code with scidb or the GUI,
then compared with the replies the GUI's own functions send to the screen:

* every saved record is in the Data view, at its own location, and every
  record the Data view names exists;
* the location picker holds data at the same places, with the same total;
* each canvas shows a possible number of records;
* a green variable node has no location the Data view says must run.

Exit code: 0 all agree, 1 differences, 2 could not check.
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
import tempfile
from pathlib import Path

#: Data view states that mean "this step must run here".
MUST_RUN = ("outdated", "failed", "new", "not_run")


def raw_records(db_path: Path) -> dict[str, dict[str, dict]]:
    """``{variable: {record id: {key: value}}}`` straight from the tables."""
    import duckdb

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        tables = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
        keys = [
            r[0] for r in con.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = '_schema' AND column_name <> 'schema_id' "
                "AND column_name <> 'schema_level'"
            ).fetchall()
        ]
        cols = "".join(f', s."{k}"' for k in keys)
        out: dict[str, dict[str, dict]] = {}
        for variable, table in con.execute("SELECT type_name, table_name FROM _registered_types").fetchall():
            if table not in tables:
                continue
            rows = con.execute(
                f'SELECT DISTINCT r.record_id{cols} FROM _record r '
                f'JOIN "{table}" d ON d.record_id = r.record_id '
                f"LEFT JOIN _schema s ON s.schema_id = r.schema_id "
                f"WHERE r.type = ? AND r.record_id NOT IN (SELECT record_id FROM _record_exclusion)",
                [variable],
            ).fetchall()
            out[variable] = {
                r[0]: {k: str(v) for k, v in zip(keys, r[1:], strict=True) if v is not None} for r in rows
            }
        return out
    finally:
        con.close()


def compare_data_view(variable: str, raw: dict[str, dict], column: dict) -> list[str]:
    """Differences between the raw records and one Data view column."""
    shown = {rid: label for label, cell in column["cells"].items() for rid in cell.get("record_ids") or []}
    problems = [f"{variable}: the Data view names record {rid}, which is not in the database"
                for rid in shown if rid not in raw]
    shown_places = {tuple(sorted(raw[rid].items())) for rid in shown if rid in raw}
    for rid, place in raw.items():
        if rid not in shown:
            # An older result at a place that shows a newer one is history.
            if tuple(sorted(place.items())) not in shown_places:
                problems.append(f"{variable}: data saved at {place} is not in the Data view")
            continue
        for part in shown[rid].split("|"):
            key, _, value = part.partition("=")
            if key in place and place[key] != value:
                problems.append(f"{variable}: record {rid} is saved at {place} but shown at {shown[rid]}")
                break
    return problems


def _leaves(node: dict):
    if not node.get("children"):
        yield node
    for child in node.get("children") or []:
        yield from _leaves(child)


def compare_picker(variable: str, raw: dict[str, dict], column: dict, tree: dict) -> list[str]:
    """Differences between the location picker and the database / Data view."""
    held = {
        tuple(sorted((k, str(v)) for k, v in leaf["path"]))
        for root in tree["roots"] for leaf in _leaves(root)
        if leaf.get("record_id") or leaf["state"] in ("green", "amber")
    }
    saved = {tuple(sorted(place.items())) for place in raw.values()}
    problems = [f"{variable}: data saved at {dict(p)} is not in the location picker" for p in sorted(saved - held)]
    problems += [f"{variable}: the location picker shows data at {dict(p)}, where none is saved"
                 for p in sorted(held - saved)]
    if column["resolved"] and tree["total"] != column["counted"]:
        problems.append(f"{variable}: the location picker counts {tree['total']} location(s), "
                        f"the Data view {column['counted']}")
    return problems


def compare_node(canvas: str, data: dict, raw: dict[str, dict], column: "dict | None") -> list[str]:
    """Differences between one variable node on a canvas and the same facts."""
    variable, problems = data["label"], []
    count = data.get("total_records", data.get("record_count")) or 0
    places = len({tuple(sorted(p.items())) for p in raw.values()})
    if not places <= count <= len(raw):
        problems.append(f"{variable} on canvas {canvas}: shows {count} record(s); the database has "
                        f"{len(raw)} at {places} location(s)")
    waiting = {s: column["counts"][s] for s in MUST_RUN if column and column["counts"].get(s)}
    if data.get("run_state") == "green" and waiting:
        problems.append(f"{variable} on canvas {canvas}: green, but the Data view says {waiting}")
    return problems


def check(db_path: Path, project: Path, code: bool) -> tuple[list[str], list[str]]:
    """``(report lines, differences)`` for the project copy at *db_path*."""
    raw = raw_records(db_path)  # closed before the GUI's functions open the file

    from scistack_gui.headless import open_for_export, open_for_import

    db = (open_for_export if code else open_for_import)(db_path, project=project)
    from scistack_gui.services.pipeline_service import get_pipeline_graph
    from scistack_gui.services.plot_service import location_tree
    from scistack_gui.services.step_status_service import data_view
    from scistack_gui.stores.pipeline_store import list_pipelines

    lines, problems = [], []
    columns = {c["variable"]: c for c in data_view(db, "view")["columns"]}
    for variable in sorted(set(raw) | set(columns)):
        records, column = raw.get(variable, {}), columns.get(variable)
        if column is None:
            if records:
                problems.append(f"{variable}: {len(records)} record(s) saved, but the Data view has no column")
            continue
        found = compare_data_view(variable, records, column)
        found += compare_picker(variable, records, column, location_tree(db, variable))
        lines.append(f"{'DIFF' if found else 'ok  '} {variable}: {len(records)} record(s) saved, "
                     f"Data view {column['footer']}")
        problems += found
    for pipeline in list_pipelines(db):
        nodes = [n["data"] for n in get_pipeline_graph(db, pipeline["pipeline_id"])["nodes"]
                 if n["type"] == "variableNode"]
        found = [p for d in nodes for p in compare_node(pipeline["name"], d, raw.get(d["label"], {}),
                                                       columns.get(d["label"]))]
        lines.append(f"{'DIFF' if found else 'ok  '} canvas {pipeline['name']}: {len(nodes)} variable node(s)")
        problems += found
    return lines, problems


def main(argv: "list[str] | None" = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("database", type=Path)
    parser.add_argument("--project", type=Path, help="project folder (default: the database's folder)")
    parser.add_argument("--no-code", action="store_true", help="do not import the project's code")
    args = parser.parse_args(argv)
    source = args.database.resolve()
    if not source.is_file():
        print(f"No such database: {source}")
        return 2
    if source.with_name(source.name + ".wal").exists():
        print("The database has unsaved changes on the side (.wal file): close the GUI and try again.")
        return 2
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        copy = Path(tmp) / source.name
        try:
            shutil.copyfile(source, copy)
        except OSError as e:
            print(f"Could not copy the database (is the GUI still open?): {e}")
            return 2
        try:
            lines, problems = check(copy, (args.project or source.parent).resolve(), not args.no_code)
        finally:
            from scistack_gui.runtime import db as gui_db

            if gui_db.is_loaded():
                gui_db.close_db()
            logging.shutdown()
    print("\n=== GUI against database ===")
    print("\n".join(lines))
    print("\n".join(["", *(f"- {p}" for p in problems)]) if problems else "")
    print(f"{len(problems)} difference(s)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
