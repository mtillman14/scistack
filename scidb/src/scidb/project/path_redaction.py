"""
Hiding PathInput locations in an exported bundle (issue #16).

Unless ``ExportOptions.include_path_locations`` is on, a bundle keeps WHICH files
a PathInput names (its name, template shape, aliases, key_regex, the name of its
root) and loses WHERE they are on the exporter's machine (``root_folder``, an absolute template's
leading folders, the exporter's project folder, and any such folder quoted in
history text). PathInput identity is the name alone, so no record, invocation
or call id changes.

**One owner.** :class:`PathRedaction` is built by ``export_project`` when the
option is off (``ExportContext.redaction`` is ``None`` otherwise). Each section
applies it to its own data -- the same shape as ``schema_map.KeyMap`` on
import -- and the folders it removes are remembered as *needles*, so one text
pass can replace them wherever else they were quoted. A needle is reported by
the PathInput's NAME, never by the folder itself (the report is not allowed to
re-leak what it hides).

Code is never rewritten: a needle still present in a bundle file after every
section is built REFUSES the export (:func:`leftovers` finds them).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from scistacklog import Log

from scidb.project.table_copy import _q

#: The label of the exporter's project folder.
PROJECT = "the project folder"

#: A folder shorter than this (separators ignored) is not a safe needle: "/" or
#: "." would shred every text it is replaced in.
_MIN_NEEDLE = 3


def _spellings(folder: str) -> list[str]:
    """Every way a folder is written in a bundle: as given, with ``/``, with
    ``\\``, and the JSON-escaped backslash form."""
    base = folder.rstrip("/\\")
    forward, backward = base.replace("\\", "/"), base.replace("/", "\\")
    return list(dict.fromkeys([base, forward, backward, backward.replace("\\", "\\\\")]))


def _sql_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


@dataclass
class RedactionReport:
    """What a hide-mode export did, for the CLI and the GUI to show."""

    #: ``[(where, PathInput name)]`` -- a location removed from a declaration.
    hidden: list = field(default_factory=list)
    #: ``{where: replacements}`` -- needles replaced in text.
    replaced: dict = field(default_factory=dict)
    #: ``[(where, label, count)]`` -- needles still present (the export refuses).
    remaining: list = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "hidden": [list(h) for h in self.hidden],
            "replaced": dict(self.replaced),
            "remaining": [list(r) for r in self.remaining],
        }


class PathRedaction:
    def __init__(self, project_root: "Path | str | None" = None, package: "str | None" = None) -> None:
        self._project_root = project_root
        #: Starts the name of a root made here: never the folder's own name.
        self._package = package or "project"
        #: ``{real folder: root name}``: one folder is one root everywhere.
        self._root_names: dict[str, str] = {}
        #: ``{spelling: label}``
        self._needles: dict[str, str] = {}
        #: ``{table: rule(duck, redaction)}`` -- a table whose rows hold a
        #: location in a column of its own (see :meth:`add_table_rule`).
        self.table_rules: dict[str, Callable] = {}
        self.report = RedactionReport()
        if project_root is not None:
            self.note(str(project_root), PROJECT)

    # -- needles ------------------------------------------------------------

    def note(self, folder: "str | Path | None", label: str) -> None:
        """Remember *folder* as something to hide, under *label*."""
        if folder is None:
            return
        text = str(folder)
        if len(text.strip("/\\")) < _MIN_NEEDLE:
            if text.strip("/\\"):
                Log.debug(f"[redaction] {label}: {text!r} is too short to search for; not noted")
            return
        for s in _spellings(text):
            self._needles.setdefault(s, label)
        Log.debug(f"[redaction] needle for {label} ({len(self._needles)} spellings in all)")

    @property
    def labels(self) -> list[str]:
        return sorted(set(self._needles.values()))

    def _by_length(self) -> list[tuple[str, str]]:
        return sorted(self._needles.items(), key=lambda kv: (-len(kv[0]), kv[0]))

    @staticmethod
    def _token(label: str) -> str:
        return "<project>" if label == PROJECT else f"<{label}>"

    # -- declarations -------------------------------------------------------

    def place(self, name: str, template: str, root_folder: "str | None" = None) -> "tuple[str, str | None]":
        """``(template, root_folder)`` without the location, noting every folder
        removed. Data inside the project keeps its folder, written from the project.
        Data elsewhere is a root's NAME, ``{gait_data}``: the exporter's own
        when it is one, else a new one per folder, so the recipient is asked
        for each folder once and never mistakes it for the project folder."""
        from scifor.pathinput import place_template
        from scifor.project.machine import (
            expand_roots, is_relative, machine_config, new_root_name, path_below, root_name,
        )

        label = f"PathInput {name}"
        rest, folder = place_template(template, root_folder, self._project_root)
        if folder is None or is_relative(folder):
            return rest, folder
        real = expand_roots(folder)
        bare = root_name(folder)
        if bare is None or real != folder:
            self.note(real, label)
        if folder == f"{{{bare}}}":
            self._root_names.setdefault(real, bare)
            return rest, folder
        if bare is not None:
            self.note(folder, label)
        root = next((n for f, n in self._root_names.items() if path_below(real, f) == ""), None)
        if root is None:
            taken = {*self._root_names.values(), *machine_config().roots}
            root = self._root_names[real] = new_root_name(f"{self._package}_data", taken)
        return rest, f"{{{root}}}"

    def arm(self, name: str, arm: dict, where: str = "") -> dict:
        """One declared arm (``template``, ``root_folder``, ``aliases``,
        ``key_regex``) without its location."""
        template, root = self.place(name, arm.get("template", ""), arm.get("root_folder"))
        if (template, root) != (arm.get("template", ""), arm.get("root_folder")):
            self.report.hidden.append((where or "declaration", name))
        return {**arm, "template": template, "root_folder": root}

    def display(self, name: str, shown: dict, where: str = "gui") -> dict:
        """A ``graph_builder.path_input_display`` dict without its locations."""
        out = self.arm(name, shown, where)
        out["alternate_templates"] = [
            self.arm(name, alt, where) for alt in shown.get("alternate_templates") or []
        ]
        return out

    def spec(self, text: str) -> str:
        """A stored ``PathInput.to_spec()`` JSON without its location; anything
        that is not a PathInput spec is returned as it is."""
        try:
            payload = json.loads(text)
        except (TypeError, ValueError):
            return text
        if not isinstance(payload, dict) or payload.get("__type") != "PathInput":
            return text
        payload["template"], payload["root_folder"] = self.place(
            str(payload.get("name") or "?"), payload.get("template", ""), payload.get("root_folder")
        )
        return json.dumps(payload)

    # -- text ---------------------------------------------------------------

    def text(self, s: str, where: str = "") -> str:
        """*s* with every needle replaced by a neutral token."""
        n = 0
        for needle, label in self._by_length():
            if needle in s:
                n += s.count(needle)
                s = s.replace(needle, self._token(label))
        if n and where:
            self.report.replaced[where] = self.report.replaced.get(where, 0) + n
        return s

    def log_text(self, s: str, where: str = "") -> str:
        """:meth:`text` for a log, which also lists every root this computer
        has (``[machine]``), other projects' included. Those are looked for in
        logs only: in the project's own files they mean nothing, and a short
        one (``/data``) would refuse an export for no reason."""
        from scifor.project.machine import machine_config

        s = self.text(s, where)
        roots = machine_config().roots
        for name, folder in sorted(roots.items(), key=lambda kv: -len(kv[1])):
            if len(folder.strip("/\\")) >= _MIN_NEEDLE:
                for spelling in _spellings(folder):
                    s = s.replace(spelling, f"<{name}>")
        return s

    def sql_replace(self, column_sql: str) -> str:
        """The SQL expression that does :meth:`text` to *column_sql*."""
        expr = column_sql
        for needle, label in self._by_length():
            expr = f"replace({expr}, {_sql_literal(needle)}, {_sql_literal(self._token(label))})"
        return expr

    def counts(self, s: str) -> dict[str, int]:
        """``{label: occurrences}`` of the needles in *s*."""
        out: dict[str, int] = {}
        for needle, label in self._by_length():
            if needle in s:
                out[label] = out.get(label, 0) + s.count(needle)
                s = s.replace(needle, "\0")
        return out

    # -- tables -------------------------------------------------------------

    def add_table_rule(self, table: str, rule: Callable) -> None:
        """A table whose rows hold a location the textual pass cannot treat
        alone (it would collide with a primary key, or needs the PathInput's
        name): ``rule(duck, redaction) -> str`` returns the SELECT giving the
        table's rows without their locations, over the scratch copy. The
        export writes the table from that query, so nothing is updated or
        deleted (the database is append-only, plan D1/D13). A rule may
        create TEMP tables in the scratch copy to select from."""
        self.table_rules[table] = rule


def _spec_select(duck, redaction: PathRedaction, table: str, key: str, where_sql: str) -> str:
    """The SELECT giving *table* with the PathInput specs in its
    ``value_repr`` column stripped of their locations, rows matched by the
    unique column *key*. Only rows meeting *where_sql* are read as specs.
    The rewritten values sit in a TEMP table of the scratch copy; nothing
    is updated (plan D1/D13)."""
    rows = duck.fetchall(f"SELECT {key}, value_repr FROM {_q(table)} WHERE {where_sql}")
    hidden = []
    for row_key, value_repr in rows:
        new = redaction.spec(value_repr)
        if new != value_repr:
            hidden.append((str(row_key), new))
            redaction.report.hidden.append((f"history/{table}", str(row_key)))
    temp = f"_hidden_{table}"
    duck.execute(f"CREATE TEMP TABLE {_q(temp)} (k VARCHAR, value_repr VARCHAR)")
    for row in hidden:
        duck.execute(f"INSERT INTO {_q(temp)} VALUES (?, ?)", list(row))
    cols = [
        r[0]
        for r in duck.fetchall(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = ? ORDER BY ordinal_position",
            [table],
        )
    ]
    select = ", ".join(
        "coalesce(h.value_repr, c.value_repr) AS value_repr" if col == "value_repr" else f"c.{_q(col)}"
        for col in cols
    )
    Log.info(f"[redaction] {table}: {len(rows)} PathInput spec(s) read, {len(hidden)} hidden")
    return (
        f"SELECT {select} FROM {_q(table)} AS c "
        f"LEFT JOIN {_q(temp)} AS h ON h.k = CAST(c.{_q(key)} AS VARCHAR)"
    )


def _constant_rule(duck, redaction: PathRedaction) -> str:
    """``_constant`` with its PathInput specs' locations removed; their
    record ids and content hashes come from the name and do not change."""
    return _spec_select(duck, redaction, "_constant", "record_id", "value_type = 'PathInput'")


def _pathinput_spec_rule(duck, redaction: PathRedaction) -> str:
    """``_pathinput_spec__log`` (every spec a PathInput was run with, plan
    WP A6) with each spec's location removed. Every row is a spec; ``seq``
    is the log's unique row id."""
    return _spec_select(duck, redaction, "_pathinput_spec__log", "seq", "TRUE")


def _run_path_folder_rule(duck, redaction: PathRedaction) -> str:
    """``_run_path_folder`` is nothing but folders: noted, so text quoting them
    is rewritten too, and left out."""
    for name, folder in duck.fetchall("SELECT DISTINCT path_input, folder FROM _run_path_folder"):
        redaction.note(folder, f"PathInput {name}")
    return "SELECT * FROM _run_path_folder WHERE FALSE"


#: Tables scidb itself knows hold PathInput specs (the GUI adds its own with
#: :meth:`PathRedaction.add_table_rule`). Keyed by the dumped table's name.
_SCIDB_RULES: dict[str, Callable] = {
    "_constant": _constant_rule,
    "_pathinput_spec__log": _pathinput_spec_rule,
    "_run_path_folder": _run_path_folder_rule,
}


def redact_tables(
    files: "dict[str, bytes]", redaction: PathRedaction, where: str
) -> "tuple[dict[str, bytes], list]":
    """A table dump (``table_copy.dump``'s files) with every location hidden,
    and ``[(where, label, count)]`` of any needle still in a cell.

    The live database is never touched: the dump is loaded into a scratch
    in-memory database and dumped again THROUGH one SELECT per table that
    transforms the values while copying (``table_copy.dump(select=...)``),
    so no row is updated or deleted, not even in the scratch copy (plan
    D13). Structural rules first (they note the folders only the rows know,
    and give the table's base SELECT), then ONE textual pass over every
    VARCHAR column, so no list of "columns that may hold a path" can fall
    out of date. The leftover check reads the transformed SELECT: exactly
    what the bundle will hold."""
    from sciduckdb.connection import DuckConnection

    from scidb.project import table_copy

    spec = json.loads(files[table_copy.TABLES_FILE].decode("utf-8"))
    scratch = DuckConnection(":memory:")
    try:
        table_copy.load(scratch, files)
        tables = list(spec.get("tables", {}))
        rules = {**_SCIDB_RULES, **redaction.table_rules}
        base: dict[str, str] = {}
        for table in tables:
            # A log table's rule may be registered under its view's name.
            rule = rules.get(table) or rules.get(spec["tables"][table].get("view") or "")
            base[table] = rule(scratch, redaction) if rule else f"SELECT * FROM {table_copy._q(table)}"
            if rule:
                Log.debug(f"[redaction] {where}/{table}: structural rule applied while copying")
        selects: dict[str, str] = {}
        for table in tables:
            exprs = []
            for col, col_type in [(r[0], r[1]) for r in scratch.fetchall(f"DESCRIBE {base[table]}")]:
                q = table_copy._q(col)
                tests = " OR ".join(f"contains({q}, {_sql_literal(n)})" for n in redaction._needles)
                if col_type != "VARCHAR" or not tests:
                    exprs.append(q)
                    continue
                exprs.append(f"{redaction.sql_replace(q)} AS {q}")
                n = scratch.fetchone(f"SELECT count(*) FROM ({base[table]}) AS src WHERE {tests}")[0]
                if n:
                    key = f"{where}/{table}"
                    redaction.report.replaced[key] = redaction.report.replaced.get(key, 0) + int(n)
                    Log.debug(f"[redaction] {key}.{col}: {n} cell(s) rewritten while copying")
            selects[table] = f"SELECT {', '.join(exprs)} FROM ({base[table]}) AS src"
        left = []
        for table in tables:
            redacted = f"({selects[table]}) AS r"
            for (col,) in [(r[0],) for r in scratch.fetchall(f"DESCRIBE {selects[table]}")]:
                q = f"CAST({table_copy._q(col)} AS VARCHAR)"
                any_hit = " OR ".join(f"contains({q}, {_sql_literal(n)})" for n in redaction._needles)
                if not any_hit or not scratch.fetchone(
                    f"SELECT count(*) FROM {redacted} WHERE {any_hit}"
                )[0]:
                    continue
                for needle, label in redaction._by_length():
                    n = scratch.fetchone(
                        f"SELECT count(*) FROM {redacted} "
                        f"WHERE contains({q}, {_sql_literal(needle)})"
                    )[0]
                    if n:
                        left.append((f"{where}/{table}.{col}", label, int(n)))
        out = table_copy.dump(scratch, tables, list(spec.get("views", {})), select=selects)
    finally:
        scratch.close()
    return out, left


def leftovers(sections: "dict[str, dict[str, bytes]]", redaction: PathRedaction, skip: set) -> list:
    """``[(member, label, count)]`` of needles still in a text member of a
    bundle. Binary members (Parquet, wheels) are not text; tables are checked
    cell by cell in :func:`redact_tables`."""
    out = []
    for section, files in sections.items():
        if section in skip:
            continue
        for rel, data in sorted(files.items()):
            if rel.endswith((".parquet", ".whl")):
                continue
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                continue
            for label, n in redaction.counts(text).items():
                out.append((f"{section}/{rel}", label, n))
    return out


def refusal(found: list) -> str:
    """The message of the export refused for *found* (``leftovers``)."""
    lines = [
        "the export leaves out where your data folders are, but these are still in "
        "the project's files (SciStack does not edit your code to remove them):"
    ]
    lines += [f"  {label}: {n} time(s) in {where}" for where, label, n in found]
    lines.append(
        "Remove the folder from the file, or export with \"Data folder locations\" ticked "
        "(--include-path-locations)."
    )
    return "\n".join(lines)
