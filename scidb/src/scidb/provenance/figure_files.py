"""Is the file of a drawn figure still there, and still that figure's?

THE owner of the question, for the figure report (``scidb.inspect.report``),
the sidebar and the step view. It is a fact beside a figure's state, never part
of it (user decision D4, 2026-12-26): a deleted file turns no node red.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path

from scidb.model.log import Log

OK = "ok"
MISSING = "missing"
OVERWRITTEN = "overwritten"
UNSTAMPED = "unstamped"


@dataclass(frozen=True)
class FigureFile:
    """``path`` as recorded. ``state``: :data:`OK`, :data:`MISSING`,
    :data:`OVERWRITTEN` (its stamp names another figure's record) or
    :data:`UNSTAMPED` (no stamp, so whose it is cannot be told).
    ``other_files``: the names of its other file types."""

    path: str
    state: str
    other_files: tuple[str, ...] = field(default=())

    @property
    def exists(self) -> bool:
        return self.state != MISSING

    @property
    def stamp_ok(self) -> "bool | None":
        return {OK: True, OVERWRITTEN: False}.get(self.state)

    @property
    def text(self) -> str:
        return {
            MISSING: "file not found",
            OVERWRITTEN: "the file now holds another figure",
            UNSTAMPED: "",
            OK: "",
        }[self.state]

    def to_dict(self) -> dict:
        return {
            "path": self.path, "name": Path(self.path).name, "state": self.state, "text": self.text,
            "exists": self.exists, "other_files": list(self.other_files),
        }


def figure_file(path: str, record_id: str) -> FigureFile:
    """What is at *path* now, for the figure recorded as *record_id*."""
    from scidb.artifact_stamp import read_artifact_stamp

    if not path or not Path(path).is_file():
        return FigureFile(path, MISSING)
    blob = read_artifact_stamp(path) or {}
    others = tuple(f for f in blob.get("files", []) if f != Path(path).name)
    if "record_id" not in blob:
        return FigureFile(path, UNSTAMPED, others)
    return FigureFile(path, OK if blob["record_id"] == record_id else OVERWRITTEN, others)


def figure_files(db, variable: str, locations: "dict[str, dict]") -> dict:
    """The files of a plot step's current figures. *locations*:
    ``{record_id: location}``. ``{"files": {record_id: FigureFile},
    "shared": sentence or ""}``."""
    t0 = time.perf_counter()
    duck, table = db._duck, f"{variable}_data"
    if not locations or not duck.table_exists(table):
        return {"files": {}, "shared": ""}
    # The database groups the figures by file; only the files are opened here.
    groups = duck.fetchall(
        f'SELECT CAST(value AS VARCHAR), list(record_id) FROM "{table}" '
        "WHERE record_id IN (SELECT unnest(?::VARCHAR[])) GROUP BY 1",
        [list(locations)],
    )
    files = {rid: figure_file(path or "", rid) for path, rids in groups for rid in rids}
    shared = [rids for path, rids in groups if path and len(rids) > 1]
    text = _shared_text(db, len(files), len(groups), [[locations[r] for r in rids] for rids in shared])
    gone = {s: sum(1 for f in files.values() if f.state == s) for s in (MISSING, OVERWRITTEN)}
    (Log.warn if shared else Log.info)(
        f"[figure_files] {variable}: {len(files)} figure(s), {len(groups)} file(s), {gone[OVERWRITTEN]} "
        f"overwritten, {gone[MISSING]} missing in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return {"files": files, "shared": text}


def _shared_text(db, n_figures: int, n_files: int, groups: "list[list[dict]]") -> str:
    """``12 figures are saved to 2 files, so each minute overwrites the last.
    Add {minute} to the file name, or draw one figure per subject and task.``"""
    if not groups:
        return ""
    keys = [k for k in db.dataset_schema_keys if any(k in loc for g in groups for loc in g)]
    vary = [k for k in keys if any(len({loc.get(k) for loc in g}) > 1 for g in groups)]
    text = f"{n_figures} figures are saved to {n_files} file{'' if n_files == 1 else 's'}"
    if not vary:  # one location, several versions
        return f"{text}, so one version overwrites another."
    rest = [k for k in keys if k not in vary]
    one = "one figure per " + _and(rest) if rest else "one figure of everything"
    return (
        f"{text}, so each {_and(vary)} overwrites the last. Add {' and '.join('{' + k + '}' for k in vary)} "
        f"to the file name, or draw {one}."
    )


def _and(names: "list[str]") -> str:
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"
