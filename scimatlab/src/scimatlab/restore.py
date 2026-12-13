"""Put a MATLAB function's ``.m`` file back to the version that last ran.

Why: a record reads "outdated: code changed" when the ``.m`` on disk hashes
differently from the hash stored with the record. Copy a database to a
machine whose checkout is behind (edits never pushed from the other one) and
every function edited since reads outdated with nothing wrong with the data
(afl.duckdb, PC -> Mac, 2026-12-12). Every run stores the text of the ``.m``
it ran under its hash (``_function_source``), so the database can supply the
file the checkout is missing.

Owners used, none duplicated here:

- which version last ran: ``scidb.provenance.query.last_run_versions``;
- the stored text: ``scidb.provenance.query.function_source``;
- the hash of a file or of text: ``scimatlab.source_hash``.

Limits, on purpose (the 80/20 version):

- MATLAB ``.m`` files only. A Python function is stored as its function
  body, not its file, so there is no file to write back.
- A version whose text was never stored cannot be restored, and says so.
- Glue functions store no text.
"""

from __future__ import annotations

from pathlib import Path

from scimatlab.source_hash import hash_source_bytes, read_matlab_source, text_hashes_to

#: What happened to one function (the ``action`` of a report row).
UNCHANGED = "unchanged"        # the file already is the version that last ran
RESTORED = "restored"          # the file was rewritten
WOULD_RESTORE = "would restore"  # dry run
NO_FILE = "no file"            # no <name>.m under the folder
AMBIGUOUS = "ambiguous"        # several <name>.m under the folder
NO_SOURCE = "no source stored"  # the run did not store its text


class _ReadOnlyDuck:
    """``fetchall(sql, params)`` over a database FILE, opened read-only, for a
    caller who has a path and no configured ``DatabaseManager``."""

    def __init__(self, path):
        import duckdb

        self._con = duckdb.connect(str(path), read_only=True)

    def fetchall(self, sql, params=None):
        return self._con.execute(sql, params or []).fetchall()

    def close(self):
        self._con.close()


def _opened(db):
    """``(duck, to_close)`` for a ``DatabaseManager`` or a database path."""
    if isinstance(db, (str, Path)):
        duck = _ReadOnlyDuck(db)
        return duck, duck
    return db._duck, None


def restore_last_run(db, folder, *, functions=None, dry_run: bool = False) -> list[dict]:
    """Rewrite each ``<function>.m`` under *folder* to the version that last
    saved data in *db*. Returns one row per recorded function:
    ``{"function", "action", "path", "from_hash", "to_hash", "last_saved",
    "backup", "text"}``, ``text`` being the sentence to show.

    Args:
        db: a ``DatabaseManager``, or the path of a ``.duckdb`` file (opened
            read-only; nothing is written to the database either way).
        folder: searched recursively for ``<function>.m``.
        functions: names to consider; default every recorded function.
        dry_run: report what would change and write nothing.

    A file is only overwritten when the database holds the version that last
    ran. If the file on disk is not itself a version the database can give
    back (edits that never ran), it is first copied to
    ``<name>.m.<hash12>.bak`` beside it.
    """
    from scidb.model.log import Log
    from scidb.provenance import query as pq
    from scidb.run.glue import GLUE_PREFIX

    duck, to_close = _opened(db)
    try:
        versions = pq.last_run_versions(duck, functions)
        root = Path(folder)
        files: dict[str, list[Path]] = {}
        for path in sorted(root.rglob("*.m")):
            files.setdefault(path.stem, []).append(path)
        rows = []
        for name in sorted(versions):
            if name.startswith(GLUE_PREFIX):
                continue
            rows.append(_restore_one(duck, pq, name, versions[name], files.get(name, []), dry_run))
    finally:
        if to_close is not None:
            to_close.close()
    for row in rows:
        Log.info(f"[restore] {row['text']}")
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["action"]] = counts.get(row["action"], 0) + 1
    Log.info(f"[restore] {len(rows)} function(s) under {root}: {counts}")
    return rows


def restore_function(db, name: str, path, *, dry_run: bool = False) -> dict | None:
    """:func:`restore_last_run` for ONE function whose file the caller knows
    (the GUI's registry does). The same row; None when *name* never saved
    anything, so there is no last-run version to speak of."""
    from scidb.model.log import Log
    from scidb.provenance import query as pq

    duck, to_close = _opened(db)
    try:
        version = pq.last_run_versions(duck, [name]).get(name)
        if version is None:
            return None
        row = _restore_one(duck, pq, name, version, [Path(path)], dry_run)
    finally:
        if to_close is not None:
            to_close.close()
    Log.info(f"[restore] {row['text']}" + (" (dry run)" if dry_run else ""))
    return row


def _restore_one(duck, pq, name: str, version: dict, paths: list, dry_run: bool) -> dict:
    target = version["function_hash"]
    row = {
        "function": name, "action": None, "path": None, "from_hash": None,
        "to_hash": target, "last_saved": version["last_saved"], "backup": None, "text": "",
    }

    def done(action: str, text: str) -> dict:
        row["action"], row["text"] = action, f"{name}: {text}"
        return row

    if not paths:
        return done(NO_FILE, "no .m file under the folder (a Python function, or kept elsewhere)")
    if len(paths) > 1:
        return done(AMBIGUOUS, "several files, none touched: " + ", ".join(str(p) for p in paths))
    path = paths[0]
    row["path"] = str(path)
    current = read_matlab_source(path)
    row["from_hash"] = current.hash
    if current.hash == target:
        return done(UNCHANGED, f"{path.name} already is the version that last ran ({target[:12]})")

    stored = pq.function_source(duck, target)
    text = stored["units"].get(stored["entry"] or name) or stored["units"].get(name)
    if not text or not text_hashes_to(text, target):
        return done(
            NO_SOURCE,
            f"{path.name} is {current.hash[:12]}, the version that last ran is {target[:12]}, "
            f"but its text was not stored with the run: get the file from the other machine",
        )

    # The file's own line endings are kept (the hash folds CRLF to LF, so
    # either spelling is the same version; this keeps git's diff quiet).
    body = text.replace("\r\n", "\n")
    if current.crlf:
        body = body.replace("\n", "\r\n")
    raw = body.encode("utf-8")
    assert hash_source_bytes(raw) == target  # text_hashes_to said so

    # Is the file on disk recoverable from the database? If not, keep it.
    recoverable = any(
        h == current.hash and pq.function_source(duck, h)["units"] for h in version["hashes"]
    )
    backup = None if recoverable else path.with_name(f"{path.name}.{current.hash[:12]}.bak")
    if dry_run:
        return done(
            WOULD_RESTORE,
            f"{path.name} is {current.hash[:12]}, would become {target[:12]} "
            f"(last ran {version['last_saved']})"
            + (f"; the current file was never run and would be kept as {backup.name}" if backup else ""),
        )
    if backup is not None:
        backup.write_bytes(path.read_bytes())
        row["backup"] = str(backup)
    path.write_bytes(raw)
    return done(
        RESTORED,
        f"{path.name} {current.hash[:12]} -> {target[:12]} (last ran {version['last_saved']})"
        + (f"; the file it replaced was never run and is kept as {backup.name}" if backup else ""),
    )
