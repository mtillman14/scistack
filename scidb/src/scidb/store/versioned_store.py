"""
Named, versioned, hideable rows: the store behind saved plots and presets.

Both are "a JSON envelope the user names, re-saves and removes", with the same
rules (docs/claude/saved-plots.md, docs/claude/plot-presets.md):

* **The id is the identity; the name is a label.** Rename changes the item's
  label, once per item. A new item reusing a removed item's name gets a new id.
* **Re-saving a visible name appends a version.** The newest version is what
  lists and opens.
* **Nothing is ever deleted** (feedback_never_delete_mark_hidden): "remove"
  hides the item.

Storage is append-only (``.claude/plan-duckdb-owned-state.md`` D1, WP A5),
three pieces plus a view under the store's table name:

* ``<table>_version``, write-once: one row per saved version, ``version_id``
  from the shared sequence ``_append_seq`` (so two saves, racing or in one
  transaction, never share one), the item id and ``saved_at``. The version
  number users see is DERIVED on read: ``row_number()`` over the item's
  ``version_id``s. Nothing is deleted, so it never changes.
* ``<table>_envelope``, a log keyed by ``version_id``: a save appends the
  version's envelope; :meth:`VersionedStore.remap_in_place` (a key rename)
  appends a remapped revision of it. The old revision stays in the log, and
  the version number does not move.
* ``<table>_label``, a log keyed by the item id: scope, name, hidden. Rename
  and hide append one row per item.
* The view ``<table>`` joins them into the old row shape
  (``id, scope, name, version, saved_at, hidden, envelope_json``, plus
  ``version_id``), so every read and every caller is unchanged.
* **Reads never create the table.** Writes call :meth:`ensure_table`. The
  table is declared in ``scidb.store.tables`` when the store is constructed, with
  the declaring package as its owner.
* All reads go through ``fetchall``/``fetchone`` (the fetch-locking guard).

This module owns those rules once, so the stores cannot drift apart
(CLAUDE.md NOTE 4). It lives in scidb, the owner of the project database's
tables (D3), so scistackplotdb and scistackstatsdb both use it through a
public module (design review 06, PD2). A store with a *scope column* (saved plots: ``variable``)
keeps names unique per scope; a store without one (presets) keeps them unique
across the project. Callers turn the raw rows this returns into their own
info objects.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from scistacklog import Log

from sciduckdb import LogTable, OldTableShapeError, append_log

from scidb.store import tables
from scidb.store.tables import TableDecl

#: Longest name accepted. A name is a list label, not a description.
MAX_NAME_LENGTH = 120

#: ``(item_id, scope, name, version, saved_at, hidden)``; scope is None for an
#: unscoped store.
Row = tuple


@dataclass(frozen=True)
class VersionedStore:
    """One append-only table of named, versioned envelopes."""

    table: str
    #: Column holding the item's identity (``plot_id``, ``preset_id``).
    id_column: str
    #: Column names are unique within, or None for project-wide names.
    scope_column: str | None
    #: What an item is called in messages ("saved plot", "preset").
    noun: str
    #: Log tag, without brackets.
    tag: str
    #: The error every refusal raises.
    error: type[Exception]
    #: The package that declares the store: its table's owner and log layer.
    owner: str

    def __post_init__(self) -> None:
        idc, seq = self.id_column, append_log.SEQUENCE
        tables.declare(
            TableDecl(
                self.versions_table,
                (
                    f"CREATE SEQUENCE IF NOT EXISTS {seq}",
                    f"""
                    CREATE TABLE IF NOT EXISTS {self.versions_table} (
                        version_id BIGINT DEFAULT nextval('{seq}') PRIMARY KEY,
                        {idc}      VARCHAR NOT NULL,
                        saved_at   VARCHAR NOT NULL
                    )
                    """,
                    f"CREATE INDEX IF NOT EXISTS {self.versions_table}_item "
                    f"ON {self.versions_table} ({idc})",
                ),
                owner=self.owner,
            )
        )
        tables.declare(self._envelope_decl())
        tables.declare(self._label_decl())
        scope = f"l.{self.scope_column}, " if self.scope_column else ""
        tables.declare(
            TableDecl(
                self.table,
                (
                    f"""
                    CREATE VIEW IF NOT EXISTS {self.table} AS
                    SELECT v.{idc}, {scope}l.name, v.version, v.saved_at, l.hidden,
                           e.envelope_json, v.version_id
                    FROM (
                        SELECT {idc}, version_id, saved_at,
                               CAST(row_number() OVER (
                                   PARTITION BY {idc} ORDER BY version_id
                               ) AS INTEGER) AS version
                        FROM {self.versions_table}
                    ) AS v
                    JOIN {self.label_table} AS l ON l.{idc} = v.{idc}
                    JOIN {self.envelope_table} AS e ON e.version_id = v.version_id
                    """,
                ),
                owner=self.owner,
            )
        )

    def _envelope_decl(self) -> TableDecl:
        return TableDecl.log_table(
            self.envelope_table,
            owner=self.owner,
            columns={"version_id": "BIGINT NOT NULL", "envelope_json": "VARCHAR"},
            keys=("version_id",),
        )

    def _label_decl(self) -> TableDecl:
        return TableDecl.log_table(
            self.label_table,
            owner=self.owner,
            columns={
                self.id_column: "VARCHAR NOT NULL",
                **({self.scope_column: "VARCHAR"} if self.scope_column else {}),
                "name": "VARCHAR",
                "hidden": "BOOLEAN NOT NULL DEFAULT FALSE",
            },
            keys=(self.id_column,),
        )

    @property
    def versions_table(self) -> str:
        """Write-once: one row per saved version."""
        return f"{self.table}_version"

    @property
    def envelope_table(self) -> str:
        """Log (view) keyed by ``version_id``: each version's envelope."""
        return f"{self.table}_envelope"

    @property
    def label_table(self) -> str:
        """Log (view) keyed by the item id: scope, name, hidden."""
        return f"{self.table}_label"

    # ---- table ----------------------------------------------------------

    def ensure_table(self, db) -> None:
        """Create the three pieces and the view if absent. An older project
        whose ``<table>`` is a plain table is refused (plan D5)."""
        row = db._duck.fetchone(
            "SELECT table_type FROM information_schema.tables "
            "WHERE table_name = ? AND table_schema = current_schema()",
            [self.table],
        )
        if row is not None and row[0] == "BASE TABLE":
            Log.error("[%s] refusing old-shape table %s (a plain table, not a view)",
                      self.tag, self.table, layer=self.owner)
            raise OldTableShapeError(self.table)
        tables.ensure(
            db._duck, self.versions_table, self.envelope_table, self.label_table, self.table
        )

    def table_exists(self, db) -> bool:
        row = db._duck.fetchone(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = ?",
            [self.table],
        )
        return bool(row and row[0])

    # ---- names ----------------------------------------------------------

    def check_name(self, name: Any) -> str:
        """*name* trimmed, or the store's error saying why it is not one."""
        if not isinstance(name, str):
            raise self.error(f"A {self.noun} needs a name.")
        name = " ".join(name.split())  # trim, and no tabs/newlines in a list label
        if not name:
            raise self.error(f"A {self.noun} needs a name.")
        if len(name) > MAX_NAME_LENGTH:
            raise self.error(
                f"A {self.noun}'s name is at most {MAX_NAME_LENGTH} characters "
                f"(this one is {len(name)})."
            )
        return name

    def clash_message(self, scope: str | None, name: str) -> str:
        if self.scope_column:
            return f"{scope} already has a {self.noun} named {name!r}."
        return f"There is already a {self.noun} named {name!r}."

    def describe(self, scope: str | None, name: str) -> str:
        """``StepLength / 'Fig 3'`` or ``'Session box'``, for logs."""
        return f"{scope} / {name!r}" if self.scope_column else repr(name)

    # ---- writes ---------------------------------------------------------

    def save(
        self,
        db,
        scope: str | None,
        name: str,
        envelope: dict,
        *,
        overwrite: bool,
        current_id: str | None,
        on_clash: Callable[[Row], Exception],
    ) -> tuple[Row, bool]:
        """Append *envelope* as a new version, returning ``(row, is_new)``.

        A visible item called *name* (in *scope*) gets a new version.
        Otherwise a new item is started. With ``overwrite=False``, appending
        to an item other than *current_id* raises ``on_clash(that row)`` so
        the caller can ask first.
        """
        try:
            text = json.dumps(envelope, sort_keys=True)
        except (TypeError, ValueError) as exc:
            raise self.error(f"The settings are not storable as JSON: {exc}") from exc

        self.ensure_table(db)
        current = self.visible_by_name(db, scope, name)
        if current is not None and not overwrite and current[0] != current_id:
            Log.info(
                "[%s] save of %s refused: another %s (%s) has that name and "
                "overwrite was not confirmed",
                self.tag,
                self.describe(scope, name),
                self.noun,
                current[0][:8],
                layer=self.owner,
            )
            raise on_clash(current)
        item_id = current[0] if current else uuid.uuid4().hex
        saved_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        duck = db._duck
        with duck.transaction(f"{self.tag} save"):
            # version_id comes from the shared sequence, so two saves (racing,
            # or in one transaction) never share a version; the number users
            # see is derived from it on read.
            (version_id,) = duck.fetchone(
                f"INSERT INTO {self.versions_table} ({self.id_column}, saved_at) "
                f"VALUES (?, ?) RETURNING version_id",
                [item_id, saved_at],
            )
            append_log.append(
                duck, self.envelope_log, [{"version_id": version_id, "envelope_json": text}]
            )
            label = self._append_label(duck, item_id, scope, name, False)
        Log.debug("[%s] save %s: version_id=%d, label %s", self.tag, item_id[:8],
                  version_id, "appended" if label else "unchanged", layer=self.owner)
        row = self.latest(db, item_id)
        Log.info(
            "[%s] saved %s as version %d (%s, %d bytes, envelope format %r)",
            self.tag,
            self.describe(scope, name),
            row[3],
            f"new {self.noun}" if current is None else f"{self.noun} {item_id[:8]}",
            len(text),
            envelope.get("format"),
            layer=self.owner,
        )
        return row, current is None

    def rename(self, db, item_id: str, new_name: str) -> Row:
        new_name = self.check_name(new_name)
        row = self.require(db, item_id)
        clash = self.visible_by_name(db, row[1], new_name)
        if clash is not None and clash[0] != item_id:
            raise self.error(self.clash_message(row[1], new_name))
        self._append_label(db._duck, item_id, row[1], new_name, bool(row[5]))
        Log.info(
            "[%s] renamed %s -> %r (%s)",
            self.tag,
            self.describe(row[1], row[2]),
            new_name,
            item_id[:8],
            layer=self.owner,
        )
        return self.latest(db, item_id)

    def set_hidden(self, db, item_id: str, hidden: bool) -> Row:
        row = self.require(db, item_id)
        if not hidden:
            clash = self.visible_by_name(db, row[1], row[2])
            if clash is not None and clash[0] != item_id:
                raise self.error(
                    f"{self.clash_message(row[1], row[2])[:-1]}; rename one of them first."
                )
        self._append_label(db._duck, item_id, row[1], row[2], bool(hidden))
        Log.info(
            "[%s] %s %s (%s)",
            self.tag,
            "hid" if hidden else "unhid",
            self.describe(row[1], row[2]),
            item_id[:8],
            layer=self.owner,
        )
        return self.latest(db, item_id)

    @property
    def envelope_log(self) -> LogTable:
        return self._envelope_decl().log

    @property
    def label_log(self) -> LogTable:
        return self._label_decl().log

    def _append_label(self, duck, item_id: str, scope, name: str, hidden: bool) -> int:
        """Append the item's label (skipped when unchanged); returns rows appended."""
        row = {self.id_column: item_id, "name": name, "hidden": bool(hidden)}
        if self.scope_column:
            row[self.scope_column] = scope
        appended = append_log.append(duck, self.label_log, [row])
        Log.debug("[%s] label %s: name=%r hidden=%s (%s)", self.tag, item_id[:8], name,
                  bool(hidden), "appended" if appended else "unchanged, skipped",
                  layer=self.owner)
        return appended

    # ---- reads ----------------------------------------------------------

    def _columns(self) -> str:
        scope = self.scope_column or "NULL"
        return f"{self.id_column}, {scope}, name, version, saved_at, hidden"

    def list_rows(
        self,
        db,
        scope: str | None = None,
        *,
        include_hidden: bool = False,
        with_envelope: bool = False,
    ) -> list[Row]:
        """The newest version of each item (in *scope*), newest first.

        With *with_envelope*, each row carries its envelope JSON as a 7th
        element, for a list that shows something stored inside it.
        """
        envelope = ", envelope_json" if with_envelope else ""
        if not self.table_exists(db):
            return []
        where = f"{self.scope_column} = ? AND " if self.scope_column else ""
        rows = db._duck.fetchall(
            f"""
            SELECT {self._columns()}{envelope}
            FROM {self.table} AS t
            WHERE {where}version = (
                SELECT MAX(version) FROM {self.table}
                WHERE {self.id_column} = t.{self.id_column}
            )
              {"" if include_hidden else "AND NOT hidden"}
            ORDER BY saved_at DESC, name
            """,
            [scope] if self.scope_column else [],
        )
        Log.debug(
            "[%s] %s: %d %s(s) listed%s",
            self.tag,
            scope if self.scope_column else "project",
            len(rows),
            self.noun,
            " (hidden included)" if include_hidden else "",
            layer=self.owner,
        )
        return list(rows)

    def history(self, db, item_id: str, *, with_envelope: bool = False) -> list[Row]:
        if not self.table_exists(db):
            return []
        envelope = ", envelope_json" if with_envelope else ""
        return list(db._duck.fetchall(
            f"""
            SELECT {self._columns()}{envelope}
            FROM {self.table} WHERE {self.id_column} = ? ORDER BY version DESC
            """,
            [item_id],
        ))

    def load(self, db, item_id: str, version: int | None = None) -> tuple[Row, str]:
        """``(row, envelope_json)`` of one version (the newest by default)."""
        if not self.table_exists(db):
            raise self.error(f"No {self.noun} {item_id!r}: nothing has been saved yet.")
        if version is None:
            row = db._duck.fetchone(
                f"""
                SELECT {self._columns()}, envelope_json
                FROM {self.table} WHERE {self.id_column} = ?
                ORDER BY version DESC LIMIT 1
                """,
                [item_id],
            )
        else:
            row = db._duck.fetchone(
                f"""
                SELECT {self._columns()}, envelope_json
                FROM {self.table} WHERE {self.id_column} = ? AND version = ?
                """,
                [item_id, int(version)],
            )
        if row is None:
            which = f"version {version} of " if version is not None else ""
            raise self.error(f"No {self.noun} {which}{item_id!r}.")
        return tuple(row[:6]), row[6]

    def visible_by_name(self, db, scope: str | None, name: str) -> Row | None:
        if not self.table_exists(db):
            return None
        where = f"{self.scope_column} = ? AND " if self.scope_column else ""
        row = db._duck.fetchone(
            f"""
            SELECT {self._columns()}
            FROM {self.table}
            WHERE {where}name = ? AND NOT hidden
            ORDER BY version DESC LIMIT 1
            """,
            [*([scope] if self.scope_column else []), name],
        )
        return tuple(row) if row else None

    def latest(self, db, item_id: str) -> Row:
        row = db._duck.fetchone(
            f"""
            SELECT {self._columns()}
            FROM {self.table} WHERE {self.id_column} = ?
            ORDER BY version DESC LIMIT 1
            """,
            [item_id],
        )
        if row is None:
            raise self.error(f"No {self.noun} {item_id!r}.")
        return tuple(row)

    def require(self, db, item_id: str) -> Row:
        if not self.table_exists(db):
            raise self.error(f"No {self.noun} {item_id!r}: nothing has been saved yet.")
        return self.latest(db, item_id)

    def parse_envelope(self, text: str, label: str) -> dict:
        """The stored envelope as a dict. A row that is not one opens on
        defaults rather than failing the open."""
        try:
            envelope = json.loads(text)
        except (TypeError, ValueError) as exc:
            Log.warn("[%s] %s: stored envelope is not JSON (%s)", self.tag, label, exc,
                     layer=self.owner)
            return {}
        if not isinstance(envelope, dict):
            Log.warn(
                "[%s] %s: stored envelope is %s, not a table",
                self.tag,
                label,
                type(envelope).__name__,
                layer=self.owner,
            )
            return {}
        return envelope

    # ---- copying a whole store (project bundles) ------------------------

    def _all_columns(self) -> list[str]:
        scope = [self.scope_column] if self.scope_column else []
        return [self.id_column, *scope, "name", "version", "saved_at", "hidden", "envelope_json"]

    def dump_rows(self, db) -> list[dict]:
        """Every row, every version, hidden ones too, as plain dicts: what a
        project bundle carries (``scistackplotdb.bundle_section``). Nothing
        is filtered -- a copy keeps the history the original kept."""
        if not self.table_exists(db):
            return []
        cols = self._all_columns()
        rows = db._duck.fetchall(
            f"SELECT {', '.join(cols)} FROM {self.table} ORDER BY {self.id_column}, version"
        )
        Log.info("[%s] dump_rows: %d row(s)", self.tag, len(rows), layer=self.owner)
        return [dict(zip(cols, row)) for row in rows]

    def load_rows(self, db, rows: list[dict]) -> int:
        """Load *rows* (from :meth:`dump_rows`): ids kept, each item's
        versions appended in version order, so their numbers come out the
        same in a store that did not have the item. A version the item
        already has is left as it is. Each item's label is its newest
        row's. Returns versions inserted."""
        if not rows:
            return 0
        self.ensure_table(db)
        duck = db._duck
        by_item: dict = {}
        for row in sorted(rows, key=lambda r: (r[self.id_column], int(r["version"]))):
            by_item.setdefault(row[self.id_column], []).append(row)
        inserted = 0
        with duck.transaction(f"{self.tag} load_rows"):
            for item_id, versions in by_item.items():
                (have,) = duck.fetchone(
                    f"SELECT count(*) FROM {self.versions_table} WHERE {self.id_column} = ?",
                    [item_id],
                )
                for row in versions:
                    if int(row["version"]) <= have:
                        continue
                    (version_id,) = duck.fetchone(
                        f"INSERT INTO {self.versions_table} ({self.id_column}, saved_at) "
                        f"VALUES (?, ?) RETURNING version_id",
                        [item_id, row["saved_at"]],
                    )
                    append_log.append(duck, self.envelope_log, [
                        {"version_id": version_id, "envelope_json": row["envelope_json"]}
                    ])
                    inserted += 1
                newest = versions[-1]
                self._append_label(duck, item_id, newest.get(self.scope_column) if self.scope_column else None,
                                   newest["name"], bool(newest["hidden"]))
        Log.info("[%s] load_rows: %d of %d row(s) inserted", self.tag, inserted,
                 len(rows), layer=self.owner)
        return inserted

    def remap_row(self, row: dict, key_map, map_report) -> dict:
        """A dumped row (:meth:`dump_rows`) carried into another schema
        (portability Stage 6). An envelope names schema keys in many fields,
        so every string EQUAL to an exporter key is renamed
        (``scidb.project.schema_map.KeyMap.exact_strings``) and the item is
        flagged for review: a value that merely equals a key name cannot be
        told apart from a reference to it."""
        envelope = json.loads(row["envelope_json"])
        where = f"{self.noun} {row.get('name')!r}"
        mapped = key_map.exact_strings(envelope, where, map_report)
        return {**row, "envelope_json": json.dumps(mapped)}

    def remap_in_place(self, db, key_map, map_report) -> int:
        """Every row (every version, hidden ones too) renamed through
        :meth:`remap_row` when the project's OWN keys change
        (``scidb.project.key_rename``). A rename does not change what a
        version meant, so each version gets a remapped envelope REVISION
        (appended to ``<table>_envelope``) rather than a new version: its
        number does not move, and an old version still opens after the old
        name is gone. Returns the rows rewritten."""
        if key_map.is_identity or not self.table_exists(db):
            return 0
        cols = self._all_columns()
        revisions = []
        for values in db._duck.fetchall(
            f"SELECT {', '.join(cols)}, version_id FROM {self.table} "
            f"ORDER BY {self.id_column}, version"
        ):
            row = dict(zip(cols, values))
            mapped = self.remap_row(row, key_map, map_report)
            if json.loads(mapped["envelope_json"]) == json.loads(row["envelope_json"]):
                continue
            revisions.append({"version_id": values[-1], "envelope_json": mapped["envelope_json"]})
        rewritten = append_log.append(db._duck, self.envelope_log, revisions) if revisions else 0
        Log.info("[%s] remap_in_place (%s): %d row(s) rewritten", self.tag,
                 key_map.describe(), rewritten, layer=self.owner)
        return rewritten
