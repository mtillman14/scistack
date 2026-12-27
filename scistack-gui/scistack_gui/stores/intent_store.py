"""The intent store: one table, one shape, for every statement about a run.

Conceptual reference: ``docs/claude/intent-and-fact.md``. Plan:
``.claude/plan-intent-and-fact.md`` Stage 5.

A **statement** is a piece of intent — which columns an input is restricted
to, which run options a call site uses, which values are hidden. Before this
module each kind lived in its own table with its own key shape, its own
answer to "is this scoped to a hypothesis?", and its own story for what
happens when the thing it attaches to changes identity. Seven tables, seven
answers. This is the one shape:

    (subject_kind, subject_ref, scope, aspect, aspect_key, value_json,
     origin, stated_at)

* ``subject_ref`` is the BARE canonical id (``fn__{fn}__{cid}``) with any
  ``::{pipeline_id}`` placement stripped — placement lives in ``scope``, its
  own column, which is what retires the placement-id trap
  (``docs/claude/placement-qualified-ids.md``) as a class rather than as an
  instance. A node id whose MEANING changes — a manual node graduating into
  its wiring id — is still a re-key, but now one call
  (:func:`rekey_subject`) covers every aspect instead of one migration per
  table.
* ``scope`` is on every row. Resolution walks ``scope -> global`` and
  nothing else; a duplicated hypothesis COPIES rows (``canvas_snapshot``)
  rather than inheriting them, so editing the copy can never reach the
  original. ``schema_location`` on a submodule is kept per tab
  (``domain.tabs.settings_scopes``).
* ``origin`` records which surface a statement came from, so precedence is
  data rather than convention (``scidb.provenance.intent``).

**scidb owns the meaning, this module owns the storage.** Shapes,
normalizers and the resolver are ``scidb.provenance.intent``; if that layer ever had to
import this one, the design would be wrong.

**Every execution-intent aspect lives here.** ``pipeline_store`` keeps its
public accessors and delegates to the functions here. The per-aspect tables
this replaced, and the one-time import from them, were removed 2026-09-23:
beta, no databases to migrate (cleanup-audit, migrations).
"""

from __future__ import annotations

import json
import logging
from datetime import datetime

from scifor.failures import ActionableError

from scidb.store import tables
from sciduckdb import append_log
from scidb.provenance.intent import (
    INTENT_TABLE,
    fetch_intent_rows,
    ASPECT_COLNAME,
    ASPECT_COLUMNS,
    ASPECT_PATHOUTPUT,
    ASPECT_CONSTANTS,
    ASPECT_HIDDEN,
    ASPECT_PARAMETER_VALUES,
    ASPECT_RUN_OPTIONS,
    ASPECT_SCHEMA_LOCATION,
    ASPECT_WIRING,
    GLOBAL_SCOPE,
    SUBJECT_CALL_SITE,
    SUBJECT_EDGE,
    SUBJECT_PARAMETER,
    SUBJECT_VARIABLE_TYPE,
    Statement,
    normalize,
    normalize_colname_inputs,
    normalize_pathoutput_formats,
    normalize_pathoutput_inputs,
    normalize_pathoutput_names,
    pathoutput_statement,
)

from scistack_gui.ids import PARAM_ID_PREFIX, PATH_INPUT_ID_PREFIX, VAR_ID_PREFIX

logger = logging.getLogger(__name__)

#: The `_node_config` blob key each single-key node aspect used to live under.
NODE_CONFIG_KEYS = {
    ASPECT_COLUMNS: "columnSelections",
    ASPECT_RUN_OPTIONS: "runOptions",
    # The parameters that receive the current for_columns column name
    # (deferred ColName()) — a list of names in the blob, one statement per
    # name in the store.
    ASPECT_COLNAME: "colNameInputs",
    # Parameters that receive an output path (PathOutput) — {param: template}
    # in the blob, one statement per parameter in the store.
    ASPECT_PATHOUTPUT: "pathOutputs",
}

#: The blob key carrying each output path's NAME beside ``pathOutputs`` (the
#: same statements, read by ``normalize_pathoutput_names``; never stored on
#: its own).
PATH_OUTPUT_NAMES_KEY = "pathOutputNames"

#: Likewise each output's file types, ``{param: ["png", "svg"]}``.
PATH_OUTPUT_FORMATS_KEY = "pathOutputFormats"


def _duck(db):
    from scistack_gui.stores.pipeline_store import _duck as _d

    return _d(db)


#: For undo (`scistack_gui.stores.history`): the table this module owns,
#: named by its logical (view) name; WP A10 reads its log.
UNDOABLE_TABLES: tuple[str, ...] = ("_intent",)

#: ``_intent``'s append-only shape (declared by scidb, ``tables.INTENT``): the
#: one owner of its key columns. Every write here goes through
#: ``append_log.append`` / ``append_log.remove`` (plan D1, WP A4).
_INTENT_LOG = tables.INTENT.log

#: Portability (see ``pipeline_store.PORTABILITY``): statements about canvas
#: nodes travel in ``services.canvas_snapshot`` (resolved per scope).
PORTABILITY: dict[str, str] = {"_intent": "canvas"}


def ensure_tables(db) -> None:
    """Make sure ``_intent`` exists. It is scidb's table (``scidb.store.tables``,
    created on every writable open), so this is a no-op on any database
    scidb opened; it keeps the GUI's precondition in one call.

    Called from ``pipeline_store._ensure_tables``.
    """
    tables.ensure(_duck(db), INTENT_TABLE)


# ---------------------------------------------------------------------------
# Reading and writing statements
# ---------------------------------------------------------------------------


def put_statements(db, statements) -> int:
    """Upsert statements. Returns how many rows were written. Refused inside
    a library-owned pipeline during a user edit (``library_lock``)."""
    from scistack_gui.stores import library_lock

    statements = list(statements)
    for st in statements:
        library_lock.check_statement(
            db, st.subject_kind, st.subject_ref, st.scope, st.value, f"setting {st.aspect}"
        )
    rows = [
        {
            "subject_kind": st.subject_kind,
            "subject_ref": st.subject_ref,
            "scope": st.scope,
            "aspect": st.aspect,
            "aspect_key": st.key or "",
            "value_json": json.dumps(st.value),
            "origin": st.surface,
            "stated_at": str(st.stated_at or datetime.now().isoformat()),
        }
        for st in statements
    ]
    if not rows:
        return 0
    _keep_unchanged_stamps(db, rows)
    appended = append_log.append(_duck(db), _INTENT_LOG, rows)
    logger.info(
        "[intent_store] wrote %d statement(s) (%d appended, %d unchanged): %s",
        len(rows),
        appended,
        len(rows) - appended,
        sorted({(r["subject_ref"], r["aspect"], r["aspect_key"]) for r in rows}),
    )
    return len(rows)


def _keep_unchanged_stamps(db, rows: list[dict]) -> None:
    """A statement re-stated with the same value and origin is not a new
    statement: give it the current row's ``stated_at``, so ``append`` sees an
    identical row and skips it, and saving a panel again does not grow the
    log. (Before the log, the upsert re-stamped it; ``stated_at`` only breaks
    ties in ``scidb.provenance.intent._rank``.)"""
    refs = sorted({r["subject_ref"] for r in rows})
    key = lambda r: (  # noqa: E731
        r["subject_kind"], r["subject_ref"], r["scope"], r["aspect"], r["aspect_key"]
    )
    current = {}
    for chunk in range(0, len(refs), 1000):
        part = refs[chunk : chunk + 1000]
        for kind, ref, scope, asp, akey, raw, origin, stated_at in _duck(db).fetchall(
            "SELECT subject_kind, subject_ref, scope, aspect, aspect_key, value_json, "
            f"origin, stated_at FROM _intent WHERE subject_ref IN ({', '.join('?' * len(part))})",
            part,
        ):
            current[(kind, ref, scope, asp, akey)] = (raw, origin, stated_at)
    for r in rows:
        held = current.get(key(r))
        if held is not None and held[0] == r["value_json"] and held[1] == r["origin"]:
            r["stated_at"] = held[2]


def load_statements(
    db,
    *,
    aspect: str | None = None,
    subject_refs=None,
    scopes=None,
    subject_kind: str | None = None,
    key: str | None = None,
    ref_prefix: str | None = None,
    every_tab_of: str | None = None,
) -> list[Statement]:
    """Statements, filtered in SQL rather than in Python. *every_tab_of*: made
    on that canvas or kept for it by any tab (``domain.tabs.settings_scopes``),
    plus ``global``.

    Filtering here and indexing once
    (``scidb.provenance.intent.index_statements``) is what keeps resolution off the N+1
    path when a canvas render resolves every node.
    """
    sql = "SELECT subject_kind, subject_ref, scope, aspect, aspect_key, value_json, origin, stated_at FROM _intent"
    clauses: list[str] = []
    params: list = []
    if aspect:
        clauses.append("aspect = ?")
        params.append(aspect)
    if subject_kind:
        clauses.append("subject_kind = ?")
        params.append(subject_kind)
    if key is not None:
        clauses.append("aspect_key = ?")
        params.append(key)
    if ref_prefix:
        clauses.append("subject_ref LIKE ?")
        params.append(ref_prefix.replace("%", "\\%") + "%")
    refs = sorted({r for r in (subject_refs or []) if r})
    if refs:
        clauses.append(f"subject_ref IN ({', '.join('?' * len(refs))})")
        params.extend(refs)
    wanted_scopes = sorted({s for s in (scopes or []) if s})
    if wanted_scopes:
        wanted_scopes = sorted(set(wanted_scopes) | {GLOBAL_SCOPE})
        clauses.append(f"scope IN ({', '.join('?' * len(wanted_scopes))})")
        params.extend(wanted_scopes)
    if every_tab_of:
        clauses.append("(scope IN (?, ?) OR starts_with(scope, ?))")
        params.extend([GLOBAL_SCOPE, every_tab_of, f"{every_tab_of}@"])
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)

    out: list[Statement] = []
    for kind, ref, scope, asp, akey, raw, origin, stated_at in fetch_intent_rows(
        _duck(db), sql, params
    ):
        try:
            value = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            logger.warning(
                "[intent_store] unparseable value for %s/%s %s%s — ignoring",
                kind,
                ref,
                asp,
                f".{akey}" if akey else "",
            )
            continue
        try:
            out.append(
                Statement(
                    subject_kind=kind,
                    subject_ref=ref,
                    aspect=asp,
                    value=normalize(asp, value),
                    key=akey or None,
                    scope=scope,
                    surface=origin,
                    stated_at=stated_at,
                )
            )
        except Exception as exc:  # a bad row must not break every other one
            logger.warning("[intent_store] skipping malformed row: %s", exc)
    return out


def _check_deletion(db, where: str, params: list, what: str) -> None:
    """Refuse deleting statements inside a library-owned pipeline (during a
    user edit): read the rows the DELETE would remove and check each."""
    from scistack_gui.stores import library_lock

    if not library_lock._active():
        return
    for kind, ref, scope, value_json in _duck(db).fetchall(
        f"SELECT subject_kind, subject_ref, scope, value_json FROM _intent WHERE {where}", params
    ):
        try:
            value = json.loads(value_json) if value_json else None
        except (TypeError, ValueError):
            value = None
        library_lock.check_statement(db, kind, ref, scope, value, what)


_KEY_COLUMNS = _INTENT_LOG.keys


def _remove_where(db, where: str, params: list, what: str, *, check: bool = True) -> int:
    """Withdraw every current statement matching *where* (SQL over the
    ``_intent`` view): library-lock check (:func:`_check_deletion`, unless
    ``check=False``), then one tombstone per statement (``append_log.remove``).
    The log keeps the rows; nothing is deleted. Returns how many were withdrawn."""
    if check:
        _check_deletion(db, where, params, what)
    keys = [
        dict(zip(_KEY_COLUMNS, row))
        for row in _duck(db).fetchall(
            f"SELECT {', '.join(_KEY_COLUMNS)} FROM _intent WHERE {where}", params
        )
    ]
    if not keys:
        return 0
    removed = append_log.remove(_duck(db), _INTENT_LOG, keys)
    logger.debug("[intent_store] %s: withdrew %d statement(s) where %s %s", what, removed, where, params)
    return removed


def delete_scope(db, scope: str) -> int:
    """Every statement made at *scope* (a library pipeline's re-sync clears
    its canvas before re-seeding it). Returns the count."""
    return _remove_where(db, "scope = ?", [scope], "clearing the canvas")


def clear_aspect(db, subject_ref: str, aspect: str, scope: str = GLOBAL_SCOPE) -> int:
    """Delete one subject's statements for one aspect in one scope."""
    return _remove_where(
        db, "subject_ref = ? AND aspect = ? AND scope = ?", [subject_ref, aspect, scope],
        f"clearing {aspect}",
    )



def _replace_aspect(db, subject_ref: str, aspect: str, scope: str, statements: list) -> None:
    """Make *statements* the whole of one subject's *aspect* in *scope*: what
    the setters' "replace" means. Only keys no longer stated are withdrawn
    and only changed statements appended, so saving a panel again appends
    nothing (the old clear-then-put appended a tombstone and a copy of every
    statement on each save once the table became a log, plan WP A4)."""
    keep = sorted({st.key or "" for st in statements})
    where = "subject_ref = ? AND aspect = ? AND scope = ?"
    params: list = [subject_ref, aspect, scope]
    if keep:
        where += f" AND aspect_key NOT IN ({', '.join('?' * len(keep))})"
        params += keep
    with _duck(db).transaction(f"intent_store.replace {aspect}"):
        _remove_where(db, where, params, f"clearing {aspect}")
        put_statements(db, statements)


def delete_statements(
    db,
    *,
    aspect: str,
    subject_ref: str | None = None,
    scope: str | None = None,
    key: str | None = None,
    subject_kind: str | None = None,
) -> int:
    """Delete the statements matching every given filter. Returns the count.

    ``scope=None`` means every scope — the fail-open union the hidden-state
    accessors have always offered — and ``key=None`` means every key.
    """
    clauses = ["aspect = ?"]
    params: list = [aspect]
    if subject_ref is not None:
        clauses.append("subject_ref = ?")
        params.append(subject_ref)
    if scope is not None:
        clauses.append("scope = ?")
        params.append(scope)
    if key is not None:
        clauses.append("aspect_key = ?")
        params.append(key)
    if subject_kind is not None:
        clauses.append("subject_kind = ?")
        params.append(subject_kind)
    where = " AND ".join(clauses)
    return _remove_where(db, where, params, f"removing {aspect}")

def rekey_subject(db, old_ref: str, new_ref: str, *, old_wins: bool = True) -> int:
    """Move every statement from *old_ref* to *new_ref* — what graduation
    needs when a manual node's id becomes its wiring id.

    One call for every aspect, replacing one migration per table. With
    ``old_wins`` (the default, and what graduation wants) the moved
    statements overwrite whatever *new_ref* already had, and each replaced
    value is logged verbatim: the realistic route to a conflict is a wired
    fresh node the user configured and ran, whose settings produced the very
    history it graduates into — after graduation it must run the way it
    just ran (``.claude/plan-graduation-config-migration.md``). Pass
    ``old_wins=False`` to keep *new_ref*'s statements instead.
    """
    from scistack_gui.ids import strip_placement

    old_ref, new_ref = strip_placement(old_ref), strip_placement(new_ref)
    if old_ref == new_ref:
        return 0
    from dataclasses import replace

    moved = 0
    # A rekey is appends plus tombstones, in one transaction (plan §3.1).
    with _duck(db).transaction("intent_store.rekey_subject"):
        for st in load_statements(db, subject_refs=[old_ref]):
            existing = _duck(db).fetchone(
                "SELECT value_json FROM _intent WHERE subject_kind = ? AND subject_ref = ? "
                "AND scope = ? AND aspect = ? AND aspect_key = ?",
                [st.subject_kind, new_ref, st.scope, st.aspect, st.key or ""],
            )
            if existing is not None and not old_wins:
                continue
            if existing is not None and existing[0] != json.dumps(st.value):
                try:
                    previous = json.loads(existing[0])
                except (TypeError, ValueError):
                    previous = existing[0]
                logger.info(
                    "[intent_store] rekey %s -> %s: %s%s previous value %r replaced by %r",
                    old_ref,
                    new_ref,
                    st.aspect,
                    f".{st.key}" if st.key else "",
                    previous,
                    st.value,
                )
            put_statements(db, [replace(st, subject_ref=new_ref)])
            moved += 1
        # No library check here, as before: graduation is internal bookkeeping.
        _remove_where(db, "subject_ref = ?", [old_ref], "rekeying a subject", check=False)
    if moved:
        logger.info(
            "[intent_store] rekeyed %d statement(s): %s -> %s",
            moved,
            old_ref,
            new_ref,
        )
    return moved


def resolved_statements(db, subject_ref: str, scope: str) -> list[Statement]:
    """One subject's statements AS RESOLVED in *scope*: the scope's own over
    legacy ``global`` ones, one per ``(aspect, key)``.

    The read half of :func:`copy_subject`, split out so a canvas can be
    captured as data (``services.canvas_snapshot``) and written back later,
    into this database or another, by the same rule.
    """
    from scistack_gui.ids import strip_placement

    bare = strip_placement(subject_ref)
    resolved: dict[tuple[str, str | None], Statement] = {}
    for st in _in_scope_order(load_statements(db, subject_refs=[bare], scopes=[scope])):
        if st.aspect != ASPECT_SCHEMA_LOCATION:
            resolved[(st.aspect, st.key)] = st
    return [*resolved.values(), *_location_statements(db, scope, [bare])]


def _location_statements(db, canvas: str, refs=None) -> list[Statement]:
    """The ``schema_location`` statements in force for the steps on *canvas*
    (*refs*: only these), from the tab this is asked from
    (``domain.tabs.settings_scope``). THE read of that aspect.

    For a submodule nothing stands in for a tab's own statement: not another
    tab's, nor one on the submodule itself or ``global`` from before
    2026-12-26. Such a step is automatic."""
    from scistack_gui.domain.tabs import settings_scope

    rows = load_statements(
        db, aspect=ASPECT_SCHEMA_LOCATION, subject_kind=SUBJECT_CALL_SITE, subject_refs=refs,
        every_tab_of=canvas,
    )
    if not rows:
        return []  # no tab to work out: most canvases state nothing
    if canvas == GLOBAL_SCOPE:
        return rows
    scope = settings_scope(db, canvas)
    accepted = {GLOBAL_SCOPE, canvas} if scope == canvas else {scope}
    used = {st.subject_ref: st for st in _in_scope_order([st for st in rows if st.scope in accepted])}
    logger.debug(
        "[tab_settings] canvas %s: level/locations/filters from %s for %d step(s); %d statement(s) of "
        "other tabs not used",
        canvas, scope or "no tab (several hold it, none named)", len(used), len(rows) - len(used),
    )
    return list(used.values())


def put_locations_on(db, canvas: str, statements: list[Statement]) -> int:
    """Write ``schema_location`` *statements* for steps on *canvas*: in the tab
    this is asked from, or in every tab holding it when none was named."""
    from dataclasses import replace

    from scistack_gui.domain.tabs import settings_scope, settings_scopes

    one = settings_scope(db, canvas)
    scopes = [one] if one else sorted(set(settings_scopes(db, canvas).values()))
    rows = [replace(st, scope=scope) for st in statements for scope in scopes]
    put_statements(db, rows)
    return len(rows)


def _move_settings(db, moves: "list[tuple[str, str]]", why: str, *, refs=None, keep: bool = False) -> int:
    """Move (*keep*: copy) every ``schema_location`` statement from one scope
    to another, for each ``(from, to)`` of *moves*. A scope may go to several."""
    from dataclasses import replace

    moves = [(a, b) for a, b in moves if a != b]
    if not moves:
        return 0
    by_scope: dict[str, list[Statement]] = {}
    for st in load_statements(
        db, aspect=ASPECT_SCHEMA_LOCATION, subject_refs=refs, scopes=[a for a, _ in moves]
    ):
        by_scope.setdefault(st.scope, []).append(st)
    rows = [replace(st, scope=b) for a, b in moves for st in by_scope.get(a, ())]
    if not rows:
        return 0
    with _duck(db).transaction("intent_store.move_settings"):
        put_statements(db, rows)
        for a in ({a for a, _ in moves} if not keep else ()):
            for st in by_scope.get(a, ()):
                clear_aspect(db, st.subject_ref, ASPECT_SCHEMA_LOCATION, a)
    logger.info("[tab_settings] %s: %d statement(s) %s", why, len(rows), moves)
    return len(rows)


def settle_new_placement(db, canvas: str) -> int:
    """*canvas* was just placed for the FIRST time: what was set on it, and on
    the submodules inside it, while it stood alone now belongs to the tab(s)
    it is on. A canvas already on a tab is not touched: a further tab starts
    automatic."""
    from scistack_gui.domain.tabs import canvases_under, settings_scopes, tabs_placing
    from scistack_gui.stores import pipeline_store as ps

    uses = ps.get_pipeline_uses(db)
    tabs = tabs_placing(db, canvas, uses)
    moves = []
    for c in sorted(canvases_under(canvas, uses)):
        alone = c if c == canvas else f"{c}@{canvas}"
        moves += [(alone, s) for tab, s in settings_scopes(db, c, uses).items() if tab in tabs]
    _copy_choices(db, canvas, tabs, f"{canvas} placed", move=True)
    return _move_settings(db, moves, f"{canvas} placed")


def _copy_choices(db, source: str, to, why: str, *, move: bool = False) -> None:
    """Give the tabs *to* the Parameter values chosen in *source*, except where
    a tab has its own. *move*: *source* is no tab any more, and keeps none."""
    choices = parameter_choices(db)
    rows = {
        (name, tab): by_tab[source]
        for name, by_tab in choices.items() if source in by_tab
        for tab in to if tab not in by_tab
    }
    if move:
        rows.update({(name, source): None for name, by_tab in choices.items() if source in by_tab})
    if rows:
        set_parameter_choices(db, rows)
        logger.info("[parameter-values] %s: values copied to %s", why, sorted(rows))


def copy_tab_settings(db, source: str, copy: str) -> int:
    """*copy* is a duplicate of canvas *source*, holding the same submodules:
    give it the settings *source*'s tab has for them, and the Parameter values
    that tab uses."""
    from scistack_gui.domain.tabs import canvases_under, tab_for
    from scistack_gui.stores import pipeline_store as ps

    uses = ps.get_pipeline_uses(db)
    tab = tab_for(db, source, uses)
    if tab is None:
        return 0
    _copy_choices(db, tab, [copy], f"{copy} duplicates {source}")
    inside = sorted(canvases_under(copy, uses) - {copy})
    return _move_settings(
        db, [(f"{c}@{tab}", f"{c}@{copy}") for c in inside], f"{copy} duplicates {source}", keep=True
    )


def settings_to_library(db, canvas: str) -> int:
    """*canvas* is about to become a library's, whose settings are one for
    every tab: those of the tab this is asked from."""
    from scistack_gui.domain.tabs import settings_scope

    scope = settings_scope(db, canvas)
    if scope is None:
        logger.info("[tab_settings] %s shared as a library from no one tab: its steps are automatic", canvas)
        return 0
    return _move_settings(db, [(scope, canvas)], f"{canvas} shared as a library", keep=True)


def copy_subject(
    db, src_ref: str, dst_ref: str, *, src_scope: str | None = None, dst_scope: str | None = None
) -> int:
    """Copy one subject's statements onto another — what DUPLICATING a node
    does, as against :func:`rekey_subject`'s move.

    Copy, never share: the duplicate owns its rows from the moment it exists,
    so configuring it cannot reach back into the original. (Before the intent
    store, duplicating a node copied only the legacy ``_pipeline_nodes.config``
    column, so a column selection saved on the original was silently absent
    from the copy — see ``scope_service._clone_nodes``.)

    What is copied is the source AS RESOLVED in its scope (its own canvas's
    statements over legacy ``global`` ones), written at the destination's
    scope — so the copy carries everything the original ran with, as its own
    rows, and a later edit to the original does not reach it. Scopes default
    to :func:`scope_of_node` of each id.
    """
    from dataclasses import replace

    from scistack_gui.ids import strip_placement

    src_scope = src_scope or scope_of_node(db, src_ref)
    dst_scope = dst_scope or scope_of_node(db, dst_ref)
    src_ref, dst_ref = strip_placement(src_ref), strip_placement(dst_ref)
    if src_ref == dst_ref and src_scope == dst_scope:
        return 0
    rows = [
        replace(st, subject_ref=dst_ref, scope=dst_scope)
        for st in resolved_statements(db, src_ref, src_scope)
    ]
    put_statements(db, [st for st in rows if st.aspect != ASPECT_SCHEMA_LOCATION])
    put_locations_on(db, dst_scope, [st for st in rows if st.aspect == ASPECT_SCHEMA_LOCATION])
    if rows:
        logger.info(
            "[intent_store] copied %d statement(s): %s@%s -> %s@%s",
            len(rows),
            src_ref,
            src_scope,
            dst_ref,
            dst_scope,
        )
    return len(rows)


def move_subject_scope(db, node_id: str, src_scope: str, dst_scope: str) -> int:
    """Move one subject's statements to another canvas, which is what moving
    its node does: a statement applies on the canvas it was made on
    (:func:`scope_of_node`), so one left behind no longer reaches the node.

    Only the rows made on *src_scope* move. Another canvas's own statements stay
    there, and so do legacy ``global`` rows, which apply everywhere anyway.
    Returns how many moved.
    """
    from dataclasses import replace

    from scistack_gui.ids import strip_placement

    if src_scope == dst_scope:
        return 0
    bare = strip_placement(node_id)
    # Each tab's level, locations and filters follow on that tab.
    from scistack_gui.domain.tabs import settings_scopes

    before, after = settings_scopes(db, src_scope), settings_scopes(db, dst_scope)
    n_settings = _move_settings(
        db, [(before[tab], after[tab]) for tab in before if tab in after], f"{bare} moved", refs=[bare]
    )
    # load_statements adds `global` to any scope filter, so narrow it here.
    rows = [
        st
        for st in load_statements(db, subject_refs=[bare], scopes=[src_scope])
        if st.scope == src_scope
    ]
    if not rows:
        return n_settings
    # A move is appends plus tombstones, in one transaction (plan §3.1).
    with _duck(db).transaction("intent_store.move_subject_scope"):
        put_statements(db, [replace(st, scope=dst_scope) for st in rows])
        _remove_where(
            db, "subject_ref = ? AND scope = ?", [bare, src_scope], "moving a node's settings"
        )
    logger.info(
        "[intent_store] moved %d statement(s) of %s: %s -> %s (%s)",
        len(rows),
        bare,
        src_scope,
        dst_scope,
        sorted({st.aspect for st in rows}),
    )
    return len(rows) + n_settings


def move_edge_hides(db, src_scope: str, dst_scope: str, is_moved) -> list[str]:
    """Make the edge hides made on *src_scope* reach the nodes that moved to
    *dst_scope* (``is_moved(end id) -> bool``): what extract-to-submodule does
    with a removed line. Both ends moved: the hide moves. One end moved: it
    applies on BOTH canvases, so it is copied.

    A hide applies on the canvas it was made on. Left on the parent, it stops
    reaching the edge, and a recorded edge the user removed comes back inside
    the submodule (scistack-debug.log 2026-11-18 11:34: RenamedEMG ->
    filterDelsys returned beside the drawn RawEMG -> filterDelsys, an EachOf
    that read as a cycle and turned both steps red).

    One end staying behind: a removed line keeps its stored row (a hide, never
    a delete), so after the extract that row spans the two canvases and the
    submodule's wiring read it again. Found 2026-11-19 when GitHub #22 left a
    sink outside: ``VarC -> fcn_d``, removed on main, fed fcn_d inside.
    A hide saved without endpoints can't be placed and stays.
    Returns the edge ids whose hide now applies inside (moved or copied).
    """
    from dataclasses import replace

    if src_scope == dst_scope:
        return []
    rows = [
        st
        for st in load_statements(
            db, aspect=ASPECT_HIDDEN, key=HIDDEN_EDGE_KEY, scopes=[src_scope]
        )
        if st.scope == src_scope
    ]
    moving, crossing = [], []
    for st in rows:
        value = st.value or {}
        source, target = value.get("source") or "", value.get("target") or ""
        if not (source and target):
            continue
        ends_moved = is_moved(source) + is_moved(target)
        if ends_moved == 2:
            moving.append(st)
        elif ends_moved == 1:
            crossing.append(st)
    if not moving and not crossing:
        logger.debug(
            "[intent_store] move_edge_hides %s -> %s: none of %d hide(s) touches "
            "a moved node",
            src_scope, dst_scope, len(rows),
        )
        return []
    # A move is appends plus tombstones, in one transaction (plan §3.1).
    with _duck(db).transaction("intent_store.move_edge_hides"):
        put_statements(db, [replace(st, scope=dst_scope) for st in moving + crossing])
        for st in moving:
            _remove_where(
                db,
                "subject_ref = ? AND scope = ? AND aspect = ? AND aspect_key = ?",
                [st.subject_ref, src_scope, ASPECT_HIDDEN, HIDDEN_EDGE_KEY],
                "moving a removed line",
            )
    moved = [st.subject_ref for st in moving]
    copied = [st.subject_ref for st in crossing]
    logger.info(
        "[intent_store] edge hides %s -> %s: moved %d %s; copied %d crossing "
        "(kept on both canvases) %s",
        src_scope, dst_scope, len(moved), moved, len(copied), copied,
    )
    return moved + copied


def copy_scope(db, src_scope: str, dst_scope: str) -> int:
    """Copy a scope's statements to another — what duplicating a hypothesis
    does.

    Copy, never inherit: the duplicate owns its rows, so a later edit to the
    original cannot reach it and no ``derived_from`` chain has to be walked,
    guarded against cycles, or detached. ``scope_service._clone_nodes``
    already copied node config this way; this makes that the rule.
    """
    from dataclasses import replace

    rows = [
        replace(st, scope=dst_scope)
        for st in load_statements(db)
        if st.scope == src_scope
    ]
    put_statements(db, rows)
    if rows:
        logger.info(
            "[intent_store] copied %d statement(s) from scope %s to %s",
            len(rows),
            src_scope,
            dst_scope,
        )
    return len(rows)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _subject_kind_for_node(node_id: str) -> str:
    """The subject kind a canvas node id names, by its prefix."""
    bare = node_id.split("::", 1)[0]
    if bare.startswith(VAR_ID_PREFIX):
        return SUBJECT_VARIABLE_TYPE
    if bare.startswith(PARAM_ID_PREFIX) or bare.startswith(PATH_INPUT_ID_PREFIX):
        return SUBJECT_PARAMETER
    return SUBJECT_CALL_SITE


def _now() -> str:
    return datetime.now().isoformat()


# ---------------------------------------------------------------------------
# Node config aspects: `columns`, `run_options`, `schema_location`
# ---------------------------------------------------------------------------
# What FunctionSettingsPanel saves as one blob is three statements about one
# call site. `update_node_config` splits them on the way in; `get_node_config`
# / `get_node_configs` merge them back for display. `_node_config` itself no
# longer owns any of it.

#: The whole-aspect statement `schema_location` carries the panel's three
#: location-related settings under their own names — one owner for the
#: spelling is the panel, and re-spelling them here would only add a seam.
SCHEMA_LOCATION_KEYS = ("schemaSelection", "schemaLevel", "whereFilters")


class TabNotNamed(ActionableError, ValueError):
    """A setting that is each tab's own, saved without saying for which tab."""


def scope_of_node(db, node_id: str) -> str:
    """The scope a statement about *node_id* is made at — the ONE owner of
    "which hypothesis was this said in".

    * a placement-qualified id (``bare::pipe_x``) carries its scope;
    * a manual node's row says which canvas it was dragged onto;
    * anything else lives on the root canvas, ``main``.

    A statement is made ON a canvas and applies on that canvas — root
    included, the same rule the `hidden` aspect has always used. ``global``
    is not a canvas: it holds the rows written before execution was
    scope-aware (2026-09-20), which applied everywhere then and still do —
    ``resolve`` walks ``scope -> global``, so a canvas's own statement
    shadows a legacy one. Decided 2026-09-20 (plan Stage 6;
    `docs/claude/decisions.md`).
    """
    from scistack_gui.ids import ROOT_SCOPE, parse_placement_id

    parsed = parse_placement_id(node_id)
    if parsed is not None:
        scope = parsed[1]
    else:
        from scistack_gui.stores import pipeline_store

        scope = pipeline_store.manual_node_scope(db, node_id) or ROOT_SCOPE
    return scope


def scopes(db) -> list[str]:
    """Every scope any statement is made at, ``global`` first."""
    rows = _duck(db).fetchall("SELECT DISTINCT scope FROM _intent ORDER BY scope")
    found = {r[0] for r in rows if r[0]}
    return [GLOBAL_SCOPE, *sorted(found - {GLOBAL_SCOPE})]


def set_column_selections(
    db, node_id: str, selections: dict | None, *, scope: str | None = None
) -> None:
    """Replace a call site's column selections — one statement per parameter.

    Per parameter, not one blob: the resolver's unit is a field, so a
    selection on one input can be overridden, reported or dropped without
    touching another's. ``scope`` defaults to :func:`scope_of_node`.
    """
    from scistack_gui.ids import strip_placement

    bare = strip_placement(node_id)
    scope = scope or scope_of_node(db, node_id)
    statements = []
    for param, raw in (selections or {}).items():
        sel = normalize(ASPECT_COLUMNS, raw)
        if sel is None:
            continue
        statements.append(
            Statement(
                subject_kind=SUBJECT_CALL_SITE,
                subject_ref=bare,
                aspect=ASPECT_COLUMNS,
                value=sel,
                key=param,
                scope=scope,
            )
        )
    _replace_aspect(db, bare, ASPECT_COLUMNS, scope, statements)


def set_colname_inputs(
    db, node_id: str, names, *, scope: str | None = None
) -> None:
    """Replace a call site's ColName parameters — one statement per
    parameter (value ``True``), the per-key shape ``set_column_selections``
    uses, so one parameter can be overridden or dropped without the others.

    *names* is anything :func:`scidb.provenance.intent.normalize_colname_inputs` takes
    (the panel sends a list). ``scope`` defaults to :func:`scope_of_node`.
    """
    from scistack_gui.ids import strip_placement

    bare = strip_placement(node_id)
    scope = scope or scope_of_node(db, node_id)
    params = normalize_colname_inputs(names)
    _replace_aspect(
        db,
        bare,
        ASPECT_COLNAME,
        scope,
        [
            Statement(
                subject_kind=SUBJECT_CALL_SITE,
                subject_ref=bare,
                aspect=ASPECT_COLNAME,
                value=True,
                key=param,
                scope=scope,
            )
            for param in params
        ],
    )
    if params:
        logger.info(
            "[intent_store] %s@%s: ColName parameter(s) stated: %s",
            bare,
            scope,
            params,
        )


def _stated_pathoutput_raw(db, node_id: str, scope: str) -> dict:
    from scistack_gui.ids import strip_placement

    bare = strip_placement(node_id)
    return {
        st.key: st.value
        for st in load_statements(
            db, aspect=ASPECT_PATHOUTPUT, subject_kind=SUBJECT_CALL_SITE,
            subject_refs=[bare], scopes=[scope],
        )
        if st.key
    }


def stated_pathoutput_templates(db, node_id: str, scope: str) -> dict[str, str]:
    """``{param: template}`` stated on *node_id* in *scope*."""
    return normalize_pathoutput_inputs(_stated_pathoutput_raw(db, node_id, scope))


def stated_pathoutput_names(db, node_id: str, scope: str) -> dict[str, str]:
    """``{param: PathOutput name}`` stated on *node_id* in *scope*."""
    return normalize_pathoutput_names(_stated_pathoutput_raw(db, node_id, scope))


def stated_pathoutput_formats(db, node_id: str, scope: str) -> dict[str, list[str]]:
    """``{param: [file type]}`` stated on *node_id* in *scope*."""
    return normalize_pathoutput_formats(_stated_pathoutput_raw(db, node_id, scope))


def set_pathoutput_inputs(
    db, node_id: str, templates, *, scope: str | None = None, names=None, formats=None
) -> None:
    """Replace a call site's output-path parameters — one statement per
    parameter, value the template, or ``{"template", "name", "formats"}`` when
    the output states those (``scidb.provenance.intent.pathoutput_statement``).

    *templates* is anything
    :func:`scidb.provenance.intent.normalize_pathoutput_inputs` takes (the
    panel sends ``{param: template}``; a blank template clears that one).
    *names* (``{param: name}``) replaces the names; ``None`` keeps the ones
    already stated, so a panel that only edits a template never drops the
    instance's name (its identity). *formats* (``{param: [file type]}``)
    likewise.
    """
    from scistack_gui.ids import strip_placement

    bare = strip_placement(node_id)
    scope = scope or scope_of_node(db, node_id)
    given = normalize_pathoutput_names(templates)
    if names is None:
        named = {**stated_pathoutput_names(db, node_id, scope), **given}
    else:
        named = {**given, **{str(k): str(v).strip() for k, v in (names or {}).items()}}
    kinds = normalize_pathoutput_formats(templates)
    if formats is None:
        kinds = {**stated_pathoutput_formats(db, node_id, scope), **kinds}
    else:
        kinds = {**kinds, **formats}
    stated = normalize_pathoutput_inputs(templates)
    _replace_aspect(
        db,
        bare,
        ASPECT_PATHOUTPUT,
        scope,
        [
            Statement(
                subject_kind=SUBJECT_CALL_SITE,
                subject_ref=bare,
                aspect=ASPECT_PATHOUTPUT,
                value=pathoutput_statement(template, named.get(param), kinds.get(param)),
                key=param,
                scope=scope,
            )
            for param, template in stated.items()
        ],
    )
    if stated:
        logger.info(
            "[intent_store] %s@%s: output path(s) stated: %s, names %s, file types %s",
            bare, scope, stated, {p: n for p, n in named.items() if p in stated},
            {p: k for p, k in kinds.items() if p in stated and k} or "(the path's own)",
        )


def set_run_options(
    db, node_id: str, options: dict | None, *, scope: str | None = None
) -> None:
    """Replace a call site's run options (dry_run / save / distribute /
    as_table) — one whole-aspect statement."""
    from scistack_gui.ids import strip_placement

    bare = strip_placement(node_id)
    scope = scope or scope_of_node(db, node_id)
    statements = [
        Statement(
            subject_kind=SUBJECT_CALL_SITE,
            subject_ref=bare,
            aspect=ASPECT_RUN_OPTIONS,
            value=dict(options),
            scope=scope,
        )
    ] if options else []
    _replace_aspect(db, bare, ASPECT_RUN_OPTIONS, scope, statements)


def set_schema_location(
    db, node_id: str, location: dict | None, *, scope: str | None = None
) -> None:
    """Replace a call site's location settings — which locations it runs at,
    which keys iterate, which where-filters apply — as ONE statement.

    One, not one per key (the shape ``set_column_selections`` uses): where a
    node runs is a single decision with three parts, and the panel always
    writes all three together from the node's own state, so they are never
    independently authored. A partial statement cannot arise, and merging an
    older one into a newer one would produce a location nobody asked for —
    which is why graduation replaces this aspect whole and logs what it
    replaced (``rekey_subject``), and why a hypothesis's statement shadows
    root's whole, never key by key.
    """
    from scistack_gui.ids import strip_placement

    from scistack_gui.domain.tabs import settings_scope

    bare = strip_placement(node_id)
    canvas = scope or scope_of_node(db, node_id)
    value = {k: v for k, v in (location or {}).items() if k in SCHEMA_LOCATION_KEYS}
    scope = settings_scope(db, canvas)
    if scope is None:
        # Read as unset too (_location_statements), so a save of the node's
        # OTHER settings carries nothing here.
        if any(v is not None and v != [] for k, v in value.items() if k != "schemaLevel") or (
            value.get("schemaLevel") is not None
        ):
            logger.warning("[tab_settings] refused for %s: canvas %s is on several tabs, none named", bare, canvas)
            raise TabNotNamed(
                "This step's submodule is on several tabs, and each tab has its own level, "
                "locations and filters. Open the submodule from the tab you want to set them for."
            )
        return
    statements = [
        Statement(
            subject_kind=SUBJECT_CALL_SITE,
            subject_ref=bare,
            aspect=ASPECT_SCHEMA_LOCATION,
            value=value,
            scope=scope,
        )
    ] if value else []
    _replace_aspect(db, bare, ASPECT_SCHEMA_LOCATION, scope, statements)


def _set_schema_location_from_blob(db, node_id: str, blob_part, *, scope=None) -> None:
    """Adapter for the SETTERS table: the blob carries the three location
    keys at top level, so the writer receives the whole blob."""
    set_schema_location(db, node_id, blob_part, scope=scope)


#: ``{aspect: writer}`` for the graduated aspects — how a ``_node_config``
#: blob becomes statements. One entry per aspect as each graduates, so
#: ``update_node_config`` never grows an ``if`` per aspect.
SETTERS = {
    ASPECT_COLUMNS: set_column_selections,
    ASPECT_RUN_OPTIONS: set_run_options,
    ASPECT_SCHEMA_LOCATION: _set_schema_location_from_blob,
    ASPECT_COLNAME: set_colname_inputs,
    ASPECT_PATHOUTPUT: set_pathoutput_inputs,
}


def split_node_config(db, node_id: str, config: dict, *, scope: str | None = None) -> dict:
    """Write every graduated aspect of *config* as statements and return what
    is LEFT for the blob (nothing, once every aspect has moved).

    The `update_node_config` seam calls this. `schema_location` is three
    top-level blob keys, so it is gathered rather than popped by one name.
    The scope is resolved ONCE here (:func:`scope_of_node`) so the three
    writers cannot disagree about where the panel's one save lands.
    """
    scope = scope or scope_of_node(db, node_id)
    rest = dict(config)
    if NODE_CONFIG_KEYS[ASPECT_COLUMNS] in rest:
        set_column_selections(db, node_id, rest.pop(NODE_CONFIG_KEYS[ASPECT_COLUMNS]), scope=scope)
    if NODE_CONFIG_KEYS[ASPECT_RUN_OPTIONS] in rest:
        set_run_options(db, node_id, rest.pop(NODE_CONFIG_KEYS[ASPECT_RUN_OPTIONS]), scope=scope)
    if NODE_CONFIG_KEYS[ASPECT_COLNAME] in rest:
        set_colname_inputs(db, node_id, rest.pop(NODE_CONFIG_KEYS[ASPECT_COLNAME]), scope=scope)
    if NODE_CONFIG_KEYS[ASPECT_PATHOUTPUT] in rest:
        set_pathoutput_inputs(
            db, node_id, rest.pop(NODE_CONFIG_KEYS[ASPECT_PATHOUTPUT]), scope=scope,
            names=rest.pop(PATH_OUTPUT_NAMES_KEY, None),
            formats=rest.pop(PATH_OUTPUT_FORMATS_KEY, None),
        )
    elif PATH_OUTPUT_NAMES_KEY in rest or PATH_OUTPUT_FORMATS_KEY in rest:
        # Only these changed (renaming an instance): keep the templates.
        set_pathoutput_inputs(
            db, node_id, stated_pathoutput_templates(db, node_id, scope), scope=scope,
            names=rest.pop(PATH_OUTPUT_NAMES_KEY, None),
            formats=rest.pop(PATH_OUTPUT_FORMATS_KEY, None),
        )
    if any(k in rest for k in SCHEMA_LOCATION_KEYS):
        set_schema_location(
            db, node_id, {k: rest.pop(k) for k in SCHEMA_LOCATION_KEYS if k in rest}, scope=scope
        )
    return rest


def _in_scope_order(statements: list[Statement]) -> list[Statement]:
    """Global statements first, the scope's own last — so a dict built by
    iterating them ends with the scope's value: ``resolve``'s
    ``scope -> global`` walk, applied to a whole overlay at once."""
    return sorted(statements, key=lambda s: s.scope != GLOBAL_SCOPE)


def node_config_overlay(db, scope: str = GLOBAL_SCOPE) -> dict[str, dict]:
    """``{bare_node_id: {blob_key: value}}`` — every graduated aspect, in the
    blob spelling the panel reads, RESOLVED for *scope* (a canvas id, root
    being ``main``): a statement made on that canvas shadows a legacy
    ``global`` one; `columns` per parameter, `runOptions` and the location
    whole. ``scope=global`` reads the legacy rows alone.

    One query per aspect for the whole graph, never one per node.
    """
    out: dict[str, dict] = {}
    wanted = [scope or GLOBAL_SCOPE]  # load_statements adds `global` itself
    for st in _in_scope_order(
        load_statements(db, aspect=ASPECT_COLUMNS, subject_kind=SUBJECT_CALL_SITE, scopes=wanted)
    ):
        if st.key and st.value:
            out.setdefault(st.subject_ref, {}).setdefault(
                NODE_CONFIG_KEYS[ASPECT_COLUMNS], {}
            )[st.key] = st.value
    for st in _in_scope_order(
        load_statements(
            db, aspect=ASPECT_RUN_OPTIONS, subject_kind=SUBJECT_CALL_SITE, scopes=wanted
        )
    ):
        if st.value:
            out.setdefault(st.subject_ref, {})[NODE_CONFIG_KEYS[ASPECT_RUN_OPTIONS]] = st.value
    colnames: dict[str, dict[str, bool]] = {}
    for st in _in_scope_order(
        load_statements(db, aspect=ASPECT_COLNAME, subject_kind=SUBJECT_CALL_SITE, scopes=wanted)
    ):
        if st.key:
            colnames.setdefault(st.subject_ref, {})[st.key] = bool(st.value)
    for ref, by_param in colnames.items():
        params = normalize_colname_inputs(by_param)
        if params:
            out.setdefault(ref, {})[NODE_CONFIG_KEYS[ASPECT_COLNAME]] = params
    pathoutputs: dict[str, dict[str, str]] = {}
    for st in _in_scope_order(
        load_statements(
            db, aspect=ASPECT_PATHOUTPUT, subject_kind=SUBJECT_CALL_SITE, scopes=wanted
        )
    ):
        if st.key:
            pathoutputs.setdefault(st.subject_ref, {})[st.key] = st.value
    for ref, by_param in pathoutputs.items():
        templates = normalize_pathoutput_inputs(by_param)
        if templates:
            out.setdefault(ref, {})[NODE_CONFIG_KEYS[ASPECT_PATHOUTPUT]] = templates
            names = normalize_pathoutput_names(by_param)
            if names:
                out[ref][PATH_OUTPUT_NAMES_KEY] = names
            formats = normalize_pathoutput_formats(by_param)
            if formats:
                out[ref][PATH_OUTPUT_FORMATS_KEY] = formats
    for st in _location_statements(db, wanted[0]):
        if isinstance(st.value, dict):
            entry = out.setdefault(st.subject_ref, {})
            for k in SCHEMA_LOCATION_KEYS:
                entry.pop(k, None)  # the whole aspect is replaced, never merged
            entry.update({k: v for k, v in st.value.items() if k in SCHEMA_LOCATION_KEYS})
    return out


def node_config_overlay_every_scope(db) -> dict[str, dict]:
    """The overlay for EVERY scope at once, keyed by the id a node shows
    under in that scope: root's (``main`` over legacy ``global``) under the
    bare id, another canvas's own rows under ``bare::scope``.

    For the readers that match by function NAME across the whole project
    (``execution_service.column_selections_for_nodes`` with a name, the
    export paths' diagnostics); a canvas or a run knows its scope and asks
    :func:`node_config_overlay` for it.
    """
    from scistack_gui.ids import ROOT_SCOPE, placement_id

    out = dict(node_config_overlay(db, ROOT_SCOPE))
    from scistack_gui.domain.tabs import canvas_of_settings

    for scope in sorted({canvas_of_settings(s) for s in scopes(db)}):
        if scope in (GLOBAL_SCOPE, ROOT_SCOPE):
            continue
        for bare, cfg in node_config_overlay(db, scope).items():
            if cfg != out.get(bare):
                out[placement_id(bare, scope)] = cfg
    return out


# ---------------------------------------------------------------------------
# `hidden`: nodes, one-combo-of-a-node, parameter values, edges
# ---------------------------------------------------------------------------
# Four tables became four SHAPES of one aspect, distinguished by subject kind
# and key. Scope is the pipeline for nodes, values and edges — what those
# tables already did — and GLOBAL for combos, which were global by design
# (a still-deferred follow-up the old table documented).

HIDDEN_NODE_KEY = "node"
HIDDEN_COMBO_KEY = "combo"
HIDDEN_EDGE_KEY = "edge"


def _hidden_statement(kind, ref, key, value, scope) -> Statement:
    return Statement(
        subject_kind=kind,
        subject_ref=ref,
        aspect=ASPECT_HIDDEN,
        value=value,
        key=key,
        scope=scope,
        stated_at=_now(),
    )


def hide_node(db, node_id: str, pipeline_id: str) -> None:
    put_statements(
        db,
        [_hidden_statement(_subject_kind_for_node(node_id), node_id, HIDDEN_NODE_KEY, True, pipeline_id)],
    )


def unhide_node(db, node_id: str, pipeline_id: str) -> int:
    return delete_statements(
        db, aspect=ASPECT_HIDDEN, subject_ref=node_id, scope=pipeline_id, key=HIDDEN_NODE_KEY
    )


def hidden_node_ids(db, pipeline_id: str | None) -> set[str]:
    """Hidden node ids in *pipeline_id* (``None`` = every scope), always
    unioned with the hidden combos, which are global."""
    nodes = load_statements(
        db,
        aspect=ASPECT_HIDDEN,
        key=HIDDEN_NODE_KEY,
        scopes=[pipeline_id] if pipeline_id else None,
    )
    out = {s.subject_ref for s in nodes}
    out.update(s.subject_ref for s in load_statements(db, aspect=ASPECT_HIDDEN, key=HIDDEN_COMBO_KEY))
    return out


def hides_by_scope(db) -> dict:
    """Every hide statement with the canvas it was stated on, in one read:
    ``{"nodes": [(scope, ref)], "edges": [(scope, hide row)], "combos": [ref]}``.

    Raw facts only. What they mean across canvases is
    ``domain.visibility.Visibility``'s to say (docs/claude/visibility-model.md).
    """
    out: dict = {"nodes": [], "edges": [], "combos": []}
    for s in load_statements(db, aspect=ASPECT_HIDDEN):
        if s.key == HIDDEN_NODE_KEY:
            out["nodes"].append((s.scope, s.subject_ref))
        elif s.key == HIDDEN_COMBO_KEY:
            out["combos"].append(s.subject_ref)
        elif s.key == HIDDEN_EDGE_KEY:
            v = s.value or {}
            out["edges"].append(
                (
                    s.scope,
                    {
                        "edge_id": s.subject_ref,
                        "source": v.get("source", ""),
                        "target": v.get("target", ""),
                        "source_handle": v.get("source_handle"),
                        "target_handle": v.get("target_handle"),
                    },
                )
            )
    return out


def hide_combo(db, node_id: str, function_name: str, variant_key: dict) -> None:
    put_statements(
        db,
        [
            _hidden_statement(
                SUBJECT_CALL_SITE,
                node_id,
                HIDDEN_COMBO_KEY,
                {"function_name": function_name, "variant_key": variant_key},
                GLOBAL_SCOPE,
            )
        ],
    )


def unhide_combo(db, node_id: str) -> int:
    return delete_statements(db, aspect=ASPECT_HIDDEN, subject_ref=node_id, key=HIDDEN_COMBO_KEY)


def hidden_combos(db, function_name: str) -> list[dict]:
    return [
        {"node_id": s.subject_ref, "variant_key": (s.value or {}).get("variant_key") or {}}
        for s in load_statements(db, aspect=ASPECT_HIDDEN, key=HIDDEN_COMBO_KEY)
        if (s.value or {}).get("function_name") == function_name
    ]


def parameter_choices(db) -> dict:
    """``{Parameter: {tab: Choice}}``: every tab's chosen values. Raw facts;
    what they mean is ``domain.parameter_values.ParameterValues``'s to say."""
    from scistack_gui.domain.parameter_values import Choice

    out: dict[str, dict] = {}
    for s in load_statements(db, aspect=ASPECT_PARAMETER_VALUES):
        v = s.value or {}
        out.setdefault(s.subject_ref, {})[s.scope] = Choice(
            tuple(v.get("values") or ()), bool(v.get("kept"))
        )
    return out


def set_parameter_choices(db, choices: "dict[tuple[str, str], object]") -> None:
    """State ``{(Parameter, tab): Choice}``; ``None`` withdraws one."""
    put_statements(db, [
        Statement(
            subject_kind=SUBJECT_PARAMETER,
            subject_ref=name,
            aspect=ASPECT_PARAMETER_VALUES,
            value={"values": list(c.values), "kept": c.kept},
            scope=tab,
            stated_at=_now(),
        )
        for (name, tab), c in choices.items() if c is not None
    ])
    for (name, tab), c in choices.items():
        if c is None:
            clear_aspect(db, name, ASPECT_PARAMETER_VALUES, tab)


def hide_edge(db, edge_id: str, source, target, source_handle, target_handle, pipeline_id: str) -> None:
    put_statements(
        db,
        [
            _hidden_statement(
                SUBJECT_EDGE,
                edge_id,
                HIDDEN_EDGE_KEY,
                {
                    "source": source or "",
                    "target": target or "",
                    "source_handle": source_handle,
                    "target_handle": target_handle,
                },
                pipeline_id,
            )
        ],
    )


def unhide_edge(db, edge_id: str, pipeline_id: str) -> int:
    return delete_statements(
        db, aspect=ASPECT_HIDDEN, subject_ref=edge_id, scope=pipeline_id, key=HIDDEN_EDGE_KEY
    )


def hidden_edges(db, pipeline_id: str | None) -> list[dict]:
    rows = load_statements(
        db,
        aspect=ASPECT_HIDDEN,
        key=HIDDEN_EDGE_KEY,
        scopes=[pipeline_id] if pipeline_id else None,
    )
    return [
        {
            "edge_id": s.subject_ref,
            "source": (s.value or {}).get("source", ""),
            "target": (s.value or {}).get("target", ""),
            "source_handle": (s.value or {}).get("source_handle"),
            "target_handle": (s.value or {}).get("target_handle"),
        }
        for s in rows
    ]


# ---------------------------------------------------------------------------
# `wiring`: manual edges
# ---------------------------------------------------------------------------
# A manual edge is a statement that one handle feeds one parameter. Global
# scope, as `_pipeline_edges` was (edges never carried a pipeline_id — the
# nodes they join do).


def write_manual_edge(db, edge: dict) -> None:
    put_statements(
        db,
        [
            Statement(
                subject_kind=SUBJECT_EDGE,
                subject_ref=edge["id"],
                aspect=ASPECT_WIRING,
                value={
                    "source": edge.get("source", ""),
                    "target": edge.get("target", ""),
                    "sourceHandle": edge.get("sourceHandle") or edge.get("source_handle"),
                    "targetHandle": edge.get("targetHandle") or edge.get("target_handle"),
                },
                scope=GLOBAL_SCOPE,
                stated_at=_now(),
            )
        ],
    )


def delete_manual_edge(db, edge_id: str) -> int:
    return delete_statements(db, aspect=ASPECT_WIRING, subject_kind=SUBJECT_EDGE, subject_ref=edge_id)


def manual_edges(db) -> list[dict]:
    """Manual edges, in the order they were DRAWN (``stated_at``, ISO text).

    The order is meaning for a function's output edges: a function node that
    has never run has no recorded ``outputs=`` order, so its output order is
    the order its output edges were drawn (``domain.output_order``). The
    table read itself has no order (no ORDER BY), hence the sort here.
    Re-drawing an edge re-states it, which moves it last."""
    out = []
    statements = load_statements(db, aspect=ASPECT_WIRING, subject_kind=SUBJECT_EDGE)
    for s in sorted(statements, key=lambda st: str(st.stated_at or "")):
        v = s.value or {}
        entry: dict = {"id": s.subject_ref, "source": v.get("source", ""), "target": v.get("target", "")}
        if v.get("sourceHandle") is not None:
            entry["sourceHandle"] = v["sourceHandle"]
        if v.get("targetHandle") is not None:
            entry["targetHandle"] = v["targetHandle"]
        out.append(entry)
    return out


def rename_edge_endpoints(db, old_id: str, new_id: str) -> int:
    """Re-point manual edges that name *old_id* as an endpoint (graduation)."""
    from dataclasses import replace

    n = 0
    for s in load_statements(db, aspect=ASPECT_WIRING, subject_kind=SUBJECT_EDGE):
        v = dict(s.value or {})
        changed = False
        for side in ("source", "target"):
            if v.get(side) == old_id:
                v[side] = new_id
                changed = True
        if changed:
            put_statements(db, [replace(s, value=v)])
            n += 1
    return n



def _rebase(node_id: str, old_bare: str, new_bare: str) -> "str | None":
    """*node_id* with its bare part swapped, keeping any ``::scope``
    placement suffix — or ``None`` when it is not a placement of
    *old_bare*."""
    from scistack_gui.ids import PLACEMENT_SEP, strip_placement

    if not node_id or strip_placement(node_id) != old_bare:
        return None
    _bare, sep, scope = node_id.rpartition(PLACEMENT_SEP)
    return f"{new_bare}{sep}{scope}" if sep else new_bare


def rebase_edge_endpoints(db, old_bare: str, new_bare: str) -> int:
    """Re-point manual edges at EVERY placement of *old_bare* (bare and
    ``::scope``-qualified alike) onto the same placement of *new_bare* — a
    canonical id changing (a rename), where :func:`rename_edge_endpoints`
    moves one exact id (graduation)."""
    from dataclasses import replace

    n = 0
    for s in load_statements(db, aspect=ASPECT_WIRING, subject_kind=SUBJECT_EDGE):
        v = dict(s.value or {})
        changed = False
        for side in ("source", "target"):
            rebased = _rebase(v.get(side, ""), old_bare, new_bare)
            if rebased is not None:
                v[side] = rebased
                changed = True
        if changed:
            put_statements(db, [replace(s, value=v)])
            n += 1
    return n


def rebase_hidden_edges(db, old_bare: str, new_bare: str, edge_id_for) -> int:
    """Carry hidden DB-derived edges touching *old_bare* over to *new_bare*.

    A DB-derived edge id embeds its endpoints' names
    (``graph_builder.connection_id``: endpoints plus port), so the id changes with them:
    *edge_id_for(source, target, target_handle)* is the one function that
    mints it (``graph_builder.connection_id``). The old statement is
    deleted and a new one written — keeping the old id would hide nothing,
    since the renamed node's edges will never carry it again. When no id
    can be derived the edge keeps its id and only its endpoints move.
    """
    n = 0
    for s in load_statements(db, aspect=ASPECT_HIDDEN, key=HIDDEN_EDGE_KEY):
        v = dict(s.value or {})
        changed = False
        for side in ("source", "target"):
            rebased = _rebase(v.get(side, ""), old_bare, new_bare)
            if rebased is not None:
                v[side] = rebased
                changed = True
        if not changed:
            continue
        new_edge_id = edge_id_for(v["source"], v["target"], v.get("target_handle")) or s.subject_ref
        delete_statements(
            db, aspect=ASPECT_HIDDEN, subject_ref=s.subject_ref, scope=s.scope, key=HIDDEN_EDGE_KEY
        )
        put_statements(db, [_hidden_statement(SUBJECT_EDGE, new_edge_id, HIDDEN_EDGE_KEY, v, s.scope)])
        logger.info(
            "[intent_store] hidden edge %s -> %s (scope %s)", s.subject_ref, new_edge_id, s.scope
        )
        n += 1
    return n


def delete_edges_touching(db, node_id: str) -> int:
    """Delete manual edges with *node_id* as either endpoint — the REAL
    delete a hard-rollback of a never-valid pipeline needs (never the
    user-facing path, which hides)."""
    n = 0
    for s in load_statements(db, aspect=ASPECT_WIRING, subject_kind=SUBJECT_EDGE):
        v = s.value or {}
        if v.get("source") == node_id or v.get("target") == node_id:
            n += delete_manual_edge(db, s.subject_ref)
    return n
