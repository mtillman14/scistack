"""Mutator — the write-side facade of scidb.inspect.

**The bright line** (plan decision 5): tools built on this facade may flip
*declarative flags that the pipeline/analysis layer consults* — schema
exclusions today; future capabilities like record/variable annotations,
documented hypotheses & findings, canonical-variant marks. They must never
mutate records, invocations, or lineage, and never delete anything. Reads
stay on ``Inspector`` (strictly read-only); the two facades are separate so
the read-only guarantee is structural, not conventional.

**The two exceptions**: ``delete_variant`` (user decision 2026-09-30) really
deletes an erroneous variant and everything computed from it, through
``scidb.store.variant_delete``; ``clear_data`` (user request 2026-10-21) deletes
every record for debugging from a clean slate, through ``scidb.store.clear_data``.
Both are dry-run-first, all-or-nothing operations with a required reason and
a tombstone. Do not add a third one without asking.

**How to add a new write capability** (keep this checklist honest):

1. The primitive lives in its owning scidb module (``exclusions.py`` today;
   e.g. a future ``annotations.py``) — the Mutator never writes SQL itself.
2. Add a thin Mutator method that calls the primitive and returns a
   ``MutationResult``. Decorate it ``@_mutation`` — that gives every write
   the same INFO-level audit logging and timing (NOTE 2), for free.
3. Require a human explanation (``reason``/``note``) whenever the primitive
   supports one — the audit trail is the product, not an afterthought.
4. CLI: register the command with ``_write_handler`` (not ``_handler``) in
   ``cli.py`` — dispatch then routes it through ``Mutator.open`` (write
   session with lock-error mapping) instead of the read-only Inspector.
5. Tests: mutation round-trip observed through the Inspector, invalid
   transitions, and (if new plumbing) the lock-contention path.

Write sessions are per-invocation: ``Mutator.open`` opens read-write, the
command runs, ``close()`` releases the file. Lock contention with a running
GUI/MATLAB session surfaces as ``DatabaseLockedError`` with a one-line
explanation, never a stack trace.
"""

from __future__ import annotations

import contextlib
import functools
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from scidb.model.exceptions import DatabaseLockedError
from scidb.model.log import Log

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager


@dataclass
class MutationResult:
    """Uniform result shape for every write operation (current and future),
    so the CLI/JSON rendering never needs per-operation code."""

    operation: str  # e.g. "exclude_schema"
    target: dict  # what it applied to (schema keys, record_id, …)
    reason: str
    detail: str = ""  # optional human-readable outcome note
    extra: dict = field(default_factory=dict)  # operation-specific payload


@contextlib.contextmanager
def lock_errors_mapped(db_path):
    """Convert DuckDB file-lock failures into DatabaseLockedError."""
    try:
        yield
    except DatabaseLockedError:
        raise
    except Exception as e:
        if "lock" in str(e).lower():
            raise DatabaseLockedError(
                f"{db_path} is locked by another session (a running GUI or "
                f"MATLAB session, or another process). Close it and retry."
            ) from e
        raise


def _mutation(method):
    """Audit every write: operation, target, reason, timing (NOTE 2)."""

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        t0 = time.perf_counter()
        result: MutationResult = method(self, *args, **kwargs)
        ms = (time.perf_counter() - t0) * 1000.0
        Log.info(
            f"mutate.{result.operation}: target={result.target} "
            f"reason={result.reason!r} ({ms:.1f} ms)"
        )
        return result

    return wrapper


class Mutator:
    """Write-side facade over a DatabaseManager (see module docstring)."""

    def __init__(self, db: DatabaseManager, _owns_db: bool = False):
        self._db = db
        self._owns_db = _owns_db

    @classmethod
    def open(cls, db_path: str | Path) -> Mutator:
        """Open an existing database read-write for one mutation session.

        Discovers the schema keys from the database itself (like
        Inspector.open) and maps lock contention to DatabaseLockedError.
        """
        from scidb.store.schema_tree_store import tree_from_db

        from scidb.store.database import DatabaseManager

        with lock_errors_mapped(db_path):
            tree = tree_from_db(db_path)
            keys = list(tree.keys)
            db = DatabaseManager(db_path, tree)
        Log.info(f"Mutator.open: {db_path} (read-write, schema_keys={keys})")
        return cls(db, _owns_db=True)

    def close(self) -> None:
        if self._owns_db:
            self._db._duck.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # -- write operations (each wraps an owning-layer primitive) ------------

    @_mutation
    def exclude_schema(self, reason: str, variable=None, **schema_keys) -> MutationResult:
        """Mark a schema-key combination excluded from every analysis, or,
        with *variable*, for that variable only (GitHub #28).

        Values are passed verbatim (schema values are strings; zero-padded
        values like "01" survive). Omitted keys act as wildcards.
        """
        from scidb.store.exclusions import exclude_schema_dict

        exclude_schema_dict(dict(schema_keys), reason, db=self._db, variable=variable)
        return MutationResult(
            operation="exclude_schema",
            target={**schema_keys, **({"variable": variable} if variable else {})},
            reason=reason,
            detail=(
                f"excluded for {variable} (every step reading it skips it; history preserved)"
                if variable
                else "excluded from all analyses (for_each skips it; history preserved)"
            ),
        )

    @_mutation
    def set_schema_key_type(
        self, key: str, key_type: "str | None", confirm_respelling: bool = False
    ) -> MutationResult:
        """Declare schema key *key* ``numeric`` / ``string``, or clear it
        (``None``) — ``scidb.store.schema_types.set_type``, the owner. Refuses a
        change that re-spells stored values unless *confirm_respelling*.

        The primitive records a ``source`` (here ``"cli"``) but no free-text
        reason, so ``reason`` is that source.
        """
        impact = self._db.set_schema_key_type(
            key, key_type, confirm_respelling=confirm_respelling, source="cli"
        )
        changed = impact["from"] != key_type
        return MutationResult(
            operation="set_schema_key_type",
            target={"key": key, "key_type": key_type or "undeclared"},
            reason="cli",
            detail=(
                f"{impact['from'] or 'undeclared'} -> {key_type or 'undeclared'}; "
                f"{len(impact['respelled'])} of {impact['n_values']} stored value(s) "
                f"will be spelled differently by new saves (old rows keep theirs)"
                if changed
                else "already declared so; nothing written"
            ),
            extra={"impact": impact},
        )

    @_mutation
    def pin_variant(self, variable, selection: dict, reason: str) -> MutationResult:
        """Make one variant the DEFAULT of ``variable`` (``scidb.store.variant_pins``).

        A declarative flag the loaders consult. It hides nothing: a load that
        names a variant still reaches every other one.
        """
        from scidb.store.variant_pins import pin_variant

        pin = pin_variant(self._db, variable, selection, reason)
        return MutationResult(
            operation="pin_variant",
            target={"variable": pin.variable, "selection": pin.selection},
            reason=reason,
            detail=(
                "now the default for unnamed loads of this variable and of "
                "everything downstream; other variants stay loadable by name"
            ),
            extra={"pin_id": pin.pin_id},
        )

    @_mutation
    def release_pin(self, variable, reason: str) -> MutationResult:
        """Release ``variable``'s pin; unnamed loads go back to every current
        variant. The pin row is kept, with ``released_at`` set."""
        from scidb.store.variant_pins import release_pin

        name = getattr(variable, "__name__", variable)
        pin = release_pin(self._db, name, reason)
        return MutationResult(
            operation="release_pin",
            target={"variable": name},
            reason=reason,
            detail=(
                f"released pin {pin.pin_id}" if pin else "there was no active pin"
            ),
            extra={"pin_id": pin.pin_id if pin else None},
        )

    @_mutation
    def delete_variant(
        self, targets: list[dict], reason: str, expect_fingerprint: str | None = None
    ) -> MutationResult:
        """REALLY delete variant(s) and everything computed from them
        (``scidb.store.variant_delete``).

        This is the one write that crosses the facade's bright line ("never
        delete"), by explicit user decision, for erroneous runs. It is all or
        nothing, it requires a reason, and it leaves a tombstone. Pass the
        ``fingerprint`` of the plan the user confirmed, so a database that
        changed in between is refused rather than deleted from.
        """
        from scidb.store.variant_delete import delete_variant

        result = delete_variant(
            self._db, targets, reason, expect_fingerprint=expect_fingerprint
        )
        return MutationResult(
            operation="delete_variant",
            target={"targets": targets},
            reason=reason,
            detail=(
                f"deleted {result.plan.total_records} record(s) "
                f"{result.plan.by_variable}; tombstone {result.tombstone.tombstone_id}"
                + (f"; released pins {result.released_pins}" if result.released_pins else "")
            ),
            extra={
                "tombstone_id": result.tombstone.tombstone_id,
                "deleted_rows": result.deleted_rows,
                "released_pins": result.released_pins,
                "by_variable": result.plan.by_variable,
                "undoable": result.undoable,
            },
        )

    def delete_outdated(
        self, targets: list[dict], reason: str, fn_registry: dict | None = None
    ) -> MutationResult:
        """Delete the ticked "Clean up outdated…" variants, refusing the whole
        call if any of them is no longer outdated (the dialog listed what was
        outdated when it opened; see ``variant_cards.no_longer_outdated``).
        Otherwise one ``delete_variant`` call: one tombstone, one Ctrl Z."""
        from scidb.inspect.variant_cards import no_longer_outdated

        refused = no_longer_outdated(self._db, targets, fn_registry)
        if refused:
            Log.info(
                f"mutate.delete_outdated: refused {len(refused)} of {len(targets)} "
                f"target(s), no longer outdated: {refused}"
            )
            raise ValueError(
                "Nothing was deleted: since this list was made, "
                + ", ".join(refused)
                + (" is" if len(refused) == 1 else " are")
                + " no longer outdated. Close the dialog and open it again."
            )
        return self.delete_variant(targets, reason)

    @_mutation
    def restore_deleted(self, tombstone_id: str, reason: str = "undo") -> MutationResult:
        """Undo a ``delete_variant`` from its trash (``scidb.store.trash``).
        All or nothing; a conflict raises ``TrashConflict`` naming why."""
        from scidb.store.variant_delete import restore_deleted

        result = restore_deleted(self._db, tombstone_id)
        return MutationResult(
            operation="restore_deleted",
            target={"tombstone_id": tombstone_id},
            reason=reason,
            detail=(
                f"restored rows {result.restored_rows}"
                + (f"; repinned {result.repinned}" if result.repinned else "")
                + (f"; warnings {result.warnings}" if result.warnings else "")
            ),
            extra={
                "restored_rows": result.restored_rows,
                "repinned": result.repinned,
                "warnings": result.warnings,
            },
        )

    @_mutation
    def delete_again(self, tombstone_id: str, reason: str = "redo") -> MutationResult:
        """Redo a restored delete: the same rows, trashed again. Refused
        (``TrashConflict``) unless the plan is unchanged."""
        from scidb.store.variant_delete import delete_again

        result = delete_again(self._db, tombstone_id)
        return MutationResult(
            operation="delete_again",
            target={"tombstone_id": tombstone_id},
            reason=reason,
            detail=f"deleted {result.plan.total_records} record(s) {result.plan.by_variable} again",
            extra={"deleted_rows": result.deleted_rows, "released_pins": result.released_pins},
        )

    @_mutation
    def purge_trash(
        self,
        tombstone_ids: list[str] | None = None,
        older_than_days: float | None = None,
        reason: str = "purge trash",
    ) -> MutationResult:
        """Delete trashed rows for good; those deletes can no longer be undone."""
        from scidb.store.trash import purge_trash

        purged = purge_trash(self._db, tombstone_ids, older_than_days=older_than_days)
        return MutationResult(
            operation="purge_trash",
            target={"tombstone_ids": tombstone_ids, "older_than_days": older_than_days},
            reason=reason,
            detail=f"purged {len(purged)} delete(s)",
            extra={"purged": purged},
        )

    @_mutation
    def clear_data(
        self,
        reason: str,
        expect_fingerprint: str | None = None,
        backup: bool = False,
    ) -> MutationResult:
        """REALLY delete every record and its run history, keeping the
        pipeline, the run log and every declaration (``scidb.store.clear_data``).

        The second write that crosses the bright line (user request
        2026-10-21, for debugging from a clean slate). All or nothing,
        requires a reason, leaves a tombstone, and refuses a GUI project
        until its canvas is stored rather than derived from history.
        """
        from scidb.store.clear_data import clear_data

        result = clear_data(
            self._db, reason, expect_fingerprint=expect_fingerprint, backup=backup
        )
        return MutationResult(
            operation="clear_data",
            target={"all": True},
            reason=reason,
            detail=(
                f"deleted {result.plan.total_records} record(s) "
                f"{result.plan.by_variable}; kept {result.plan.runs_kept} run(s) "
                f"in the run log; tombstone {result.tombstone.tombstone_id}"
                + (f"; released pins {result.released_pins}" if result.released_pins else "")
                + (f"; backup {result.backup_path}" if result.backup_path else "")
            ),
            extra={
                "tombstone_id": result.tombstone.tombstone_id,
                "deleted_rows": result.deleted_rows,
                "released_pins": result.released_pins,
                "by_variable": result.plan.by_variable,
                "backup_path": str(result.backup_path) if result.backup_path else None,
            },
        )

    @_mutation
    def mark_expectation(
        self, variable, expected: bool, reason: str, **schema_keys
    ) -> MutationResult:
        """Mark *variable* Expected / Not expected at a combination
        (``scidb.provenance.expectation``). Changes no run: it only says what
        the variable should have. Omitted keys are wildcards."""
        from scidb.provenance.expectation import mark_expectation

        mark = mark_expectation(self._db, variable, expected, reason, **schema_keys)
        return MutationResult(
            operation="mark_expectation",
            target={"variable": mark.variable, **mark.keys},
            reason=reason,
            detail=f"marked {'expected' if expected else 'not expected'} "
            "(variables downstream inherit it; runs are unchanged)",
        )

    @_mutation
    def unmark_expectation(self, variable, reason: str, **schema_keys) -> MutationResult:
        """Take back the mark on exactly this keyset (history kept)."""
        from scidb.provenance.expectation import unmark_expectation

        unmark_expectation(self._db, variable, reason, **schema_keys)
        return MutationResult(
            operation="unmark_expectation",
            target={"variable": getattr(variable, "__name__", variable), **schema_keys},
            reason=reason or "unmarked",
            detail="unmarked (the mark's history rows are preserved)",
        )

    @_mutation
    def set_key_expectation(
        self, key: str, sharing: "str | None", values: "list | None" = None
    ) -> MutationResult:
        """State how schema key *key*'s values are expected
        (``scidb.provenance.expectation.set_key_setting``)."""
        from scidb.provenance.expectation import set_key_setting

        stored = set_key_setting(self._db, key, sharing, values, source="cli")
        return MutationResult(
            operation="set_key_expectation",
            target={"key": key},
            reason="cli",
            detail=(
                f"{key}: {stored['sharing'] or 'automatic'}"
                + (f", values {', '.join(stored['values'])}" if stored.get("values") else "")
            ),
            extra={"setting": stored},
        )

    @_mutation
    def include_schema(self, reason: str, variable=None, **schema_keys) -> MutationResult:
        """Re-include a previously excluded schema-key combination (for
        *variable* only, when given)."""
        from scidb.store.exclusions import include_schema_dict

        include_schema_dict(dict(schema_keys), reason, db=self._db, variable=variable)
        return MutationResult(
            operation="include_schema",
            target={**schema_keys, **({"variable": variable} if variable else {})},
            reason=reason,
            detail="re-included (the exclusion history rows are preserved)",
        )
