"""DatabaseManager: the dataset's schema keys — their types, order, aliases and colours, metadata canonicalisation, and the distinct values stored.

Moved verbatim out of database.py (grug follow-up): DatabaseManager inherits
this mixin, so every method is still `db.<name>`. Each method's `self` is
annotated as DatabaseManager, so the IDE knows its attributes.
"""

from typing import TYPE_CHECKING

import pandas as pd
import scifor
from importlib import metadata
from scicanonicalhash import datetime_key_text
from sciduckdb import commit_log
from scidb.model.log import Log
from scidb.store import schema_types
from scidb.store.db_helpers import _declared_rank_column
from scidb.store.db_helpers import _sorted_levels
from scidb.store.schema_values import canonical_numeric_value
from scidb.store.schema_values import from_datetime_key_text
from scidb.store.schema_values import from_schema_str

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager


# Hoisted from function bodies (grug follow-up): no cycle, and already
# loaded by `import scidb`, so this changes neither import order risk nor cost.
from scifor.project import aliases as _aliases
from scifor.project import colors as _colors
from scifor.project import schema_order as _schema_order
from scifor.project.schema_order import order_levels
class SchemaKeysMixin:
    """DatabaseManager: the dataset's schema keys — their types, order, aliases and colours, metadata canonicalisation, and the distinct values stored."""

    @property
    def dataset_schema_key_types(self: "DatabaseManager") -> dict[str, str]:
        """Declared schema-key types, as stored in THIS database.

        Read-only view of ``scidb.store.schema_types``, the one owner. Read from the
        database at open and on :meth:`reopen` (another process — the GUI, a
        MATLAB run — may have changed it in between), and replaced by every
        write. Cached because ``canonicalize_metadata`` asks once per saved
        item. Change it with :meth:`set_schema_key_type`.
        """
        return self._schema_key_types

    def _refresh_schema_key_types(self: "DatabaseManager") -> None:
        """Re-read the declaration from the database (``schema_types``)."""
        previous = getattr(self, "_schema_key_types", {})
        current = schema_types.read_types(self._duck)
        self._schema_key_types = current
        if current != previous:
            self._forget_schema_key_kinds()

    def set_schema_key_type(
        self: "DatabaseManager",
        key: str,
        key_type: "str | None",
        *,
        confirm_respelling: bool = False,
        source: str = "api",
    ) -> dict:
        """Declare schema key *key* ``"numeric"`` or ``"string"``, or clear it
        (``None``). See :func:`scidb.store.schema_types.set_type`; returns the impact."""
        return schema_types.set_type(
            self, key, key_type, confirm_respelling=confirm_respelling, source=source
        )

    def declare_schema_key_types(
        self: "DatabaseManager", key_types: dict, *, dry_run: bool = False, source: str = "for_each"
    ) -> None:
        """Record ``schema_key_types=`` from a call (``for_each``, the MATLAB
        bridge) the way ``configure_database`` does: store what is missing,
        ignore what matches, raise ``SchemaKeyTypeConflictError`` on a
        difference. *dry_run* checks without writing."""
        schema_types.declare(
            self,
            schema_types.validate(key_types, self.dataset_schema_keys),
            source=source,
            dry_run=dry_run,
        )

    def schema_key_type_impact(self: "DatabaseManager", key: str, key_type: "str | None") -> dict:
        """What :meth:`set_schema_key_type` would do to the stored values,
        without writing (:func:`scidb.store.schema_types.impact`)."""
        return schema_types.impact(self, key, key_type)

    def canonicalize_metadata(self: "DatabaseManager", metadata: dict) -> dict:
        """Apply declared schema-key types to addressing metadata.

        Keys declared ``"numeric"`` collapse every spelling of the same
        number to one canonical identity (``"001"`` → 1 → stored ``"1"``);
        list values (load()'s OR semantics) canonicalize element-wise.
        ``"string"`` and undeclared keys pass through verbatim.  Returns a
        new dict; the input is not mutated.
        """
        if not self.dataset_schema_key_types:
            return metadata
        out = dict(metadata)
        for key, key_type in self.dataset_schema_key_types.items():
            if key_type != "numeric" or key not in out or out[key] is None:
                continue
            value = out[key]
            if isinstance(value, (list, tuple)):
                out[key] = [canonical_numeric_value(key, v) for v in value]
            else:
                out[key] = canonical_numeric_value(key, value)
        return out

    def _split_metadata(self: "DatabaseManager", flat_metadata: dict) -> dict:
        """
        Split flat metadata into nested schema/version structure.

        Keys in schema_keys go to "schema", all other keys go to "version".
        """
        from scidb.store.unrecorded import is_unrecorded

        schema = {}
        version = {}
        for key, value in flat_metadata.items():
            if key in self.dataset_schema_keys:
                if is_unrecorded(value):
                    # "Not recorded" (scidb.store.unrecorded): the record does
                    # not name this key. Stored NULL, never the text "None"
                    # that schema_str(None) would give.
                    continue
                # A date or datetime enters the record id as its one spelling,
                # so a value and its loaded copy are one record.
                text = datetime_key_text(value)
                schema[key] = value if text is None else text
            else:
                version[key] = value
        return {"schema": schema, "version": version}

    def _refuse_listed_keys(self: "DatabaseManager", schema: dict, type_name: str) -> None:
        """A record is at ONE value of each key it names. A list is a query's
        spelling (``load(trial=[1, 2])``); saved, it became the text ``'[]'``
        and stopped every later step that read trials (2026-12-26)."""
        from scidb.model.exceptions import SchemaKeyTypeError

        for key, value in schema.items():
            if isinstance(value, (list, tuple, set)) or getattr(value, "ndim", 0):
                raise SchemaKeyTypeError(
                    f"{type_name} was not saved: schema key '{key}' got {value!r}, and a record "
                    f"needs one value. Leave '{key}' out (or pass None) when it is not recorded."
                )

    @property
    def dataset_schema_key_order(self: "DatabaseManager") -> dict[str, list[str]]:
        """``{schema key: [levels]}`` from the project's ``[schema_keys]``, LIVE.

        Read through :func:`scifor.project.schema_order.project_level_order` on every
        access rather than once at open: this used to be a snapshot, so an
        edit to scistack.toml changed no table and no figure until the GUI (or
        the session) was restarted. The reader caches the config's location
        for a couple of seconds and its content on the file's mtime, so an
        access is a ``stat``.

        Each time the declaration CHANGES it is validated against this
        dataset's keys, so a typo is reported when it is written, not just
        when the database opens.
        """

        order = _schema_order.project_level_order()
        if order is not self._validated_key_order:
            self._validated_key_order = order
            if order:
                _schema_order.validate(order, self.dataset_schema_keys)
        return order

    @property
    def dataset_aliases(self: "DatabaseManager") -> "dict[str, dict]":
        """``{thing: {"name": …, "levels": {…}}}`` from the project's
        ``[aliases]``, LIVE — the display names every plot starts from.

        Same discipline as :attr:`dataset_schema_key_order`: read through
        :func:`scifor.project.aliases.project_aliases` on every access (a ``stat``, the
        parse is cached on mtime), and validated against this dataset's schema
        keys and variables each time the content CHANGES, so a typo is
        reported when it is written. Display only: nothing in scidb reads it.
        """

        table = _aliases.project_aliases()
        if table is not getattr(self, "_validated_aliases", None):
            if not table:
                self._validated_aliases = table
            else:
                variables = self._variable_names_for_validation("aliases")
                # Unavailable (the GUI released the connection before Plot
                # Studio read this): leave it unvalidated so the next access
                # validates it, instead of marking it done with no variables.
                if variables is not None:
                    self._validated_aliases = table
                    _aliases.validate(
                        table, schema_keys=self.dataset_schema_keys, variables=variables
                    )
        return table

    @property
    def dataset_colors(self: "DatabaseManager") -> "dict[str, object]":
        """``{"default": "#…", thing: {level: "#…"}}`` from the project's
        ``[colors]``, LIVE — the mark colours every plot starts from.

        The discipline of :attr:`dataset_aliases`: read through
        :func:`scifor.project.colors.project_colors` on every access, validated when
        the content CHANGES. Display only: nothing in scidb reads it.
        """

        table = _colors.project_colors()
        if table is not getattr(self, "_validated_colors", None):
            if not _colors.things_of(table):
                self._validated_colors = table
            else:
                variables = self._variable_names_for_validation("colors")
                if variables is None:
                    return table  # validate on a later access (see dataset_aliases)
                self._validated_colors = table
                _colors.validate(
                    table, schema_keys=self.dataset_schema_keys, variables=variables
                )
        return table

    def _sort_by_schema_keys(self: "DatabaseManager", df: pd.DataFrame) -> pd.DataFrame:
        """Order loaded records: the order their locations were first saved in,
        except that a key with an order of its own (declared, numbers, dates,
        ``PLT003``-style IDs) sorts by it.

        Keys apply in schema order. A text key keeps its rows together and
        places each value by its first save WITHIN the keys before it, so one
        group's order never leaks into another's. Ties go newest first.
        ``_find_record``, the one caller, has made the revision check."""
        if len(df) < 2:
            return df
        keys = [k for k in self.dataset_schema_keys if k in df.columns]
        declared = self.dataset_schema_key_order or {}
        ranks = pd.DataFrame(index=df.index)
        saved = None
        for key in keys:
            levels = [str(v) for v in self._ordered_schema_levels(key)]
            ranks[key] = _declared_rank_column(df[key], levels)
            if key in declared or self._schema_key_sorts(key):
                continue
            if saved is None:
                position = {row[0]: i for i, row in enumerate(self._locations_by_first_save())}
                saved = df["schema_id"].map(position).fillna(len(position))
            ranks[key] = saved.groupby([ranks[k] for k in ranks.columns]).transform("min")
        by, ascending = list(ranks.columns), [True] * len(ranks.columns)
        if "timestamp" in df.columns:
            ranks["__timestamp"] = df["timestamp"]
            by, ascending = [*by, "__timestamp"], [*ascending, False]
        if not by:
            return df
        ranks.index = range(len(df))
        return df.iloc[ranks.sort_values(by, ascending=ascending).index]

    def schema_key_is_numeric(self: "DatabaseManager", key: str) -> bool:
        """Whether loaded values of ``key`` are restored to numbers.

        The rule, in order:

        1. a declared type (``schema_key_types``) wins — ``"numeric"`` or
           ``"string"``;
        2. otherwise the key is numeric only if EVERY value stored for it
           round-trips through :func:`from_schema_str` unchanged in spelling.
           One zero-padded ``"01"`` among the values makes the whole key a
           string key, so ``"10"`` beside it stays ``"10"`` rather than
           becoming 10 and giving the column two types.

        Cached per key; the cache is dropped whenever records are saved, since
        a new value can change the answer (a first ``"01"`` after ``1, 2``),
        and whenever the commit revision moved (see :meth:`_check_schema_key_kinds`).
        """
        cache = self.__dict__.setdefault("_schema_key_numeric_cache", {})
        if key in cache:
            return cache[key]
        self._stamp_schema_key_kinds()
        declared = (self.dataset_schema_key_types or {}).get(key)
        if declared in ("numeric", "string"):
            numeric = declared == "numeric"
            reason = f"declared {declared}"
        else:
            values = [v for v in self._duck.distinct_schema_values(key) if v is not None]
            kept = [v for v in values if isinstance(from_schema_str(v), str)]
            numeric = bool(values) and not kept
            reason = (
                "no values stored yet"
                if not values
                else "every stored value is a plain number"
                if numeric
                else f"{len(kept)} of {len(values)} stored value(s) keep their spelling "
                f"(e.g. {kept[0]!r})"
            )
        Log.debug(
            "schema key %r loads as %s: %s",
            key,
            "numbers" if numeric else "strings",
            reason,
        )
        cache[key] = numeric
        self._note_kind_filled()
        return numeric

    def schema_key_is_datetime(self: "DatabaseManager", key: str) -> bool:
        """Whether loaded values of ``key`` are restored to dates and datetimes:
        no declared type, and EVERY stored value is the exact spelling of one
        (``scicanonicalhash.datetime_key_text``). Days and timestamps may mix
        in one key. Cached like :meth:`schema_key_is_numeric`."""
        cache = self.__dict__.setdefault("_schema_key_datetime_cache", {})
        if key in cache:
            return cache[key]
        self._stamp_schema_key_kinds()
        values = [v for v in self._duck.distinct_schema_values(key) if v is not None]
        answer = (
            (self.dataset_schema_key_types or {}).get(key) not in ("numeric", "string")
            and bool(values)
            and all(not isinstance(from_datetime_key_text(v), str) for v in values)
        )
        if answer:
            Log.debug(f"schema key {key!r} loads as dates: every stored value is one")
        cache[key] = answer
        self._note_kind_filled()
        return answer

    def schema_key_loads_as(self: "DatabaseManager", key: str) -> str:
        """``"numbers"``, ``"dates"`` or ``"strings"``: what a loaded value of
        ``key`` is."""
        self._check_schema_key_kinds()
        if self.schema_key_is_numeric(key):
            return "numbers"
        return "dates" if self.schema_key_is_datetime(key) else "strings"

    def restore_schema_value(self: "DatabaseManager", key: str, value):
        """A loaded schema value with the type its KEY has — see
        :meth:`schema_key_loads_as`. The one restore every load path uses."""
        if value is None or not isinstance(value, str):
            return value
        if self.schema_key_is_numeric(key):
            return from_schema_str(value)
        return from_datetime_key_text(value) if self.schema_key_is_datetime(key) else value

    # -- the kind caches and the commit revision (plan D14) ------------------
    #
    # ``_schema_key_numeric_cache`` / ``_schema_key_datetime_cache`` answer
    # "how does key K load" without a query per restored value (an uncached
    # answer costs ~10 ms per key, ~4 ms per value). They are tied to the
    # commit revision (``sciduckdb.commit_log.current_revision``) they were
    # filled at, kept in ``_schema_key_kinds_stamp = (revision, unconfirmed)``:
    #
    # * another process's commit moves the revision: the next check drops them;
    # * a rolled-back write never moves it, so nothing uncommitted outlives
    #   its transaction: an entry filled INSIDE an open transaction is
    #   ``unconfirmed`` (it may show our own uncommitted rows) and is dropped
    #   by the first check made outside a transaction, unless a commit moved
    #   the revision (the same drop, one branch earlier);
    # * this connection's own saves call ``_forget_schema_key_kinds``.
    #
    # Reading the revision is itself a query (~0.5 ms median, measured in WP
    # B4; a cached answer is ~10^3 times cheaper), so it is read once per load call
    # (``_check_schema_key_kinds`` at the entry of each load), not per value.

    def _check_schema_key_kinds(self: "DatabaseManager") -> None:
        """Drop the kind caches if they may no longer be true: call once at the
        start of a load or inspection, never per value. One revision read."""
        stamp = self.__dict__.get("_schema_key_kinds_stamp")
        if stamp is None:
            return  # nothing cached since the last forget
        revision = commit_log.current_revision(self._duck)
        held, unconfirmed = stamp
        if revision != held:
            Log.debug(
                f"[schema_key_kinds] commit revision {held} -> {revision}: "
                f"dropping the cached kinds ({self._cached_kind_keys()})"
            )
        elif unconfirmed and not self._duck.in_transaction:
            Log.debug(
                f"[schema_key_kinds] revision still {held} after kinds were read "
                f"inside a transaction (rolled back or read-only): dropping the "
                f"cached kinds ({self._cached_kind_keys()})"
            )
        else:
            return
        self._forget_schema_key_kinds()

    def _stamp_schema_key_kinds(self: "DatabaseManager") -> None:
        """A kind is about to be read from the database: remember which commit
        revision the caches belong to (only when they are empty of one)."""
        if self.__dict__.get("_schema_key_kinds_stamp") is None:
            self.__dict__["_schema_key_kinds_stamp"] = (
                commit_log.current_revision(self._duck), False,
            )

    def _note_kind_filled(self: "DatabaseManager") -> None:
        """A kind was just read: inside an open transaction it is unconfirmed."""
        if self._duck.in_transaction:
            held, _ = self.__dict__["_schema_key_kinds_stamp"]
            self.__dict__["_schema_key_kinds_stamp"] = (held, True)

    def _cached_kind_keys(self: "DatabaseManager") -> list:
        return sorted(
            set(self.__dict__.get("_schema_key_numeric_cache", {}))
            | set(self.__dict__.get("_schema_key_datetime_cache", {}))
            | set(self.__dict__.get("_schema_key_levels_cache", {}))
        )

    def _forget_schema_key_kinds(self: "DatabaseManager") -> None:
        """Drop the per-key type caches — called after any save, and by
        :meth:`_check_schema_key_kinds` when the revision moved."""
        self.__dict__.pop("_schema_key_numeric_cache", None)
        self.__dict__.pop("_schema_key_datetime_cache", None)
        self.__dict__.pop("_schema_key_levels_cache", None)
        self.__dict__.pop("_locations_by_first_save_cache", None)
        self.__dict__.pop("_schema_key_kinds_stamp", None)

    def distinct_schema_values(self: "DatabaseManager", key: str) -> list:
        """Return all distinct values stored for a schema key.

        Args:
            key: A schema key name (e.g. "subject", "session")

        Returns:
            Distinct non-null values for that key, in THE level order (every
            reader takes it from here): the levels declared in the project's
            ``[schema_keys]`` first, in that order, then the rest by
            :meth:`_default_schema_levels`.

        The declared order applies here, and not only to loaded frames,
        because this is where ``for_each(subject=[], session=[])`` gets its
        levels — so it decides the iteration order, and therefore the row
        order of every table ``for_each`` hands back, and the GUI's level lists.

        **Which locations count** (plan D16): after a clear, only those where
        something was saved since (``deleted_records.live_locations_sql``, the
        one rule; this and :meth:`distinct_schema_combinations` are its
        consumers). The ``_schema`` rows of older locations stay, for lineage.
        Never cleared: every stored location. Key-type checks read the raw
        values from ``self._duck`` instead, since a type applies to every
        stored row.
        """

        self._check_schema_key_kinds()
        return self._ordered_schema_levels(key)

    def _ordered_schema_levels(self: "DatabaseManager", key: str) -> list:
        """:meth:`distinct_schema_values` for a caller that already made the
        revision check (``_check_schema_key_kinds``: one query)."""
        return order_levels(
            key,
            self._default_schema_levels(key),
            declared=self.dataset_schema_key_order or {},
            fallback=lambda values: values,
        )

    def schema_level_orders(self: "DatabaseManager") -> dict[str, list[str]]:
        """``{schema key: its levels in order}`` for every key:
        :meth:`distinct_schema_values`, as text."""
        self._check_schema_key_kinds()
        return {
            k: [str(v) for v in self._ordered_schema_levels(k)] for k in self.dataset_schema_keys
        }

    def _default_schema_levels(self: "DatabaseManager", key: str) -> list:
        """The one order of *key*'s values when nothing is declared, for a list
        or an axis: numbers, dates and ``PLT003``-style IDs sort
        (``_sorted_levels``); any other text goes by first save. Cached with
        the key kinds (same revision check)."""
        return self._schema_key_levels(key)[0]

    def _schema_key_sorts(self: "DatabaseManager", key: str) -> bool:
        """Whether *key*'s values have an order of their own."""
        return self._schema_key_levels(key)[1]

    def _schema_key_levels(self: "DatabaseManager", key: str) -> "tuple[list, bool]":
        cache = self.__dict__.setdefault("_schema_key_levels_cache", {})
        if key in cache:
            return cache[key]
        self._stamp_schema_key_kinds()
        values = self._duck.distinct_schema_values(key, row_filter=self._live_locations_sql(key))
        found = _sorted_levels(values)
        if found is not None:
            levels, why = found
        else:
            column = 1 + list(self._duck.dataset_schema).index(key)
            levels = list(dict.fromkeys(
                row[column] for row in self._locations_by_first_save() if row[column] is not None
            ))
            why = "text: order first saved"
        Log.debug(f"[level_order] {key!r}: {len(levels)} level(s) by {why}: {levels[:8]}")
        cache[key] = (levels, found is not None)
        self._note_kind_filled()
        return cache[key]

    def _locations_by_first_save(self: "DatabaseManager") -> list[tuple]:
        """``SciDuck.locations_by_first_save`` of the live locations, cached
        with the key kinds."""
        if "_locations_by_first_save_cache" not in self.__dict__:
            self._stamp_schema_key_kinds()
            self.__dict__["_locations_by_first_save_cache"] = self._duck.locations_by_first_save(
                self._live_locations_sql("first saves")
            )
            self._note_kind_filled()
        return self.__dict__["_locations_by_first_save_cache"]

    def _live_locations_sql(self: "DatabaseManager", what) -> "str | None":
        """The D16 location rule (``deleted_records.live_locations_sql``),
        logged when it narrows anything."""
        from scidb.store.deleted_records import live_locations_sql

        rule = live_locations_sql(self._duck)
        if rule is not None:
            Log.debug(
                f"[locations] {what}: database was cleared or locations were "
                "removed, so those count only where data is saved (D16; "
                "_location_removal)"
            )
        return rule

    def distinct_schema_combinations(self: "DatabaseManager", keys: list[str]) -> list[tuple]:
        """Return all distinct combinations for multiple schema keys.

        Args:
            keys: List of schema key names (e.g. ["subject", "session"])

        Returns:
            List of tuples of distinct non-null value combinations (strings).
            After a clear, only locations saved to since (plan D16, as for
            :meth:`distinct_schema_values`).
        """
        return self._duck.distinct_schema_combinations(
            keys, row_filter=self._live_locations_sql(keys)
        )
