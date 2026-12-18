"""
Saved plots: named Plot Studio figures kept in the project database, ONE
namespace per project (a plot has no main variable; user, 2026-12-09).

A saved plot is **display intent**. It changes nothing a run computes, so it is
not an aspect of the GUI's intent store (docs/claude/intent-and-fact.md §1).
It lives here, in the layer that knows both the database and the spec, so a
script can reopen a figure the GUI saved::

    from scistackplotdb import ScidbSource, list_saved_plots, load_saved_plot
    source = ScidbSource(db)
    saved = load_saved_plot(db, list_saved_plots(db, variable="StepLength")[0].plot_id, source=source)
    render(source, saved.spec)

**One table, append-only.** ``_saved_plot`` holds one row per *version*.
Saving under a name that is already showing appends a version to that plot;
the newest is what the list shows and what opens. Nothing is ever deleted
(feedback_never_delete_mark_hidden): "remove" sets ``hidden`` on every
version of the plot, and the rows stay.

``plot_id`` is the plot's identity, stable across renames. A name is a label.
Keying by name would make rename an update of an identity column, and would
make "a new plot reusing a removed plot's name" silently inherit its history.

**The stored spec is always the current format.** :func:`save_plot` reads the
incoming spec strictly, so what lands in the table is exactly what this
version writes. Old formats are only ever *read*, by
:func:`scistackplot.restore_spec`. The stored copy is never rewritten on
open; only an explicit save writes. See ``.claude/plan-saved-plots.md``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from scistacklog import Log

from scidb.store.versioned_store import VersionedStore

LAYER = "scistackplotdb"

TABLE = "_saved_plot"

#: The envelope's layout version. Written on every save and logged on every
#: load; nothing branches on it (salvage, never migrate). 2: plots of layers.
ENVELOPE_FORMAT = 2

#: The store's scope for every saved plot: names are unique per PROJECT. The
#: table's scope column is still called ``variable`` (its schema predates
#: layers); plots saved per variable before 2026-12-09 sit under their
#: variable and are not listed (no migration: their specs are refused).
PROJECT_SCOPE = "(project)"


class SavedPlotError(ValueError):
    """A save, rename or load that cannot be done as asked."""


class SavedPlotExists(SavedPlotError):
    """``save_plot(overwrite=False)`` found ANOTHER visible plot with that name.

    ``existing`` is that plot, so the caller can ask the user and retry with
    ``overwrite=True``. The name comparison stays here, where names are
    normalised, instead of in each caller.
    """

    def __init__(self, existing: "SavedPlotInfo"):
        super().__init__(
            f"This project already has a saved plot named "
            f"{existing.name!r} (version {existing.version})."
        )
        self.existing = existing


@dataclass(frozen=True)
class SavedPlotInfo:
    """One version of a saved plot, without its contents: a list row."""

    plot_id: str
    name: str
    version: int
    saved_at: str
    hidden: bool = False
    #: Every variable a slot of the plot uses (``PlotSpec.plotted_variables``),
    #: for the rail's filter. Empty when the list was read without envelopes.
    variables: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {
            "plot_id": self.plot_id,
            "variables": list(self.variables),
            "name": self.name,
            "version": self.version,
            "saved_at": self.saved_at,
            "hidden": self.hidden,
        }


@dataclass(frozen=True)
class SavedPlot:
    """A saved plot, opened: the restored spec plus what did not survive."""

    info: SavedPlotInfo
    spec: Any  # scistackplot.PlotSpec
    #: The panel's own view settings (preview mode, aspect choice, figure
    #: index), stored verbatim. The frontend owns their meaning and reads them
    #: as leniently as the spec is read here.
    view: dict = field(default_factory=dict)
    #: The table's test settings saved WITH the figure (one record per tab,
    #: plan-stats-on-figure.md): a ``StatsSpec.to_dict()`` without its design
    #: copy, stored verbatim and read by ``scistackstats.restore_stats_spec``
    #: (this layer never imports statistics). None = saved without any.
    stats: dict | None = None
    #: ``scistackplot.RestoreNote`` s from restoring the spec and, when a table
    #: was given, from reconciling it with today's data.
    notes: list = field(default_factory=list)
    #: The envelope format this version was written in.
    stored_format: Any = None
    #: Code versions in today's data NEWER than the ones this plot was saved
    #: with: ``[{layer, slot, column, function, frozen, newer, newest,
    #: locations}]``
    #: (:func:`thaw_code`). Non-empty is the GUI's cue to ask "switch to
    #: latest?". Empty for a plot that follows latest or recorded no version.
    newer: list = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            **self.info.to_dict(),
            "spec": self.spec.to_dict(),
            "view": dict(self.view),
            "stats": dict(self.stats) if self.stats is not None else None,
            "notes": [note.to_dict() for note in self.notes],
            "stored_format": self.stored_format,
            "newer": [dict(entry) for entry in self.newer],
        }


# ---------------------------------------------------------------------------
# Table
# ---------------------------------------------------------------------------

#: The rules (names, versions, hiding, never deleting) live in `scidb.store.versioned_store`,
#: shared with presets so the two stores cannot drift apart.
STORE = VersionedStore(
    table=TABLE,
    id_column="plot_id",
    scope_column="variable",
    noun="saved plot",
    tag="saved_plot",
    error=SavedPlotError,
    owner="scistackplotdb",
)


def ensure_table(db) -> None:
    """Create ``_saved_plot`` if absent. Called by every write."""
    STORE.ensure_table(db)


def _table_exists(db) -> bool:
    """Reads never create the table: listing an untouched database must not
    write to it."""
    return STORE.table_exists(db)


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------


def save_plot(
    db,
    name: str,
    spec,
    view: dict | None = None,
    *,
    overwrite: bool = True,
    current_plot_id: str | None = None,
    source=None,
    stats: dict | None = None,
    plot_type_hash: str | None = None,
) -> SavedPlotInfo:
    """Save *spec* under *name* (unique in the project), returning the new
    version.

    *plot_type_hash* is the code hash of the plot type drawing *spec*
    (``scicanonicalhash.compute_function_hash``), recorded so that opening the
    plot after the type's code changed can say so (:func:`load_saved_plot`).
    A plot type's code is not frozen: only today's code can run.

    **Freezes the code it drew.** Given the data *source* (anything with
    ``variant_table(variable)``, e.g. ``ScidbSource``), every slot not
    following latest records the function hashes of the records it draws
    (:func:`freeze_code`), so the plot reopens on that version after the code
    changes. Without a source nothing is frozen and the plot reopens on
    current code; that is logged.

    A visible plot of that name gets a new version, so the previous one is
    kept as history. Otherwise a new plot is started, even when a removed
    (hidden) plot had that name, because a new plot does not inherit an old
    plot's history. :func:`unique_plot_name` offers a free name.

    With ``overwrite=False``, adding a version to an existing plot is allowed
    only when that plot is *current_plot_id* (the one the user has open).
    Saving onto any OTHER plot's name raises :class:`SavedPlotExists` so the
    caller can ask first.

    *stats* is the table's test settings, stored opaquely beside the figure
    (:attr:`SavedPlot.stats`); absent is fine.

    *spec* is a ``PlotSpec`` or its dict. A dict is read **strictly**: the
    panel always sends the current format, and a spec that does not parse is
    a bug to surface, not something to store.
    """
    from scistackplot import PlotSpec, __version__ as plot_version

    name = check_name(name)
    if isinstance(spec, dict):
        try:
            spec = PlotSpec.from_dict(spec)
        except Exception as exc:
            raise SavedPlotError(f"The plot's settings could not be read: {exc}") from exc
    if view is None:
        view = {}
    if not isinstance(view, dict):
        raise SavedPlotError(f"view must be a table of settings, got {type(view).__name__}")
    if stats is not None and not isinstance(stats, dict):
        raise SavedPlotError(f"stats must be a table of settings, got {type(stats).__name__}")

    frozen_code: dict = {}
    if source is not None:
        try:
            frozen_code = freeze_code(db, spec, source)
        except Exception as exc:
            Log.warn(
                "[saved_plot] %r: the data could not be loaded to freeze its code "
                "version (%s); saving unfrozen",
                name,
                exc,
                layer=LAYER,
            )
    else:
        Log.info(
            "[saved_plot] %r: no source given, so no code version is frozen "
            "(the plot reopens on current code)",
            name,
            layer=LAYER,
        )

    envelope = {
        "format": ENVELOPE_FORMAT,
        "spec": _strip_frozen(spec).to_dict(),
        "view": view,
        "stats": stats,
        "saved_with": {"scistackplot": plot_version},
        FROZEN_KEY: frozen_code,
    }
    custom = _custom_of(spec)
    if custom is not None:
        envelope[PLOT_TYPE_KEY] = {"function": custom.function, "hash": plot_type_hash}
        Log.info(
            "[saved_plot] %r: drawn by plot type %s (code %s)",
            name, custom.function, plot_type_hash or "not recorded",
            layer=LAYER,
        )
    row, _new = STORE.save(
        db,
        PROJECT_SCOPE,
        name,
        envelope,
        overwrite=overwrite,
        current_id=current_plot_id,
        on_clash=lambda clash: SavedPlotExists(_info(clash)),
    )
    info = _info(row, variables=spec.plotted_variables())
    Log.info(
        "[saved_plot] saved %r version %d: %d layer(s) over %s",
        info.name, info.version, len(spec.layers), list(info.variables) or "no variables",
        layer=LAYER,
    )
    return info


def unique_plot_name(db, base: str) -> str:
    """*base*, or ``base (2)``, ``base (3)``… — the first name no VISIBLE plot
    of the project has. The one owner of naming a new plot (the panel asks it
    rather than guessing; a removed plot's name is free again)."""
    base = check_name(base)
    taken = {info.name for info in list_saved_plots(db)}
    if base not in taken:
        return base
    stem = base
    import re

    match = re.fullmatch(r"(.*) \((\d+)\)", base)
    if match:
        stem = match.group(1)
    n = 2
    while f"{stem} ({n})" in taken:
        n += 1
    Log.info("[saved_plot] %r is taken: offering %r", base, f"{stem} ({n})", layer=LAYER)
    return f"{stem} ({n})"


def rename_saved_plot(db, plot_id: str, new_name: str) -> SavedPlotInfo:
    """Rename a plot (every version). Refused when another visible plot of
    the project already has that name."""
    return _info(STORE.rename(db, plot_id, new_name))


def hide_saved_plot(db, plot_id: str, hidden: bool = True) -> SavedPlotInfo:
    """Remove a plot from the list, keeping every row. ``hidden=False``
    brings it back."""
    return _info(STORE.set_hidden(db, plot_id, hidden))


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------


def list_saved_plots(
    db, *, variable: str | None = None, include_hidden: bool = False
) -> list[SavedPlotInfo]:
    """The newest version of each saved plot of the project, newest first;
    with *variable*, only the plots a slot of which uses it. One query: the
    envelopes come with the rows (``list_rows(with_envelope=True)``)."""
    out = []
    for row in STORE.list_rows(db, PROJECT_SCOPE, include_hidden=include_hidden, with_envelope=True):
        info = _info(row[:6], variables=_variables_in(row[6]))
        if variable is None or variable in info.variables:
            out.append(info)
    Log.debug(
        "[saved_plot] list%s: %d plot(s)", f" using {variable!r}" if variable else "", len(out),
        layer=LAYER,
    )
    return out


def _variables_in(envelope_json) -> tuple[str, ...]:
    """The plotted variables of a stored envelope, read leniently (a list row
    never fails over one bad envelope)."""
    import json

    try:
        layers = (json.loads(envelope_json).get("spec") or {}).get("layers") or []
        names = [
            slot.get("variable")
            for layer in layers if isinstance(layer, dict)
            for slot in (layer.get("slots") or {}).values() if isinstance(slot, dict)
        ]
    except Exception:
        return ()
    return tuple(dict.fromkeys(n for n in names if isinstance(n, str) and n))


def saved_plot_history(db, plot_id: str) -> list[SavedPlotInfo]:
    """Every version of one plot, newest first."""
    return [_info(row) for row in STORE.history(db, plot_id)]


def load_saved_plot(
    db,
    plot_id: str,
    *,
    version: int | None = None,
    source=None,
    plot_type_hashes: "dict[str, str | None] | None" = None,
) -> SavedPlot:
    """Open a saved plot (its newest version unless *version* is given).

    *plot_type_hashes* is ``{name: code hash}`` for the project's plot types
    today. A plot drawn by one is checked against it: a type that moved
    (``plot_x`` → ``lib.plot_x``) is found by ``find_plot_type`` and the
    spec renamed, a missing one and a changed code hash each add a note.
    Without it the plot type is not checked.

    The spec is read with :func:`scistackplot.restore_spec`. A plot saved
    before plots were made of layers is refused there (no migration).

    Given the data *source* (``ScidbSource``: ``variant_table`` and
    ``layer_table``), the stored code versions are applied to each slot
    (:func:`thaw_code`) and the spec is reconciled with today's data. Data
    that cannot be loaded does not fail the open: the plot opens
    unreconciled, with a note saying why.

    Never rewrites the stored copy: a later build may salvage more of it.
    """
    from scistackplot import NoteKind, RestoreNote, reconcile, restore_spec

    row, text = STORE.load(db, plot_id, version)
    info = _info(row)
    label = f"{info.name!r} version {info.version}"
    envelope = STORE.parse_envelope(text, label)

    from scistackplot import PlotSpec, RestoreError

    try:
        restored = restore_spec(envelope.get("spec"))
        spec, notes = restored.spec, list(restored.notes)
    except RestoreError as exc:
        # A damaged row (not a table, no spec): opens as an empty plot the
        # user can fill in, never as an error. A pre-layers row is a
        # LegacySpecError, not a RestoreError, and is still refused.
        Log.warn("[saved_plot] %s: stored spec unreadable (%s); opening empty", label, exc, layer=LAYER)
        spec = PlotSpec()
        notes = [RestoreNote("spec", NoteKind.INVALID_VALUE, f"the stored plot could not be read: {exc}")]
    info = _info(row, variables=spec.plotted_variables())
    if plot_type_hashes is not None and _custom_of(spec) is not None:
        spec, type_notes = _check_plot_type(
            spec, envelope.get(PLOT_TYPE_KEY), plot_type_hashes, label=label,
        )
        notes.extend(type_notes)
    newer: list = []
    frozen_code = envelope.get(FROZEN_KEY)
    if source is not None and isinstance(frozen_code, dict) and frozen_code:
        # Before reconcile, so it checks the roles against the FROZEN data.
        try:
            spec, newer, thaw_notes = thaw_code(db, spec, source, frozen_code, label=label)
            notes.extend(thaw_notes)
        except Exception as exc:
            Log.warn("[saved_plot] %s: frozen versions not applied (%s)", label, exc, layer=LAYER)
    elif not frozen_code:
        # Saved with no source: opens on current code with no prompt.
        Log.info(
            "[saved_plot] %s: no frozen code version stored; opening on current code",
            label,
            layer=LAYER,
        )
    if source is not None and spec.layers:
        try:
            table = source.layer_table(spec)
        except Exception as exc:
            Log.warn(
                "[saved_plot] %s: today's data could not be loaded for reconciling "
                "(%s); opening unreconciled",
                label,
                exc,
                layer=LAYER,
            )
            notes.append(
                RestoreNote(
                    "",
                    NoteKind.NOT_IN_DATA,
                    f"today's data could not be loaded, so the settings were "
                    f"not checked against it: {exc}",
                )
            )
        else:
            reconciled = reconcile(spec, table)
            spec, notes = reconciled.spec, notes + list(reconciled.notes)

    view = envelope.get("view")
    if not isinstance(view, dict):
        Log.warn(
            "[saved_plot] %s: stored view settings are not a table (%r); "
            "opening with the panel's defaults",
            label,
            view,
            layer=LAYER,
        )
        view = {}

    stats = envelope.get("stats")
    if stats is not None and not isinstance(stats, dict):
        Log.warn("[saved_plot] %s: stored stats settings are not a table (%r); ignored",
                 label, stats, layer=LAYER)
        stats = None

    stored_format = envelope.get("format")
    Log.info(
        "[saved_plot] opened %s (envelope format %r, saved with %s): %d note(s)",
        label,
        stored_format,
        envelope.get("saved_with"),
        len(notes),
        layer=LAYER,
    )
    return SavedPlot(
        info=info,
        spec=spec,
        view=view,
        stats=stats,
        notes=notes,
        stored_format=stored_format,
        newer=newer,
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def check_name(name: Any) -> str:
    """A saved plot's name, trimmed, or :class:`SavedPlotError` saying why not.

    The one statement of what a name may be (``VersionedStore.check_name``);
    the GUI asks the backend rather than repeating the rule.
    """
    return STORE.check_name(name)


def _custom_of(spec):
    """The plot type drawing *spec*, or None: its lead layer's
    (``CompiledSpec.custom``, the owner every renderer reads)."""
    from scistackplot import compile_spec

    return compile_spec(spec).custom


def _info(row, variables=()) -> SavedPlotInfo:
    plot_id, _scope, name, version, saved_at, hidden = row
    return SavedPlotInfo(
        plot_id=str(plot_id),
        name=str(name),
        version=int(version),
        saved_at=str(saved_at),
        hidden=bool(hidden),
        variables=tuple(variables),
    )


# ---------------------------------------------------------------------------
# Frozen code versions (docs/claude/plot-layers-and-slots.md)
# ---------------------------------------------------------------------------
#
# A saved plot remembers WHICH CODE drew it. At save time every slot that does
# not follow latest records the function hashes of the records it draws
# (``frozen_code`` in the envelope). On open, those hashes become today's
# ordinals in ``Slot.frozen`` — so the figure reopens on the version it was
# saved with — and anything newer is reported as ``SavedPlot.newer`` for the
# GUI's "switch to latest?" prompt. Hashes, not ordinals, are stored because
# ordinals renumber after a real Variants-popup delete.

#: Envelope key: ``{layer: {slot: {function_name: [function_hash, ...]}}}``.
FROZEN_KEY = "frozen_code"
#: The plot type that drew a saved plot and its code hash at save time:
#: ``{"function": name, "hash": hash | None}`` (`save_plot(plot_type_hash=)`).
PLOT_TYPE_KEY = "plot_type"


def _slots(spec):
    """``[(layer, slot_name, slot)]`` for every slot of every layer (axis
    lines included: they draw data of a version too)."""
    return [(layer, name, slot) for layer in spec.layers for name, slot in layer.slots.items() if slot.variable]


def freeze_code(db, spec, source) -> dict:
    """The envelope's ``frozen_code``: per slot not following latest, every
    function in the chains of the records it draws and the hash(es) it ran.

    Each slot's records are its variable's narrowed to its ONE variant
    (``variants.narrow_slot`` over ``source.variant_table``, the rule the
    figure uses). Works with ONE version too (the usual state at save time):
    there is no ``Code:`` column then, but the chain still names the hash,
    and that is what lets the plot reopen on it after a second version
    appears.
    """
    from scidb.provenance.query import code_versions_batch
    from scistackplot.reduce.variants import narrow_slot

    wanted: dict[tuple[str, str], list[str]] = {}
    following = []
    for layer, name, slot in _slots(spec):
        if slot.follow_latest:
            following.append(f"{layer.name}/{name}")
            continue
        table = source.variant_table(slot.variable)
        rows = narrow_slot(table, slot).frame
        if "record_id" not in rows.columns:
            Log.warn(
                "[saved_plot] %s/%s: %s has no record_id column, so its code "
                "version cannot be frozen — it will reopen on current code",
                layer.name, name, slot.variable, layer=LAYER,
            )
            continue
        wanted[(layer.name, name)] = [str(r) for r in rows["record_id"].dropna().unique()]
    record_ids = sorted({rid for ids in wanted.values() for rid in ids})
    chains = code_versions_batch(db._duck, record_ids) if record_ids else {}
    frozen: dict[str, dict[str, dict[str, list[str]]]] = {}
    for (layer_name, slot_name), ids in wanted.items():
        by_fn: dict[str, set] = {}
        for rid in ids:
            for fn_name, fn_hash in (chains.get(rid) or {}).items():
                by_fn.setdefault(fn_name, set()).add(fn_hash)
        if by_fn:
            frozen.setdefault(layer_name, {})[slot_name] = {
                fn: sorted(hashes) for fn, hashes in sorted(by_fn.items())
            }
    Log.info(
        "[saved_plot] froze code for %d slot(s) over %d record(s): %s%s",
        sum(len(v) for v in frozen.values()),
        len(record_ids),
        {
            f"{layer}/{slot}": {fn: [h[:12] for h in hashes] for fn, hashes in fns.items()}
            for layer, slots in frozen.items() for slot, fns in slots.items()
        },
        f" (slots following latest: {following})" if following else "",
        layer=LAYER,
    )
    return frozen


def _strip_frozen(spec):
    """The spec as stored: ``frozen`` ordinals are derived on open from the
    envelope's hashes, never stored (an ordinal can renumber)."""
    from dataclasses import replace

    return replace(
        spec,
        layers=[
            replace(layer, slots={n: replace(s, frozen={}) for n, s in layer.slots.items()})
            for layer in spec.layers
        ],
    )


def _code_columns(table) -> dict[str, str]:
    """``{function_name: column}`` for every code axis the table carries."""
    out = {}
    for factor in table.factors:
        origin = factor.origin or {}
        if origin.get("kind") == "code" and origin.get("function"):
            out[origin["function"]] = factor.name
    return out


def thaw_code(db, spec, source, frozen_code: dict, *, label: str = ""):
    """``(spec, newer, notes)`` — apply a stored freeze to today's data.

    For each frozen slot and function that is CURRENTLY an axis of the
    slot's variable (two or more versions, so a ``Code:`` column), the stored
    hash becomes today's ordinal in ``Slot.frozen`` (the newest, should the
    slot's records have run more than one). A single-version function needs
    nothing. ``newer`` lists, per slot and function, the versions present in
    the data that are newer than the frozen one — what the GUI asks about.

    A frozen hash that no longer exists (its version was deleted) is NOT
    silently replaced: it gets a note, and the slot falls back to current
    code — which the note says, and ``newer`` offers to make permanent.
    """
    from dataclasses import replace

    from scidb.provenance.query import function_versions
    from scistackplot import NoteKind, RestoreNote
    from scistackplot.model.spec import layer_path
    from scistackplot.reduce.variants import version_rank

    if not frozen_code:
        return spec, [], []
    fn_names = sorted({
        fn for slots in frozen_code.values() if isinstance(slots, dict)
        for fns in slots.values() if isinstance(fns, dict) for fn in fns
    })
    versions = function_versions(db._duck, fn_names)
    newer: list[dict] = []
    notes: list = []
    layers = []
    for layer in spec.layers:
        stored = frozen_code.get(layer.name) if isinstance(frozen_code.get(layer.name), dict) else {}
        slots = dict(layer.slots)
        for slot_name, slot in layer.slots.items():
            fns = stored.get(slot_name)
            if not isinstance(fns, dict) or slot.follow_latest:
                continue
            table = source.variant_table(slot.variable)
            columns = _code_columns(table)
            frame = table.frame
            keys = [key for key in table.schema_levels if key in frame.columns]
            frozen: dict[str, str] = {}
            for fn_name, hashes in fns.items():
                by_hash = {v["function_hash"]: v["version"] for v in versions.get(fn_name, [])}
                # Oldest first: scidb's order, never read off the (hash) label.
                order = list(by_hash.values())
                ordinals = [by_hash[h] for h in hashes if h in by_hash]
                missing = [h for h in hashes if h not in by_hash]
                if missing:
                    notes.append(
                        RestoreNote(
                            layer_path(layer.name, "slots", slot_name),
                            NoteKind.NOT_IN_DATA,
                            f"the {fn_name} version(s) {layer.name} was saved with "
                            f"({', '.join(h[:12] for h in missing)}) no longer exist"
                            + ("" if ordinals else "; showing the current version instead"),
                        )
                    )
                column = columns.get(fn_name)
                if column is None:
                    continue  # one version today: nothing to choose between
                if ordinals:
                    frozen[column] = max(ordinals, key=lambda o: version_rank(o, order))
                top = max((version_rank(o, order) for o in ordinals), default=0)
                present = frame[column].dropna().astype(str)
                later = sorted(
                    {level for level in present.unique() if version_rank(level, order) > top},
                    key=lambda level: version_rank(level, order),
                )
                if later:
                    at = frame[frame[column].astype(str).isin(later)]
                    newer.append(
                        {
                            "layer": layer.name,
                            "slot": slot_name,
                            "column": column,
                            "function": fn_name,
                            "frozen": [frozen[column]] if column in frozen else [],
                            "newer": later,
                            "newest": later[-1],
                            "locations": int(len(at[keys].drop_duplicates())) if keys else int(len(at)),
                        }
                    )
            if frozen:
                slots[slot_name] = replace(slot, frozen=frozen)
        layers.append(replace(layer, slots=slots))
    spec = replace(spec, layers=layers)
    Log.info(
        "[saved_plot] %s: frozen code -> %s; newer: %s",
        label,
        {f"{layer.name}/{name}": slot.frozen for layer, name, slot in _slots(spec) if slot.frozen}
        or "nothing to pin",
        [f"{n['layer']}/{n['slot']} {n['function']} {n['frozen']} < {n['newer']}" for n in newer]
        or "none",
        layer=LAYER,
    )
    return spec, newer, notes


def follow_latest_saved_plot(db, plot_id: str, *, source=None) -> SavedPlotInfo:
    """Answer "switch to latest" for a saved plot: append a version whose
    slots follow latest code from now on (never frozen again, never asked
    again).

    Each slot drops its frozen pins AND its own code choices (``Code:`` /
    ``Run:`` keys) — a slot still saying ``Code:f = v1`` would keep drawing
    v1. Its parameter choices are kept. Appends, as any re-save does; older
    versions stay.
    """
    from dataclasses import replace

    from scistackplot import restore_spec
    from scistackplot.reduce.variants import is_function_axis

    row, text = STORE.load(db, plot_id, None)
    info = _info(row)
    envelope = STORE.parse_envelope(text, repr(info.name))
    spec = restore_spec(envelope.get("spec")).spec
    spec = replace(
        spec,
        layers=[
            replace(
                layer,
                slots={
                    name: replace(
                        slot,
                        frozen={},
                        follow_latest=True,
                        variant={k: v for k, v in slot.variant.items() if not is_function_axis(k)},
                    )
                    for name, slot in layer.slots.items()
                },
            )
            for layer in spec.layers
        ],
    )
    view = envelope.get("view") if isinstance(envelope.get("view"), dict) else {}
    new_info = save_plot(
        db,
        info.name,
        spec,
        view,
        overwrite=True,
        current_plot_id=plot_id,
        source=source,
        stats=envelope.get("stats") if isinstance(envelope.get("stats"), dict) else None,
    )
    Log.info(
        "[saved_plot] %r now follows latest code (version %d -> %d)",
        info.name,
        info.version,
        new_info.version,
        layer=LAYER,
    )
    return new_info


def _check_plot_type(spec, stored, hashes: dict, *, label: str):
    """The saved plot's plot type against today's (`load_saved_plot`).

    Found by ``scistackplot.find_plot_type`` (one rule for every reader), so a
    type moved into a library is drawn under its new name; a changed code hash
    is reported, never frozen (only today's code can run)."""
    from dataclasses import replace

    from scistackplot import NoteKind, RestoreNote
    from scistackplot.export.custom import find_plot_type
    from scistackplot.model.spec import layer_path

    from scistackplot import PlotKind

    notes = []
    layers = []
    for layer in spec.layers:
        if layer.kind is not PlotKind.CUSTOM or layer.custom is None:
            layers.append(layer)
            continue
        path = layer_path(layer.name, "custom", "function")
        name = layer.custom.function
        found, note = find_plot_type(name, hashes)
        if note:
            notes.append(RestoreNote(path, NoteKind.KIND_UNAVAILABLE, note, name))
        if found is not None and found != name:
            layer = replace(layer, custom=replace(layer.custom, function=found))
        layers.append(layer)
        then = stored.get("hash") if isinstance(stored, dict) else None
        now = hashes.get(found) if found is not None else None
        if then and now and then != now:
            message = (
                f"{found}'s code changed since this plot was saved; it is drawn with "
                f"today's code."
            )
            notes.append(RestoreNote(path, NoteKind.CODE_CHANGED, message, then))
            Log.info("[saved_plot] %s: %s (%s -> %s)", label, message, then, now, layer=LAYER)
    return replace(spec, layers=layers), notes
