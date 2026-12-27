"""Intent and fact: statements about runs that should happen, resolved
against the record of runs that did.

Conceptual reference: ``docs/claude/intent-and-fact.md``. Plan:
``.claude/plan-intent-and-fact.md``. This module is Stage 1 — the vocabulary
and the resolver, with no behaviour change anywhere else.

**Fact** is provenance: what a run did. It is never edited and never
overridden; it is the floor resolution falls back to.

**Intent** is a statement about a run that has not happened yet — which
columns, which values are in play, which source feeds which parameter, which
schema levels iterate, which run options. It is authored by a person and is
revisable, so it may contradict what history recorded. That contradiction is
a user changing their mind, not corruption.

The five rules, implemented here:

1. A :class:`Statement` attaches to a SUBJECT (a call site, a parameter, an
   edge, a variable type), names an ASPECT, and carries a SCOPE.
2. A SURFACE is where statements are written — a source file, or the GUI's
   intent store. Surfaces are peers; neither is a view of the other.
3. A run's ORIGIN names which surfaces it reads, in order (``ORIGIN_SURFACES``).
   A statement on a surface this origin does not read is not applied — it is
   reported as *unread* so the canvas can say "stated here, not used by the
   last run".
4. RESOLUTION: nearest scope wins within a surface, then surfaces in origin
   order, then history as the floor. :func:`resolve` is the one place.
5. Fact is never intent. Provenance is not a surface and is not merged into
   one; it is compared against, and what it recorded is carried on the
   :class:`Decision` so a loss can be reported.

Pure: no I/O, no DB, no GUI import. The intent STORE stays in the GUI layer
(``scistack_gui.stores.pipeline_store``); this module defines the shape, the aspect
normalizers and the resolver, and takes a plain payload — so MATLAB, the CLI
and plain Python can resolve without a GUI table. If scidb ever has to import
``pipeline_store``, the design is wrong.

**Batching is a design constraint, not an optimisation.** Resolution sits on
the hot path of every run, every canvas render and every export, so
:func:`resolve_many` (index once, resolve per subject) is the documented
entry point; calling :func:`resolve` per node inside a loop over a flat
statement list is the N+1 trap that the ``*_batch`` provenance helpers exist
to avoid.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

from scifor.column_selection import groups_to_wire, spec_from_wire

from scidb.store.tables import INTENT

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Vocabulary
# ---------------------------------------------------------------------------

#: The scope every statement falls back to: "everywhere, in every pipeline".
#: Resolution walks ``scope -> GLOBAL_SCOPE`` and nothing else — there is no
#: inheritance between hypotheses (a duplicate COPIES its rows instead; see
#: the doc, §7 "Rejected").
GLOBAL_SCOPE = "global"

#: Surfaces: where statements are written. Fact is deliberately NOT one.
SURFACE_STORE = "store"
SURFACE_SOURCE = "source"
SURFACES = (SURFACE_STORE, SURFACE_SOURCE)

#: Reported as the "surface" of a value that came from provenance. Never a
#: legal ``Statement.surface`` — rule 5.
FROM_HISTORY = "history"

#: Subject kinds: what a statement attaches to.
SUBJECT_CALL_SITE = "call_site"
SUBJECT_PARAMETER = "parameter"
SUBJECT_EDGE = "edge"
SUBJECT_VARIABLE_TYPE = "variable_type"
SUBJECT_KINDS = (
    SUBJECT_CALL_SITE,
    SUBJECT_PARAMETER,
    SUBJECT_EDGE,
    SUBJECT_VARIABLE_TYPE,
)

#: Aspects: which normalizer owns the payload. One owner each.
ASPECT_COLUMNS = "columns"
ASPECT_RUN_OPTIONS = "run_options"
ASPECT_SCHEMA_LOCATION = "schema_location"
ASPECT_WIRING = "wiring"
ASPECT_HIDDEN = "hidden"
ASPECT_CONSTANTS = "constants"
#: A plot's pin over variant space, keyed by name. NOT WRITTEN since
#: 2026-12-09 (Plot Studio's layers: a new slot starts at the default
#: variant, nothing is remembered per variable); kept so statement rows in
#: older databases still load.
ASPECT_VARIANT_SELECTION = "variant_selection"
#: A call-site parameter that receives the name of the column a
#: ``for_columns`` iteration is on (deferred ``ColName()``), keyed by the
#: parameter. Value ``True``; absent means "not ColName". A different concept
#: from ``columns`` (which restricts a VARIABLE input), so a different aspect.
ASPECT_COLNAME = "colname"
#: A call-site parameter that receives an OUTPUT path (``PathOutput(template)``),
#: keyed by the parameter, value the template string. Relative templates go
#: under the project's ``[outputs] folder`` (``scifor.project.outputs``). Like
#: ColName it is a resolution marker, never part of call identity.
ASPECT_PATHOUTPUT = "pathoutput"
#: Which of its declared values a Parameter uses in one tab (the statement's
#: scope). The declaration still says which values exist; a script, which has
#: no tab, uses them all. Value ``{"values": [...], "kept": bool}``
#: (``docs/claude/parameter-values-per-tab.md``).
ASPECT_PARAMETER_VALUES = "parameter_values"
ASPECTS = (
    ASPECT_COLUMNS,
    ASPECT_RUN_OPTIONS,
    ASPECT_SCHEMA_LOCATION,
    ASPECT_WIRING,
    ASPECT_HIDDEN,
    ASPECT_CONSTANTS,
    ASPECT_VARIANT_SELECTION,
    ASPECT_COLNAME,
    ASPECT_PATHOUTPUT,
    ASPECT_PARAMETER_VALUES,
)

#: Aspects whose value is a mapping KEYED BY PART (parameter, constant name,
#: edge id). The rest carry one value for the whole subject. The distinction
#: is explicit rather than inferred from the payload's type, because a column
#: selection is itself a mapping and "is this keyed or is this the value?"
#: cannot be answered by looking.
PER_KEY_ASPECTS = (
    ASPECT_COLUMNS,
    ASPECT_WIRING,
    ASPECT_CONSTANTS,
    ASPECT_HIDDEN,
    ASPECT_VARIANT_SELECTION,
    ASPECT_COLNAME,
    ASPECT_PATHOUTPUT,
)

#: Origins, and the surfaces each reads IN ORDER (rule 3).
#:
#: ``script`` reads source only, by decision (2026-09-19): a checkbox ticked
#: in the GUI last week must not silently change what ``python pipeline.py``
#: does. ``replay`` reads no surface at all — it reproduces a recorded
#: invocation, so history is the whole answer.
ORIGIN_GUI = "gui"
ORIGIN_SCRIPT = "script"
ORIGIN_REPLAY = "replay"
ORIGIN_SURFACES: dict[str, tuple[str, ...]] = {
    ORIGIN_GUI: (SURFACE_STORE, SURFACE_SOURCE),
    ORIGIN_SCRIPT: (SURFACE_SOURCE,),
    ORIGIN_REPLAY: (),
}


class IntentError(ValueError):
    """A malformed statement or an unknown origin/aspect/surface."""


@dataclass(frozen=True)
class Statement:
    """One unit of intent.

    ``key`` is the part of the aspect this statement addresses — a parameter
    name for ``columns``/``wiring``, a constant name for ``constants``, an
    edge id for ``hidden``. ``None`` means the statement is about the aspect
    as a whole (``run_options`` for a call site, say).

    ``stated_at`` is a monotonically comparable stamp (an ISO string or an
    int); later wins among otherwise equal statements, which is what makes
    "the user's most recent statement" a query rather than a code path.
    """

    subject_kind: str
    subject_ref: str
    aspect: str
    value: Any
    key: str | None = None
    scope: str = GLOBAL_SCOPE
    surface: str = SURFACE_STORE
    stated_at: Any = None

    def __post_init__(self) -> None:
        if self.surface not in SURFACES:
            raise IntentError(
                f"{self.surface!r} is not a surface ({', '.join(SURFACES)}). "
                f"Provenance is not a surface — see rule 5."
            )
        if self.aspect not in ASPECTS:
            raise IntentError(
                f"{self.aspect!r} is not an aspect ({', '.join(ASPECTS)})."
            )
        if self.subject_kind not in SUBJECT_KINDS:
            raise IntentError(
                f"{self.subject_kind!r} is not a subject kind "
                f"({', '.join(SUBJECT_KINDS)})."
            )

    @property
    def subject(self) -> tuple[str, str]:
        return (self.subject_kind, self.subject_ref)


@dataclass(frozen=True)
class Loser:
    """A value that did not win, kept so the winner can be explained."""

    value: Any
    surface: str  # a SURFACE, or FROM_HISTORY
    scope: str | None = None
    why: str = ""


@dataclass(frozen=True)
class Field:
    """One resolved ``(aspect, key)``: the winner, and what it beat."""

    aspect: str
    key: str | None
    value: Any
    surface: str  # a SURFACE, or FROM_HISTORY when no statement applied
    scope: str | None = None
    beat: tuple[Loser, ...] = ()

    @property
    def from_history(self) -> bool:
        return self.surface == FROM_HISTORY

    @property
    def recorded(self) -> Any:
        """What history recorded for this field, or ``None``.

        The read-side round-trip guard is one comparison against this: a
        field whose winner carries no selection while ``recorded`` holds one
        is a selection that was LOST, not changed.
        """
        if self.from_history:
            return self.value
        for loser in self.beat:
            if loser.surface == FROM_HISTORY:
                return loser.value
        return None


@dataclass
class Decision:
    """Why the plan says what it says.

    ``fields`` explains every resolved value; ``unread`` lists statements
    that were not applied because this origin does not read their surface
    (rule 3) — the input to the canvas marker "stated here, not used by the
    last run". ``out_of_scope`` lists statements dropped because they belong
    to another scope.
    """

    origin: str
    scope: str
    surfaces_read: tuple[str, ...]
    fields: dict[tuple[str, str | None], Field] = field(default_factory=dict)
    unread: list[Statement] = field(default_factory=list)
    out_of_scope: list[Statement] = field(default_factory=list)

    def get(self, aspect: str, key: str | None = None) -> Field | None:
        return self.fields.get((aspect, key))

    def for_aspect(self, aspect: str) -> list[Field]:
        return [f for (a, _), f in self.fields.items() if a == aspect]

    def lost(self, aspect: str = ASPECT_COLUMNS) -> list[Field]:
        """Fields where history recorded something and the winner carries
        nothing — the shape of a dropped selection."""
        return [f for f in self.for_aspect(aspect) if not f.value and f.recorded]


@dataclass
class RunPlan:
    """The resolved result: what actually runs.

    Aspect values are reachable generically (:meth:`get`) and by name, so no
    aspect is special-cased in the resolver while callers still read
    ``plan.columns`` rather than ``plan.aspects["columns"]``.
    """

    aspects: dict[str, dict[str | None, Any]] = field(default_factory=dict)
    decision: Decision | None = None

    def get(self, aspect: str, key: str | None = None, default: Any = None) -> Any:
        return self.aspects.get(aspect, {}).get(key, default)

    def by_key(self, aspect: str) -> dict[str, Any]:
        """``{key: value}`` for an aspect, dropping the whole-aspect entry."""
        return {k: v for k, v in self.aspects.get(aspect, {}).items() if k is not None}

    @property
    def columns(self) -> dict[str, Any]:
        return self.by_key(ASPECT_COLUMNS)

    @property
    def wiring(self) -> dict[str, Any]:
        return self.by_key(ASPECT_WIRING)

    @property
    def constants(self) -> dict[str, Any]:
        return self.by_key(ASPECT_CONSTANTS)

    @property
    def hidden(self) -> dict[str, Any]:
        return self.by_key(ASPECT_HIDDEN)

    @property
    def run_options(self) -> Any:
        return self.get(ASPECT_RUN_OPTIONS, None, {}) or {}

    @property
    def schema_location(self) -> Any:
        return self.get(ASPECT_SCHEMA_LOCATION, None)


# ---------------------------------------------------------------------------
# Aspect normalizers
# ---------------------------------------------------------------------------
# One owner per aspect: the payload shape, its "absent" rule, its comparison
# and (where it is stored) its exact serialisation. Aspects arrive here as
# the plan's stages land; `columns` is the first.


def normalize_columns(raw: Any) -> dict | None:
    """``{"columns": [...], "iterate": bool}`` for a column selection, or
    ``None`` when there is effectively no selection at all.

    THE owner of this shape. ``scistack_gui.domain.column_selection`` and
    ``provenance_save.compute_input_selectors`` both route through it — they
    used to normalize independently and agree by convention, which is how a
    ``for_columns`` selection reached storage as "no selection".

    Tolerates every shape the selection arrives in, because it crosses a JSON
    boundary written by a frontend that has been through several revisions:

    * ``"filename"`` — a bare column name;
    * ``["a", "b"]`` — a bare column list;
    * ``{"columns": [...], "iterate": bool}`` — the canonical dict;
    * ``{"columns": "a"}`` / ``{"iterate": true}`` — partial dicts;
    * a binding dict that also carries ``kind``/``ref``;
    * a ``ColumnSelection`` (or anything with ``.columns``/``.iterate``).

    Column GROUPS (``for_columns({"A": [...]})`` / ``for_columns([[...]])``)
    add a ``"groups"`` key, ONLY when grouped: ``[{"name": "A", "columns":
    [...]}]`` (combine) or ``[{"columns": [...]}]`` (split); ``"columns"`` is
    then the union. What a spec means is scifor's ``parse_column_groups``.

    A derived-key filter on the same input (``scidb.Keep``) adds ``"keep":
    {key: value}``, and on a recorded run ``"keep_definitions": {key: what the
    key was defined as}`` (``derived_keys.full_definition``), ONLY when set.

    Returns ``None`` for an EMPTY, non-iterate, unfiltered selection: no columns and no
    iteration means "the whole variable", which is what binding the bare
    class already does, and wrapping it anyway forks the version key for no
    change in what the function receives. An empty selection WITH ``iterate``
    is kept — ``MyVar.for_columns()`` means "every data column, one call
    each", resolved at for_each time.
    """
    if raw is None:
        return None
    groups = None
    keep: dict = {}
    definitions: dict = {}
    if isinstance(raw, str):
        columns: list = [raw] if raw else []
        iterate = False
    elif isinstance(raw, (list, tuple)):
        columns, groups = _parse_spec([c for c in raw if c])
        iterate = False
    elif isinstance(raw, Mapping):
        cols = raw.get("columns")
        if isinstance(cols, str):
            cols = [cols] if cols else []
        if raw.get("groups"):
            columns, groups = _parse_spec(spec_from_wire(raw["groups"]))
        elif isinstance(cols, Mapping):
            columns, groups = _parse_spec(cols)
        else:
            columns, groups = _parse_spec([c for c in (cols or []) if c])
        iterate = bool(raw.get("iterate"))
        keep = {str(k): str(v) for k, v in (raw.get("keep") or {}).items() if v not in (None, "")}
        definitions = {k: v for k, v in (raw.get("keep_definitions") or {}).items() if k in keep}
    elif hasattr(raw, "columns") or hasattr(raw, "iterate"):
        # A live ColumnSelection (scifor's or scidb's subclass).
        columns = [str(c) for c in (getattr(raw, "columns", None) or []) if c]
        groups = getattr(raw, "groups", None)
        iterate = bool(getattr(raw, "iterate", False))
    else:
        logger.warning(
            "[intent] ignoring a column selection of unexpected type %s: %r",
            type(raw).__name__,
            raw,
        )
        return None

    if not columns and not iterate and not keep:
        return None
    out: dict = {"columns": columns, "iterate": iterate}
    if groups is not None:
        out["groups"] = groups_to_wire(groups)
    if keep:
        out["keep"] = dict(sorted(keep.items()))
        if definitions:
            out["keep_definitions"] = dict(sorted(definitions.items()))
    return out


def with_keep(sel: Any, keep: "Mapping[str, str] | None", definitions: "Mapping[str, dict] | None" = None) -> dict | None:
    """The column selection *sel* (or none) with a derived-key filter beside
    it (``scidb.Keep``): one input, one selection, one stored selector."""
    base = normalize_columns(sel) or {}
    return normalize_columns({**base, "keep": dict(keep or {}), "keep_definitions": dict(definitions or {})})


def selects_columns(sel: Any) -> bool:
    """Does *sel* choose columns (``MyVar["a"]``, ``for_columns``), as opposed
    to only filtering by a derived key? A column selection is delivered as a
    table and pools every variant; a filter changes neither."""
    n = parse_selector(sel)
    return bool(n) and bool(n["columns"] or n["iterate"])


def _parse_spec(spec: Any) -> "tuple[list[str], list | None]":
    """``(columns, groups)`` through scifor's owner of what a column spec
    means (``parse_column_groups``), names stringified."""
    from scifor.column_selection import parse_column_groups

    columns, groups = parse_column_groups(spec)
    return [str(c) for c in columns], groups


def describe_columns(sel: Any) -> str:
    """The ONE spelling of a selection used in logs and in the canvas chip.

    Two spellings of the same thing is how a user ends up reading a log line
    that does not match what the node shows, so there is exactly one.
    """
    sel = normalize_columns(sel)
    if not sel:
        return "whole variable"
    columns = sel.get("columns") or []
    if sel.get("keep"):
        kept = ", ".join(f"{k} = {v}" for k, v in sel["keep"].items())
        rest = {k: v for k, v in sel.items() if k != "keep"}
        return f"{describe_columns(rest)}, {kept}" if selects_columns(rest) else kept
    if sel.get("groups"):
        return f"per group ({len(sel['groups'])})"
    if sel.get("iterate"):
        return "per column" if not columns else f"per column ({len(columns)})"
    if len(columns) == 1:
        return f'"{columns[0]}"'
    return f"{len(columns)} columns"


def selection_spec(sel: Any) -> "list[str] | list[list[str]] | dict[str, list[str]]":
    """The column spec a selection stands for: exactly what
    ``MyVar.for_columns(...)`` / ``MyVar[...]`` (Python) or
    ``for_columns(...)`` (MATLAB) takes. A flat list, or the groups as a
    list of column lists (split) / a dict of named groups (combine).
    Every renderer and rebuilder of a stored selection goes through here."""
    sel = normalize_columns(sel)
    if not sel:
        return []
    if sel.get("groups"):
        return spec_from_wire(sel["groups"])
    return list(sel["columns"])


def selector_json(sel: Any) -> str | None:
    """The stored spelling of a column selection (``_invocation_input.selector``).

    **The bytes here are identity.** ``compute_invocation_id`` folds this
    string in, so a change to the serialisation re-identifies every recorded
    call: ``iterate``, ``groups`` and ``keep`` are emitted ONLY when set, and keys are
    sorted, exactly as the save path has always written them.
    """
    sel = normalize_columns(sel)
    if sel is None:
        return None
    out: dict = {"columns": list(sel["columns"])}
    if sel["iterate"]:
        out["iterate"] = True
    if sel.get("groups"):
        out["groups"] = sel["groups"]
    if sel.get("keep"):
        out["keep"] = sel["keep"]
        if sel.get("keep_definitions"):
            out["keep_definitions"] = sel["keep_definitions"]
    return json.dumps(out, sort_keys=True)


def parse_selector(stored: Any) -> dict | None:
    """A stored selector back into the canonical shape.

    Accepts the JSON string the DB holds, an already-parsed dict (the
    pipeline-variants path parses, the config path does not), or ``None``.
    """
    if stored is None:
        return None
    if isinstance(stored, str):
        if not stored.strip():
            return None
        try:
            stored = json.loads(stored)
        except (TypeError, ValueError):
            logger.warning("[intent] unparseable stored selector: %r", stored)
            return None
    return normalize_columns(stored)


def is_every_column(sel: Any) -> bool:
    """Is *sel* the SYMBOLIC "every data column, one call each"
    (``MyVar.for_columns()``, stated as ``{"columns": [], "iterate": true}``)?

    Symbolic because it is resolved at for_each time: the run records the
    column list it found, so a statement and its own run's fact spell the
    same selection two ways.
    """
    n = normalize_columns(sel)
    return bool(n) and n["iterate"] and not n["columns"]


def same_columns(a: Any, b: Any) -> bool:
    """Do two column selections mean the same thing? (``None`` == whole
    variable, so absent and empty compare equal.)

    "Every column" (:func:`is_every_column`) matches ANY per-column selection:
    a stated ``for_columns()`` and the resolved list its run recorded are the
    same intent. Comparing them literally flagged every such node "not
    reflected by its last run" (cleanup-audit B2). The columns a variable
    HAS may have changed since that run; that is a data question, not an
    intent one, and is not what this answers.
    """
    na, nb = normalize_columns(a), normalize_columns(b)
    # A filter is compared by key and value. That its key was DEFINED
    # otherwise when it ran is "out of date" (provenance.keep_drift), not a
    # different statement.
    for n in (na, nb):
        if n:
            n.pop("keep_definitions", None)
    if na == nb:
        return True
    if (na or {}).get("keep") != (nb or {}).get("keep"):
        return False
    if na and nb and na["iterate"] and nb["iterate"]:
        return is_every_column(na) or is_every_column(nb)
    return False


def normalize_colname_inputs(raw: Any) -> list[str]:
    """The parameters stated to receive the current ``for_columns`` column
    name (deferred ``ColName()``), as a sorted, de-duplicated list.

    THE owner of this shape. Tolerates what crosses the JSON boundary:

    * ``["col_name", ...]`` — the canonical list (the panel's spelling);
    * ``{"col_name": true, ...}`` — the per-key statement view (falsy dropped);
    * ``"col_name"`` — one bare name;
    * ``None`` — none.

    An empty list means "no ColName parameters". Per-parameter statements
    carry the value ``True``; this normalizes the WHOLE set, which is the unit
    the panel writes and every consumer reads.
    """
    if raw is None:
        return []
    if isinstance(raw, str):
        names: list = [raw]
    elif isinstance(raw, Mapping):
        names = [k for k, v in raw.items() if v]
    elif isinstance(raw, (list, tuple, set, frozenset)):
        names = list(raw)
    else:
        logger.warning(
            "[intent] ignoring ColName inputs of unexpected type %s: %r",
            type(raw).__name__,
            raw,
        )
        return []
    return sorted({str(n) for n in names if n})


def normalize_pathoutput_inputs(raw: Any) -> dict[str, str]:
    """The parameters stated to receive an output path, as
    ``{param: template}`` sorted by parameter.

    THE owner of this shape. Tolerates what crosses the JSON boundary:

    * ``{"filename": "figures/{subject}.png", ...}`` — the canonical map;
    * ``{"filename": {"template": "...", "name": "my_thing"}}`` — a template
      with its PathOutput NAME (the output's identity; read by
      :func:`normalize_pathoutput_names`);
    * ``None`` — none.

    A blank template means "not an output path" and is dropped, so clearing
    the field on the node is how a statement is removed. Templates are kept
    exactly as written (``{key}`` placeholders, ``{ColName}``); a relative
    one goes under the project's ``[outputs] folder`` at resolution time
    (``scifor.project.outputs``), never here.
    """
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        logger.warning(
            "[intent] ignoring PathOutput inputs of unexpected type %s: %r",
            type(raw).__name__,
            raw,
        )
        return {}
    out: dict[str, str] = {}
    for param, template in raw.items():
        if isinstance(template, Mapping):
            template = template.get("template")
        if not param or template is None:
            continue
        text = str(template).strip()
        if text:
            out[str(param)] = text
    return dict(sorted(out.items()))


def normalize_pathoutput_names(raw: Any) -> dict[str, str]:
    """``{param: PathOutput name}`` of the stated output paths that carry a
    name (the ``{"template", "name"}`` form of
    :func:`normalize_pathoutput_inputs`), sorted. A plain template has none:
    the run then names it by the function (``figure_identity.default_output_name``).
    The same statement is read by both functions, so a template and its name
    can never come from two places."""
    if not isinstance(raw, Mapping):
        return {}
    templates = normalize_pathoutput_inputs(raw)
    out: dict[str, str] = {}
    for param, value in raw.items():
        if str(param) not in templates or not isinstance(value, Mapping):
            continue
        name = str(value.get("name") or "").strip()
        if name:
            out[str(param)] = name
    return dict(sorted(out.items()))


def normalize_pathoutput_formats(raw: Any) -> dict[str, list[str]]:
    """``{param: [file type, ...]}`` of the stated output paths that choose
    their file types (``"formats"`` beside the template, e.g. ``["png",
    "svg"]``). The spelling is scifor's (``validate_file_formats``); none
    stated: the template's own extension."""
    from scifor.pathoutput import validate_file_formats

    if not isinstance(raw, Mapping):
        return {}
    templates = normalize_pathoutput_inputs(raw)
    out: dict[str, list[str]] = {}
    for param, value in sorted(raw.items(), key=lambda kv: str(kv[0])):
        if str(param) in templates and isinstance(value, Mapping):
            formats = validate_file_formats(value.get("formats"))
            if formats:
                out[str(param)] = list(formats)
    return out


def pathoutput_statement(template: str, name: "str | None", formats=None) -> Any:
    """The stored value of one output-path statement: the template alone, or
    ``{"template", "name", "formats"}`` with those of the two that are stated."""
    from scifor.pathoutput import validate_file_formats

    name = str(name or "").strip()
    extra: dict[str, Any] = {"name": name} if name else {}
    kinds = validate_file_formats(formats)
    if kinds:
        extra["formats"] = list(kinds)
    return {"template": template, **extra} if extra else template


#: ``{aspect: normalizer}`` — a value entering resolution is normalized by
#: its aspect's owner, so a statement and a fact are always comparable.
NORMALIZERS = {ASPECT_COLUMNS: normalize_columns}


def normalize(aspect: str, value: Any) -> Any:
    fn = NORMALIZERS.get(aspect)
    return fn(value) if fn else value


# ---------------------------------------------------------------------------
# Resolution (rules 3 and 4)
# ---------------------------------------------------------------------------


def surfaces_for(origin: str) -> tuple[str, ...]:
    try:
        return ORIGIN_SURFACES[origin]
    except KeyError:
        raise IntentError(
            f"{origin!r} is not an origin ({', '.join(ORIGIN_SURFACES)})."
        ) from None


def index_statements(
    statements: Iterable[Statement],
) -> dict[tuple[str, str], list[Statement]]:
    """Group statements by subject ONCE.

    The batching entry point: filtering a flat list per node is the N+1 trap
    this module's docstring warns about.
    """
    out: dict[tuple[str, str], list[Statement]] = {}
    for st in statements:
        out.setdefault(st.subject, []).append(st)
    return out


def _rank(st: Statement, surfaces: tuple[str, ...], scope: str) -> tuple:
    """Sort key: nearest surface, then nearest scope, then most recent.

    Higher is better. Surface rank inverts the origin order so the FIRST
    surface a run reads wins.
    """
    surface_rank = len(surfaces) - surfaces.index(st.surface)
    scope_rank = 1 if st.scope == scope else 0
    return (surface_rank, scope_rank, _stamp_key(st.stated_at))


def _stamp_key(stamp: Any) -> tuple:
    """Comparable key for a ``stated_at`` of mixed or missing type."""
    if stamp is None:
        return (0, "")
    if isinstance(stamp, (int, float)):
        return (1, f"{stamp:020.6f}")
    return (1, str(stamp))


def resolve(
    statements: Iterable[Statement],
    fact: Mapping[str, Any] | None = None,
    *,
    origin: str = ORIGIN_GUI,
    scope: str = GLOBAL_SCOPE,
) -> RunPlan:
    """Resolve one subject's statements against its fact into a
    :class:`RunPlan` carrying its :class:`Decision`.

    *fact* is what provenance recorded, as ``{aspect: {key: value}}`` (or
    ``{aspect: value}`` for a whole-aspect value). It is the FLOOR: it wins
    only where no readable statement applies, and it is always carried on the
    Decision so a value that replaced it — or silently failed to — can be
    reported.

    Nothing here raises on a disagreement. Resolution reports; the guards
    that turn a report into a WARN live at the call sites, because only they
    know whether the difference matters.
    """
    surfaces = surfaces_for(origin)
    decision = Decision(origin=origin, scope=scope, surfaces_read=surfaces)
    plan = RunPlan(decision=decision)

    # Candidate statements, grouped by the field they address.
    by_field: dict[tuple[str, str | None], list[Statement]] = {}
    for st in statements:
        if st.surface not in surfaces:
            decision.unread.append(st)
            continue
        if st.scope not in (scope, GLOBAL_SCOPE):
            decision.out_of_scope.append(st)
            continue
        by_field.setdefault((st.aspect, st.key), []).append(st)

    fact_fields = _fact_fields(fact)

    for fkey in set(by_field) | set(fact_fields):
        aspect, key = fkey
        recorded = normalize(aspect, fact_fields.get(fkey))
        candidates = sorted(
            by_field.get(fkey, ()),
            key=lambda st: _rank(st, surfaces, scope),
            reverse=True,
        )
        if candidates:
            winner, *rest = candidates
            beat = [
                Loser(
                    value=normalize(aspect, st.value),
                    surface=st.surface,
                    scope=st.scope,
                    why="a nearer statement won",
                )
                for st in rest
            ]
            if fkey in fact_fields:
                beat.append(
                    Loser(value=recorded, surface=FROM_HISTORY, why="fact is the floor")
                )
            resolved = Field(
                aspect=aspect,
                key=key,
                value=normalize(aspect, winner.value),
                surface=winner.surface,
                scope=winner.scope,
                beat=tuple(beat),
            )
        else:
            resolved = Field(
                aspect=aspect,
                key=key,
                value=recorded,
                surface=FROM_HISTORY,
                scope=None,
            )
        decision.fields[fkey] = resolved
        plan.aspects.setdefault(aspect, {})[key] = resolved.value

    return plan


def resolve_many(
    subjects: Mapping[tuple[str, str], Mapping[str, Any]],
    statements: Iterable[Statement],
    *,
    origin: str = ORIGIN_GUI,
    scope: str = GLOBAL_SCOPE,
) -> dict[tuple[str, str], RunPlan]:
    """Resolve a whole graph in one pass.

    *subjects* maps ``(subject_kind, subject_ref)`` to that subject's fact.
    Statements are indexed once and looked up per subject, so cost is linear
    in statements plus subjects rather than their product — the reason this,
    not :func:`resolve`, is the entry point on a canvas render.
    """
    indexed = index_statements(statements)
    return {
        subject: resolve(
            indexed.get(subject, ()), fact, origin=origin, scope=scope
        )
        for subject, fact in subjects.items()
    }


def _fact_fields(fact: Mapping[str, Any] | None) -> dict[tuple[str, str | None], Any]:
    """``{aspect: {key: value}}`` or ``{aspect: value}`` → ``{(aspect, key): value}``."""
    out: dict[tuple[str, str | None], Any] = {}
    for aspect, value in (fact or {}).items():
        if aspect not in ASPECTS:
            logger.warning("[intent] ignoring fact for unknown aspect %r", aspect)
            continue
        if aspect in PER_KEY_ASPECTS and isinstance(value, Mapping):
            for key, inner in value.items():
                out[(aspect, key)] = inner
        else:
            out[(aspect, None)] = value
    return out


def describe_plan(plan: RunPlan) -> str:
    """One line naming every resolved input — the run's bindings summary.

    ``value: TrialMeanSymmetry["ankle", "knee"] · cycles: CycleSymmetry (whole
    variable)``. Rendered from the plan so the log, the canvas chip and the
    export cannot disagree about what a run was fed.
    """
    wiring = plan.wiring
    columns = plan.columns
    params = sorted(set(wiring) | set(columns))
    if not params:
        return "(no inputs)"
    parts = []
    for param in params:
        src = wiring.get(param)
        if isinstance(src, (list, tuple)):
            label = " | ".join(str(s) for s in src)
        elif isinstance(src, Mapping):
            ref = src.get("ref")
            label = " | ".join(ref) if isinstance(ref, (list, tuple)) else str(ref)
        else:
            label = str(src) if src is not None else "?"
        sel = columns.get(param)
        parts.append(f"{param}: {label} ({describe_columns(sel)})")
    return " · ".join(parts)


# ---------------------------------------------------------------------------
# The run's origin (rule 3), as ambient state
# ---------------------------------------------------------------------------
# A run's origin is decided by whoever STARTS it — the GUI's run thread, a
# MATLAB command the GUI generated, a script — and read by whoever RECORDS it,
# deep inside the save path. Threading a keyword through every for_each
# signature between the two would touch four call chains for one string, so
# it travels as ambient state instead: a context variable for in-process
# callers, with an environment variable as the cross-process fallback (the
# MATLAB sidecar is a different process; the generated command exports it).

import contextvars as _contextvars
import os as _os

ORIGIN_ENV_VAR = "SCIDB_RUN_ORIGIN"

_current_origin: _contextvars.ContextVar[str | None] = _contextvars.ContextVar(
    "scidb_run_origin", default=None
)


def current_origin() -> str:
    """The origin of the run in progress: the context variable if set, else
    ``$SCIDB_RUN_ORIGIN``, else ``script`` — a run nobody labelled came from
    code, and code reads source only (decision A, 2026-09-19)."""
    value = _current_origin.get() or _os.environ.get(ORIGIN_ENV_VAR) or ORIGIN_SCRIPT
    if value not in ORIGIN_SURFACES:
        logger.warning(
            "[intent] unknown run origin %r — treating it as %r", value, ORIGIN_SCRIPT
        )
        return ORIGIN_SCRIPT
    return value


class run_origin:
    """``with run_origin("gui"): ...`` — label every run started inside.

    Re-entrant and thread-safe by construction (a context variable), so the
    GUI's run thread can set it without touching what a concurrent script
    run records.
    """

    def __init__(self, origin: str):
        if origin not in ORIGIN_SURFACES:
            raise IntentError(
                f"{origin!r} is not an origin ({', '.join(ORIGIN_SURFACES)})."
            )
        self.origin = origin
        self._token = None

    def __enter__(self):
        self._token = _current_origin.set(self.origin)
        return self

    def __exit__(self, *exc):
        if self._token is not None:
            _current_origin.reset(self._token)
        return False


def set_ambient_origin(origin: str) -> str:
    """Set the origin for every later run on this thread, with no scope to
    exit — the cross-language entry point.

    A MATLAB session hosting Python via ``py.*`` cannot use ``with``, and a
    ``setenv`` from MATLAB is invisible to an already-started interpreter
    (``os.environ`` is a snapshot). The GUI's generated MATLAB command calls
    ``py.scidb.provenance.intent.set_ambient_origin('gui')`` once, after its pyenv
    preamble, so the runs it launches record where they came from.
    """
    if origin not in ORIGIN_SURFACES:
        raise IntentError(f"{origin!r} is not an origin ({', '.join(ORIGIN_SURFACES)}).")
    _current_origin.set(origin)
    return origin


# ---------------------------------------------------------------------------
# The run's step name, as ambient state
# ---------------------------------------------------------------------------
# ``for_each(..., step="filter")`` names WHICH pipeline step a run is, so the
# GUI can attribute a script run to the canvas node of that name even when
# the run's wiring changed (plan-canvas-as-document Q6, option A). Like the
# origin, it is set by whoever starts the run and read where it is recorded
# (``_run_step``, provenance_save), so it travels as a context variable rather
# than through every internal signature. It is NOT identity: renaming a step
# never re-runs anything.

STEP_MAX_LEN = 200

_current_step: _contextvars.ContextVar[str | None] = _contextvars.ContextVar(
    "scidb_run_step", default=None
)


def current_step() -> "str | None":
    """The step name of the run in progress, or ``None``."""
    return _current_step.get()


def check_step(step) -> str:
    """*step* if it is a usable step name, else a ``ValueError`` saying why."""
    if not isinstance(step, str) or not step.strip():
        raise ValueError(f"step= must be a non-empty string; got {step!r}")
    if len(step) > STEP_MAX_LEN:
        raise ValueError(f"step= is longer than {STEP_MAX_LEN} characters")
    return step.strip()


def set_ambient_step(step: "str | None") -> "str | None":
    """Set (or, with ``None``/empty, clear) the step name for later runs on
    this thread — the cross-language entry point (MATLAB cannot use ``with``;
    ``+scidb/for_each.m`` sets it around one call and clears it after)."""
    value = check_step(step) if step else None
    _current_step.set(value)
    return value


class run_step:
    """``with run_step("filter"): ...`` — name every run started inside."""

    def __init__(self, step: str):
        self.step = check_step(step)
        self._token = None

    def __enter__(self):
        self._token = _current_step.set(self.step)
        return self

    def __exit__(self, *exc):
        if self._token is not None:
            _current_step.reset(self._token)
        return False


# The output NAMES of the run in progress, position for position with its
# outputs= (a GUI run of a Python node whose ports are declared on the node,
# .claude/plan-python-output-ports.md). Recorded on
# ``_run_outputs.output_params`` like a MATLAB signature's names, so history
# maps each named output to its variable by name. Ambient for the same reason
# as the step: set by whoever starts the run, read where it is recorded.
_current_output_names: _contextvars.ContextVar["list[str] | None"] = _contextvars.ContextVar(
    "scidb_run_output_names", default=None
)


def current_output_names() -> "list[str] | None":
    """The declared output names of the run in progress, or ``None``."""
    return _current_output_names.get()


class run_output_names:
    """``with run_output_names(["mean", "peak"]): for_each(...)``: name the
    outputs of every run started inside, in ``outputs=`` order."""

    def __init__(self, names):
        self.names = [str(n) for n in names or []] or None
        self._token = None

    def __enter__(self):
        self._token = _current_output_names.set(self.names)
        return self

    def __exit__(self, *exc):
        if self._token is not None:
            _current_output_names.reset(self._token)
        return False


# ---------------------------------------------------------------------------
# The stored shape (read contract)
# ---------------------------------------------------------------------------
# The GUI writes most statements (scistack_gui.stores.intent_store), but the
# table is scidb's: declared in scidb.store.tables (created on every writable open,
# so scidb never reads a table only the GUI creates -- design review 07, G4),
# and its ROW SHAPE is this module's: the columns are Statement's fields.
# Naming them here is what lets scidb's own inspector read the table back
# without importing the GUI — a store that scidb could not read would
# make "why does the data not reflect the canvas" unanswerable from the CLI.

INTENT_TABLE = INTENT.name
INTENT_COLUMNS = (
    "subject_kind",
    "subject_ref",
    "scope",
    "aspect",
    "aspect_key",
    "value_json",
    "origin",
    "stated_at",
)


def statements_from_rows(rows: Iterable[tuple]) -> list[Statement]:
    """Rows in ``INTENT_COLUMNS`` order → statements, skipping bookkeeping
    rows and anything malformed (logged, never raised — a bad row must not
    take the readable ones with it)."""
    out: list[Statement] = []
    for row in rows:
        try:
            kind, ref, scope, aspect, key, raw, origin, stated_at = row
        except (TypeError, ValueError):
            logger.warning("[intent] malformed intent row: %r", row)
            continue
        if kind not in SUBJECT_KINDS:
            continue  # migration markers and the like
        try:
            value = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            logger.warning("[intent] unparseable value on %s/%s: %r", kind, ref, raw)
            continue
        try:
            out.append(
                Statement(
                    subject_kind=kind,
                    subject_ref=ref,
                    aspect=aspect,
                    value=normalize(aspect, value),
                    key=key or None,
                    scope=scope or GLOBAL_SCOPE,
                    surface=origin,
                    stated_at=stated_at,
                )
            )
        except IntentError as exc:
            logger.warning("[intent] skipping row: %s", exc)
    return out


def fetch_intent_rows(duck, sql: str, params=None) -> list:
    """Run a read against the intent store — THE one place that decides what
    a failed read means (cleanup-audit F1).

    A table that does not exist yet (a database no GUI has opened) is a real
    answer: nothing has been stated, ``[]``. ANY other failure — a lock held
    by another process, a closed connection, a bad query — raises. It used to
    return ``[]`` too, and "the store could not be read" then looked exactly
    like "the user stated nothing": wiring, hides and pending values vanished
    from the canvas for as long as the lock lasted, with no message.
    """
    from scidb.provenance.query import _shared_read

    args = list(params or [])
    try:
        # Read once per question inside a current_record_snapshot: resolving
        # each node asked the same ones again (177 reads per canvas build,
        # 2026-12-23). Rows, not Statements, so no caller shares a value.
        return _shared_read(duck, "intent", (sql, tuple(args)), lambda: duck.fetchall(sql, args))
    except Exception as exc:
        if is_missing_table(exc):
            logger.debug("[intent] store not created yet: %s", exc)
            return []
        logger.error(
            "[intent] could not read the intent store (%s: %s) — refusing to "
            "treat that as 'nothing stated'",
            type(exc).__name__,
            exc,
        )
        raise


def is_missing_table(exc: Exception) -> bool:
    """DuckDB's "Table with name X does not exist" (a CatalogException)."""
    try:
        import duckdb
    except ImportError:  # pragma: no cover - duckdb is a hard dependency
        return False
    return isinstance(exc, duckdb.CatalogException) and "does not exist" in str(exc)


def load_statements_sql(duck, *, aspect: str | None = None) -> list[Statement]:
    """Read the store through any object with ``fetchall(sql, params)`` —
    ``[]`` when the table does not exist (a database no GUI has opened);
    any other failure raises (:func:`fetch_intent_rows`)."""
    cols = ", ".join(INTENT_COLUMNS)
    sql = f"SELECT {cols} FROM {INTENT_TABLE}"
    params: list = []
    if aspect:
        sql += " WHERE aspect = ?"
        params.append(aspect)
    return statements_from_rows(fetch_intent_rows(duck, sql, params))
