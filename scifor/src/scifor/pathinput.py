"""Path template input for for_each."""

import copy
import json
import os
import re
import string as _string
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from scistacklog import Log

from .project.machine import expand_roots, is_relative, path_below, root_name, unresolvable_here
from .project.root import project_root

#: ``{directory: (mtime_ns, sorted entries)}`` — directory listings shared by
#: every PathInput in the process.
#:
#: MODULE-LEVEL on purpose (2026-09-22). It lived on the instance, and the
#: canvas rebuilds PathInput objects from their stored specs on every refresh,
#: so the cache was born empty every single time: ``0 served from the listing
#: cache`` on all 79 walks of one session, ~344 network directory reads per
#: refresh and ~3 s of a 5.7–21 s ``get_pipeline``. The instance docstring
#: already said the memo belonged above the walk; this is above the *object*,
#: which is where the reuse actually is.
#:
#: Safe to share because every entry is validated against the directory's
#: mtime on read — a stale listing cannot be served, only re-read. The cost of
#: sharing is one ``stat`` per directory per walk, which is what the instance
#: cache paid too.
#:
#: Unbounded by design: it holds one small list per directory a template has
#: ever walked, and a process that walks enough directories for that to matter
#: has a much larger problem. ``clear_listing_cache()`` exists for tests and
#: for the "I just changed the filesystem" case.
_DIR_CACHE: dict[str, tuple[int, list[str]]] = {}

#: A listing whose directory mtime is this recent is read but NOT cached
#: ("racily clean", as git calls it; 2026-11-21). File timestamps come from a
#: coarse clock (one kernel tick, ~4 ms on Linux; 1–2 s on HFS+/FAT/exFAT), so
#: a directory changed in the same tick as our read keeps the mtime we stored,
#: and the mtime check would serve the stale listing until the directory
#: changed again: a new subject folder invisible for good. Two seconds covers
#: the coarsest common filesystem. The cost is only that a directory touched in
#: the last two seconds is re-read on each walk.
_RACY_WINDOW_NS = 2_000_000_000


def validate_path_input_name(name: Any) -> str:
    """*name* as a PathInput name, or ``ValueError``.

    A non-empty string with no surrounding whitespace. The one rule, used by
    the constructor and by anything that rebuilds a PathInput from stored
    data.
    """
    if not isinstance(name, str) or not name.strip():
        raise ValueError(
            "PathInput requires a non-empty name=, e.g. "
            "PathInput('{subject}/data.csv', name='RawData'). The name is the "
            f"PathInput's identity; the template is only where to look (got {name!r})."
        )
    if name != name.strip():
        raise ValueError(f"PathInput name {name!r} has leading/trailing whitespace")
    return name


def path_input_key(name: str) -> str:
    """The identity key of the PathInput named *name* — what
    :meth:`PathInput.to_key` returns. THE one spelling: scidb derives the key
    of a stored spec through this, so forward and backward agree by
    construction."""
    return json.dumps({"__type": "PathInput", "name": name})


# Every field PathInput.to_spec() can write; PathInput.from_spec() reads
# exactly these and refuses any other.
_SPEC_FIELDS = (
    "__type", "name", "template", "root_folder", "regex", "aliases", "key_regex",
)


def key_regex_pattern_error(pattern: Any) -> "str | None":
    """Why *pattern* cannot be a ``key_regex`` fragment, or ``None``.

    THE one check, used by the constructor, the entities-file reader and the
    GUI's live validation. The fragment is spliced into a named group inside
    a ``fullmatch``, so it must be a string that compiles and has no
    capturing group of its own (one would shift every group after it; use
    ``(?:...)``). Anchors are unnecessary — the whole entry name must match.
    """
    if not isinstance(pattern, str) or not pattern:
        return f"pattern must be a non-empty string, got {pattern!r}"
    try:
        compiled = re.compile(pattern)
    except re.error as exc:
        return f"pattern {pattern!r} does not compile: {exc}"
    if compiled.groups:
        return (
            f"pattern {pattern!r} has a capturing group; write (?:...) instead"
        )
    return None


try:  # Python 3.11+
    from re import _parser as _regex_parser
except ImportError:  # pragma: no cover - Python 3.10
    import sre_parse as _regex_parser  # type: ignore[no-redef]


def key_regex_is_digit_only(pattern: Any) -> bool:
    """Whether the ``key_regex`` fragment *pattern* can only match digits.

    ``\\d+``, ``[0-9]{3}``, ``\\d+|\\d{2}`` and ``(?:\\d)+`` can; ``[A-Za-z]+``,
    ``.+``, ``\\w+`` and ``R2_\\d{3}`` cannot. The GUI uses it to declare a
    key ``numeric`` when such a regex is saved for an undeclared key
    (``docs/claude/schema-key-types.md``). Walks the parsed regex and answers
    False for anything it does not recognize, so an unusual pattern is never
    mistaken for a numeric one.
    """
    if key_regex_pattern_error(pattern) is not None:
        return False
    p = _regex_parser
    digits = range(ord("0"), ord("9") + 1)
    repeats = {p.MAX_REPEAT, p.MIN_REPEAT}
    if hasattr(p, "POSSESSIVE_REPEAT"):
        repeats.add(p.POSSESSIVE_REPEAT)

    def in_set(items) -> bool:
        for op, av in items:
            if op is p.LITERAL:
                if av not in digits:
                    return False
            elif op is p.RANGE:
                if av[0] not in digits or av[1] not in digits:
                    return False
            elif op is p.CATEGORY:
                if av is not p.CATEGORY_DIGIT:
                    return False
            else:  # NEGATE and anything else
                return False
        return True

    def walk(sub) -> bool:
        for op, av in sub:
            if op is p.LITERAL:
                if av not in digits:
                    return False
            elif op is p.IN:
                if not in_set(av):
                    return False
            elif op in repeats:
                if not walk(av[2]):
                    return False
            elif op is p.SUBPATTERN:
                if not walk(av[-1]):
                    return False
            elif op is p.BRANCH:
                if not all(walk(branch) for branch in av[1]):
                    return False
            elif getattr(p, "ATOMIC_GROUP", None) is not None and op is p.ATOMIC_GROUP:
                if not walk(av):
                    return False
            elif op is p.AT:
                continue  # an anchor matches no character
            else:
                return False
        return True

    try:
        return walk(_regex_parser.parse(pattern))
    except Exception:  # noqa: BLE001 - unrecognized structure means "no"
        return False


def matlab_error_id(message: str) -> str:
    """The MATLAB error identifier for a failed load, from its message
    (``matched no files`` / ``matched N files``). The one rule for
    ``PathInput.m``'s own ``load`` and for the per-combo paths MATLAB's loop
    gets from ``scifor.matlab_loop``."""
    if "matched no files" in message:
        return "scifor:PathInput:NoMatch"
    if "matched" in message and "files" in message:
        return "scifor:PathInput:MultipleMatches"
    return "scifor:PathInput:LoadError"


def clear_listing_cache() -> None:
    """Forget every cached directory listing."""
    _DIR_CACHE.clear()


def split_template_location(template: str) -> "tuple[str, str]":
    """Split *template* into ``(location, rest)``: the leading folders that say
    WHERE the files are on this machine, and the part that says WHICH files.

    The anchor of an absolute template (POSIX `/`, a Windows drive `Y:`, a UNC
    `\\\\server\\share`) and the placeholder-free folders after it are the
    location. A relative template has none. A fully literal path keeps its
    last segment (the file name) as *rest*. Same anchoring rule as
    ``PathInput._root_and_segments`` (the one that resolves it).
    """
    normalised = template.replace("\\", "/")
    segments = [s for s in normalised.split("/") if s]
    if normalised.startswith("//") and len(segments) >= 2:
        anchor, segments = "//" + segments[0] + "/" + segments[1], segments[2:]
    elif normalised.startswith("/"):
        anchor = "/"
    elif segments and re.fullmatch(r"[A-Za-z]:", segments[0]):
        anchor, segments = segments[0], segments[1:]
    else:
        return "", template
    cut = next((i for i, s in enumerate(segments) if "{" in s), max(len(segments) - 1, 0))
    location = "/".join([anchor.rstrip("/"), *segments[:cut]]) or "/"
    return location, "/".join(segments[cut:])


def place_template(
    template: str, root_folder: "str | None", project: "Path | str | None"
) -> "tuple[str, str | None]":
    """``(template, folder)``: *folder* is where the files are, None for the
    project folder. The full path is always ``folder + template``: a root folder
    never moves into the template. A folder inside *project* is written from it
    (``data``); a ``{name}/...`` root is kept as it is. Only an absolute
    template, which has no separate root, is split into the two.

    A comparison of text, so an exporter's folders can be placed on another
    system."""
    location, rest = split_template_location(template)
    folder = location or root_folder
    if not folder:
        return template, None
    if root_name(folder) is not None or project is None:
        return rest, folder
    if is_relative(folder):
        parts = [p for p in folder.replace("\\", "/").split("/") if p not in ("", ".")]
        return rest, "/".join(parts) or None
    inside = path_below(folder, project)
    return rest, (folder if inside is None else inside or None)


def _expects_file(segment: str) -> bool:
    """Heuristic: does this LAST path segment's template text look like a
    file (has a literal ``.ext``-style suffix) rather than a directory?

    Operates on the raw segment text, placeholders and all —
    ``Path(...).suffix`` only cares about the trailing ``.something``, so
    a placeholder immediately before the dot doesn't matter:
    ``{subject}.csv`` and ``report_{year}.csv`` both read as file-like via
    their literal ``.csv``; a bare ``{subject}`` (no literal suffix at
    all) reads as directory-like. This is what lets the LAST segment's
    filesystem match be restricted to files-only or directories-only —
    every other segment is already directory-only by construction (an
    intermediate path component the walker descends into).
    """
    return bool(Path(segment).suffix)


def _matches_kind(path: Path, expects_file: bool) -> bool:
    """True if *path* is the filesystem kind (file/directory) implied by
    ``_expects_file``."""
    return path.is_file() if expects_file else path.is_dir()


def _numeric_like(value: Any) -> bool:
    """True when *value* denotes an integer regardless of representation.

    Covers Python ints, integral floats (MATLAB doubles cross the bridge as
    ``1.0``), and digit strings (the MATLAB wrapper's ``num2str`` marshaling
    produces ``"1"``).  Bools are excluded — ``True`` is not the number 1 in
    a filename.
    """
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return value.is_integer()
    if isinstance(value, str):
        return value.isdigit()
    return False


class PathInput:
    """
    Resolve a path template using iteration metadata.

    Works as an input to for_each: on each iteration, .load() substitutes
    the current metadata values into the template and returns the resolved
    file path.  The user's function receives the path and handles file
    reading itself.

    Args:
        path_template: A format string with {key} placeholders, e.g.
                      "{subject}/trial_{trial}.mat"
        root_folder: Optional root directory.  If provided, paths are
                    resolved relative to it.  If None and the template is
                    a relative path, the root it was bound to
                    (:meth:`bound_to`, what ``for_each(project_root=)``
                    does) is used, else :func:`project_root` (the pinned
                    root, else the current working directory).
        aliases: Optional ``{key: {canonical: [spelling, ...]}}`` map so a
                schema key can have multiple on-disk spellings that all mean
                one canonical value, e.g.
                ``{"session": {"BL": ["Baseline", "1. Baseline"]}}`` — a
                ``{session}`` folder spelled "Baseline" resolves as "BL" and
                vice versa. Match-only: never affects how a path is written,
                only how it's found (``load()``) or reported (``discover()``).
        key_regex: Optional ``{key: pattern}`` map overriding the default
                greedy ``[^/\\]+`` capture used for ``{key}`` when building
                ``discover()``'s matching regex. Needed when two placeholders
                are adjacent with no delimiter between them (e.g.
                ``"{speed}{trial}"``) — without a literal to anchor the
                split, greedy backtracking hands everything but the last
                character to the first placeholder. Declaring
                ``key_regex={"speed": r"[A-Za-z]+", "trial": r"\d+"}``
                resolves the ambiguity explicitly. *pattern* is a raw regex
                fragment (no capturing group) substituted into the named
                group scifor builds internally; unrelated keys and
                delimiter-separated segments are unaffected. On an aliased
                key, the declared spellings also match (then canonicalize).

    Example:
        for_each(
            process_file,
            inputs={
                "filepath": PathInput("{subject}/trial_{trial}.mat",
                                      root_folder="/data"),
            },
            outputs=[ProcessedSignal],
            subject=[1, 2, 3],
            trial=[0, 1, 2],
        )
    """

    def __init__(
        self,
        path_template: str,
        *,
        name: str,
        root_folder: str | Path | None = None,
        aliases: "dict[str, dict[str, list[str]]] | None" = None,
        key_regex: "dict[str, str] | None" = None,
        regex: bool = False,
    ):
        # Everything after the template is keyword-only (2026-11-12): the
        # same spelling as MATLAB's name-value pairs and the TOML fields, so
        # one call reads the same on every surface.
        self.path_template = path_template
        self.root_folder = Path(root_folder) if root_folder is not None else None
        self.regex = bool(regex)
        # The NAME is the PathInput's identity (2026-09-25): `to_key()` is the
        # name alone, so the template and root_folder — where the files are on
        # THIS machine — never reach a call id, an invocation id or a record
        # id. Moving the data, or running on another computer, changes nothing;
        # two differently named PathInputs never share an invocation. Required,
        # in scripts as in declarations, so there is no fallback to a path.
        self.name: str = validate_path_input_name(name)
        self.__name__ = f"PathInput({self.name!r})"
        # Numeric-fallback caches (see load()): learned zero-pad width per
        # placeholder key, and per-directory listings validated by mtime.
        self._pad_width: dict[str, int] = {}
        # The root a relative template resolves against when this object was
        # bound to one (bound_to); None falls back to the process-wide
        # scifor.project.root.project_root(). Resolution only: never identity.
        self._project_root: "Path | None" = None
        # Listing-cache counters, reported by discover(): how many directories
        # a walk actually read from disk vs. served from a still-valid listing.
        # The cache ITSELF is module-level (`_DIR_CACHE`) — see there.
        self._dir_cache_reads = 0
        self._dir_cache_hits = 0
        # Reads too recent to cache (see _RACY_WINDOW_NS); a subset of reads.
        self._dir_cache_racy = 0
        # Where the last discover() walk stopped; read by _log_zero_result.
        self._deepest_miss: "dict | None" = None
        # _root_dir() says once per PathInput why root_folder names nothing here.
        self._root_unresolvable_logged = False
        self.aliases = aliases or {}
        self._alias_reverse = self._build_alias_reverse(self.aliases)
        self.key_regex = self._validate_key_regex(key_regex or {})
        for key in sorted(set(self.key_regex) & set(self._alias_reverse)):
            Log.info(
                "[pathinput] %r: {%s} matches pattern %r or the alias "
                "spelling(s) %s, then canonicalizes through the aliases",
                self.name,
                key,
                self.key_regex[key],
                sorted(self._alias_reverse[key]),
                layer="scifor",
            )

    def _build_alias_reverse(
        self, aliases: "dict[str, dict[str, list[str]]]"
    ) -> "dict[str, dict[str, str]]":
        """Validate and flatten ``aliases`` into ``key -> {spelling: canonical}``.

        The canonical value is always an implicit valid spelling of itself
        (no need to list it in its own alias list). Raises ``ValueError`` for
        an alias key that isn't a template placeholder, or a spelling
        (including a canonical acting as its own spelling) claimed by two
        different canonicals for the same key.
        """
        placeholder_set = set(self.placeholder_keys())
        reverse: dict[str, dict[str, str]] = {}
        for key, canon_map in aliases.items():
            if key not in placeholder_set:
                raise ValueError(
                    f"PathInput aliases key {key!r} is not a placeholder in "
                    f"template {self.path_template!r}"
                )
            key_reverse: dict[str, str] = {}
            for canonical, spellings in canon_map.items():
                for spelling in (canonical, *spellings):
                    existing = key_reverse.get(spelling)
                    if existing is not None and existing != canonical:
                        raise ValueError(
                            f"PathInput aliases for key {key!r}: spelling "
                            f"{spelling!r} is ambiguous between canonical "
                            f"values {existing!r} and {canonical!r}"
                        )
                    key_reverse[spelling] = canonical
            reverse[key] = key_reverse
        return reverse

    def _validate_key_regex(self, key_regex: "dict[str, str]") -> "dict[str, str]":
        """Validate ``key_regex``: every key a template placeholder, every
        pattern accepted by :func:`key_regex_pattern_error`."""
        placeholder_set = set(self.placeholder_keys())
        for key, pattern in key_regex.items():
            if key not in placeholder_set:
                raise ValueError(
                    f"PathInput key_regex key {key!r} is not a placeholder in "
                    f"template {self.path_template!r}"
                )
            error = key_regex_pattern_error(pattern)
            if error is not None:
                raise ValueError(f"PathInput key_regex for {key!r}: {error}")
        return dict(key_regex)

    def _key_pattern(self, key: str) -> str:
        """The regex fragment that captures an UNBOUND ``{key}``.

        ``key_regex[key]`` when declared, else the default ``[^/\\]+``. An
        aliased key with a declared pattern also accepts every declared
        spelling literally (2026-10-21, user decision): aliases ARE on-disk
        spellings, so a ``session = '\\d{2}'`` pattern must not drop a
        ``Baseline`` folder declared as an alias of ``BL``. The match is then
        canonicalized by the alias map, as before — regex first, alias second.
        """
        pattern = self.key_regex.get(key)
        if pattern is None:
            return r"[^/\\]+"
        spellings = sorted(self._alias_reverse.get(key, {}), key=lambda s: (-len(s), s))
        if not spellings:
            return pattern
        return "(?:" + "|".join([pattern, *(re.escape(s) for s in spellings)]) + ")"

    def bound_to(self, root: "str | Path | None") -> "PathInput":
        """A copy that resolves relative templates against *root* instead of
        the process-wide project root; ``self`` when *root* is None.

        How a caller that knows its project (``for_each(project_root=...)``)
        says so without pinning a global: two copies bound to two roots
        resolve independently in one process. Identity is untouched --
        ``to_key()``/``to_spec()`` are the same as the original's, and
        ``root_folder`` (an absolute template base, part of the spec) still
        wins over the bound root.
        """
        if root is None:
            return self
        clone = copy.copy(self)
        clone._project_root = Path(root).resolve()
        # Learned zero-pad widths describe the files under ONE root.
        clone._pad_width = dict(self._pad_width)
        Log.debug(
            "[pathinput] %r bound to project root %s", self.name, clone._project_root,
            layer="scifor",
        )
        return clone

    def _base_root(self) -> Path:
        """Where a relative template resolves: the bound root, else
        ``scifor.project.root.project_root()``."""
        return self._project_root if self._project_root is not None else project_root()

    def to_key(self) -> str:
        """The IDENTITY of this PathInput: its name, as a JSON string.

        What version keys, call ids, invocation ids and the skip gate all
        hash. Deliberately path-free — see ``__init__``. The full spec is
        :meth:`to_spec`.
        """
        return path_input_key(self.name)

    def to_spec(self) -> str:
        """The full DESCRIPTION of this PathInput as a JSON string — name,
        template, root_folder and the matching options.

        Stored on the PathInput's provenance record so history can show and
        re-discover it, but never hashed: see :meth:`to_key`. ``regex``,
        ``aliases`` and ``key_regex`` are only included when non-default.
        """
        payload: dict = {
            "__type": "PathInput",
            "name": self.name,
            "template": self.path_template,
            "root_folder": str(self.root_folder)
            if self.root_folder is not None
            else None,
        }
        if self.regex:
            payload["regex"] = True
        if self.aliases:
            payload["aliases"] = self.aliases
        if self.key_regex:
            payload["key_regex"] = self.key_regex
        return json.dumps(payload)

    @classmethod
    def from_spec(cls, spec: "str | dict") -> "PathInput":
        """Rebuild a PathInput from :meth:`to_spec` — its exact inverse.

        The ONE reader of the spec. Every hand-off that crosses a boundary
        (the MATLAB bridge, both ways) ships ``to_spec()`` and rebuilds here,
        so a matching option cannot be dropped in transit. Before 2026-10-21
        the bridge copied name/template/root_folder/regex field by field and
        lost ``aliases`` and ``key_regex``: a ``Baseline`` folder holding
        ``*_BL_*`` files discovered 0 combos on a MATLAB run while a Python
        run of the same declaration found them all.

        An unknown field raises rather than being ignored, so a field added
        to :meth:`to_spec` without a reader here fails loudly.
        """
        payload = json.loads(spec) if isinstance(spec, str) else dict(spec)
        if not isinstance(payload, dict) or payload.get("__type") != "PathInput":
            raise ValueError(f"not a PathInput spec: {spec!r}")
        unknown = set(payload) - set(_SPEC_FIELDS)
        if unknown:
            raise ValueError(
                f"PathInput spec has unknown field(s) {sorted(unknown)}; "
                f"from_spec reads {sorted(_SPEC_FIELDS)}"
            )
        return cls(
            payload["template"],
            root_folder=payload.get("root_folder"),
            regex=bool(payload.get("regex", False)),
            aliases=payload.get("aliases"),
            key_regex=payload.get("key_regex"),
            name=payload["name"],
        )

    def load(self, db=None, **metadata: Any) -> Path:
        """Resolve the template with the given metadata and return the path.

        Args:
            db: Accepted for compatibility with for_each's uniform db= passthrough.
                Ignored since PathInput resolves file paths, not database records.
            **metadata: Template substitution values.

        Substitution is literal — only ``{key}`` patterns where ``key`` is
        one of the metadata names get replaced.  Anything else (e.g. a
        regex quantifier like ``{0,2}``) passes through untouched, which
        keeps the regex= path safe and matches MATLAB's ``strrep``
        semantics so the two layers stay in sync.

        When ``regex=True`` was passed at construction, the final path
        segment is then treated as a regular expression rather than a
        literal filename.  The last segment is matched against
        ``^pattern$`` over the files (not directories) in the parent
        directory.  Exactly one file must match — zero matches raise
        ``FileNotFoundError`` and multiple matches raise ``RuntimeError``.

        Zero-padded numeric filenames are handled natively in non-regex
        mode: when the literally-resolved path does not exist and at least
        one metadata value is numeric-like (int, integral float, or digit
        string), the template is re-matched against the filesystem with
        each numeric placeholder matching any digit run of equal integer
        value — so ``trial=1`` finds ``6MWT-001.mat``.  Exactly one such
        match is returned; multiple numerically-equal matches raise
        ``RuntimeError``; zero matches fall back to returning the literal
        path unchanged (preserving the historical non-checking behavior).
        """
        return self.load_with_captures(metadata)[0]

    def load_with_captures(
        self,
        metadata: dict,
        db=None,
        numeric_match: "set | None" = None,
        report: str = "all",
    ) -> "tuple[Path, dict[str, str]]":
        """Resolve like ``load(**metadata)`` and report spelling resolutions.

        Returns ``(path, resolutions)`` where *resolutions* maps each
        metadata key whose on-disk spelling differs from ``str(value)`` —
        i.e. the numeric or alias fallback bridged spellings, e.g.
        ``trial=1`` matching ``6MWT-001.mat`` yields ``{"trial": "001"}``,
        and ``session="BL"`` matching a ``Baseline`` folder (declared via
        ``aliases={"session": {"BL": ["Baseline"]}}``) yields
        ``{"session": "Baseline"}``.  Empty when the literal path resolved,
        no match was found, or in regex mode.

        Args:
            metadata: Template substitution values (dict form of load()'s
                kwargs).
            db: Accepted and ignored, mirroring load().
            numeric_match: Keys eligible for the numeric-equivalence
                fallback.  ``None`` (default) means every numeric-like key,
                matching load()'s behavior.  Callers that consider a key's
                spelling semantically significant (e.g. scidb's
                string-declared schema keys) exclude it here so it only ever
                matches literally.
            report: ``"all"`` (default) reports every bridged spelling;
                ``"numeric"`` reports only numeric-equivalence bridges
                (``1`` -> ``"001"``), leaving out alias bridges. This module
                owns which kind a bridge was (for a key that is both numeric
                and aliased, a digits capture is numeric and a declared
                spelling is an alias, see ``_fallback_segment_regex``),
                so scidb's zero-padding policy asks for ``"numeric"`` rather
                than guessing: an alias spelling is a DECLARED equivalence,
                never an ambiguous one.
        """
        if report not in ("all", "numeric"):
            raise ValueError(f"report must be 'all' or 'numeric', got {report!r}")
        resolved_str = self.path_template
        for key, value in metadata.items():
            resolved_str = resolved_str.replace("{" + key + "}", str(value))
        resolved_path = Path(resolved_str)

        if not self.regex:
            literal = self._absolutize(resolved_path)
            if literal.exists():
                return literal, {}

            numeric_keys = {
                k: int(v)
                for k, v in metadata.items()
                if _numeric_like(v) and (numeric_match is None or k in numeric_match)
            }
            alias_keys: "dict[str, tuple[dict[str, str], str]]" = {}
            for k, v in metadata.items():
                key_reverse = self._alias_reverse.get(k)
                if key_reverse is None:
                    continue
                canonical = key_reverse.get(str(v))
                if canonical is not None:
                    alias_keys[k] = (key_reverse, canonical)
            if not numeric_keys and not alias_keys:
                return literal, {}

            # Shortcut: re-render with previously learned pad widths and
            # try a single stat before scanning any directory.  Aliases have
            # no width cache, so this only ever short-circuits the numeric
            # side.
            padded, spellings = self._padded_literal(metadata, numeric_keys)
            if padded is not None and padded != literal and padded.exists():
                resolutions = {
                    k: sp for k, sp in spellings.items() if sp != str(metadata[k])
                }
                Log.debug(
                    "pathinput_numeric_fallback: pad-width cache hit: %s "
                    "(resolved spellings: %s)",
                    padded,
                    resolutions,
                    layer="scifor",
                )
                return padded, resolutions

            Log.debug(
                "pathinput_fallback: literal path missing, scanning for a "
                "numeric- or alias-equivalent match: %s",
                literal,
                layer="scifor",
            )
            matches = self._fallback_scan(metadata, numeric_keys, alias_keys)
            if len(matches) == 1:
                path, bindings = matches[0]
                for key, captured in bindings.items():
                    # An alias spelling ("Baseline") teaches no pad width.
                    if key in numeric_keys and captured.isdigit():
                        self._pad_width[key] = len(captured)
                resolutions = {
                    k: cap
                    for k, cap in bindings.items()
                    if cap != str(metadata[k])
                    and (report == "all" or (k in numeric_keys and cap.isdigit()))
                }
                Log.debug(
                    "pathinput_fallback: matched %s (captures: %s, numeric "
                    "keys: %s, alias keys: %s, report=%s)",
                    path,
                    bindings,
                    sorted(numeric_keys),
                    sorted(alias_keys),
                    report,
                    layer="scifor",
                )
                return path.resolve(), resolutions
            if len(matches) > 1:
                names = ", ".join(sorted(str(p) for p, _ in matches))
                raise RuntimeError(
                    f"PathInput fallback matched {len(matches)} files "
                    f"for template {self.path_template!r} with metadata "
                    f"{metadata!r}: {names}"
                )
            Log.debug(
                "pathinput_fallback: no numeric- or alias-equivalent match, "
                "returning literal path %s",
                literal,
                layer="scifor",
            )
            return literal, {}

        # regex=True: treat the last segment as a regex.  Split on '/'
        # only — backslashes belong to the regex pattern (e.g. ``\d``,
        # ``\.``) and must not be confused with Windows path separators.
        # Templates that need Windows-style directories should use '/'.
        if "/" in resolved_str:
            dir_part, pattern = resolved_str.rsplit("/", 1)
        else:
            dir_part, pattern = "", resolved_str

        root_dir = self._root_dir()
        if Path(dir_part).is_absolute():
            dir_path = Path(dir_part)
        elif root_dir is not None:
            dir_path = root_dir / dir_part if dir_part else root_dir
        else:
            dir_path = (
                self._base_root() / dir_part if dir_part else self._base_root()
            )
        dir_path = dir_path.resolve()

        try:
            entries = [e for e in dir_path.iterdir() if e.is_file()]
        except OSError:
            entries = []

        matches = [e for e in entries if re.fullmatch(pattern, e.name)]

        if not matches:
            raise FileNotFoundError(
                f"PathInput regex pattern {pattern!r} matched no files in {dir_path}"
            )
        if len(matches) > 1:
            names = ", ".join(sorted(m.name for m in matches))
            raise RuntimeError(
                f"PathInput regex pattern {pattern!r} matched {len(matches)} files "
                f"in {dir_path}: {names}"
            )
        return matches[0].resolve(), {}

    def _root_dir(self) -> "Path | None":
        """``root_folder`` as a folder on THIS machine, or None.

        A leading machine root (``{lab}/raw``) is expanded through
        ``~/.scistack/machine.toml`` (``scifor.project.machine`` owns the
        grammar and the file). ``root_folder`` itself keeps what was written,
        so ``to_spec()``, the GUI and the entities file stay portable; only
        file lookup goes through here. A value that cannot name anything here
        (an unmapped root, another system's absolute path) is returned as
        written: the lookup then finds nothing, as for any missing folder,
        and one WARN says why. A relative one (``data``) is in the project
        folder.
        """
        if self.root_folder is None:
            return None
        raw = str(self.root_folder)
        expanded = expand_roots(raw)
        reason = unresolvable_here(raw)
        if reason is not None and not self._root_unresolvable_logged:
            self._root_unresolvable_logged = True
            Log.warn(
                "PathInput %r: root_folder %r cannot be found on this machine: %s",
                self.name, raw, reason, layer="scifor",
            )
        elif expanded != raw:
            Log.debug(
                "PathInput %r: root_folder %r -> %r", self.name, raw, expanded,
                layer="scifor",
            )
        if is_relative(expanded):
            return Path(os.path.normpath(self._base_root() / expanded.replace("\\", "/")))
        return Path(expanded)

    def data_folder(self) -> "str | None":
        """The folder on this machine the files are looked for in, or None
        when that is the project folder (or a folder inside it): the usual
        case, which has no location to state."""
        located = split_template_location(self.path_template)[0]
        root_dir = self._root_dir()
        if located:
            folder = located
        elif root_dir is not None:
            folder = str(root_dir)
        else:
            return None
        if unresolvable_here(folder) is None:
            path = Path(folder)
            if path.is_absolute() and path.is_relative_to(self._base_root()):
                return None
        return folder

    def folder_text(self) -> str:
        """Where the files are, as a log line or a message says it: the name
        and the real folder, ``{lab_data} -> /Volumes/lab/data``."""
        folder = self.data_folder()
        if folder is None:
            return "in the project folder"
        written = str(self.root_folder) if self.root_folder is not None else ""
        if root_name(written) is None:
            return folder
        if unresolvable_here(written) is not None:
            return f"{written} -> not set on this computer"
        return f"{written} -> {folder}"

    def _absolutize(self, resolved_path: Path) -> Path:
        """Anchor a substituted template path exactly like the historical
        non-regex resolution: root_folder, else project root, else as-is."""
        root_dir = self._root_dir()
        if root_dir is not None:
            return (root_dir / resolved_path).resolve()
        if not resolved_path.is_absolute():
            return (self._base_root() / resolved_path).resolve()
        return resolved_path.resolve()

    def _padded_literal(
        self, metadata: dict, numeric_keys: dict
    ) -> "tuple[Path | None, dict[str, str]]":
        """Render the template with cached zero-pad widths applied to numeric
        keys.  Returns ``(path, spellings)`` where *spellings* maps each
        numeric key to the text substituted for it; ``(None, {})`` when no
        width has been learned yet."""
        if not any(k in self._pad_width for k in numeric_keys):
            return None, {}
        rendered = self.path_template
        spellings: dict[str, str] = {}
        for key, value in metadata.items():
            if key in numeric_keys:
                text = str(numeric_keys[key]).zfill(self._pad_width.get(key, 0))
                spellings[key] = text
            else:
                text = str(value)
            rendered = rendered.replace("{" + key + "}", text)
        return self._absolutize(Path(rendered)), spellings

    def _root_and_segments(self) -> "tuple[Path, list[str]]":
        """Split the template into a walk root and relative segments.

        Shared by ``discover()`` and the fallback scan, mirroring
        the literal resolution's anchoring: an absolute template wins
        (POSIX ``/``, Windows drive ``Y:``, or UNC ``\\\\server\\share``),
        then ``root_folder``, then the project root.
        """
        normalised = self.path_template.replace("\\", "/")
        segments = [s for s in normalised.split("/") if s]
        if normalised.startswith("//") and len(segments) >= 2:
            # UNC path: the share (\\server\share) is the walk root — its
            # components are not listable directories on their own.
            return Path(f"//{segments[0]}/{segments[1]}"), segments[2:]
        if normalised.startswith("/"):
            return Path("/"), segments
        if segments and re.fullmatch(r"[A-Za-z]:", segments[0]):
            return Path(segments[0] + "/"), segments[1:]
        root_dir = self._root_dir()
        if root_dir is not None:
            return root_dir, segments
        return self._base_root(), segments

    def missing_root(self) -> "str | None":
        """Why the folder this input looks in is not on this machine, or None
        when it is there."""
        root, _segments = self._root_and_segments()
        if root.is_dir():
            return None
        absolute = self.root_folder is None or root != self._root_dir()
        written = self.path_template if absolute else str(self.root_folder)
        return f"{written!r}: {unresolvable_here(written) or 'no such folder'}"

    def _fallback_segment_regex(
        self,
        segment: str,
        metadata: dict,
        numeric_keys: dict,
        alias_keys: "dict[str, tuple[dict[str, str], str]]",
    ) -> "tuple[str, list, bool] | None":
        """Compile one template segment for the numeric/alias fallback scan.

        Returns ``(regex, checks, has_fallback)`` where *checks* is a list of
        ``(group_name, key, kind, param)`` constraints — ``kind="numeric"``
        with ``param`` the required int value, ``kind="alias"`` with
        ``param`` a ``(reverse_map, canonical)`` pair the captured text must
        resolve to, or ``kind="numeric_or_alias"`` (a digit-string value
        with declared spellings) with ``param`` ``(int, (reverse_map,
        canonical))``: either an equal number or a declared spelling passes — or ``None`` when the segment cannot be Formatter-parsed
        (caller substitutes it literally, matching load()'s tolerance of
        regex-ish braces).
        """
        try:
            parts = list(_string.Formatter().parse(segment))
        except ValueError:
            return None
        regex = ""
        checks: list = []
        has_fallback = False
        key_counts: dict[str, int] = {}
        for literal, field_name, _, _ in parts:
            if literal:
                regex += re.escape(literal)
            if field_name is None:
                continue
            if field_name in numeric_keys and field_name in alias_keys:
                # A digit-string canonical with declared spellings ("01" ->
                # "Baseline"): the on-disk text may be either a number of the
                # same value OR a declared spelling. A digits-only group never
                # matched the alias folder (MATLAB TestPathInput /
                # TestEntitiesAliases, found 2026-11-02).
                key_counts[field_name] = key_counts.get(field_name, 0) + 1
                count = key_counts[field_name]
                group = field_name if count == 1 else f"{field_name}_{count}"
                regex += f"(?P<{group}>[^/\\\\]+)"
                checks.append((
                    group, field_name, "numeric_or_alias",
                    (numeric_keys[field_name], alias_keys[field_name]),
                ))
                has_fallback = True
            elif field_name in numeric_keys:
                key_counts[field_name] = key_counts.get(field_name, 0) + 1
                count = key_counts[field_name]
                group = field_name if count == 1 else f"{field_name}_{count}"
                regex += f"(?P<{group}>\\d+)"
                checks.append((group, field_name, "numeric", numeric_keys[field_name]))
                has_fallback = True
            elif field_name in alias_keys:
                key_counts[field_name] = key_counts.get(field_name, 0) + 1
                count = key_counts[field_name]
                group = field_name if count == 1 else f"{field_name}_{count}"
                regex += f"(?P<{group}>[^/\\\\]+)"
                checks.append((group, field_name, "alias", alias_keys[field_name]))
                has_fallback = True
            elif field_name in metadata:
                regex += re.escape(str(metadata[field_name]))
            else:
                # Unknown key: literal-resolution leaves "{key}" untouched.
                regex += re.escape("{" + field_name + "}")
        return regex, checks, has_fallback

    def _list_dir(self, directory: Path) -> list[str]:
        """Directory listing memoized per instance, invalidated by mtime.

        Note the mtime check is itself one ``stat`` round-trip per directory,
        so on a network share a warm cache is cheaper than a cold one but not
        free — a re-walk of an unchanged share still touches every directory
        once. Skipping that entirely needs a memo ABOVE the walk (of the
        discovered combos), which is the caller's business; this cache's job is
        to never re-read a listing whose directory has not changed.
        """
        key = str(directory)
        try:
            mtime = directory.stat().st_mtime_ns
        except OSError:
            return []
        cached = _DIR_CACHE.get(key)
        if cached is not None and cached[0] == mtime:
            self._dir_cache_hits += 1
            return cached[1]
        try:
            entries = sorted(os.listdir(directory))
        except OSError:
            return []
        self._dir_cache_reads += 1
        if time.time_ns() - mtime < _RACY_WINDOW_NS:
            # Changed too recently to trust the mtime: a later change within
            # the same timestamp tick would be invisible (see _RACY_WINDOW_NS).
            _DIR_CACHE.pop(key, None)
            self._dir_cache_racy += 1
            Log.debug(
                "[pathinput] %s changed in the last %.1f s; listing not cached",
                key, _RACY_WINDOW_NS / 1e9, layer="scifor",
            )
            return entries
        _DIR_CACHE[key] = (mtime, entries)
        return entries

    def _fallback_scan(
        self,
        metadata: dict,
        numeric_keys: dict,
        alias_keys: "dict[str, tuple[dict[str, str], str]]",
    ) -> "list[tuple[Path, dict[str, str]]]":
        """Walk the template segments matching numeric placeholders by
        integer-equivalence and alias placeholders by declared spelling.
        Returns complete matches as ``(path, captures)`` where *captures*
        maps each fallback key to the raw text found on disk (numeric
        captures are used to learn pad widths; alias captures are the
        resolved on-disk spelling).

        Same file-vs-directory discipline as ``discover()``'s ``_walk``
        (see its docstring): the LAST segment is restricted to files or
        directories per ``_expects_file``, with an unfiltered second pass
        if that finds nothing at all.
        """
        root, segments = self._root_and_segments()
        if not segments:
            return []

        def _substitute_literal(segment: str) -> str:
            for key, value in metadata.items():
                segment = segment.replace("{" + key + "}", str(value))
            return segment

        def _walk(
            current_dir: Path, seg_idx: int, captures: dict, results: list, enforce_kind: bool
        ) -> None:
            segment = segments[seg_idx]
            is_last = seg_idx == len(segments) - 1
            compiled = self._fallback_segment_regex(
                segment, metadata, numeric_keys, alias_keys
            )

            if compiled is None or not compiled[2]:
                # No fallback placeholder in this segment: descend literally.
                candidate = current_dir / _substitute_literal(segment)
                if is_last:
                    if candidate.exists() and (
                        not enforce_kind
                        or _matches_kind(candidate, _expects_file(segment))
                    ):
                        results.append((candidate, dict(captures)))
                elif candidate.is_dir():
                    _walk(candidate, seg_idx + 1, captures, results, enforce_kind)
                return

            regex, checks, _ = compiled
            for entry in self._list_dir(current_dir):
                m = re.fullmatch(regex, entry)
                if m is None:
                    continue
                ok = True
                new_captures = dict(captures)
                for group, key, kind, param in checks:
                    text = m.group(group)
                    if kind == "numeric":
                        if int(text) != param:
                            ok = False
                            break
                    elif kind == "numeric_or_alias":
                        number, (reverse_map, canonical) = param
                        if not (
                            (text.isdigit() and int(text) == number)
                            or reverse_map.get(text) == canonical
                        ):
                            ok = False
                            break
                    else:  # "alias"
                        reverse_map, canonical = param
                        if reverse_map.get(text) != canonical:
                            ok = False
                            break
                    new_captures[key] = text
                if not ok:
                    continue
                entry_path = current_dir / entry
                if is_last:
                    if not enforce_kind or _matches_kind(
                        entry_path, _expects_file(segment)
                    ):
                        results.append((entry_path, new_captures))
                elif entry_path.is_dir():
                    _walk(entry_path, seg_idx + 1, new_captures, results, enforce_kind)

        results: list = []
        _walk(root, 0, {}, results, enforce_kind=True)
        if not results:
            _walk(root, 0, {}, results, enforce_kind=False)
        return results

    def placeholder_keys(self) -> list[str]:
        """Return the list of unique placeholder keys in the template."""
        seen: set[str] = set()
        keys: list[str] = []
        for _, field_name, _, _ in _string.Formatter().parse(self.path_template):
            if field_name is not None and field_name not in seen:
                seen.add(field_name)
                keys.append(field_name)
        return keys

    def never_matches(self, location: "dict[str, Any]") -> "str | None":
        """Why no file of this input can be at *location*, whatever is on disk
        (``"GRpath_6MWT only covers task=6MWT"``), or None when one could be.

        Answered from ``key_regex`` alone, so it holds with the drive
        unplugged. Careful to say None when unsure: a number is tried with
        leading zeros too (trial ``1`` is saved from ``001.xlsx``), and an
        aliased value by each of its spellings.
        """
        for key in self.placeholder_keys():
            value = location.get(key)
            pattern = self.key_regex.get(key)
            if value is None or pattern is None:
                continue
            text = str(value)
            spellings = [text, *(
                s for s, canonical in self._alias_reverse.get(key, {}).items() if canonical == text
            )]
            if text.isdigit():
                spellings += [text.zfill(n) for n in range(len(text) + 1, len(text) + 10)]
            elif re.fullmatch(r"[-+]?\d*\.\d*", text):
                continue  # 1.5 may be written 1.50 on disk
            whole = re.compile(self._key_pattern(key))
            if any(whole.fullmatch(s) for s in spellings):
                continue
            covers = f"{key}={pattern}" if re.fullmatch(r"[\w -]+", pattern) else f"{key} matching {pattern}"
            return f"{self.name} only covers {covers}"
        return None

    def apply_discovery(
        self,
        metadata_iterables: dict,
        user_explicit_keys: "set | None" = None,
        log=None,
        condense_numeric: bool = False,
        key_types: "dict[str, str] | None" = None,
    ) -> "tuple[dict, list[dict] | None]":
        """Fill empty metadata iterables from filesystem discovery.

        Canonical PathInput discovery-orchestration shared by the scidb and
        scifor layers (see scidb.run.foreach Step 3 and scifor.foreach standalone
        resolution).  Runs ``discover()`` and decides how the discovered combos
        relate to the caller-supplied ``metadata_iterables``:

        * **Empty discovery** — nothing on disk matched; returns the iterables
          unchanged with ``discovered_combos=None``.
        * **Case A — no metadata iterables at all**: adopt every discovered key
          with all of its discovered values and return the discovered combos so
          they drive iteration directly.
        * **Case B — keys provided (some may be ``[]``)**: fill each empty
          template key from disk.  If the caller passed an *explicit*
          (non-empty) value for any template key (``user_explicit_keys``), that
          asserts intent — the Cartesian product of the iterables drives
          iteration, so ``discovered_combos=None``.  Otherwise every template
          key was auto-filled from disk, so the discovered combos are returned
          directly to avoid inventing non-existent Cartesian combos (e.g.
          ``{sub1,sub2} x {sessA,sessB}`` producing ``{sub2,sessB}`` when only
          three of the four files exist).

        Args:
            metadata_iterables: Mutable mapping of key -> list of values.
                Mutated in place (empty lists filled) and also returned.
            user_explicit_keys: Keys the caller passed with explicit non-empty
                values (i.e. NOT delegated to DB/filesystem resolution).  These
                suppress the discovered-combos shortcut in Case B.
            log: Optional ``log(msg)`` callback for parity with the layer-level
                logging around this decision.
            condense_numeric: When True, a discovered value that is purely
                digits (e.g. a zero-padded filename token ``"001"``) is
                collapsed to ``int`` (``1``) before it enters
                ``metadata_iterables``/the returned combos. Off by default —
                callers with stored identity to protect (scidb) must opt in
                explicitly via ``schema_key_types`` instead; this flag is for
                policy-free standalone use only. See
                ``docs/claude/schema-key-types.md``.
            key_types: Declared ``{key: "numeric" | "string"}``. ``numeric``
                keys are always converted; ``string`` keys never are, even
                with ``condense_numeric``. Combos that become identical are
                de-duplicated (``scifor.schema_types.canonicalize_combos``).

        Returns:
            ``(metadata_iterables, discovered_combos | None)``.
        """
        if user_explicit_keys is None:
            user_explicit_keys = set()

        def _log(msg: str) -> None:
            if log is not None:
                log(msg)

        combos = self.discover()
        _log(
            f"PathInput discovery: template={self.path_template!r}, "
            f"root_folder={self.root_folder!r}, matching_files={len(combos)}"
        )
        if combos and (condense_numeric or key_types):
            # One conversion rule (scifor.schema_types), shared with scidb.
            from .schema_types import canonicalize_combos

            combos = canonicalize_combos(
                combos, key_types, condense_undeclared=condense_numeric, log=_log
            )
        if not combos:
            return metadata_iterables, None

        combo_keys = list(combos[0].keys())

        # Case A: no metadata keys passed at all -> adopt every discovered key.
        if not metadata_iterables:
            for key in combo_keys:
                metadata_iterables[key] = list(dict.fromkeys(c[key] for c in combos))
                _log(
                    f"discovered {key} -> {len(metadata_iterables[key])} values from filesystem"
                )
            return metadata_iterables, combos

        # Case B: keys provided (some may be []).  Fill empty template keys
        # from disk; explicit user-provided values are left alone.
        user_filter_seen = False
        for key in combo_keys:
            if key not in metadata_iterables:
                continue
            user_vals = metadata_iterables[key]
            if not user_vals:
                metadata_iterables[key] = list(dict.fromkeys(c[key] for c in combos))
                _log(
                    f"discovered {key} -> {len(metadata_iterables[key])} values from filesystem"
                )
            elif key in user_explicit_keys:
                user_filter_seen = True

        if user_filter_seen:
            # User asserted intent for at least one template key; let the
            # Cartesian product of the iterables drive iteration.  Combos with
            # missing files surface at runtime rather than being dropped here.
            _log(
                "explicit user values for template keys; skipping discovery "
                "filter — Cartesian product of iterables will drive combos"
            )
            return metadata_iterables, None

        # All template keys filled from disk -> use discovered combos directly.
        _log(
            f"no user-explicit template keys; using {len(combos)} disk combos directly"
        )
        return metadata_iterables, combos

    def discover(self) -> list[dict[str, str]]:
        """Walk the filesystem and return all metadata combos matching the template.

        Splits the path template into segments and recursively matches each
        segment against actual directory entries.  Literal segments must match
        exactly, segments with ``{key}`` placeholders are converted to regexes
        with named capture groups.

        Returns a list of dicts (one per valid complete path), where each dict
        maps placeholder keys to their string values. Keys declared in
        ``aliases`` are canonicalized (e.g. an on-disk ``Baseline`` folder
        comes back as ``"BL"``); an unrecognized on-disk spelling under an
        aliased key passes through unchanged (fail-open, logged at debug).

        Absolute templates (POSIX ``/``, Windows drive ``Y:``, UNC
        ``\\\\server\\share``) anchor the walk at their own root, matching
        load()'s resolution semantics; ``root_folder`` and the project root
        only apply to relative templates.

        The LAST segment's matches are restricted to files or directories
        per ``_expects_file`` (e.g. a bare ``{subject}`` only matches
        subject DIRECTORIES, never a same-level file that happens to share
        a name) — found by hand: a flat file sitting next to real subject
        folders was silently discovered as a fake subject and crashed
        downstream. If that strict pass finds nothing at all (the
        heuristic guessed wrong — e.g. a directory genuinely named
        ``results.final``), a second, unfiltered pass runs as a fallback
        so a real match is never lost to the heuristic.
        """
        root, segments = self._root_and_segments()

        if not segments:
            return []

        # Timed, and the root named, because this is a filesystem walk with no
        # timeout in it: on a network share a cold `listdir` can block for
        # minutes and raise nothing. Before this line existed that showed up in
        # the log as a request that simply stopped between two database
        # queries — indistinguishable from a DuckDB hang, and looked for in the
        # wrong layer for an hour (2026-09-13,
        # .claude/plot-at-scale-plan.md §9). The directory count says how many
        # round-trips the walk cost; `cached` says how many the listing cache
        # absorbed, which is the number that should climb on a re-open.
        reads_before, hits_before = self._dir_cache_reads, self._dir_cache_hits
        racy_before = self._dir_cache_racy
        self._deepest_miss = None
        with Log.timer(
            "pathinput_discover", layer="scifor", extra=str(root)
        ) as timer:
            results: list[dict[str, str]] = []
            with timer.phase("walk"):
                self._walk(root, segments, 0, {}, results, enforce_kind=True)
            if not results:
                with timer.phase("walk_unfiltered"):
                    self._walk(root, segments, 0, {}, results, enforce_kind=False)
        Log.info(
            "pathinput_discover: %d combo(s); %d director(ies) read from disk, "
            "%d served from the listing cache (%d too recently changed to cache)",
            len(results),
            self._dir_cache_reads - reads_before,
            self._dir_cache_hits - hits_before,
            self._dir_cache_racy - racy_before,
            layer="scifor",
        )
        if not results:
            self._log_zero_result(root, segments)
        return results

    def _log_zero_result(self, root: Path, segments: list[str]) -> None:
        """WARN where a zero-combo walk stopped and what it saw there.

        A bare ``0 combo(s)`` cannot tell a wrong root from a typo'd folder
        from a filename the pattern does not fit (2026-10-21: an XSENS run
        found nothing and the log could not say why).
        """
        miss = self._deepest_miss
        if miss is None:
            Log.warn(
                "pathinput_discover found nothing for %r under %s, and no "
                "directory was listed — does the root exist?",
                self.name,
                root,
                layer="scifor",
            )
            return
        Log.warn(
            "pathinput_discover found nothing for %r: the walk got as far as "
            "segment %d of %d (%r) in %d director(ies), e.g. %s; pattern %s "
            "matched none of its %d entr(ies), e.g. %s",
            self.name,
            miss["seg_idx"] + 1,
            len(segments),
            segments[miss["seg_idx"]],
            miss["dirs"],
            miss["directory"],
            miss["pattern"],
            miss["n_rejected"],
            miss["rejected"] or "(directory empty or missing)",
            layer="scifor",
        )

    # ------------------------------------------------------------------
    # Internal recursive walker
    # ------------------------------------------------------------------

    def _walk(
        self,
        current_dir: Path,
        segments: list[str],
        seg_idx: int,
        bindings: dict[str, str],
        results: list[dict[str, str]],
        enforce_kind: bool = True,
    ) -> None:
        """Recursively descend through *segments*, matching filesystem entries."""
        if seg_idx >= len(segments):
            return

        segment = segments[seg_idx]
        is_last = seg_idx == len(segments) - 1

        # Check if segment contains any placeholders
        has_placeholder = "{" in segment and "}" in segment

        if not has_placeholder:
            # Literal segment — must match exactly
            candidate = current_dir / segment
            if is_last:
                if candidate.exists() and (
                    not enforce_kind or _matches_kind(candidate, _expects_file(segment))
                ):
                    results.append(dict(bindings))
                else:
                    self._note_miss(seg_idx, current_dir, segment, [segment])
            else:
                if candidate.is_dir():
                    self._walk(
                        candidate, segments, seg_idx + 1, bindings, results, enforce_kind
                    )
                else:
                    self._note_miss(seg_idx, current_dir, segment, [segment])
            return

        # Segment has placeholder(s) — build a regex. Keys an earlier segment
        # already bound are matched literally (see _segment_to_regex).
        pattern = self._segment_to_regex(segment, bindings)

        # Through the mtime-validated listing cache rather than a bare
        # os.listdir. This walk runs on every discovery, and every discovery on
        # a UNC share pays one network round-trip per directory; on 2026-09-13 a
        # second Schema Key Locations open re-walked the same unchanged share
        # and blocked for minutes with nothing logged (the listing had gone cold
        # in the SMB client). `_list_dir` already existed for the numeric
        # fallback path; this was the one caller still going around it.
        entries = self._list_dir(current_dir)
        if not entries:
            self._note_miss(seg_idx, current_dir, pattern, [])
            return

        # Entries that did not survive this segment, for the zero-result
        # report in discover() — the only way to see WHY a walk found nothing.
        rejected: list[str] = []
        for entry in entries:
            m = re.fullmatch(pattern, entry)
            if m is None:
                rejected.append(entry)
                continue

            # Validate captured values against existing bindings
            captured = m.groupdict()
            # Strip numbered suffixes we added for duplicate keys
            clean_captured: dict[str, str] = {}
            for raw_key, val in captured.items():
                # Keys are like "key" or "key_2", "key_3" etc.
                key = re.sub(r"_\d+$", "", raw_key)
                clean_captured[key] = val

            # Canonicalize aliased keys (e.g. "Baseline" -> "BL") before the
            # consistency check, so two segments binding the same key via
            # different on-disk spellings of one canonical don't spuriously
            # conflict.  Match-only: an on-disk value that isn't recognized
            # under a declared alias key is passed through unchanged rather
            # than rejected — surfaced via debug log so a typo'd folder name
            # is observable instead of silently producing a stray value.
            for key, raw_val in list(clean_captured.items()):
                key_reverse = self._alias_reverse.get(key)
                if key_reverse is None:
                    continue
                canonical = key_reverse.get(raw_val)
                if canonical is not None:
                    clean_captured[key] = canonical
                else:
                    Log.debug(
                        "pathinput_alias_unresolved: key=%r on-disk value=%r "
                        "has no matching alias/canonical entry; passing "
                        "through unchanged",
                        key,
                        raw_val,
                        layer="scifor",
                    )

            consistent = True
            for key, val in clean_captured.items():
                if key in bindings and bindings[key] != val:
                    consistent = False
                    break
            if not consistent:
                rejected.append(f"{entry} (conflicts with {bindings})")
                continue

            new_bindings = {**bindings, **clean_captured}
            entry_path = current_dir / entry

            if is_last:
                if not enforce_kind or _matches_kind(entry_path, _expects_file(segment)):
                    results.append(dict(new_bindings))
                else:
                    rejected.append(f"{entry} (wrong kind: file vs directory)")
            else:
                if entry_path.is_dir():
                    self._walk(
                        entry_path, segments, seg_idx + 1, new_bindings, results, enforce_kind
                    )
                else:
                    rejected.append(f"{entry} (not a directory)")
        if len(rejected) == len(entries):
            self._note_miss(seg_idx, current_dir, pattern, rejected)

    def _note_miss(
        self, seg_idx: int, directory: Path, pattern: str, rejected: list[str]
    ) -> None:
        """Remember where a walk stopped, keeping the DEEPEST segment reached
        — that is the one whose pattern disagrees with the files on disk."""
        miss = self._deepest_miss
        if miss is None or seg_idx > miss["seg_idx"]:
            self._deepest_miss = {
                "seg_idx": seg_idx,
                "directory": str(directory),
                "pattern": pattern,
                "dirs": 1,
                "rejected": rejected[:8],
                "n_rejected": len(rejected),
            }
        elif seg_idx == miss["seg_idx"]:
            miss["dirs"] += 1

    def _segment_to_regex(
        self, segment: str, bound: "dict[str, str] | None" = None
    ) -> str:
        """Convert a template segment like ``{subject}_XSENS_{session}`` to a regex.

        A placeholder declared in ``key_regex`` uses its custom pattern
        instead of the default greedy ``[^/\\]+`` — needed to disambiguate
        placeholders that are adjacent with no delimiter between them (see
        the ``key_regex`` docstring on ``__init__``).

        A placeholder already in *bound* (captured by an earlier segment) is
        matched as that value's literal spelling(s), not re-captured. Before
        2026-10-21 it was re-captured and compared afterwards, and a greedy
        capture loses that comparison whenever a value holds the delimiter:
        folder ``SS01``/``Pre_Op`` with file ``SS01_Pre_Op_x.xlsx`` captured
        subject ``SS01_Pre``, conflicted with the folder, and the file was
        silently dropped. An aliased key accepts every spelling of its
        canonical, since the folder and the file may spell it differently.
        """
        bound = bound or {}
        parts = _string.Formatter().parse(segment)
        regex = ""
        key_counts: dict[str, int] = {}
        for literal, field_name, _, _ in parts:
            if literal:
                regex += re.escape(literal)
            if field_name is not None and field_name in bound:
                canonical = bound[field_name]
                spellings = [canonical] + [
                    s
                    for s, c in self._alias_reverse.get(field_name, {}).items()
                    if c == canonical and s != canonical
                ]
                regex += "(?:" + "|".join(re.escape(s) for s in spellings) + ")"
                continue
            if field_name is not None:
                # Handle duplicate keys in the same segment by numbering
                key_counts[field_name] = key_counts.get(field_name, 0) + 1
                count = key_counts[field_name]
                group_name = field_name if count == 1 else f"{field_name}_{count}"
                regex += f"(?P<{group_name}>{self._key_pattern(field_name)})"
        return regex

    def __repr__(self) -> str:
        return (
            f"PathInput({self.path_template!r}, root_folder={self.root_folder!r}, "
            f"name={self.name!r})"
        )


def leading_pathinput(path_inputs: "Iterable[PathInput]") -> "PathInput | None":
    """THE PathInput whose files say where a call runs: the one that names the
    most keys, the first of them on a tie.

    A loader often reads its data file (``{subject}/{task}/gait.xlsx``) beside a
    coarser one (``config_{subject}.json``). Taking the first listed one let a
    subject with only a config file count as data to load, and a recorded call
    has no order: the graph lists its inputs in whatever order the rows come."""
    return max(path_inputs, key=lambda pi: len(pi.placeholder_keys()), default=None)


def refuse_missing_roots(inputs: dict) -> None:
    """Refuse a run when a PathInput's folder is not on this machine.

    Without the folder nothing can be discovered, so the run fell back to every
    combination of the known key values and failed at each one (2026-12-21: 150
    failures from a ``Y:`` folder opened on a Mac)."""
    from .failures import SetupError

    for spec in inputs.values():
        pi = spec if isinstance(spec, PathInput) else getattr(spec, "data", None)
        if not isinstance(pi, PathInput):
            continue
        reason = pi.missing_root()
        if reason is not None:
            Log.warn("refused: PathInput %r has no folder here: %s", pi.name, reason, layer="scifor")
            raise SetupError(
                f"Nothing was run: the data folder of path input {pi.name!r} cannot be "
                f"found on this computer ({reason}). Connect the drive, or change the "
                f"path input's root folder."
            )
