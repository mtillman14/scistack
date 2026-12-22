"""Glue nodes — transient, in-memory reshaping between a variable and its consumer.

A **glue node** is free-form user code (a ``glue_``-prefixed function in a
GUI-owned file) that runs *in memory* on the bulk-loaded input table of one
parameter of the consuming function, and is **never saved**. It exists so that
one-off reshaping — rename a column, change a dtype, drop or append a column,
restructure a dict — does not have to be a real pipeline function with a
declared output variable type polluting the database.

Design of record: ``docs/claude/free-code-glue-nodes.md``.

Two rules make everything else work:

**The row-preservation contract.** A glue node may change the column space; it
may not change the row set. Add/drop/rename/retype columns and restructure cell
values freely; filtering, aggregating, exploding or re-indexing is refused. That
is what makes re-attaching the hidden ``__record_id`` / ``__branch_params``
columns *provably* safe, so per-row provenance survives glue without the user
ever knowing those columns exist.

**Schema keys are visible but protected.** A whole-table glue may legitimately
need ``df.groupby("subject")``, and "the loaded table" is the user's mental
model, so schema-key columns are handed in. But scidb stringifies schema values
before combo filtering, so dropping or retyping one makes *every* combo filter
miss and the run "succeeds" having produced nothing. They are therefore verified
present and value-identical on the way out.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from scicanonicalhash import compute_function_hash

from scidb.model.exceptions import SciStackError
from scidb.model.log import Log
from scidb.run.per_combo import PerComboLoader, PerComboLoaderMerge

if TYPE_CHECKING:  # pragma: no cover - typing only
    import pandas as pd


# Columns hidden from glue and re-attached afterwards. Internal bookkeeping;
# the user must never have to think about them.
HIDDEN_PREFIX = "__"

# The name prefix that marks a function as glue. Kept here, next to the
# machinery it governs; ``scidb.model.roles.function_role`` is the one public
# classifier over it (and over ``plot_``/``stat_``).
GLUE_PREFIX = "glue_"

# "no such input", distinct from an input whose value is legitimately None —
# a Parameter may hold None, and that is still a constant worth gluing.
_MISSING = object()


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------
class GlueError(SciStackError):
    """Base for glue-node failures.

    ``matlab_identifier`` is the error id the MATLAB side raises for the same
    condition, so the two languages report one vocabulary.
    """

    matlab_identifier = "scidb:glue:error"


class GlueRowsChangedError(GlueError):
    """A glue node changed the row set of the table it was given.

    Row-changing work is a real computation with a real result — use an
    ordinary function node with a saved output.
    """

    matlab_identifier = "scidb:glue:rowsChanged"


class GlueSchemaKeysAlteredError(GlueError):
    """A glue node dropped, reordered or retyped a schema-key column."""

    matlab_identifier = "scidb:glue:schemaKeysAltered"


class GlueLanguageMismatchError(GlueError):
    """A glue chain mixes languages, or cannot execute in this run.

    The only chain that cannot execute is MATLAB glue in a Python run
    (:func:`check_glue_executable`).
    """

    matlab_identifier = "scidb:glue:languageMismatch"


class GlueChainOrderError(GlueError):
    """A whole-table glue was ordered after a per-iteration one.

    The two run at different points of the consuming function's execution
    (bulk table vs. post-slice value), so such a chain could not be applied in
    the order it was written.
    """

    matlab_identifier = "scidb:glue:chainOrder"


class GlueExtraInputError(GlueError):
    """A glue's extra input is not a single constant value.

    An extra input (``GlueSpec.extra_inputs``) is a constant or a
    single-valued Parameter. A variable, a PathInput, a Merge or a
    multi-valued Parameter is refused by name rather than passed to the body
    as an object it cannot use (docs/claude/free-code-glue-nodes.md §4b).
    """

    matlab_identifier = "scidb:glue:extraInput"


class GlueOutputPathError(GlueError):
    """A glue chain is fed by a ``PathOutput``: a file to write, not an input."""

    matlab_identifier = "scidb:glue:outputPath"


class GlueUnboundParameterError(GlueError):
    """A required parameter of a glue body has no binding.

    Raised before the run starts, instead of a ``TypeError`` from inside the
    loop. The usual cause is a glue node with a second parameter whose edge
    was never drawn, or a target rebuilt without its extra inputs.
    """

    matlab_identifier = "scidb:glue:unboundParameter"


@dataclass
class GlueSpec:
    """One glue node: a named, hashable, single-return reshaping function.

    ``fn`` is the live callable for Python glue. MATLAB glue carries
    ``source_text`` instead and is applied on the MATLAB side (a ``.m``
    function cannot execute inside Python's prepare step) — the Python side
    still needs the spec so it can hash it into the consumer's identity and
    tell MATLAB which params carry a chain.

    ``whole_table`` is the opt-in (D4, flipped 2026-12-10). False (the
    default) applies the glue once per iteration, to the already-sliced value
    the consuming function is about to receive — the same slice, the same
    number of calls. True applies it once to the whole loaded table, for glue
    that must read across rows (``df.groupby("subject")``).
    ``docs/claude/free-code-glue-nodes.md`` §D4.

    **N inputs.** A glue node may take more than one parameter (N edges → N
    params). Exactly one of them is the *piped* parameter — the table flowing
    from the consumer's input, the one the row-preservation contract is about.
    The rest are bound by their own edges and arrive as ``extra_inputs``,
    keyed by the glue's own parameter names. ``pipe_param`` names the piped
    one; omitted, it is the function's first parameter.

    **Extra inputs are constants** (since 2026-12-08). Each value is unwrapped
    with ``parameter.single_value`` on construction; a multi-valued
    Parameter, a variable class or a PathInput is refused
    (:class:`GlueExtraInputError`). Their content is part of :attr:`hash`, so
    a changed extra moves every glue identity derived from it.

    Parameter *names* never bind anything: the caller states the bindings, the
    same edges-only rule ordinary function inputs have followed since
    2026-08-25 (``docs/claude/function-input-resolution.md``). A glue parameter
    called ``emg`` can be fed by any variable.
    """

    name: str
    fn: Callable | None = None
    language: str = "python"
    source_file: str | None = None
    source_text: str | None = None
    whole_table: bool = False
    pipe_param: str | None = None
    extra_inputs: dict[str, Any] = field(default_factory=dict)
    _hash: str | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.language not in ("python", "matlab"):
            raise ValueError(
                f"GlueSpec '{self.name}': language must be 'python' or 'matlab', "
                f"got {self.language!r}"
            )
        if (
            self.language == "python"
            and self.fn is None
            and self._hash is None
            and not self.source_text
        ):
            raise ValueError(
                f"GlueSpec '{self.name}': python glue needs a callable, an "
                f"explicit hash, or its source text"
            )
        if self.language == "matlab" and self.whole_table:
            # A MATLAB body runs in the MATLAB loop, on each iteration's
            # value; nothing applies one to the whole loaded table. Refused
            # here so the mode a hop stores is always the mode that ran.
            raise ValueError(
                f"GlueSpec '{self.name}': MATLAB glue runs per iteration; "
                f"whole_table=True is for Python glue only"
            )
        self.extra_inputs = {
            k: _normalize_extra_input(self.name, k, v)
            for k, v in dict(self.extra_inputs).items()
        }
        if self.pipe_param and self.pipe_param in self.extra_inputs:
            raise GlueExtraInputError(
                f"glue '{self.name}': parameter '{self.pipe_param}' is both the "
                f"piped input and an extra input"
            )

    @property
    def body_hash(self) -> str:
        """Content hash of the body alone, 16 hex chars (cached in ``_hash``).

        Deliberately never derived from the node's display name: two different
        glue bodies sharing a name must not collide into one provenance node —
        the failure ``entity-editability-model.md`` documents for PathInput.
        """
        if self._hash is None:
            self._hash = _compute_glue_hash(self)
        return self._hash

    @property
    def extras_hash(self) -> str:
        """Content hash of the extra inputs, or ``""`` when there are none.

        THE one place an extra input enters identity. ``canonical_hash`` is the
        same hash a constant input gets, so ``Parameter(3)`` and ``3`` hash
        alike (both arrive unwrapped by ``single_value``).
        """
        if not self.extra_inputs:
            return ""
        from scicanonicalhash import canonical_hash

        return canonical_hash(
            {k: self.extra_inputs[k] for k in sorted(self.extra_inputs)}
        )[:16]

    @property
    def hash(self) -> str:
        """Identity of this glue node, 16 hex chars: the body, plus the extra
        inputs when it has any.

        Everything glue-identity reads this: :func:`chain_hash` (so every
        virtual glue record id, whichever head) and :func:`chain_hashes` (the
        ``__glue_hashes`` version key). A glue with no extras keeps exactly its
        body hash, so adding this left every existing glue identity unchanged.
        """
        extras = self.extras_hash
        if not extras:
            return self.body_hash
        payload = f"{self.body_hash}|extras:{extras}"
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def call(self, value: Any) -> Any:
        """Invoke the glue body on ``value``. Python glue only.

        ``value`` lands on the piped parameter; ``extra_inputs`` fills the
        rest by keyword.
        """
        if self.fn is None:
            raise GlueLanguageMismatchError(
                f"glue '{self.name}' ({self.language}) has no Python callable and "
                f"cannot be applied in a Python run"
            )
        if not self.extra_inputs:
            return self.fn(value)
        kwargs = dict(self.extra_inputs)
        kwargs[self.piped_parameter()] = value
        return self.fn(**kwargs)

    def piped_parameter(self) -> str:
        """Name of the parameter the flowing table is bound to."""
        if self.pipe_param:
            return self.pipe_param
        import inspect

        try:
            params = list(inspect.signature(self.fn).parameters)
        except (TypeError, ValueError):  # builtins, C callables
            params = []
        if not params:
            raise GlueError(
                f"glue '{self.name}' takes extra inputs but its piped "
                f"parameter could not be determined; set pipe_param explicitly"
            )
        return params[0]


def _describe_extra_kind(value: Any) -> str | None:
    """Why ``value`` cannot be an extra input, or None when it can.

    An extra is a constant (``is_constant_input``) after ``single_value``.
    Anything else gets a sentence naming what it is, so the refusal says
    what was wired, not only that it was wrong.
    """
    from scifor import EachOf

    if isinstance(value, EachOf):
        n = len(getattr(value, "alternatives", ()) or ())
        return (
            f"a multi-valued Parameter ({n} values). An extra input is passed "
            f"to the glue body as one value, and a glue extra does not fan "
            f"the run out over values"
        )
    if is_pathinput_input(value):
        return "a PathInput, which resolves per combo and is not a constant"
    if not is_constant_input(value):
        return (
            f"a loadable input ({getattr(value, '__name__', type(value).__name__)}). "
            f"Only constants can be glue extras; join a variable with a Merge "
            f"node or an ordinary function node instead"
        )
    return None


def _normalize_extra_input(glue_name: str, param: str, value: Any) -> Any:
    """One extra input as the value the glue body receives.

    A single-valued Parameter becomes its value (``single_value``, the one
    owner of that unwrapping); anything that is not a constant is refused.
    """
    from scidb.model.parameter import single_value

    value = single_value(value)
    why = _describe_extra_kind(value)
    if why is not None:
        raise GlueExtraInputError(
            f"glue '{glue_name}': extra input '{param}' is {why}."
        )
    return value


def _signature_parameters(fn: Callable) -> "list[Any] | None":
    """The glue body's parameters, or None when they cannot be read."""
    import inspect

    try:
        return list(inspect.signature(fn).parameters.values())
    except (TypeError, ValueError):  # builtins, C callables
        return None


def check_glue_bindings(chains: GlueChains) -> None:
    """Refuse any glue in ``chains`` whose required parameters are not all
    bound (:func:`_check_spec_bindings`). Called once, in prepare."""
    for param in sorted(chains):
        for spec in chains[param]:
            _check_spec_bindings(param, spec)


def _check_spec_bindings(param: str, spec: GlueSpec) -> None:
    """Refuse a Python glue whose required parameters are not all bound.

    Bound means: the piped parameter (``pipe_param``, or the first one), plus
    every key of ``extra_inputs``. Also refuses an extra or a ``pipe_param``
    that names no parameter of the body (unless it takes ``**kwargs``).

    This turns the ``TypeError`` a missing extra used to raise inside the loop
    into a refusal before the run starts, naming the glue and the parameter.
    MATLAB glue is not checked here: its signature lives in a ``.m`` file this
    process does not parse (MATLAB glue with extras is refused anyway,
    :func:`check_glue_executable`).
    """
    import inspect

    if spec.fn is None:
        return
    params = _signature_parameters(spec.fn)
    if params is None:
        Log.debug(
            f"[glue] '{spec.name}' on '{param}': signature unreadable, "
            f"bindings not checked"
        )
        return
    positional = [
        p
        for p in params
        if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
    ]
    names = [p.name for p in positional]
    takes_kwargs = any(p.kind is p.VAR_KEYWORD for p in params)
    piped = spec.pipe_param or (names[0] if names else None)

    unknown = [
        n
        for n in ([spec.pipe_param] if spec.pipe_param else []) + sorted(spec.extra_inputs)
        if n not in names and not takes_kwargs
    ]
    if unknown:
        raise GlueUnboundParameterError(
            f"glue '{spec.name}' on parameter '{param}': {unknown} "
            f"{'is not a parameter' if len(unknown) == 1 else 'are not parameters'} "
            f"of the glue body (its parameters: {names}). If the glue was "
            f"edited, delete the edge to the old parameter"
        )

    bound = set(spec.extra_inputs) | ({piped} if piped else set())
    missing = [
        p.name
        for p in positional
        if p.default is inspect.Parameter.empty and p.name not in bound
    ]
    if missing:
        raise GlueUnboundParameterError(
            f"glue '{spec.name}' on parameter '{param}': required "
            f"parameter{'s' if len(missing) > 1 else ''} {missing} "
            f"{'have' if len(missing) > 1 else 'has'} no input. The piped "
            f"table goes to '{piped}'; every other required parameter needs "
            f"an extra input (a constant or a single-valued Parameter)"
        )


def _compute_glue_hash(spec: GlueSpec) -> str:
    """16-hex content hash of a glue body.

    Python glue reuses ``compute_function_hash`` (the AST-recursive hash every
    other function identity in the stack uses) so an edit to a helper the glue
    calls invalidates the glue too. MATLAB glue hashes its source text — the
    same recipe ``scimatlab.source_hash`` owns for .m files (SHA-256 of the
    UTF-8 bytes), truncated; it is spelled out here rather than imported because scidb sits
    *below* scimatlab and must not depend on it.
    """
    if spec.language == "python" and spec.fn is not None:
        return compute_function_hash(spec.fn, truncate=16)
    # Python glue whose body could not be loaded (see resolve_python_glue)
    # falls through to the text hash. It is a DIFFERENT number than the AST
    # hash the same glue gets where its callable is available, so identity is
    # degraded — but resolve_python_glue has already warned, and a wrong-but-
    # stable hash beats crashing the run at spec construction.
    text = spec.source_text or ""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def chain_hash(chain: Sequence[GlueSpec]) -> str:
    """16-hex identity of a whole chain, order-sensitive.

    Feeds the virtual record id and the ``__glue_hashes`` version key.

    A whole-table node adds ``:whole`` (2026-12-10). The mode changes what the
    body is applied to, so it changes the output: without it, flipping
    ``whole_table`` left every downstream record green and stale. A
    per-iteration node (the default) hashes as before.
    """
    payload = "|".join(
        f"{s.name}:{s.hash}" + (":whole" if s.whole_table else "") for s in chain
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def chain_whole_table(chain: Sequence[GlueSpec]) -> bool:
    """Whether any node of a chain reads the whole loaded table.

    THE owner of "does this chain's virtual record depend on the whole input
    set": the save path stores it (``_invocation.glue_whole_table``) and both
    identity derivations pass it to :func:`glue_set_signature`.
    """
    return any(s.whole_table for s in chain)


#: The set signature of a chain that reads only its own iteration's slice. Such
#: a chain's output for one record depends on nothing outside the consumer's
#: own bindings, which already change when that iteration's slice changes, so
#: the virtual record needs no whole-set term. A fixed value (not "") keeps the
#: id recipe's three components visible in every id.
PER_ITERATION_SIGNATURE = "per-iteration"


def glue_set_signature(rids: Iterable[str], whole_table: bool) -> str:
    """The third component of a variable-headed virtual glue record id.

    THE one place the mode decides it. Whole-table: :func:`input_set_signature`
    over every input rid, so a growing input set recomputes every row. Per
    iteration: :data:`PER_ITERATION_SIGNATURE`, so adding a trial computes only
    that trial. Called by :func:`virtual_rid_map` (save) and
    ``provenance.query._glue_virtualize`` (node-state prediction); neither calls
    :func:`input_set_signature` directly, so the two cannot disagree.
    """
    if whole_table:
        return input_set_signature(rids)
    return PER_ITERATION_SIGNATURE


def input_set_signature(rids: Iterable[str]) -> str:
    """16-hex signature of a glue's whole input record set, order-insensitive.

    A whole-table glue may legitimately read across rows (mean-centering), so
    its output for any one row depends on the entire input set. Folding this
    into the virtual record id makes a *growing* input set force a recompute —
    the same hole that was already closed for aggregation ``skip_computed``.

    Both the save path and the node-state prediction path must compute this the
    same way over the same set, or nodes go falsely red; see
    ``scidb.provenance.query._predict_config_invocations``.
    """
    payload = "|".join(sorted({str(r) for r in rids if r is not None}))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def virtual_rid_map(
    source_rids: Iterable[str], chain: Sequence[GlueSpec]
) -> tuple[str, str, dict[str, str]]:
    """``(chain_hash, set_signature, {source_rid: virtual_rid})``.

    The save path's derivation of the virtual-record identity. The prediction
    path (``query._glue_virtualize``) has only the stored chain hash and mode,
    not the specs, so it shares :func:`glue_set_signature` and
    ``compute_glue_record_id`` rather than this function. See
    :func:`scidb.provenance.graph.compute_glue_record_id` for what each component
    buys.
    """
    from scidb.provenance.graph import compute_glue_record_id

    uniq = sorted({str(r) for r in source_rids if r is not None})
    ch = chain_hash(chain)
    sig = glue_set_signature(uniq, chain_whole_table(chain))
    return ch, sig, {rid: compute_glue_record_id(ch, rid, sig) for rid in uniq}


def constant_glue_rid(raw_record_id: str, entry: dict) -> str:
    """The virtual record a Parameter-fed glue's consumer binds — the
    constant-head twin of :func:`virtual_rid_map`, beside it so the two
    derivations of a glue record's identity live in one place.

    ``entry`` is the call's :data:`CONSTANT_GLUE_KEY` entry for the param.
    Same recipe as a variable head, with the glued value's content hash in the
    input-set slot: a constant has no input set, and the glued hash is what
    makes a config FILE edited behind an unchanged path recompute.
    """
    from scidb.provenance.graph import compute_glue_record_id

    return compute_glue_record_id(entry["chain"], raw_record_id, entry["glued"])


def chain_names(chain: Sequence[GlueSpec]) -> list[str]:
    """Glue node names in application order — the call-site-bearing half."""
    return [s.name for s in chain]


def chain_extras(chain: Sequence[GlueSpec]) -> dict[str, dict[str, Any]]:
    """``{glue name: {parameter: value}}`` for each glue in the chain that has
    extra inputs — the call-site half of the extras (``__glue_extras``), as
    ``chain_names`` is of the chain. Values are already unwrapped
    (``single_value``)."""
    return {s.name: dict(s.extra_inputs) for s in chain if s.extra_inputs}


def chain_hashes(chain: Sequence[GlueSpec]) -> list[str]:
    """Glue body hashes in application order — the version-bearing half."""
    return [s.hash for s in chain]


# ---------------------------------------------------------------------------
# Chain normalization / validation
# ---------------------------------------------------------------------------
GlueChains = dict[str, list[GlueSpec]]


def normalize_glue(glue: Any) -> GlueChains:
    """Coerce a user-supplied ``glue=`` argument into ``{param: [GlueSpec]}``.

    Accepts a bare spec or callable per param as shorthand for a one-element
    chain, since a single reshaper is the overwhelmingly common case.
    """
    if not glue:
        return {}
    result: GlueChains = {}
    for param, value in dict(glue).items():
        if isinstance(value, GlueSpec):
            specs = [value]
        elif callable(value):
            specs = [GlueSpec(name=getattr(value, "__name__", "glue"), fn=value)]
        else:
            specs = []
            for item in value:
                if isinstance(item, GlueSpec):
                    specs.append(item)
                elif callable(item):
                    specs.append(
                        GlueSpec(name=getattr(item, "__name__", "glue"), fn=item)
                    )
                else:
                    raise TypeError(
                        f"glue['{param}'] must contain GlueSpec or callables; "
                        f"got {type(item).__name__}"
                    )
        if specs:
            _validate_chain(param, specs)
            result[param] = specs
    return result


def _validate_chain(param: str, chain: Sequence[GlueSpec]) -> None:
    """Reject mixed-language chains and bulk-after-per-key ordering."""
    languages = {s.language for s in chain}
    if len(languages) > 1:
        raise GlueLanguageMismatchError(
            f"glue chain for '{param}' mixes languages "
            f"({', '.join(sorted(languages))}); a glue node executes in the "
            f"language of the run, so a chain must be single-language"
        )
    seen_per_iteration = False
    for spec in chain:
        if not spec.whole_table:
            seen_per_iteration = True
        elif seen_per_iteration:
            raise GlueChainOrderError(
                f"glue chain for '{param}': whole-table glue '{spec.name}' is "
                f"ordered after a per-iteration glue. Whole-table glue runs on "
                f"the bulk loaded table and per-iteration glue runs after "
                f"slicing, so this chain cannot run in the order written — put "
                f"the whole-table nodes first"
            )


def chain_language(chain: Sequence[GlueSpec]) -> str:
    """The language of a (single-language, :func:`_validate_chain`) chain."""
    return chain[0].language if chain else "python"


def check_glue_executable(chains: GlueChains, run_language: str) -> None:
    """THE language gate: refuse a chain that cannot execute in this run.

    Glue does not care which language feeds it or which language its
    consumer is written in (docs/claude/free-code-glue-nodes.md §1, "Which
    language runs where"). Python glue runs in either run: MATLAB embeds
    Python, so a MATLAB run calls it in prepare or through the bridge. MATLAB
    glue runs in a MATLAB run, at every head.

    The one refusal is **MATLAB glue in a Python run**: a Python run is a
    Python process, and scidb has no way to execute a ``.m`` file.

    Replaces ``check_run_language`` and ``check_constant_glue_language``
    (2026-11-17), which enforced opposite rules for the two heads.
    """
    for param in sorted(chains):
        for spec in chains[param]:
            if spec.language == "matlab" and spec.extra_inputs:
                # v1 scope (docs/claude/free-code-glue-nodes.md §4b): MATLAB
                # calls glue handles with one positional argument
                # (+scidb/for_each.m), so the extras would never reach it.
                raise GlueExtraInputError(
                    f"glue '{spec.name}' on parameter '{param}' is MATLAB and "
                    f"has extra inputs {sorted(spec.extra_inputs)}. Extra "
                    f"inputs are supported for Python glue only; rewrite "
                    f"'{spec.name}' in Python, or remove its extra inputs."
                )
            if spec.language == "matlab" and run_language != "matlab":
                raise GlueLanguageMismatchError(
                    f"glue '{spec.name}' on parameter '{param}' is MATLAB, but "
                    f"this is a {run_language} run, and a {run_language} run "
                    f"cannot execute a .m file. Rewrite '{spec.name}' in "
                    f"Python, or run this function from MATLAB."
                )
    if chains:
        Log.debug(
            f"[glue] language gate ({run_language} run): "
            + ", ".join(
                f"'{p}'={chain_language(chains[p])}" for p in sorted(chains)
            )
        )


def resolve_python_glue(name: str, source_file: str | None) -> Callable | None:
    """Load a Python glue callable from the file that declares it.

    Used when a Python glue chain has to reach a process that has no function
    registry — chiefly a **MATLAB run**, where ``scimatlab.bridge`` runs inside
    MATLAB's own interpreter and only ``scidb``/``scifor`` are configured. The
    GUI knows every glue node's path, so it sends the path and this resolves
    the body at the far end.

    Loading by location rather than by import name is deliberate and matches
    ``registry``'s loose-file handling: ``glue_dir`` is a flat directory of
    one-function files that is not necessarily a package.

    Returns ``None`` (with a warning) rather than raising — the caller still
    has the spec's hash for identity, and a chain that cannot be applied is
    reported by ``apply_glue_chain``/``GlueSpec.call`` with the glue named.
    """
    if not source_file:
        Log.warn(
            f"[glue] '{name}': no source file recorded, so its Python body "
            f"cannot be loaded here"
        )
        return None

    import importlib.util
    from pathlib import Path

    path = Path(source_file)
    if not path.is_file():
        Log.warn(f"[glue] '{name}': source file {path} does not exist")
        return None

    try:
        spec = importlib.util.spec_from_file_location(f"_scistack_glue_{name}", path)
        if spec is None or spec.loader is None:
            Log.warn(f"[glue] '{name}': {path} is not importable")
            return None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    except Exception as exc:  # noqa: BLE001 - a bad glue file must not kill the run
        Log.warn(f"[glue] '{name}': failed to load {path}: {exc}")
        return None

    fn = getattr(module, name, None)
    if not callable(fn):
        Log.warn(f"[glue] '{name}': {path} defines no function called '{name}'")
        return None
    return fn


def is_constant_input(spec: Any) -> bool:
    """Whether an input spec is a plain constant value at prepare time.

    Essentially ``_convert_inputs``' "constant — pass through unchanged"
    branch: not a ``ColName`` marker and not loadable. A ``Parameter``-fed
    input is one of these by the time prepare runs — ``for_each``'s Step 1 has
    already expanded the ``EachOf`` into one recursive call per concrete value.

    ``PathInput`` and an unexpanded ``EachOf`` are excluded explicitly even
    though ``input_spec.is_loadable`` also returns False for both. Neither is a *value*:
    a PathInput resolves per combo (its glue runs per path —
    :func:`is_pathinput_input`), and an EachOf is a fan-out
    axis — see :func:`is_constant_axis` for that case. Relying on
    ``input_spec.is_loadable`` happening to say False for them would rest this
    correctness on a docstring about *loading*.
    """
    from scifor import ColName, EachOf, PathInput

    from scidb.model.input_spec import is_loadable

    if isinstance(spec, (ColName, EachOf, PathInput)):
        return False
    return not is_loadable(spec)


def is_constant_axis(spec: Any) -> bool:
    """Whether an input spec is an unexpanded fan-out over constant values.

    A ``Parameter`` **is** a ``scifor.EachOf``. On the pure-Python path
    ``for_each``'s Step 1 expands it before prepare, so this is normally
    False — but ``scimatlab.bridge`` calls ``_for_each_prepare`` directly, with
    no Step 1 in front of it, so an unexpanded Parameter can arrive there.

    An ``EachOf`` of variable CLASSES is a multi-type input, not a Parameter
    (``build_run_inputs`` builds exactly that shape for a handle with several
    variable edges on it). Its data is loaded, so its glue belongs at the
    fusion point — hence the per-alternative test rather than a bare
    ``isinstance``.
    """
    from scifor import EachOf

    return (
        isinstance(spec, EachOf)
        and bool(spec.alternatives)
        and all(is_constant_input(a) for a in spec.alternatives)
    )


def is_pathinput_input(spec: Any) -> bool:
    """Whether an input spec is fed by a ``PathInput``: bare, pinned
    (``Fixed(PathInput)``), or an ``EachOf`` whose every alternative is one.

    THE predicate for the PathInput head (docs/claude/free-code-glue-nodes.md
    §1, "A PathInput-fed parameter"). A PathInput resolves to a path per
    combo, inside the loop, so its glue runs per path (:class:`PerPathGlue`),
    never at the bulk fusion point.
    """
    from scifor import EachOf, Fixed, PathInput

    if isinstance(spec, PathInput):
        return True
    if isinstance(spec, Fixed) and isinstance(spec.data, PathInput):
        return True
    return (
        isinstance(spec, EachOf)
        and bool(getattr(spec, "alternatives", None))
        and all(is_pathinput_input(a) for a in spec.alternatives)
    )


@dataclass
class GlueSplit:
    """A call's chains by what heads them — the three application sites.

    * ``constant`` — applied in prepare, before the version keys
      (:func:`apply_constant_glue`);
    * ``pathinput`` — applied once per distinct resolved path in the loop
      (:class:`PerPathGlue`);
    * ``table`` — the Step-10/11 fusion point (:func:`fuse_glue`), or MATLAB's
      pre-loop site for MATLAB glue.
    """

    constant: GlueChains = field(default_factory=dict)
    pathinput: GlueChains = field(default_factory=dict)
    table: GlueChains = field(default_factory=dict)


def split_chains(inputs: dict[str, Any], chains: GlueChains) -> GlueSplit:
    """Split chains by head: THE one decision of where each chain runs.

    A chain naming a param that is not an input at all lands in ``table``,
    where ``fuse_glue`` reports it as "chain declared but no such input on this
    call" — one place that warning is worded, not two.

    A ``PathOutput`` head is refused (:class:`GlueOutputPathError`).
    """
    from scidb.model.figure_identity import holds_path_output

    split = GlueSplit()
    for param, chain in chains.items():
        spec = inputs.get(param, _MISSING)
        if spec is _MISSING:
            split.table[param] = chain
        elif holds_path_output(spec):
            # Not a value and not data: it would pass for a constant, and the
            # glue body would get the PathOutput object itself.
            names = " > ".join(chain_names(chain))
            Log.error(f"[glue] '{param}': glue [{names}] is fed by an output path {spec!r}; refused")
            raise GlueOutputPathError(
                f"glue [{names}] on parameter '{param}' is fed by a PathOutput "
                f"({spec!r}), which names a file to WRITE. Glue reshapes an "
                f"input: feed '{param}' a PathInput (a file to read), a "
                f"Parameter or a variable, and give the PathOutput to a "
                f"parameter with no glue."
            )
        elif is_pathinput_input(spec):
            split.pathinput[param] = chain
            Log.info(
                f"[glue] '{param}': fed by a PathInput — chain applied once per "
                f"distinct resolved path, in the loop"
                + (
                    " (whole_table ignored: there is no table to slice)"
                    if any(s.whole_table for s in chain)
                    else ""
                )
            )
        elif is_constant_input(spec) or is_constant_axis(spec):
            split.constant[param] = chain
        else:
            split.table[param] = chain
    Log.debug(
        f"[glue] heads: constant={sorted(split.constant)}, "
        f"pathinput={sorted(split.pathinput)}, table={sorted(split.table)}"
    )
    return split


#: Version key carrying each Parameter-fed glue's identity, ``{param:
#: {"chain": chain_hash, "glued": canonical_hash(glued value)}}``. NOT a
#: call-site key (absent from ``foreach_config._CALL_ID_INCLUDED_KEYS``): like
#: ``__glue_hashes``, an edited body or a changed glued value is a new version
#: at the same call site. Read back by ``provenance_save.constant_bindings``.
CONSTANT_GLUE_KEY = "__constant_glue"


@dataclass(frozen=True)
class ConstantGlue:
    """What :func:`apply_constant_glue` did to one constant-valued param.

    ``raw`` is the value the user declared (what ``__constants`` records and
    the Parameter shows); the function received the glued value, identified
    by ``glued_hash``. Together with ``chain_hash`` they derive the virtual
    glue record the consumer binds — :func:`constant_glue_rid`.
    """

    raw: Any
    chain_hash: str
    glued_hash: str

    def version_entry(self) -> dict:
        """This glue's ``CONSTANT_GLUE_KEY`` entry."""
        return {"chain": self.chain_hash, "glued": self.glued_hash}


def constant_glue_config_keys(applied: "dict[str, ConstantGlue]") -> dict:
    """The ``CONSTANT_GLUE_KEY`` value for a call's applied constant glue."""
    return {p: applied[p].version_entry() for p in sorted(applied)}


#: Version key carrying each PathInput-fed glue's identity, ``{param:
#: {"chain": chain_hash}}``. NOT a call-site key (glue names are, through
#: ``__glue``). Read back by ``provenance.save._pathinput_glue``.
PATHINPUT_GLUE_KEY = "__pathinput_glue"

#: The third slot of a PathInput-glue record id. Fixed: the glued value is
#: produced in the loop, after identity is built, and a plain PathInput does
#: not track file content either (docs/claude/free-code-glue-nodes.md §1).
PATHINPUT_GLUE_SLOT = "pathinput"


def pathinput_glue_config_keys(chains: GlueChains) -> dict:
    """The ``PATHINPUT_GLUE_KEY`` value for a call's PathInput-fed chains."""
    return {p: {"chain": chain_hash(chains[p])} for p in sorted(chains)}


def pathinput_glue_rid(pathinput_record_id: str, entry: dict) -> str:
    """The virtual record a PathInput-fed glue's consumer binds — the
    PathInput-head twin of :func:`constant_glue_rid` (beside it, so every
    derivation of a glue record's identity lives in one place).

    ``entry`` is the call's :data:`PATHINPUT_GLUE_KEY` entry for the param.
    """
    from scidb.provenance.graph import compute_glue_record_id

    return compute_glue_record_id(
        entry["chain"], pathinput_record_id, PATHINPUT_GLUE_SLOT
    )


def apply_constant_glue(
    inputs: dict[str, Any],
    chains: GlueChains,
    preglued: "dict[str, Any] | None" = None,
) -> "dict[str, ConstantGlue]":
    """Apply glue attached to a **constant-valued** input, in prepare.

    Mutates ``inputs`` in place, replacing each glued value with the reshaped
    one — the value the FUNCTION receives. ``chains`` must already be the
    constant-fed head (:func:`split_chains`), passed by
    :func:`check_glue_executable`.

    ``preglued`` is ``{param: glued value}`` for chains whose body ran
    ELSEWHERE — MATLAB glue in a MATLAB run, which ``+scidb/for_each.m``
    applies before prepare because a ``.m`` body cannot run here. Such a
    value is taken as given; everything after (raw value recorded, glued
    value hashed, same history hop) is this one code path, so identity cannot
    tell which language ran the body.

    Returns ``{param: ConstantGlue}`` for every concrete value it glued: the
    caller records the RAW value in ``__constants`` and the glue's identity
    under :data:`CONSTANT_GLUE_KEY`, and history gets the same virtual
    ``__glue__`` hop a variable head gets (docs/claude/free-code-glue-nodes.md
    §1). Until 2026-10-21 the glued value itself was recorded as the constant,
    so history named the Parameter with the glue's OUTPUT (a dict where the
    user declared a path), and the skip gate — built from the raw value —
    never matched, so a Parameter-fed glue step recomputed on every run.

    This is the ``Parameter`` case (and a bare constant passed directly).

    Why here, and not at the Step-10/11 fusion point
    ------------------------------------------------
    A constant never becomes a loaded table, so the fusion point has nothing
    to reshape: it would fall into the "not a table — glue applied to the value
    as-is" branch, *after* ``ForEachConfig`` has already hashed the pre-glue
    value. Here, before Step 8 builds the version keys, the glued value's hash
    is known in time to enter identity: an edited glue body changes
    ``chain_hash``, and a changed glued value (e.g. a config FILE edited behind
    an unchanged path) changes ``glued_hash`` — either moves the virtual rid
    the consumer binds, which ``skip_computed`` compares.

    A multi-valued ``Parameter`` needs no special handling. ``for_each``'s
    Step 1 expands it into one recursive call per value *before* prepare, so
    each call glues its own concrete value and records it — the fan-out and
    the glue compose without either knowing about the other.

    Languages (§1, "Which language runs where")
    ------------------------------------------
    Python glue runs right here, on both run paths. MATLAB glue (MATLAB run
    only — :func:`check_glue_executable` refuses it elsewhere) arrives
    pre-glued through ``preglued``; it is never moved to a per-combo site,
    which would record the *pre*-glue constant and reintroduce the silent
    staleness this placement removes.
    """
    from scicanonicalhash import canonical_hash
    from scifor import EachOf

    from scidb.model.parameter import single_value

    preglued = dict(preglued or {})
    applied: dict[str, ConstantGlue] = {}
    for param in sorted(chains):
        chain = chains[param]
        # A single-valued Parameter that reached prepare unexpanded (the
        # MATLAB bridge has no Step 1) IS its one value.
        before = single_value(inputs[param])

        if chain_language(chain) != "python":
            if param not in preglued:
                raise GlueLanguageMismatchError(
                    f"glue chain on parameter '{param}' is "
                    f"{chain_language(chain)}, but no glued value arrived for "
                    f"it: a {chain_language(chain)} body must be applied by "
                    f"its own runtime before prepare (+scidb/for_each.m does "
                    f"this for MATLAB glue on a constant)"
                )
            glued = preglued[param]
            inputs[param] = glued
            cg = ConstantGlue(
                raw=before,
                chain_hash=chain_hash(chain),
                glued_hash=canonical_hash(glued),
            )
            applied[param] = cg
            Log.info(
                f"[glue] '{param}': {chain_language(chain)} glue was applied to "
                f"the constant before prepare ({type(before).__name__} -> "
                f"{type(glued).__name__}); __constants records the RAW value "
                f"and the glue is a history hop (chain {cg.chain_hash}, glued "
                f"value {cg.glued_hash})"
            )
            continue

        if is_constant_axis(before):
            # A multi-valued fan-out that reached prepare unexpanded. Both run
            # paths expand an EachOf before prepare (for_each's Step 1,
            # for_each.m's Step 0), so this is a defence, not a route: there
            # is no single raw value to record, so no history hop is written
            # and the glued alternatives are recorded as before.
            values = list(before.alternatives)
            inputs[param] = EachOf(
                *(apply_glue_chain(v, chain, param=param) for v in values)
            )
            Log.warn(
                f"[glue] '{param}': {len(values)} unexpanded value(s) glued in "
                f"prepare — no history hop recorded for them (expected every "
                f"EachOf to be expanded before prepare)"
            )
            continue

        glued = apply_glue_chain(before, chain, param=param)
        inputs[param] = glued
        cg = ConstantGlue(
            raw=before,
            chain_hash=chain_hash(chain),
            glued_hash=canonical_hash(glued),
        )
        applied[param] = cg
        Log.info(
            f"[glue] '{param}': applied {len(chain)} node(s) to the constant "
            f"value ({type(before).__name__} -> {type(glued).__name__}) in "
            f"prepare; __constants records the RAW value and the glue is a "
            f"history hop (chain {cg.chain_hash}, glued value {cg.glued_hash})"
        )
    return applied


def bulk_chain(chain: Sequence[GlueSpec]) -> list[GlueSpec]:
    """The whole-table part of a chain (applied to the bulk loaded table)."""
    return [s for s in chain if s.whole_table]


def per_combo_chain(chain: Sequence[GlueSpec]) -> list[GlueSpec]:
    """The per-iteration part of a chain (applied to each sliced value)."""
    return [s for s in chain if not s.whole_table]


# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------


def _describe_glue_input(value: Any) -> str:
    """'a DataFrame with columns [...]' / 'a dict with keys [...]' / 'a float':
    what a glue was given, for the note on its error."""
    import pandas as pd

    if isinstance(value, pd.DataFrame):
        return f"a DataFrame with columns {[str(c) for c in value.columns][:20]}"
    if isinstance(value, dict):
        return f"a dict with keys {[str(k) for k in value][:20]}"
    return f"a {type(value).__name__}"


def _call_glue(spec: GlueSpec, value: Any, param: str) -> Any:
    """Call one glue body. Its own error is re-raised UNCHANGED (type and
    traceback: :func:`scifor.failures.failure_from_exception` finds the
    user's line in it), with a note naming the glue, the input, and what the
    glue was given. The note reaches the journal through
    :func:`scifor.failures.exception_message`; without it a glue's
    ``KeyError: 'seconds'`` named neither the glue nor the input
    (run=c94d0f1b, 2026-12-14)."""
    try:
        return spec.call(value)
    except GlueError:
        raise
    except Exception as exc:
        given = _describe_glue_input(value)
        exc.add_note(f"in glue '{spec.name}' on input '{param}', given {given}")
        Log.debug(
            f"[glue] '{param}': {spec.name} raised {type(exc).__name__}: {exc} "
            f"(given {given})"
        )
        raise


def apply_glue_chain(
    value: Any,
    chain: Sequence[GlueSpec],
    *,
    param: str,
    schema_keys: Iterable[str] | None = None,
) -> Any:
    """Run ``chain`` over ``value``, enforcing the glue contracts.

    For a DataFrame: ``__``-prefixed columns are hidden from the glue and
    re-attached by index afterwards; the row set and the schema-key columns are
    verified unchanged. For anything else (a scalar, an array, a dict) the glue
    is simply called — there are no rows to preserve.

    Returns the reshaped value. Raises :class:`GlueRowsChangedError` or
    :class:`GlueSchemaKeysAlteredError` rather than silently re-attaching a
    partial column.
    """
    if not chain:
        return value

    import pandas as pd

    for spec in chain:
        if not isinstance(value, pd.DataFrame):
            t0 = time.perf_counter()
            value = _call_glue(spec, value, param)
            Log.debug(
                f"[glue] '{param}': applied {spec.name} to "
                f"{type(value).__name__} (non-table, no row check) in "
                f"{time.perf_counter() - t0:.3f}s"
            )
            continue
        value = _apply_one_to_frame(value, spec, param=param, schema_keys=schema_keys)
    return value


def _apply_one_to_frame(
    df: "pd.DataFrame",
    spec: GlueSpec,
    *,
    param: str,
    schema_keys: Iterable[str] | None,
) -> "pd.DataFrame":
    import pandas as pd

    hidden_cols = [c for c in df.columns if str(c).startswith(HIDDEN_PREFIX)]
    hidden = df[hidden_cols] if hidden_cols else None
    visible = df.drop(columns=hidden_cols) if hidden_cols else df

    present_keys = [
        k for k in (schema_keys or ()) if k in visible.columns
    ]
    before = {k: visible[k].tolist() for k in present_keys}
    before_cols = list(visible.columns)
    n_before = len(visible)

    t0 = time.perf_counter()
    out = _call_glue(spec, visible, param)
    elapsed = time.perf_counter() - t0

    if not isinstance(out, pd.DataFrame):
        # A glue that collapses a table to a scalar/array has changed the row
        # set by definition; say so in the row-set vocabulary the user knows.
        raise GlueRowsChangedError(
            f"glue '{spec.name}' on parameter '{param}' was given a "
            f"{n_before}-row table and returned {type(out).__name__}. A glue "
            f"node may change the column space but not the row set — use a "
            f"function node with a saved output for anything that reduces rows."
        )

    # The index must come back UNCHANGED, and dtype counts. ``Index.equals``
    # alone is not enough: it compares values across numeric dtypes, so
    # ``df.set_index("signal")`` on a 0.0/1.0/2.0 column reads as "equal" to
    # the original RangeIndex(3) and slips through — a real re-index that the
    # contract refuses, and one that would make the hidden-column re-attach
    # depend on pandas' cross-dtype alignment rules.
    if (
        len(out) != n_before
        or not out.index.equals(visible.index)
        or out.index.dtype != visible.index.dtype
    ):
        raise GlueRowsChangedError(
            f"glue '{spec.name}' on parameter '{param}' changed the row set: "
            f"{n_before} row(s) in, {len(out)} row(s) out"
            + ("" if len(out) != n_before else " (row index changed)")
            + ". A glue node may change the column space but not the row set — "
            "filtering, aggregating, exploding and re-indexing must be an "
            "ordinary function node with a saved output."
        )

    _check_schema_keys(out, before, spec=spec, param=param)

    added = [c for c in out.columns if c not in before_cols]
    dropped = [c for c in before_cols if c not in out.columns]
    retyped = [
        c
        for c in out.columns
        if c in before_cols and str(out[c].dtype) != str(visible[c].dtype)
    ]
    Log.debug(
        f"[glue] '{param}': applied {spec.name} "
        f"(+{added or '-'}, -{dropped or '-'}, dtype {retyped or '-'}) "
        f"in {elapsed:.3f}s"
    )

    if hidden is not None:
        collisions = [c for c in hidden.columns if c in out.columns]
        if collisions:
            # The glue invented a __-prefixed column; dropping ours silently
            # would corrupt provenance, so its copy loses and we say so.
            Log.warn(
                f"[glue] '{param}': {spec.name} produced internal column(s) "
                f"{collisions} — overwritten by scidb's own bookkeeping"
            )
            out = out.drop(columns=collisions)
        # Re-attached POSITIONALLY (raw values, no index alignment), which is
        # exactly what the row-preservation contract just proved safe. Going
        # through pd.concat would re-align on the index instead — fine for the
        # ordinary case, but it turns a duplicate index label into extra rows
        # rather than an error, and provenance must not depend on that.
        out = out.copy()
        for col in hidden.columns:
            out[col] = hidden[col].to_numpy()
    return out


def _check_schema_keys(
    out: "pd.DataFrame",
    before: dict[str, list],
    *,
    spec: GlueSpec,
    param: str,
) -> None:
    """Verify schema-key columns survived value-identical.

    Step 5 stringifies schema values so they match the loaded table's
    stringified columns. An int/str change on a schema column therefore makes
    *every* combo filter miss and the run "succeeds" having produced nothing —
    the documented succeeds-while-doing-no-work failure mode. Compared by
    value, not dtype, so the message names what actually broke.
    """
    for key, values in before.items():
        if key not in out.columns:
            raise GlueSchemaKeysAlteredError(
                f"glue '{spec.name}' on parameter '{param}' dropped schema-key "
                f"column '{key}'. Schema-key columns are visible to glue so it "
                f"can group by them, but they drive the consuming function's "
                f"per-combo slicing and must come back unchanged."
            )
        after = out[key].tolist()
        if after != values:
            raise GlueSchemaKeysAlteredError(
                f"glue '{spec.name}' on parameter '{param}' altered schema-key "
                f"column '{key}' (e.g. {values[:3]!r} -> {after[:3]!r}). Schema "
                f"values are matched as strings during per-combo slicing, so "
                f"even a dtype change makes every combo filter miss."
            )


# ---------------------------------------------------------------------------
# Fusion helpers used by scidb.for_each
# ---------------------------------------------------------------------------
def log_chains(chains: GlueChains) -> None:
    """One INFO line per glued param — the first entry in the diagnostic trail.

    The predicted confusing failure is "I edited my glue and nothing
    recomputed"; this line proves which bodies the run actually picked up.
    """
    for param in sorted(chains):
        chain = chains[param]
        desc = ", ".join(f"{s.name}@{s.hash[:8]}" for s in chain)
        Log.info(f"[glue] '{param}': chain = [{desc}]")
        for s in chain:
            if s.extra_inputs:
                Log.info(
                    f"[glue] '{param}': '{s.name}' piped into "
                    f"'{s.pipe_param or '<first parameter>'}', extra inputs "
                    f"{ {k: s.extra_inputs[k] for k in sorted(s.extra_inputs)} }"
                )
                Log.debug(
                    f"[glue] '{s.name}': body_hash={s.body_hash} "
                    f"extras_hash={s.extras_hash} hash={s.hash}"
                )


#: Where a variable-fed glue node's body runs (:func:`site_line`).
SITE_PER_ITERATION = "per_iteration"
SITE_WHOLE_TABLE = "whole_table"

_SITE_TEXT = {
    SITE_PER_ITERATION: "per iteration, on the slice its consumer receives",
    SITE_WHOLE_TABLE: "once, on the whole loaded table",
}


def site_line(
    param: str, name: str, language: str, site: str, rows: "int | None" = None
) -> str:
    """The INFO line saying where one glue node's body runs.

    The one owner of this wording; :func:`fuse_glue` logs it for every node,
    in either language (it decides the site, whoever runs the body). It is
    the first line to read when a glue converts fewer rows than its author
    meant (a body written for one slice, handed the whole table, or the
    reverse). ``rows`` is the table's height at the whole-table site.
    """
    text = _SITE_TEXT[site]
    if site == SITE_WHOLE_TABLE and rows is not None:
        text += f" ({int(rows)} row(s): one call sees every iteration's data)"
    return f"[glue] '{param}': {name} ({language}) runs {text}"


def iteration_summary_line(
    param: str, names: Iterable[str], calls: int, seconds: float
) -> str:
    """The INFO line after a run: what one param's per-iteration glue cost.

    One owner for both loops: :class:`PerIterationGlue` (Python bodies) and
    ``+scidb/for_each.m:log_iteration_glue_stats`` (MATLAB bodies).
    """
    return (
        f"[glue] '{param}': {', '.join(str(n) for n in names)} ran per "
        f"iteration: {int(calls)} call(s), {float(seconds):.3f}s in total"
    )


class PerIterationGlue:
    """One param's per-iteration chain: applied to each iteration's value,
    counting its calls and its time.

    The Python loop's Step-16 wrapper calls it on the already-sliced value.
    ``log_summary`` is the line that shows a glue's cost when the same value
    is delivered to many iterations.
    """

    def __init__(
        self,
        param: str,
        chain: Sequence[GlueSpec],
        schema_keys: Iterable[str] | None = None,
        *,
        dict_records: bool = False,
    ) -> None:
        self.param = param
        #: The input's records are dicts, so a list is several records (rows).
        self.dict_records = dict_records
        self.chain = list(chain)
        self.schema_keys = list(schema_keys or [])
        self.calls = 0
        self.seconds = 0.0

    def __call__(self, value: Any) -> Any:
        t0 = time.perf_counter()
        try:
            out = apply_glue_chain(
                value, self.chain, param=self.param, schema_keys=self.schema_keys
            )
            if self.dict_records and isinstance(value, list):
                self._check_record_count(len(value), out)
            return out
        finally:
            self.calls += 1
            self.seconds += time.perf_counter() - t0

    def _check_record_count(self, n_before: int, out: Any) -> None:
        """The row-set contract for several dict records: one result each."""
        n_after = len(out) if hasattr(out, "__len__") and not isinstance(
            out, (str, bytes, Mapping)
        ) else None
        if n_after != n_before:
            got = type(out).__name__ if n_after is None else f"{n_after} record(s)"
            raise GlueRowsChangedError(
                f"glue {chain_names(self.chain)} on parameter '{self.param}' was "
                f"given {n_before} records and returned {got}. A glue node may "
                f"change the fields but not the number of records — use a "
                f"function node with a saved output for anything that reduces them."
            )

    def log_summary(self) -> None:
        if self.calls:
            Log.info(
                iteration_summary_line(
                    self.param, chain_names(self.chain), self.calls, self.seconds
                )
            )


def per_iteration_glue(
    per_combo: "dict[str, list[GlueSpec]] | None",
    schema_keys: Iterable[str] | None = None,
    *,
    dict_params: Iterable[str] = (),
) -> "dict[str, PerIterationGlue]":
    """``{param: PerIterationGlue}`` for :attr:`GlueFusion.per_combo`.
    ``dict_params``: the params delivered as dicts (``state.mapping_inputs``)."""
    dict_params = set(dict_params)
    return {
        p: PerIterationGlue(p, chain, schema_keys, dict_records=p in dict_params)
        for p, chain in sorted((per_combo or {}).items())
    }


@dataclass
class GlueFusion:
    """What the fusion step produced, for the loop and save phases.

    ``per_combo`` are the chain entries that must run post-slice instead of on
    the bulk table. ``virtual`` maps each glued param to its
    ``(chain_hash, input_set_signature, {source_rid: virtual_rid})`` — the
    provenance half of the feature, consumed by the save path.
    """

    per_combo: dict[str, list[GlueSpec]] = field(default_factory=dict)
    virtual: dict[str, tuple[str, str, dict[str, str]]] = field(default_factory=dict)


def fuse_glue(
    loaded_inputs: dict[str, Any],
    chains: GlueChains,
    *,
    schema_keys: Iterable[str] | None = None,
) -> GlueFusion:
    """Apply whole-table glue in place, and route each param's provenance
    through a virtual glue record.

    Runs between Step 10 (``_convert_inputs``) and Step 11 (``__record_id`` →
    ``__rid_{param}`` renaming), which is the placement the whole feature rests
    on: the loaded table already carries schema-key columns so the consumer's
    per-combo slicing is untouched, and it is before rid renaming so provenance
    bookkeeping is untouched.

    Two things happen per glued param:

    1. The whole-table part of the chain is applied to the loaded frame
       (``Fixed`` / ``ColumnSelection`` wrappers are unwrapped and re-wrapped so
       glue sees the frame, never the wrapper).
    2. ``__record_id`` is **rewritten** to the virtual glue rid. Everything
       downstream — Step 11's rename, ``rid_to_bp``, ``__graph_var_bindings``,
       ``invocation_id``, ``skip_computed`` — then works through one extra graph
       hop with no special-casing, which is the only reason an edited glue body
       invalidates the consumer at all (``skip_computed`` compares bindings, and
       never reads version_keys).

    Step 2 happens for the *whole* chain, including its per-iteration part:
    identity must not depend on where the body happens to run.

    Step 1 is for a **Python** chain's whole-table nodes. A MATLAB chain has
    none (``GlueSpec`` refuses the mode) and gets step 2 only: its bodies run
    per iteration in the MATLAB loop, but the identity is still Python's to
    compute, and so is the decision of where each node runs
    (:attr:`GlueFusion.per_combo` is the only list of per-iteration nodes).

    PathInput-fed chains never reach this function (:func:`split_chains`):
    there is no table for them here, and their identity is a different hop.
    """
    import pandas as pd
    import scifor as _scifor

    fusion = GlueFusion()
    for param, chain in chains.items():
        if param not in loaded_inputs:
            Log.warn(
                f"[glue] '{param}': chain declared but no such input on this "
                f"call — glue not applied"
            )
            continue

        per_key = per_combo_chain(chain)
        bulk = bulk_chain(chain)

        data = loaded_inputs[param]
        frame, rewrap = _unwrap_frame(data)

        if frame is None:
            if isinstance(data, (PerComboLoader, PerComboLoaderMerge, _scifor.Merge)):
                # No single table exists yet, so the whole chain has to run
                # post-slice. A Merge is the structural case: it stays a set of
                # CONSTITUENT frames until scifor joins them per combo, and its
                # constituent loading strips every ``__`` column on the way in
                # — so there is no bulk table here and no record id either.
                if bulk:
                    Log.info(
                        f"[glue] '{param}': input has no single loaded table "
                        f"({type(data).__name__}), so its {len(bulk)} "
                        f"whole-table glue node(s) are applied per combo instead"
                    )
                per_key = list(chain)
                bulk = []
            else:
                Log.debug(
                    f"[glue] '{param}': input is "
                    f"{type(data).__name__} (not a table) — glue applied to "
                    f"the value as-is"
                )

        # Which site each node runs at — the first thing to read when a glue
        # sees more (or fewer) rows than its author expected.
        n_rows = len(frame) if frame is not None else None
        for spec in bulk:
            Log.info(
                site_line(param, spec.name, spec.language, SITE_WHOLE_TABLE, n_rows)
            )
        for spec in per_key:
            Log.info(site_line(param, spec.name, spec.language, SITE_PER_ITERATION))
        if bulk:
            if isinstance(data, _scifor.ColumnSelection) and frame is not None:
                frame = _select_before_glue(data, frame, param, schema_keys)
            result = apply_glue_chain(
                frame if frame is not None else data,
                bulk,
                param=param,
                schema_keys=schema_keys,
            )
            loaded_inputs[param] = rewrap(result) if frame is not None else result
            if isinstance(data, _scifor.ColumnSelection) and frame is not None:
                _deliver_glue_output(data, param)
            if isinstance(result, pd.DataFrame):
                frame = result
                Log.info(
                    f"[glue] '{param}': {len(bulk)} whole-table node(s) applied "
                    f"-> {len(result)} rows, {len(result.columns)} cols"
                )
        if per_key:
            fusion.per_combo[param] = per_key
            _note_selection_before_glue(param, data, frame, per_key, schema_keys)

        _route_provenance(
            fusion, loaded_inputs, param, chain, frame, rewrap, source=data
        )

    return fusion


def _route_provenance(
    fusion: GlueFusion,
    loaded_inputs: dict[str, Any],
    param: str,
    chain: Sequence[GlueSpec],
    frame: Any,
    rewrap,
    source: Any = None,
) -> None:
    """Rewrite ``__record_id`` to the virtual glue rid for one param.

    ``source`` is the loaded input as it arrived (before any unwrapping), used
    only to explain *why* identity could not be recorded when it could not.
    """
    import pandas as pd

    if not isinstance(frame, pd.DataFrame) or "__record_id" not in frame.columns:
        # The one thing this feature exists to prevent is an edited glue that
        # silently changes nothing, so the gap is stated rather than logged at
        # DEBUG and forgotten. A Merge gets its own sentence because the
        # reason is structural (see fuse_glue), not an incidental missing
        # column the user could fix by rewiring.
        import scifor as _scifor

        detail = (
            "a Merge input stays a set of constituent frames until scifor "
            "joins them per combo, and its constituents are loaded without "
            "record ids"
            if isinstance(source, _scifor.Merge)
            else "the loaded input carries no __record_id column"
        )
        Log.warn(
            f"[glue] '{param}': {detail}, so this glue cannot be recorded in "
            f"the provenance graph. It WILL reshape the data, but editing its "
            f"body will NOT invalidate downstream results — re-run the "
            f"consuming function explicitly after changing it."
        )
        return

    ch, sig, mapping = virtual_rid_map(frame["__record_id"].dropna(), chain)
    if not mapping:
        return
    frame["__record_id"] = [
        mapping.get(str(r), r) for r in frame["__record_id"].tolist()
    ]
    loaded_inputs[param] = rewrap(frame)
    fusion.virtual[param] = (ch, sig, mapping)
    sample = next(iter(mapping.items()))
    Log.debug(
        f"[glue] virtual record {sample[1]} for input {sample[0]} "
        f"(chain {ch}, input set {sig}, {len(mapping)} record(s))"
    )


class PerPathGlue:
    """Run one PathInput-fed chain once per distinct resolved path.

    THE owner of the "glue at the PathInput's level" rule
    (docs/claude/free-code-glue-nodes.md §1, "A PathInput-fed parameter"):
    within one run, the chain runs once per distinct ``str(path)``, and every
    later combo that resolves to the same file gets the cached result. A
    ``{subject}`` PathInput under a ``[subject, session, trial]`` function is
    therefore glued once per subject, not once per trial.

    Each call hands back a ``copy.deepcopy`` of the cached value, so a
    function that mutates its input cannot leak into the next combo.

    Used by the Python run's ``fn`` wrapper and, for Python glue in a MATLAB
    run, by ``scimatlab.bridge.apply_path_glue``. MATLAB glue keeps its own
    ``containers.Map`` with the same key in ``+scidb/for_each.m``.
    """

    def __init__(self, param: str, chain: Sequence[GlueSpec]) -> None:
        self.param = param
        self.chain = list(chain)
        self._cache: dict[str, Any] = {}
        self.calls = 0

    def __call__(self, value: Any) -> Any:
        import copy

        self.calls += 1
        key = str(value)
        if key in self._cache:
            Log.debug(f"[glue] '{self.param}': path {key} glued (cached)")
        else:
            t0 = time.perf_counter()
            self._cache[key] = apply_glue_chain(value, self.chain, param=self.param)
            Log.debug(
                f"[glue] '{self.param}': path {key} glued (miss) -> "
                f"{type(self._cache[key]).__name__} in "
                f"{time.perf_counter() - t0:.3f}s"
            )
        return copy.deepcopy(self._cache[key])

    def log_summary(self) -> None:
        """INFO: distinct paths vs combos. N == M on a coarse PathInput means
        the cache is not doing its job."""
        if self.calls:
            Log.info(
                f"[glue] '{self.param}': {len(self._cache)} distinct path(s) "
                f"glued for {self.calls} combo(s)"
            )


def per_path_glue(chains: GlueChains) -> "dict[str, PerPathGlue]":
    """``{param: PerPathGlue}`` for a call's Python PathInput-fed chains.
    MATLAB chains are left to ``+scidb/for_each.m``."""
    return {
        p: PerPathGlue(p, chains[p])
        for p in sorted(chains)
        if chain_language(chains[p]) == "python"
    }


def _note_selection_before_glue(
    param: str, data: Any, frame: Any, per_key: Sequence[GlueSpec], schema_keys
) -> None:
    """Say what a per-iteration glue behind a ColumnSelection will receive.

    The glue runs on the value the consumer gets, after scifor sliced AND
    selected (:class:`scifor.ColumnSelection`): ONE column arrives as that
    column's value (a dict, an array, a number), not a table. A glue written
    as ``df['seconds']`` then fails with ``KeyError: 'seconds'`` on every
    combination, with nothing saying why (run=c94d0f1b, 2026-12-14). Several
    columns arrive as a sub-table: INFO only. Iterate selections (one call
    per column) and column groups are for_columns' to describe.
    """
    import scifor as _scifor

    cs = data.data if isinstance(data, _scifor.Fixed) else data
    if not isinstance(cs, _scifor.ColumnSelection) or frame is None:
        return
    if cs.iterate or cs.groups is not None:
        return
    try:
        selected = _scifor.resolve_selected_columns(data, list(schema_keys or []))
    except ValueError as e:
        Log.debug(f"[glue] '{param}': selection not resolvable before the loop ({e})")
        return
    names = chain_names(per_key)
    if len(selected) != 1:
        Log.info(
            f"[glue] '{param}': per-iteration glue {names} receives a table of the "
            f"selected column(s) {selected} for each combination"
        )
        return
    col = selected[0]
    sample = "missing from the loaded table"
    if col in frame.columns:
        values = frame[col].dropna() if len(frame) else frame[col]
        sample = f"e.g. a {type(values.iloc[0]).__name__}" if len(values) else "no values"
    Log.warn(
        f"[glue] '{param}': per-iteration glue {names} receives the VALUE of the "
        f"one selected column '{col}' ({sample}), not a table. A glue that reads "
        f"df['{col}'] will fail with KeyError: '{col}'. Remove the column "
        f"selection to give the glue the table, or write the glue for the bare value."
    )


def _select_before_glue(cs: Any, frame: Any, param: str, schema_keys) -> Any:
    """*frame* restricted to what the ColumnSelection *cs* selects, plus the
    schema-key and ``__`` bookkeeping columns, so a whole-table glue sees the
    selection before it runs.

    A per-iteration glue already did: it runs at the call, after scifor
    sliced and selected. Before 2026-12-10 a whole-table glue saw every column
    and the selection was applied to its output, so one glue received
    different input depending on its mode (a MATLAB run always uses
    whole-table). See docs/claude/free-code-glue-nodes.md §4c.

    The columns are scifor's to resolve (``resolve_selected_columns``, the one
    resolver: explicit list, or all data columns, minus ``excl_columns``).
    """
    import scifor as _scifor

    keys = list(schema_keys or [])
    selected = _scifor.resolve_selected_columns(cs, keys)
    missing = [c for c in selected if c not in frame.columns]
    if missing:
        # scifor raises the same KeyError per combo; say it here, once, too.
        Log.warn(
            f"[glue] '{param}': selected column(s) {missing} are not in the "
            f"loaded table {list(frame.columns)}"
        )
    keep = set(selected) | set(keys)
    restricted = frame[
        [c for c in frame.columns if c in keep or str(c).startswith("__")]
    ]
    Log.info(
        f"[glue] '{param}': column selection {selected} applied before the "
        f"whole-table glue ({len(frame.columns)} -> {len(restricted.columns)} cols)"
    )
    return restricted


def _deliver_glue_output(cs: Any, param: str) -> None:
    """After a whole-table glue: the consumer receives every data column the
    glue returned, as a per-iteration glue's consumer receives its return
    value. The selection was already applied before the glue
    (:func:`_select_before_glue`), so applying it again would only fail on a
    column the glue renamed and hide one it added.

    ``columns=[]`` is scifor's "all data columns". Column groups
    (``for_columns`` with groups) name their columns per group and are kept:
    the glue must keep those names.
    """
    if cs.groups is not None:
        Log.debug(
            f"[glue] '{param}': column groups kept after the glue; the glue "
            f"must keep their column names"
        )
        return
    Log.debug(
        f"[glue] '{param}': consumer receives the glue's data columns "
        f"(selection was {list(cs.columns) or '<all>'}, "
        f"excl={cs.excl_columns}, iterate={cs.iterate})"
    )
    cs.columns = []
    cs.excl_columns = []


def _unwrap_frame(data: Any):
    """Return ``(frame, rewrap)`` for a possibly wrapped loaded input.

    ``Fixed`` and ``ColumnSelection`` both expose ``.data``; the rewrap closure
    puts the reshaped frame back on the same wrapper instance so downstream
    identity checks (``isinstance``) are unaffected.
    """
    import pandas as pd

    import scifor as _scifor

    if isinstance(data, pd.DataFrame):
        return data, lambda df: df
    if isinstance(data, (_scifor.Fixed, _scifor.ColumnSelection)) and isinstance(
        data.data, pd.DataFrame
    ):

        def _rewrap(df, _wrapper=data):
            _wrapper.data = df
            return _wrapper

        return data.data, _rewrap
    return None, lambda v: v
