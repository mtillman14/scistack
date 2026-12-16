"""
Run service: runs a for_each (one node) or a whole pipeline in a background
thread, streams stdout to the clients, and owns the per-run cancellation
registry. ``api/run.py`` holds the handler table (``POST /api/run`` and the
cancel / MATLAB routes) that exposes it on both transports.

A run request:
  {
    "function_name": "compute_rolling_vo2",
    "variants": [
      {"window_seconds": 30, "sample_interval": 5},
      {"window_seconds": 60, "sample_interval": 5}
    ]
  }

Each entry in `variants` is a constants dict. We run one for_each call
per variant. If `variants` is empty we run all known variants from the DB.
"""

import ctypes
import logging
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import contextmanager, redirect_stdout
from dataclasses import dataclass, field
from io import StringIO

from pydantic import BaseModel
from scidb.store.database import DatabaseManager
from scidb.run.foreach_config import RunOptions

from scidb import for_each, using_db
from scifor import LoopHooks, enter_project_root
from scistack_gui.project import registry
from scistack_gui.runtime.db import (
    acquire_db_connection,
    connection_policy,
    external_db_access,
    release_db_connection,
)
from scidb.provenance.intent import ORIGIN_GUI, run_origin, run_output_names
from scistack_gui.domain.output_order import recorded_orders
from scistack_gui.domain.run_options import run_option_defaults
from scistack_gui.domain.schema_selection import is_empty
from scistack_gui.domain.variant_resolver import (
    deduplicate_variants,
    filter_hidden_targets,
    filter_variants,
    hidden_call_ids_for_fn,
)
from scistack_gui.project.step_names import step_name_of
from scistack_gui.services.run_failures import RunFailures, on_error_from_config
from scistack_gui.services import where_service
from scistack_gui.services.run_report_service import matlab_reports_since, reports_wire
from scistack_gui.stores import pipeline_store as _ps
from scistack_gui.runtime.ws_hub import push_message

# This logger is configured in server.py (FastAPI) / __main__.py (JSON-RPC)
# to write to stderr with the "[scistack] …" prefix. The extension forwards
# stderr to the SciStack Output channel, so .info() calls here show up in
# VS Code's UI in addition to being captured by scidb.model.log.Log for the on-disk
# scistack.log file.
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Per-run cancellation registry
# ---------------------------------------------------------------------------
#
# Each entry: {
#   "event": threading.Event,        # set by cancel_run / force_cancel_run
#   "thread": threading.Thread,      # the worker thread running _run_in_thread
#   "cancelled": bool,               # True after cooperative cancel requested
#   "force_cancelled": bool,         # True after force cancel requested
# }
#
# The registry is module-level (process-wide); lookups by run_id are O(1).
# Mutated only from the FastAPI/JSON-RPC handler thread and the worker
# thread's entry/exit, so a plain dict is sufficient.
_active_runs: dict[str, dict] = {}
#: The name of every run thread starts with this (`_start_run_thread`, the
#: one place a run thread is made).
RUN_THREAD_PREFIX = "scistack-run-"
_active_runs_lock = threading.Lock()


def has_active_runs() -> bool:
    """Whether any run thread is registered (running or still unwinding)."""
    with _active_runs_lock:
        return bool(_active_runs)


def _register_run(run_id: str, thread: threading.Thread, **extra) -> threading.Event:
    """THE registration of a run in ``_active_runs``; returns its cancel event.

    Idempotent: :func:`_start_run_thread` registers a run BEFORE its thread
    starts (so a run is visible -- to cancel_run and to a test waiting on it
    -- the moment the dispatch call returns), and the worker registers again
    on entry, keeping the same event. Until 2026-10-26 only the worker
    registered, so a caller polling right after ``POST /api/run`` could see
    an empty registry and conclude the run had finished before it began
    (test_export_round_trip, on a slow CI runner).
    """
    with _active_runs_lock:
        entry = _active_runs.get(run_id)
        if entry is None:
            entry = _active_runs[run_id] = {
                "event": threading.Event(),
                "cancelled": False,
                "force_cancelled": False,
            }
        entry["thread"] = thread
        entry.update(extra)
        return entry["event"]


def _start_run_thread(
    run_id: str, target, args: tuple = (), *, db: "DatabaseManager | None", **extra
) -> None:
    """Register *run_id*, then start *target(*args)* on a daemon thread.

    *db* is the database the thread enters (``scidb.using_db``) for its whole
    life. This is THE thread entry for every run, so no run target calls
    ``set_current_db()`` itself. ``None`` only for a run that never opens the
    database in this process (a MATLAB command run: MATLAB owns the file).

    It also holds the DuckDB CONNECTION for the thread's whole life. Under the
    JSON-RPC server's ``per_request`` policy the connection closes when the
    last holder lets go, and the request that started the run is about to.
    The hold is taken HERE, on the caller's thread, while the request still
    has its own, so there is no window in which it closes. It lives here and
    not in the callers because only ``start_run`` used to do it, and every
    ``start_pipeline_run`` could die with "Connection already closed!"
    (2026-12-16). A thread that hands the file to MATLAB still can:
    ``external_db_access`` closes the connection whatever the count. Under
    the standalone process's ``persistent`` policy there is nothing to hold.
    See docs/claude/matlab-run-database-ownership.md, rule 5.

    The thread's exit is the last word: a run still registered when its
    target returns never popped itself (so never sent ``run_done``); it is
    popped here with a WARNING, so ``_active_runs`` cannot keep a dead run.
    """

    hold = db is not None and connection_policy() == "per_request"

    def _let_go():
        if hold:
            release_db_connection()
            logger.info(
                "[run_service] run thread released the DuckDB connection (run_id=%s)",
                run_id,
            )

    def _body():
        try:
            if db is None:
                target(*args)
                return
            try:
                entered = using_db(db)
                entered.__enter__()
            except BaseException as exc:
                # The target never ran, so nothing else will send run_done:
                # without this the run spins in the GUI until cancelled.
                logger.error(
                    "[run_service] run thread could not enter its database "
                    "(run_id=%s, db=%s)",
                    run_id,
                    type(db).__name__,
                )
                _report_crashed_run(run_id, getattr(target, "__name__", "run"), exc)
                return
            try:
                target(*args)
            finally:
                entered.__exit__(None, None, None)
        finally:
            with _active_runs_lock:
                leaked = _active_runs.pop(run_id, None)
            if leaked is not None:
                logger.warning(
                    "[run_service] run thread exited still registered (run_id=%s): "
                    "no path popped it, so no run_done was sent",
                    run_id,
                )
            _let_go()

    # Named, so a log line says which run a thread is, and so a test can wait
    # for the thread itself: a run leaves `_active_runs` BEFORE it pushes
    # run_done (the pop is its claim to report), so an empty registry does
    # not yet mean the verdict was sent (tests/run_wait.py).
    thread = threading.Thread(target=_body, daemon=True, name=f"{RUN_THREAD_PREFIX}{run_id}")
    # Before registering: if the file is locked this raises into the request,
    # and no run may be left behind in the registry.
    if hold:
        acquire_db_connection()
    _register_run(run_id, thread, **extra)
    try:
        thread.start()
    except BaseException:
        with _active_runs_lock:
            _active_runs.pop(run_id, None)
        _let_go()
        raise
    logger.info(
        "[run_service] run thread started (run_id=%s, db=%s, connection %s)",
        run_id,
        "none" if db is None else "entered",
        "held for the run" if hold else "not held",
    )


class _RunLogRelay(logging.Handler):
    """Relays scifor/scidb INFO+ log records to a run's frontend console.

    The pipeline narrative (banner, progress, run summary, failures) is
    log records since the logging redesign — stdout only carries dry-run
    output — so the frontend gets it from a scoped handler instead.
    Attached to the "scifor"/"scidb" loggers only (never "scistack_gui",
    whose records include the emitter's own debug line — a feedback loop).

    One owner for single-node and pipeline runs (they each had a copy).
    """

    _RELAY_LOGGERS = ("scifor", "scidb")

    def __init__(self, emit: Callable[[str], None]):
        super().__init__(level=logging.INFO)
        self.setFormatter(logging.Formatter("%(message)s"))
        self._emit_text = emit

    def emit(self, record):
        try:
            self._emit_text(self.format(record) + "\n")
        except Exception:
            pass

    def __enter__(self):
        for name in self._RELAY_LOGGERS:
            logging.getLogger(name).addHandler(self)
        return self

    def __exit__(self, *exc):
        for name in self._RELAY_LOGGERS:
            logging.getLogger(name).removeHandler(self)
        return False


@contextmanager
def _run_phase(run_id: str, phase: str):
    """Log how long one named phase of a run took, so a "slow" or "hangs"
    report names its phase (grug stage split_run_in_thread)."""
    started = time.time()
    outcome = "raised"
    try:
        yield
        outcome = "done"
    finally:
        logger.info(
            "[run_thread] phase %s %s in %d ms (run_id=%s)",
            phase,
            outcome,
            int((time.time() - started) * 1000),
            run_id,
        )


class RunRequest(BaseModel):
    function_name: str
    variants: list[dict] = []  # list of constants dicts; empty = run all known
    run_id: str | None = None  # frontend-generated ID; we generate one if absent
    # The picker's pair: ragged `include` prefixes + a standing
    # `exclude_levels` rule. Replaces the old per-key `schema_filter`, which
    # could only express a Cartesian product. None/empty = everything.
    schema_selection: dict | None = None
    schema_level: list[str] | None = None  # which schema keys to iterate; None = all
    run_options: dict | None = None  # {dry_run, save, distribute}; all optional
    # The canvas node the user actually clicked Run on. Optional for back-
    # compat, but required to disambiguate once >1 node shares function_name
    # with a different wiring (see execution_service.derive_target_for_node)
    # — without it, targets are derived by NAME alone and a click on one
    # node's Run button can silently execute a DIFFERENT node's real history.
    node_id: str | None = None
    # A hint from the canvas node's data.language. NOT authoritative — the
    # backend asks matlab_registry itself (see route_matlab_single_run), so
    # a browser client that never sends this still gets MATLAB routing.
    language: str | None = None
    # The node's output types, in handle order. MATLAB: output parameter names
    # for command generation when the function has no DB history yet
    # (generate_matlab_command). Python: the outputs a for_columns selection
    # that splits its groups pairs with (execution_service.run_output_types).
    output_types: list[str] | None = None


@dataclass
class _SingleRun:
    """What the phases of one single-function run share: its fixed context
    and its running tally.

    ``combo_totals`` is accumulated across targets from scifor's
    authoritative "summary" progress events: for_each never raises on
    iteration failures (continue-and-report), so success must be decided
    from these counts — NOT from "the for_each call returned". skip_computed
    skips are removed before the loop and never inflate 'failed'.
    ``run_failures`` (scifor.failures via services.run_failures) is the one
    collector the console text, run_done.failures, the node badge, failures
    panel and Problems panel all read.
    """

    run_id: str
    function_name: str
    db: DatabaseManager
    node_id: str | None
    node_output_types: list[str] | None
    schema_selection: dict | None
    emit: Callable[[str], None]
    cancel_event: threading.Event
    run_failures: "RunFailures"
    combo_totals: dict = field(
        default_factory=lambda: {"completed": 0, "failed": 0, "no_data": 0}
    )
    success: bool = True
    cancelled: bool = False
    #: The stored runs this click left (`_run_summary.run_id`, one per
    #: for_each; from scidb's `run_recorded` progress event), for
    #: run_done.reports.
    report_run_ids: list = field(default_factory=list)
    #: A Try run's reports (scidb.run.try_step.describe_try), one per target;
    #: None for a normal run.
    try_results: "list | None" = None
    #: "Test glue": the consumer is replaced by scidb's GlueProbe, so the glue
    #: runs here, where the debugger is attached (run_options.glue_test).
    glue_test: bool = False
    #: The consumer is a MATLAB function. Its glue is applied as for any
    #: consumer (per iteration); the glue test only names the language in its
    #: log lines.
    consumer_is_matlab: bool = False

    def is_cancelled(self) -> bool:
        return self.cancel_event.is_set()


@dataclass
class _PreparedRun:
    """The targets of a run and the options every target runs with."""

    targets: list[dict]  # unique, hidden filtered: what executes
    overridden_targets: list[dict]  # before de-duplication: what the node claims
    recorded_output_order: object
    dry_run: bool
    save: bool
    distribute: bool
    as_table: object
    on_error: str
    level: object
    for_each_schema_keys: object
    where_arg: object
    try_run: bool = False
    #: Skip combinations already up to date (scidb's default, domain.run_options).
    skip_computed: bool = True
    glue_test: bool = False


@dataclass
class _TargetCall:
    """One target's for_each arguments, resolved from its bindings."""

    inputs: dict
    glue: dict | None
    parameter_names: dict | None
    #: Port defaults this target runs with (``derive_target_for_node``).
    declared_values: dict | None
    step: str | None
    output_classes: list
    declared_ports: list | None


def _run_emitter(run_id: str) -> Callable[[str], None]:
    def emit(text: str):
        logger.debug(
            "[run_thread] Emitting output for run_id=%s: %s", run_id, text.rstrip()
        )
        push_message({"type": "run_output", "run_id": run_id, "text": text})

    return emit


def _end_run_early(run_id: str, error: str, why: str, **fields) -> None:
    """A run that stops before its first target: run_done, then unregister."""
    push_message(
        {
            "type": "run_done",
            "run_id": run_id,
            "success": False,
            "error": error,
            **fields,
        }
    )
    with _active_runs_lock:
        _active_runs.pop(run_id, None)
    logger.info("[run_thread] Thread exiting due to %s (run_id=%s)", why, run_id)


def _run_in_thread(
    run_id: str,
    function_name: str,
    variants: list[dict],
    db: DatabaseManager,
    schema_selection: dict | None = None,
    schema_level: list[str] | None = None,
    run_options: dict | None = None,
    node_id: str | None = None,
    node_output_types: list[str] | None = None,
):
    """
    ``node_output_types``: the node's outputs in handle order (the request's
    ``output_types``), which a splitting for_columns selection pairs with.

    Executed in a background thread that ``_start_run_thread`` already
    entered *db* on. Runs for_each for each variant, captures stdout
    line-by-line, and pushes it to the WebSocket queue. Its phases, each
    timed in the log (``phase <name> done in N ms``):

    - ``resolve_function``: the registry lookup (``_resolve_function``).
    - ``prepare``: targets, pending overrides, hides, options and the level
      (``_prepare_run``).
    - ``execute``: one for_each per target (``_execute_targets``), which ends
      with ``_report_run_done`` whatever happens.
    """
    logger.info(
        "[run_thread] Thread started for run_id=%s, function=%s, variants=%d, "
        "schema_level=%s, schema_selection=%s, run_options=%s",
        run_id,
        function_name,
        len(variants or []),
        schema_level,
        _summarize_selection(schema_selection),
        run_options,
    )
    # Register this run so cancel_run/force_cancel_run can find it.
    logger.info(
        "[run_thread] Registering run in active runs registry (run_id=%s)", run_id
    )
    cancel_event = _register_run(run_id, threading.current_thread())
    logger.debug("[run_thread] Run registered successfully (run_id=%s)", run_id)

    # Every execution starts from the project root (a previous run's user
    # code may have chdir'd). MATLAB scripts do the same via
    # matlab_command._working_directory_lines.
    enter_project_root()

    run = _SingleRun(
        run_id=run_id,
        function_name=function_name,
        db=db,
        node_id=node_id,
        node_output_types=node_output_types,
        schema_selection=schema_selection,
        emit=_run_emitter(run_id),
        cancel_event=cancel_event,
        run_failures=RunFailures(run_id),
        glue_test=is_glue_test(run_options),
    )
    if run.glue_test:
        # The consumer never runs, so it need not be in the Python registry: a
        # MATLAB consumer is the usual case.
        from scistack_gui.matlab import registry as matlab_registry

        run.consumer_is_matlab = matlab_registry.is_matlab_function(function_name)
        fn = None
        logger.info(
            "[glue-test] testing the glue feeding '%s' (%s consumer, node=%s, run_id=%s)",
            function_name,
            "MATLAB" if run.consumer_is_matlab else "Python",
            node_id,
            run_id,
        )
    else:
        with _run_phase(run_id, "resolve_function"):
            fn = _resolve_function(run)
        if fn is None:
            return
    with _run_phase(run_id, "prepare"):
        prep = _prepare_run(run, variants, schema_level, run_options)
    if prep is None:
        return
    with _run_phase(run_id, "execute"):
        _execute_targets(run, fn, prep)


def _resolve_function(run: _SingleRun):
    """The registered Python function, or None after ending the run."""
    logger.info(
        "[run_thread] Looking up function '%s' in registry (run_id=%s)",
        run.function_name,
        run.run_id,
    )
    try:
        fn = registry.get_function(run.function_name)
    except KeyError as e:
        logger.warning(
            "[run_thread] Function not found: %s (run_id=%s)", e, run.run_id
        )
        _end_run_early(run.run_id, str(e), "function not found", cancelled=False)
        return None
    logger.debug("[run_thread] Function found: %s (run_id=%s)", fn, run.run_id)
    return fn


@dataclass
class _RunOpts:
    """The node's run options with for_each's defaults filled in."""

    dry_run: bool
    save: bool
    distribute: bool
    as_table: object
    on_error: str
    #: "▶ Try on…" (GitHub #28): save off and no run record at all.
    try_run: bool = False
    skip_computed: bool = True
    #: "Test glue": a Try whose consumer is GlueProbe (run_options.glue_test).
    glue_test: bool = False


def _prepare_run(
    run: _SingleRun,
    variants: list[dict],
    schema_level: list[str] | None,
    run_options: dict | None,
) -> "_PreparedRun | None":
    """What this run executes and how, or None after ending the run (nothing
    to run). Each step is its own function, timed as ``prepare.<step>``."""
    run_id = run.run_id
    with _run_phase(run_id, "prepare.derive_targets"):
        fn_variants = _derive_targets(run)
    if fn_variants is None:
        return None
    with _run_phase(run_id, "prepare.resolve_variants"):
        overridden_targets, unique_targets, pending_consts = _resolve_variants(
            run, fn_variants, variants
        )
    # Whether this function's runs wrote its outputs together (one call) or
    # separately (execution_service.run_output_types), from the run log.
    recorded_output_order = recorded_orders(run.db, [run.function_name]).get(
        run.function_name
    )
    opts = _resolve_run_options(run_id, run_options)
    with _run_phase(run_id, "prepare.drop_hidden"):
        unique_targets = _drop_hidden_targets(run, unique_targets, pending_consts, opts)
    with _run_phase(run_id, "prepare.level"):
        level = _resolve_level(run, unique_targets, schema_level)

    # The node's STORED filters, the one route every run path reads
    # (where_service). A row that cannot be used ends the run with its reason
    # rather than running unfiltered.
    with _run_phase(run_id, "prepare.where"):
        try:
            where_arg = where_service.where_for_node(
                run.db, run.node_id, route="python run"
            )
        except ValueError as exc:
            _end_run_early(run_id, str(exc), "unusable where= filter", cancelled=False)
            return None

    logger.info(
        "[run_thread] Starting execution of %d target(s) for '%s' "
        "(dry_run=%s, save=%s, distribute=%s, as_table=%s, iterating=%s, schema_selection=%s) (run_id=%s)",
        len(unique_targets),
        run.function_name,
        opts.dry_run,
        opts.save,
        opts.distribute,
        opts.as_table,
        level.describe(),
        _summarize_selection(run.schema_selection),
        run_id,
    )
    return _PreparedRun(
        targets=unique_targets,
        overridden_targets=overridden_targets,
        recorded_output_order=recorded_output_order,
        dry_run=opts.dry_run,
        save=opts.save,
        distribute=opts.distribute,
        as_table=opts.as_table,
        on_error=opts.on_error,
        level=level,
        # for_each's own spelling: None = one call, [keys] = iterate them.
        # Never the node's raw list — `schema_keys=[]` would iterate EVERY
        # key (F26).
        for_each_schema_keys=level.for_each_schema_keys(),
        where_arg=where_arg,
        try_run=opts.try_run,
        skip_computed=opts.skip_computed,
        glue_test=opts.glue_test,
    )


def _derive_targets(run: _SingleRun) -> "list[dict] | None":
    """The node's for_each targets, or None after ending the run (none).

    DB history with manual-wiring overrides, or the manual-edge fallback.
    Shared with the pipeline compiler (execution_service) so per-node and
    pipeline runs derive identically. When node_id is given, scope derivation
    to that EXACT node's own wiring (derive_target_for_node) rather than every
    node/call site sharing function_name — required once more than one wiring
    of the same function name can coexist on a canvas.
    """
    db, run_id, function_name, node_id = run.db, run.run_id, run.function_name, run.node_id
    logger.info(
        "[run_thread] Deriving targets for '%s' (node_id=%s, run_id=%s)",
        function_name,
        node_id,
        run_id,
    )
    if node_id:
        from scistack_gui.services.execution_service import derive_target_for_node

        fn_variants = derive_target_for_node(db, node_id)
    else:
        from scistack_gui.services.execution_service import derive_fn_targets

        fn_variants = derive_fn_targets(db, function_name)
    logger.debug(
        "[run_thread] Derived %d target(s) for '%s' (run_id=%s)",
        len(fn_variants),
        function_name,
        run_id,
    )
    if fn_variants:
        return fn_variants
    from scistack_gui.services.execution_service import no_targets_message

    error = no_targets_message(db, function_name, node_id)
    logger.info(
        "[run_thread] no targets for '%s' (run_id=%s): %s",
        function_name,
        run_id,
        error,
    )
    _end_run_early(run_id, error, "no targets")
    return None


def _resolve_variants(
    run: _SingleRun, fn_variants: list[dict], variants: list[dict]
) -> "tuple[list[dict], list[dict], dict]":
    """``(overridden_targets, unique_targets, pending_consts)``: the requested
    variants, with staged pending constants applied, then de-duplicated.
    Also claims this run's wiring for its node (D-2026-09-22-2)."""
    db, run_id = run.db, run.run_id
    logger.info("[run_thread] Resolving variants to execute (run_id=%s)", run_id)
    if variants:
        logger.debug(
            "[run_thread] Filtering %d DB variants to requested %d variants (run_id=%s)",
            len(fn_variants),
            len(variants),
            run_id,
        )
        targets = filter_variants(fn_variants, variants)
    else:
        logger.debug(
            "[run_thread] Using all %d DB variants (run_id=%s)",
            len(fn_variants),
            run_id,
        )
        targets = fn_variants

    # Staged pending constants override DB values on the derived targets —
    # shared helper with the pipeline compiler so eager and pull runs
    # materialize staged values identically. Deduplicate AFTER overriding:
    # targets differing only in the overridden constant collapse together.
    from scistack_gui.services.execution_service import apply_pending_overrides

    pending_consts = _ps.get_pending_constants(db)
    if pending_consts:
        logger.info(
            "[run_thread] Pending constants will override DB values: %s (run_id=%s)",
            list(pending_consts.keys()),
            run_id,
        )
    overridden_targets = apply_pending_overrides(targets, pending_consts)
    unique_targets = deduplicate_variants(overridden_targets)
    logger.debug(
        "[run_thread] After override + deduplication: %d unique targets (run_id=%s)",
        len(unique_targets),
        run_id,
    )

    # D-2026-09-22-2: a GUI-started run records which node it belongs to NOW,
    # while the node id is in hand. Without it, the wiring this run is about
    # to write appears in history unclaimed and the next graph build has to
    # infer an owner — which is what used to produce a second node beside the
    # one the user clicked (docs/claude/node-identity.md).
    #
    # From the targets BEFORE de-duplication: `deduplicate_variants` keys on
    # constants alone, so it keeps ONE target of a two-output node. Claiming
    # from that hashed the first output alone, the other output came out
    # unclaimed, and the next build minted a second node for it (2026-11-04).
    from scistack_gui.services.execution_service import record_dispatch_wirings

    if run.glue_test:
        # The node itself does not run, so there is no wiring of its to claim.
        logger.debug("[glue-test] no dispatch wiring recorded (run_id=%s)", run_id)
    else:
        record_dispatch_wirings(db, run.node_id, run.function_name, overridden_targets, run_id)
    return overridden_targets, unique_targets, pending_consts


def is_glue_test(run_options: "dict | None") -> bool:
    """Whether a run request is a "Test glue" (``run_options.glue_test``).

    The one reader of the flag: ``start_run`` keeps such a run in Python even
    for a MATLAB consumer, and the run thread swaps the consumer for scidb's
    GlueProbe. See docs/claude/free-code-glue-nodes.md, "Testing glue on its own".
    """
    return bool((run_options or {}).get("glue_test"))


def _resolve_run_options(run_id: str, run_options: dict | None) -> _RunOpts:
    """The node's run options over for_each's own defaults."""
    logger.info("[run_thread] Extracting run options (run_id=%s)", run_id)
    # Defaults come from scidb.for_each's signature (domain.run_options),
    # the same answer the sidebar's non-default badges compare against.
    defaults = run_option_defaults()
    raw = run_options or {}
    glue_test = is_glue_test(raw)
    # A glue test is a Try: save off, skip_computed off, nothing recorded.
    try_run = bool(raw.get("try")) or glue_test
    opts = _RunOpts(
        dry_run=False if try_run else raw.get("dry_run", defaults["dry_run"]),
        save=False if try_run else raw.get("save", defaults["save"]),
        distribute=raw.get("distribute", defaults["distribute"]),
        as_table=raw.get("as_table", defaults["as_table"]),
        on_error=on_error_from_config(raw),
        try_run=try_run,
        glue_test=glue_test,
        # A Try shows the function's output; skipping would leave nothing to show.
        skip_computed=False
        if try_run
        else bool(raw.get("skip_computed", defaults["skip_computed"])),
    )
    if try_run:
        logger.info("[run_thread] Try: save off, nothing recorded (run_id=%s)", run_id)
    logger.info(
        "[run_thread] Run options: dry_run=%s, save=%s, distribute=%s, as_table=%s, "
        "on_error=%s, skip_computed=%s (%s) (run_id=%s)",
        opts.dry_run,
        opts.save,
        opts.distribute,
        opts.as_table,
        opts.on_error,
        opts.skip_computed,
        "node option" if "skip_computed" in raw else "scidb default",
        run_id,
    )
    return opts


def _drop_hidden_targets(
    run: _SingleRun, unique_targets: list[dict], pending_consts: dict, opts: _RunOpts
) -> "list[dict]":
    """Hidden combos (see plan-combo-hiding.md): never delete data, just
    exclude a specific already-hidden Cartesian-product row from actually
    running, using THIS chokepoint's own distribute/as_table so a hidden
    pending combo's stored call_id stays consistent with what would actually
    execute here. The hides of the node's own canvas (domain.visibility); a
    run with no node id (the name-scoped fallback) has no canvas and sees
    every canvas's."""
    from scistack_gui.domain.visibility import Visibility

    db, node_id = run.db, run.node_id
    vis = Visibility.load(db)
    hidden_ids = (
        vis.hidden_node_ids(vis.canvas_of_node(node_id))
        if node_id
        else vis.hidden_node_ids_any_canvas()
    )
    before = len(unique_targets)
    kept = filter_hidden_targets(
        unique_targets,
        run.function_name,
        hidden_call_ids_for_fn(hidden_ids, run.function_name),
        pending_consts,
        RunOptions(distribute=opts.distribute, as_table=opts.as_table),
    )
    if len(kept) != before:
        logger.info(
            "[run_thread] %d target(s) excluded as hidden (run_id=%s)",
            before - len(kept),
            run.run_id,
        )
    return kept


def _resolve_level(run: _SingleRun, unique_targets: list[dict], schema_level):
    """Which schema keys this run iterates. ONE owner decides, for every
    route (execution_service.default_schema_level -> scidb.run.schema_level):
    the node's stated level (`[]` = one call), else where THIS node last ran
    under its current wiring, else its inputs' level, else every key.

    `schema_selection` does NOT change this: a location selection says WHICH
    combos to run, never whether to iterate."""
    from scistack_gui.services.execution_service import default_schema_level

    level, _why = default_schema_level(
        run.db,
        run.function_name,
        unique_targets,
        stated=schema_level,
        node_id=run.node_id,
        route=f"python run {run.run_id}",
    )
    if not is_empty(run.schema_selection):
        # INFO, not DEBUG: this changes which combos run, and a run that does
        # less than expected is read as a broken pipeline unless the log says
        # a selection was in force. scifor logs the resulting counts.
        logger.info(
            "[run_thread] Schema selection: %s (run_id=%s)",
            _summarize_selection(run.schema_selection),
            run.run_id,
        )
    return level

def _execute_targets(run: _SingleRun, fn, prep: _PreparedRun) -> None:
    """One for_each per target, then ``_report_run_done`` whatever happened."""
    from scistack_gui.services.execution_service import UnconnectedOutputPortError

    run_id, n_targets = run.run_id, len(prep.targets)
    run_started_at = time.time()
    try:
        for idx, v in enumerate(prep.targets, 1):
            # Cooperative cancel: stop before launching the next variant.
            if run.is_cancelled():
                logger.info(
                    "[run_thread] Cancel detected between variants — stopping (run_id=%s, target=%d/%d)",
                    run_id,
                    idx,
                    n_targets,
                )
                run.cancelled = True
                run.emit("⛔ Cancelled\n")
                break
            logger.info(
                "[run_thread] Processing target %d/%d (run_id=%s)",
                idx,
                n_targets,
                run_id,
            )
            try:
                call = _build_target_call(run, prep, v, idx)
            except (KeyError, UnconnectedOutputPortError) as e:
                logger.error(
                    "[run_thread] Failed to resolve input/output types for target %d: %s (run_id=%s)",
                    idx,
                    e,
                    run_id,
                )
                run.emit(f"Error: {e}\n")
                run.success = False
                continue
            if not _run_target(run, fn, prep, call, v, idx):
                break
    except KeyboardInterrupt:
        # Defence in depth: if KeyboardInterrupt slips past the per-target
        # handler (e.g. fired between targets), still cancel cleanly.
        logger.warning(
            "[run_thread] Interrupted by KeyboardInterrupt at top level (run_id=%s)",
            run_id,
        )
        run.cancelled = True
        run.emit("⛔ Force-cancelled\n")
    finally:
        _report_run_done(run, run_started_at)


def _build_target_call(
    run: _SingleRun, prep: _PreparedRun, v: dict, idx: int
) -> _TargetCall:
    """Resolve one target's inputs and outputs. Raises KeyError or
    UnconnectedOutputPortError when its types can't be resolved."""
    run_id, function_name, node_id = run.run_id, run.function_name, run.node_id
    logger.debug(
        "[run_thread] Building inputs for target %d (run_id=%s)",
        idx,
        run_id,
    )
    # Variable-class inputs + scalar constants (pending overrides already
    # applied in _prepare_run) + any PathInput-backed params — shared with
    # the pipeline-compiler path so this logic (including PathInput
    # construction) lives in one place. See execution_service.build_run_inputs.
    from scistack_gui.services.execution_service import (
        build_run_glue,
        build_run_inputs,
        build_run_declared_names,
        declared_output_classes,
        run_output_types,
    )

    inputs = build_run_inputs(v, function_name, node_id=node_id)
    # Glue is a property of this step's input binding, resolved right beside
    # the inputs it reshapes — never a step, never a run of its own.
    glue_arg = build_run_glue(v, function_name) or None
    parameter_names_arg = build_run_declared_names(v) or None
    if prep.glue_test:
        return _glue_test_call(run, v, idx, inputs, glue_arg, parameter_names_arg)
    # The node's step name (Q6): its runs are named however they are started,
    # so a later script run of the same step name is attributed to this node.
    step_arg = step_name_of(run.db, node_id) if node_id else None
    logger.debug(
        "[run_thread] Built inputs for %d param(s): %s (run_id=%s)",
        len(inputs),
        list(inputs),
        run_id,
    )

    # Kept for its KeyError: an unregistered output type fails here, before
    # the outputs below are resolved.
    registry.get_variable_class(v["output_type"])
    # One output per call, except a for_columns selection that splits its
    # groups across the node's outputs: then every output, in handle order
    # (execution_service.run_output_types).
    #
    # Python ports declared on the node: one call, every port, in port order
    # (port i = return value i).
    declared = declared_output_classes(run.db, node_id, function_name)
    if declared is not None:
        declared_ports, declared_classes = declared
        output_classes = [registry.get_variable_class(c) for c in declared_classes]
    else:
        declared_ports = None
        output_classes = [
            registry.get_variable_class(t)
            for t in run_output_types(
                inputs,
                run.node_output_types,
                v["output_type"],
                prep.recorded_output_order,
            )
        ]
    # INFO: which outputs this call writes, and in which order, is what
    # output order is about (plan-output-order-owner Stage 0).
    logger.info(
        "[run_thread] target %d writes output(s) %s (target output_type=%s, "
        "node handles=%s, run_id=%s)",
        idx,
        [c.__name__ for c in output_classes],
        v["output_type"],
        run.node_output_types,
        run_id,
    )
    # The dispatch claim covers every output of the node's targets. A run
    # that writes fewer leaves the rest unwritten, and the recorded wiring no
    # longer matches the claim, so the next build mints a second node. The
    # GUI sends its handles; say so when a request without them lands here.
    unwritten = sorted(
        {t.get("output_type") for t in prep.overridden_targets}
        - {c.__name__ for c in output_classes}
        - {None}
    )
    if unwritten:
        logger.warning(
            "[run_thread] target %d does not write output(s) %s of this "
            "node (node handles=%s, recorded orders=%s, run_id=%s)",
            idx,
            unwritten,
            run.node_output_types,
            prep.recorded_output_order,
            run_id,
        )
    return _TargetCall(
        inputs=inputs,
        glue=glue_arg,
        parameter_names=parameter_names_arg,
        declared_values=v.get("declared_values") or None,
        step=step_arg,
        output_classes=output_classes,
        declared_ports=declared_ports,
    )


def _record_glue_test(
    run: _SingleRun, probe, label: str, summary: dict, printed: str, started_at: float
) -> None:
    """A glue test's report: what the glued parameters arrived as, per location
    (scidb owns it: ``GlueProbe.describe``), in the Try popup's shape."""
    res = probe.describe(
        f"glue into {label}",
        failures=summary.get("failures") or [],
        printed=printed,
        duration_ms=int((time.time() - started_at) * 1000),
    )
    run.try_results = (run.try_results or []) + [res.to_dict()]


def _glue_test_call(
    run: _SingleRun, v: dict, idx: int, inputs: dict, glue, parameter_names
) -> _TargetCall:
    """One target's call for "Test glue": the consumer's inputs and glue, and
    no outputs (GlueProbe returns nothing and nothing is saved).

    The glue runs per iteration whatever the consumer's language, as in the
    real run. For a MATLAB consumer the real run hands the glue MATLAB's
    value converted to Python (``scimatlab.bridge.apply_iteration_glue``),
    where this hands it the value a Python consumer would get: the same data,
    but a container type can differ (docs/claude/free-code-glue-nodes.md,
    "Testing glue on its own").
    """
    logger.info(
        "[glue-test] target %d: consumer=%s (%s) chains=%s (run_id=%s)",
        idx,
        run.function_name,
        "matlab" if run.consumer_is_matlab else "python",
        {
            p: [f"{s.name} (whole_table={s.whole_table})" for s in chain]
            for p, chain in (glue or {}).items()
        },
        run.run_id,
    )
    return _TargetCall(
        inputs=inputs,
        glue=glue,
        parameter_names=parameter_names,
        declared_values=v.get("declared_values") or None,
        step=None,
        output_classes=[],
        declared_ports=None,
    )


def _record_try(run: _SingleRun, result_tbl, call: _TargetCall, summary: dict, printed: str, started_at: float) -> None:
    """A Try target's report (scidb owns it: scidb.run.try_step.describe_try)."""
    from scidb.run.try_step import describe_try

    try:
        res = describe_try(
            run.db, result_tbl, call.output_classes, run.function_name,
            failures=summary.get("failures") or [], printed=printed,
            duration_ms=int((time.time() - started_at) * 1000),
        )
        run.try_results = (run.try_results or []) + [res.to_dict()]
    except Exception as e:  # the run itself succeeded; say why there is no report
        logger.warning("[run_thread] Try report not built: %s: %s (run_id=%s)", type(e).__name__, e, run.run_id)
        run.try_results = (run.try_results or []) + [{"function_name": run.function_name, "notes": [str(e)], "rows": []}]


def _target_label(function_name: str, v: dict) -> str:
    """``fn(k=v, ...)`` for a target's console lines (constants are final:
    pending overrides already applied)."""
    if not v["constants"]:
        return function_name
    consts = ", ".join(f"{k}={val}" for k, val in v["constants"].items())
    return f"{function_name}({consts})"


def _binding_summary(v: dict) -> dict:
    """Every binding kind, tagged by origin. This used to print
    ``input_types`` alone — variables only — so a healthy PathInput-fed run
    logged ``inputs={}``, which is the exact signature the zero-combo
    warning in ``_report_run_done`` tells you to look for."""
    summary = {}
    for param, b in (v.get("bindings") or {}).items():
        if b["kind"] == "variable":
            summary[param] = b["ref"]
        elif b["kind"] == "colname":
            summary[param] = "ColName()"
        else:
            summary[param] = f"{b['kind']}:{b['ref']}"
    return summary


def _run_target(
    run: _SingleRun,
    fn,
    prep: _PreparedRun,
    call: _TargetCall,
    v: dict,
    idx: int,
) -> bool:
    """Run for_each for one target. False = stop the loop (force-cancelled)."""
    run_id, function_name = run.run_id, run.function_name
    if prep.try_run and run.try_results is None:
        run.try_results = []  # run_done carries the Try section even if every target fails
    n_targets = len(prep.targets)
    label = _target_label(function_name, v)
    bindings = _binding_summary(v)
    logger.info(
        "[run_thread] Target %d/%d -> %s, inputs=%s, constants=%s, "
        "output=%s (run_id=%s)",
        idx,
        n_targets,
        label,
        bindings or "{} (nothing wired)",
        v.get("constants") or {},
        v["output_type"],
        run_id,
    )
    run.emit(f"▶ Running {label}\n")

    # Emit structured run_start message for the frontend.
    logger.debug(
        "[run_thread] Emitting run_start message for target %d (run_id=%s)",
        idx,
        run_id,
    )
    started_at = time.time()
    push_message(
        {
            "type": "run_start",
            "run_id": run_id,
            "function_name": function_name,
            "constants": v["constants"],
            "input_types": {k: str(vt) for k, vt in v["input_types"].items()},
            "output_type": v["output_type"],
            "started_at": started_at,
        }
    )

    combo_totals = run.combo_totals
    target_snapshot = dict(combo_totals)
    target_summary: dict = {"failures": []}

    # "Test glue": scidb's GlueProbe stands in for the consumer.
    probe = None
    if prep.glue_test:
        from scidb.run.try_step import GlueProbe

        probe = GlueProbe(call.glue or {})
        fn = probe.fn

    # Progress callback: relay structured progress to the frontend.
    def _progress_fn(info: dict):
        if probe is not None:
            probe.note_progress(info)
        # The end-of-run summary carries this target's final counts.
        if info.get("event") == "summary":
            target_summary["failures"] = info.get("failures") or []
            combo_totals["completed"] += info.get("completed", 0)
            no_data = info.get("no_data", 0)
            combo_totals["failed"] += info.get(
                "failed", info.get("skipped", 0) - no_data
            )
            combo_totals["no_data"] += no_data
        # scidb's notice that the run was stored: which report to open.
        # Not a loop event, so it is not relayed as run_progress.
        if info.get("event") == "run_recorded":
            run.report_run_ids.append(info.get("run_id"))
            logger.info(
                "[run_thread] run recorded as %s (run_id=%s)", info.get("run_id"), run_id
            )
            return
        # Convert metadata values to strings for JSON serialization.
        meta = {str(k): str(val) for k, val in info.get("metadata", {}).items()}
        logger.debug(
            "[run_thread] Progress update: event=%s, current=%d, total=%d (run_id=%s)",
            info["event"],
            info["current"],
            info["total"],
            run_id,
        )
        push_message(
            {
                "type": "run_progress",
                "run_id": run_id,
                "event": info["event"],
                "current": info["current"],
                "total": info["total"],
                "completed": info["completed"],
                "skipped": info["skipped"],
                "no_data": info.get("no_data"),
                "metadata": meta,
                # combo_skip: the small failure form (reason, no_data,
                # user_frame); tracebacks travel once, in run_done.
                "failure": info.get("failure"),
            }
        )

    # Relay the run narrative (log records) plus any stdout (dry-run output)
    # to the frontend console.
    logger.info(
        "[run_thread] Executing for_each for target %d (run_id=%s)", idx, run_id
    )
    buf = StringIO()
    try:
        # This run reads the intent store (rule 3): label it so the `_run`
        # row says so, and a later script run of the same function can be
        # told apart from it on the canvas.
        relay = _RunLogRelay(run.emit)
        names = run_output_names(call.declared_ports)
        from contextlib import nullcontext

        from scidb.provenance.run_summary import recording_suppressed

        quiet = recording_suppressed() if prep.try_run else nullcontext()
        from scistack_gui.services import key_scope_service

        # The key scope of the tab the node sits on (`task = ROM`).
        tab_scope = key_scope_service.node_scope(run.db, run.node_id)
        with relay, redirect_stdout(buf), run_origin(ORIGIN_GUI), names, quiet, tab_scope:
            result_tbl = for_each(
                fn,
                inputs=call.inputs,
                outputs=call.output_classes,
                dry_run=prep.dry_run,
                save=prep.save,
                distribute=prep.distribute,
                as_table=prep.as_table,
                where=prep.where_arg,
                skip_computed=prep.skip_computed,
                on_error=prep.on_error,
                glue=call.glue,
                parameter_names=call.parameter_names,
                declared_values=call.declared_values,
                step=call.step,
                hooks=LoopHooks(progress_fn=_progress_fn, cancel_check=run.is_cancelled),
                # The picker's pair, applied to the COMBO list by scifor.
                # Distinct from schema_keys below, which says which keys to
                # iterate at all.
                locations=run.schema_selection,
                # scidb.for_each's parameter is `schema_keys`. `schema_level`
                # is this module's GUI-facing name for it; passing
                # `schema_level=` once landed in for_each's
                # **metadata_iterables catch-all and silently made a bogus
                # metadata axis (see execution_service.build_backend_pipeline).
                schema_keys=prep.for_each_schema_keys,
            )
        output = buf.getvalue()
        if output:
            logger.debug(
                "[run_thread] Captured %d bytes of stdout (run_id=%s)",
                len(output),
                run_id,
            )
            run.emit(output)
        if probe is not None:
            _record_glue_test(run, probe, label, target_summary, output, started_at)
        elif prep.try_run:
            _record_try(run, result_tbl, call, target_summary, output, started_at)
        target_ms = int((time.time() - started_at) * 1000)
        target_failed = combo_totals["failed"] - target_snapshot["failed"]
        target_no_data = combo_totals["no_data"] - target_snapshot["no_data"]
        target_completed = combo_totals["completed"] - target_snapshot["completed"]
        if target_failed:
            logger.warning(
                "[run_thread] Target %d/%d (%s) finished in %d ms with "
                "%d failed combo(s) (completed=%d, no_data=%d) (run_id=%s)",
                idx,
                n_targets,
                label,
                target_ms,
                target_failed,
                target_completed,
                target_no_data,
                run_id,
            )
            run.emit(
                run.run_failures.add_summary(
                    target_summary["failures"],
                    node_id=run.node_id,
                    fn_name=function_name,
                    target=label,
                    completed=target_completed,
                )
                # The summary groups are the detail; never silent.
                or f"⚠ {label}: {target_failed} combo(s) failed\n"
            )
        else:
            logger.info(
                "[run_thread] Target %d/%d (%s) completed successfully in %d ms (run_id=%s)",
                idx,
                n_targets,
                label,
                target_ms,
                run_id,
            )
    except KeyboardInterrupt:
        # Force-cancel injected an interrupt into this thread (or the user
        # pressed Ctrl-C in CLI mode).  Treat as cancel and stop.
        logger.warning(
            "[run_thread] Target %d/%d (%s) interrupted by KeyboardInterrupt (force-cancel) (run_id=%s)",
            idx,
            n_targets,
            label,
            run_id,
        )
        output = buf.getvalue()
        if output:
            logger.debug(
                "[run_thread] Emitting %d bytes of partial stdout (run_id=%s)",
                len(output),
                run_id,
            )
            run.emit(output)
        run.cancelled = True
        run.emit("⛔ Force-cancelled\n")
        return False
    except Exception as exc:
        logger.exception(
            "[run_thread] Target %d/%d (%s) failed with exception (run_id=%s)",
            idx,
            n_targets,
            label,
            run_id,
        )
        # A stopped run's summary was emitted before the raise.
        summary_text = run.run_failures.add_summary(
            target_summary["failures"],
            node_id=run.node_id,
            fn_name=function_name,
            target=label,
            completed=combo_totals["completed"] - target_snapshot["completed"],
        )
        if summary_text:
            run.emit(summary_text)
        run.emit(
            run.run_failures.add_exception(
                exc, node_id=run.node_id, fn_name=function_name, target=label
            )
        )
        run.success = False
    return True


def _report_run_done(run: _SingleRun, run_started_at: float) -> None:
    """The run's verdict: unregister it, then push run_done and dag_updated."""
    run_id, combo_totals = run.run_id, run.combo_totals
    logger.info("[run_thread] Cleanup and completion (run_id=%s)", run_id)
    duration_ms = int((time.time() - run_started_at) * 1000)
    # Honest verdict: iteration failures never raise out of for_each, so a
    # run with any failed combos is NOT a success.
    if combo_totals["failed"] > 0:
        run.success = False
    # Read the final cancel flags from the registry before popping it.
    logger.debug("[run_thread] Removing run from active registry (run_id=%s)", run_id)
    with _active_runs_lock:
        entry = _active_runs.pop(run_id, None)
    was_force = bool(entry and entry.get("force_cancelled"))
    if run.cancel_event.is_set():
        run.cancelled = True
    logger.info(
        "[run_thread] Thread finished (success=%s, cancelled=%s, force=%s, "
        "completed_combos=%d, failed_combos=%d, no_data_combos=%d) in %d ms "
        "(run_id=%s)",
        run.success,
        run.cancelled,
        was_force,
        combo_totals["completed"],
        combo_totals["failed"],
        combo_totals["no_data"],
        duration_ms,
        run_id,
    )
    ran_nothing = (
        sum(combo_totals[k] for k in ("completed", "failed", "no_data")) == 0
    )
    if run.success and not run.cancelled and ran_nothing:
        # A run that iterated zero times wrote nothing, so every node it
        # touches stays red while the run itself reports success. Said out
        # loud because the alternative is inferring it from the target's
        # binding line several hundred entries earlier.
        logger.warning(
            "[run_thread] '%s' completed without running a single "
            "combination — nothing was computed and no records were "
            "written, so its nodes will stay red. Check that the "
            "function's inputs are wired to the right handles and that "
            "any PathInput resolves to real files (run_id=%s)",
            run.function_name,
            run_id,
        )
    logger.debug("[run_thread] Emitting run_done message (run_id=%s)", run_id)
    push_message(
        {
            "type": "run_done",
            "run_id": run_id,
            "success": run.success,
            "duration_ms": duration_ms,
            "cancelled": run.cancelled,
            "force_cancelled": was_force,
            "completed_combos": combo_totals["completed"],
            "failed_combos": combo_totals["failed"],
            "no_data_combos": combo_totals["no_data"],
            "stopped": run.run_failures.stopped,
            # Every node this run covered, mapped to its failed groups
            # (empty = ran clean: its badge and Problems entries clear).
            "failures": run.run_failures.to_wire([run.node_id] if run.node_id else []),
            # The stored runs to open a run report on (services.run_report_service).
            "reports": reports_wire([{
                "node_id": run.node_id,
                "function_name": run.function_name,
                "run_ids": run.report_run_ids,
            }]),
            # "▶ Try on…": what the run computed, nothing stored (GitHub #28).
            **({"try_results": run.try_results, "node_id": run.node_id}
               if run.try_results is not None else {}),
        }
    )
    logger.debug("[run_thread] Emitting dag_updated message (run_id=%s)", run_id)
    notify_records_changed()


def _report_crashed_run(run_id: str, function_name: str, exc: BaseException) -> None:
    """Turn an exception that escaped ``_run_in_thread`` into a failed run.

    ``_run_in_thread`` only guards the per-target loop; everything before it
    (target derivation, variant resolution, pending-constant merging) used to
    raise straight out of the thread. The traceback went to stderr, no
    ``run_done`` was pushed, and the run spun in the GUI until cancelled —
    the ``unhashable type: 'dict'`` crash in ``_apply_manual_output_types``
    looked exactly like a hang.

    Every path that pushes ``run_done`` pops the run from ``_active_runs``
    first, so a run still registered here never told the frontend it ended.
    One already popped did, and a second ``run_done`` would contradict it.
    """
    logger.error(
        "[run_thread] '%s' crashed outside the per-target loop (run_id=%s)",
        function_name,
        run_id,
        exc_info=exc,
    )
    with _active_runs_lock:
        entry = _active_runs.pop(run_id, None)
    if entry is None:
        logger.info(
            "[run_thread] run_done already sent before the crash (run_id=%s)", run_id
        )
        return
    cancelled = entry["event"].is_set() or isinstance(exc, KeyboardInterrupt)
    error = f"{type(exc).__name__}: {exc}"
    push_message({"type": "run_output", "run_id": run_id, "text": f"Error: {error}\n"})
    push_message(
        {
            "type": "run_done",
            "run_id": run_id,
            "success": False,
            "error": error,
            "cancelled": cancelled,
            "force_cancelled": bool(entry.get("force_cancelled")),
        }
    )


def notify_records_changed() -> None:
    """Announce that a run has finished and may have written records.

    Three things have to happen together, which is why they are one call:

    1. the canvas re-fetches the DAG (``dag_updated``);
    2. Plot Studio drops its cached frames;
    3. scidb forgets its cached filesystem walks
       (``scidb.provenance.state.clear_discovery_cache``).

    ``ScidbSource`` caches whole variable frames, so skipping (2) leaves the
    plot panel serving PRE-RUN data — a figure that silently disagrees with the
    database it claims to show. The invalidation RPC existed and was wired end
    to end, but nothing ever called it; this is that missing call, put on the
    backend so the web GUI and the VS Code extension cannot drift (CLAUDE.md
    NOTE 3).

    (3) has the same history. A loader's discovery cache holds "files on disk
    minus locations already realized", and a run changes the second half while
    the filesystem sits still — so a 5-second TTL expiring on its own is the
    only thing that ever refreshed it. ``clear_discovery_cache``'s docstring
    has said "For tests, and after a run" since it was written; until
    2026-09-22 only the tests called it.

    Takes no database handle deliberately. The cache is keyed by file path, and
    the MATLAB run threads have released their connection to the sidecar by the
    time they get here — so there is nothing to pass, and nothing that needs
    reopening just to drop a cache entry.
    """
    from scistack_gui.runtime.db import get_db_path
    from scistack_gui.services import plot_service

    try:
        plot_service.invalidate(get_db_path())
    except Exception:
        # A cache we failed to drop is a stale figure, not a failed run: the
        # user's data is already written. Never let this bury the run result.
        logger.exception("[run] could not invalidate the plot source cache")
    try:
        from scidb.provenance.state import clear_discovery_cache

        clear_discovery_cache()
    except Exception:
        # Same reasoning: a stale walk is a badge that lags by a few seconds.
        logger.exception("[run] could not clear the discovery cache")
    push_message({"type": "dag_updated"})


def _summarize_selection(selection: dict | None) -> str:
    """Compact one-line summary of a schema selection for logging."""
    from scistack_gui.domain.schema_selection import as_selection, is_empty

    if is_empty(selection):
        return "none"
    pair = as_selection(selection)
    parts = []
    if pair["include"]:
        parts.append(f"{len(pair['include'])} location(s)")
    for key, values in pair["exclude_levels"].items():
        parts.append(f"-{len(values)} {key}")
    return ", ".join(parts)




def get_matlab_engine_status() -> dict:
    """Engine state for the GUI indicator: ``{state, pid, error}``.

    ``state`` is ``unavailable`` / ``stopped`` / ``ready`` / ``busy``.
    ``error`` carries a health-probe failure (e.g. no ``pyenv``), which is a
    SETUP problem worth surfacing before a run turns it into a confusing
    scidb traceback.
    """
    from scistack_gui.matlab import sidecar as matlab_sidecar

    return matlab_sidecar.get_sidecar().status()


def restart_matlab_engine() -> dict:
    """Kill and relaunch the kept-warm engine — the manual recovery for a
    wedged session. Also runs the health probe, so a restart reports a
    misconfigured ``pyenv`` immediately rather than at the next run."""
    from scistack_gui.matlab import sidecar as matlab_sidecar

    sidecar = matlab_sidecar.get_sidecar()
    if not sidecar.restart():
        return {"ok": False, "error": "'matlab' not found on PATH."}
    health = sidecar.check_health()
    if health:
        return {"ok": False, "error": health, **sidecar.status()}
    return {"ok": True, **sidecar.status()}


def route_matlab_single_run(
    function_name: str,
    params: dict,
    run_id: str,
    db: DatabaseManager,
    *,
    host_can_dispatch_matlab: bool = False,
) -> "dict | None":
    """Route a single-node Run for a MATLAB function, or return ``None``
    when ``function_name`` is a Python function and the caller should
    continue down its normal ``_run_in_thread`` path.

    This is the single-node counterpart to the ladder
    :func:`start_pipeline_run` already applies to whole pipelines, and it
    lives **here** rather than in the VS Code extension for a reason: the
    extension used to be the only place that knew a run was MATLAB, keyed
    on a ``language`` field the webview happened to send
    (``dagPanel.ts``). Browser/standalone clients never went through that
    host, so a MATLAB node clicked in a browser fell through to the Python
    registry and failed with "Function '…' not found in registry" (todo
    #5). ``matlab_registry`` is the authority now, so every transport
    reaches the same decision.

    - ``host_can_dispatch_matlab=True`` — set only by ``server.py``'s
      JSON-RPC handler, which has the privileged ``dagPanel.ts`` host in
      front of it — returns ``host_execution_required`` so that host can
      generate the script and hand it to the MathWorks terminal (where
      breakpoints actually work). No thread is spawned here.
    - Otherwise the standalone sidecar drives it in-process, emitting real
      ``run_output``/``run_done`` on the same ``run_id``.
    """
    from scistack_gui.matlab import registry as matlab_registry

    if not matlab_registry.is_matlab_function(function_name):
        return None

    if host_can_dispatch_matlab:
        logger.info(
            "[run_service] '%s' is a MATLAB function — routing to host-side "
            "execution (run_id=%s)",
            function_name,
            run_id,
        )
        return {
            "run_id": run_id,
            "host_execution_required": True,
            "language": "matlab",
        }

    logger.info(
        "[run_service] '%s' is a MATLAB function — routing to standalone MATLAB "
        "sidecar (run_id=%s)",
        function_name,
        run_id,
    )
    _start_run_thread(
        run_id,
        _run_matlab_function_in_thread,
        (run_id, function_name, params, db),
        db=db,
        matlab_sidecar=True,
    )
    return {"run_id": run_id, "language": "matlab"}


def _refuse_glue_node(node_id: "str | None", function_name: str, db) -> "str | None":
    """A message if this run targets a glue node, else ``None``.

    Matched on the node id first (the canvas always sends one) and on the
    ``glue_`` name second, so a run request assembled without a node id is
    refused too.
    """
    from scidb import function_role
    from scistack_gui.stores import pipeline_store
    from scistack_gui.domain.edge_resolver import GLUE_NODE_TYPE
    from scistack_gui.ids import strip_placement

    is_glue = function_role(function_name or "") == "glue"
    if not is_glue and node_id:
        nodes = pipeline_store.get_manual_nodes(db)
        meta = nodes.get(node_id) or nodes.get(strip_placement(node_id)) or {}
        is_glue = meta.get("type") == GLUE_NODE_TYPE
    if not is_glue:
        return None
    return (
        f"'{function_name}' is a glue node, which is never run on its own. It "
        f"reshapes an input in memory as part of the run of whichever function "
        f"consumes it — run that function instead."
    )


def start_run(db: DatabaseManager, req: "RunRequest", *, transport: str) -> dict:
    """Start a single-function run in a background thread — one function
    for both transports.

    Until the table (2026-09-21) the HTTP route and the RPC handler were
    two copies that had drifted: only HTTP refused a glue node and passed
    the clicked ``node_id`` through to the run thread (so the extension
    derived targets by NAME and could run a sibling wiring's history — the
    exact bug ``derive_target_for_node`` documents), and only RPC held the
    DuckDB connection across the run (now ``_start_run_thread``'s job, for
    every kind of run).

    The one thing the transport legitimately decides: the extension's
    dagPanel.ts can dispatch a MATLAB script to the MathWorks terminal, the
    browser cannot (``host_can_dispatch_matlab``).
    """
    logger.info("[run_service] start_run (%s) - Validating request", transport)
    logger.debug(
        "[run_service] Request: function_name=%s, node_id=%s, variants=%d, run_id=%s, "
        "schema_selection=%s, schema_level=%s, run_options=%s, "
        "language=%s",
        req.function_name,
        req.node_id,
        len(req.variants),
        req.run_id,
        _summarize_selection(req.schema_selection),
        req.schema_level,
        req.run_options,
        req.language,
    )

    # A glue node is not a step (D5): it is transient by construction, so
    # there is nothing for a standalone run to produce. Refusing here is the
    # point — compiling an empty pipeline instead would report a *successful*
    # run that did nothing, the documented succeeds-while-doing-no-work
    # failure mode. See docs/claude/free-code-glue-nodes.md §5.
    glue_error = _refuse_glue_node(req.node_id, req.function_name, db)
    if glue_error is not None:
        logger.info("[run_service] refused: %s", glue_error)
        raise ValueError(glue_error)

    run_id = req.run_id or str(uuid.uuid4())[:8]
    logger.info("[run_service] Generated run_id: %s", run_id)

    # MATLAB functions can't run through _run_in_thread's Python registry at
    # all. Decide here, from matlab_registry — not from the caller's
    # `language` hint — and before any thread starts: the thread holds the
    # DuckDB connection, and holding it for a run the extension's MATLAB
    # executes would block the very thing we just dispatched.
    #
    # A glue test never runs the consumer, so it stays in this process, where
    # the debugger is attached, whatever the consumer's language.
    if is_glue_test(req.run_options):
        logger.info(
            "[glue-test] '%s': kept in Python, not routed to MATLAB (run_id=%s)",
            req.function_name,
            run_id,
        )
        routed = None
    else:
        routed = route_matlab_single_run(
            req.function_name,
            req.model_dump(),
            run_id,
            db,
            host_can_dispatch_matlab=(transport == "rpc"),
        )
    if routed is not None:
        return routed

    def _run_wrapper():
        try:
            _run_in_thread(
                run_id,
                req.function_name,
                req.variants,
                db,
                req.schema_selection,
                req.schema_level,
                req.run_options,
                req.node_id,
                req.output_types,
            )
        except BaseException as exc:
            _report_crashed_run(run_id, req.function_name, exc)

    logger.info("[run_service] Spawning background thread for run_id=%s", run_id)
    _start_run_thread(run_id, _run_wrapper, db=db)
    return {"run_id": run_id}


def _run_pipeline_in_thread(
    run_id: str,
    pipeline_id: str,
    mode: str,
    target: str,
    skip_computed: bool,
    db: DatabaseManager,
):
    """Background execution of a document pipeline through the backend
    verbs (G2). Reuses the per-node run's registry (force-cancel works —
    KeyboardInterrupt between/inside steps; cooperative cancel is a no-op
    for pipeline runs in v1: Pipeline._run has no between-step hook yet)
    and its message contract (run_output / run_done / dag_updated).
    """
    from scistack_gui.services.execution_service import run_pipeline

    def emit(text: str):
        push_message({"type": "run_output", "run_id": run_id, "text": text})
    cancel_event = _register_run(run_id, threading.current_thread())
    enter_project_root()  # see _run_in_thread; db entered by _start_run_thread
    logger.info(
        "[pipeline_run] run_id=%s scope=%s mode=%s target=%r",
        run_id,
        pipeline_id,
        mode,
        target,
    )
    emit(
        f"▶ Running pipeline scope {pipeline_id} (mode={mode}"
        + (f", target={target}" if target else "")
        + ")\n"
    )

    success, cancelled = True, False
    run_started_at = time.time()
    buf = StringIO()
    report: list = []
    # Filled by run_pipeline even when a step raises (on_error="stop").
    report_sink: list = []
    pending_exc_text = ""
    run_failures = RunFailures(run_id)
    try:
        with _RunLogRelay(emit), redirect_stdout(buf):
            result = run_pipeline(
                db,
                pipeline_id,
                mode=mode,
                target=target,
                skip_computed=skip_computed,
                report_sink=report_sink,
            )
        report = (result or {}).get("report") or []
        # Draft outputs of a show run exist ONLY in this return value (no
        # records are written) — push them to the preview panel before
        # run_done. Payloads may be non-JSON scalars; stringify defensively.
        if mode == "show":
            rendered = (result or {}).get("rendered") or []
            safe = [
                r if isinstance(r, (str, int, float, bool, dict, list)) else str(r)
                for r in rendered
            ]
            push_message(
                {
                    "type": "show_rendered",
                    "run_id": run_id,
                    "step": target,
                    "rendered": safe,
                }
            )
    except KeyboardInterrupt:
        cancelled = True
        emit("⛔ Force-cancelled\n")
    except Exception as exc:
        logger.exception("[pipeline_run] failed (run_id=%s)", run_id)
        report = report or report_sink
        # The step that raised is the last report entry (its summary was
        # emitted before the raise); attribute the exception to its node.
        last = report[-1] if report else {}
        pending_exc_text = run_failures.add_exception(
            exc,
            node_id=last.get("tag"),
            fn_name=last.get("step", ""),
            target=last.get("label", last.get("step", pipeline_id)),
        )
        success = False
    finally:
        output = buf.getvalue()
        if output:
            emit(output)
        # Honest verdict: step for_each calls never raise on iteration
        # failures (continue-and-report), so success comes from the
        # pipeline's per-step run report.
        completed_combos = sum(e.get("completed", 0) for e in report)
        failed_combos = sum(e.get("failed", 0) for e in report)
        no_data_combos = sum(e.get("no_data", 0) for e in report)
        for e in report:
            if e.get("failed"):
                emit(
                    run_failures.add_summary(
                        e.get("failures") or [],
                        node_id=e.get("tag"),
                        fn_name=e.get("step", ""),
                        target=e.get("label", e.get("step")),
                        completed=e.get("completed", 0),
                    )
                    or f"⚠ {e.get('label', e.get('step'))}: {e['failed']} combo(s) failed\n"
                )
        if pending_exc_text:
            emit(pending_exc_text)
        if failed_combos > 0:
            success = False
            emit(
                f"✗ Pipeline run finished with {failed_combos} failed "
                f"combo(s) across {sum(1 for e in report if e.get('failed'))}"
                f" step(s)\n"
            )
        duration_ms = int((time.time() - run_started_at) * 1000)
        with _active_runs_lock:
            entry = _active_runs.pop(run_id, None)
        was_force = bool(entry and entry.get("force_cancelled"))
        if cancel_event.is_set():
            cancelled = True
        logger.info(
            "[pipeline_run] finished (run_id=%s success=%s "
            "cancelled=%s completed_combos=%d failed_combos=%d "
            "no_data_combos=%d) in %d ms",
            run_id,
            success,
            cancelled,
            completed_combos,
            failed_combos,
            no_data_combos,
            duration_ms,
        )
        push_message(
            {
                "type": "run_done",
                "run_id": run_id,
                "success": success,
                "duration_ms": duration_ms,
                "cancelled": cancelled,
                "force_cancelled": was_force,
                "completed_combos": completed_combos,
                "failed_combos": failed_combos,
                "no_data_combos": no_data_combos,
                "stopped": run_failures.stopped,
                "failures": run_failures.to_wire(
                    sorted({e["tag"] for e in report if e.get("tag")})
                ),
                # One entry per step that left a stored run, in run order.
                "reports": reports_wire([
                    {
                        "node_id": e.get("tag"),
                        "function_name": e.get("step", ""),
                        "run_ids": e.get("run_ids"),
                    }
                    for e in report
                ]),
            }
        )
        notify_records_changed()


def _run_matlab_pipeline_in_thread(
    run_id: str,
    pipeline_id: str,
    mode: str,
    target: str,
    skip_computed: bool,
    db: DatabaseManager,
) -> None:
    """Background execution of a MATLAB-containing GUI pipeline scope
    through the standalone sidecar (Stage 3) — the browser/standalone
    counterpart to ``_run_pipeline_in_thread``, for callers with no
    host-side terminal integration (no VS Code + MathWorks extension).
    Generates the whole-pipeline script (Stage 1's
    ``generate_matlab_pipeline_command``) and drives it through
    ``MatlabSidecar``, relaying real stdout lines as ``run_output`` and a
    real ``run_done`` once the sentinel is seen — unlike the VS Code
    terminal path (Stage 2), this path KNOWS exactly when the run
    finished, no DB file-watcher guessing needed.
    """
    from scistack_gui.matlab import sidecar as matlab_sidecar
    from scistack_gui.services.matlab_command_service import (
        generate_matlab_pipeline_command,
    )

    def emit(text: str):
        push_message({"type": "run_output", "run_id": run_id, "text": text})

    # matlab_sidecar: force_cancel_run kills the MATLAB process itself
    # instead of (uselessly) ctypes-injecting into a thread that's just
    # waiting on a queue — see force_cancel_run.
    cancel_event = _register_run(
        run_id, threading.current_thread(), matlab_sidecar=True
    )
    run_started_at = time.time()
    logger.info(
        "[pipeline_run][matlab] run_id=%s scope=%s mode=%s target=%r",
        run_id,
        pipeline_id,
        mode,
        target,
    )
    emit(
        f"▶ Running pipeline scope {pipeline_id} via MATLAB sidecar (mode={mode}"
        + (f", target={target}" if target else "")
        + ")\n"
    )

    success = False
    cancelled = False
    try:
        result = generate_matlab_pipeline_command(
            pipeline_id,
            db,
            {
                "mode": mode,
                "target": target,
                "skip_computed": skip_computed,
            },
        )
        # Two channels: "warnings" is composition (steps excluded from the
        # script), "diagnostics" is why a variable type may not resolve in
        # MATLAB. Both belong in front of the user before the wait starts.
        for w in (result.get("warnings") or []) + (result.get("diagnostics") or []):
            emit(f"⚠ {w}\n")
        command = result["command"]

        # MATLAB opens the same .duckdb file itself — hand it over for the
        # duration, or its scidb.configure_database call is locked out by
        # this process (see external_db_access).
        with external_db_access("MATLAB"):
            success = _drive_sidecar(matlab_sidecar, command, emit)
    except KeyboardInterrupt:
        # force_cancel_run killed the sidecar process, which unblocks
        # run_command's queue wait with a RuntimeError (not
        # KeyboardInterrupt) — this branch exists defensively in case a
        # future caller injects one directly, matching the Python-thread
        # run path's shape.
        cancelled = True
        emit("⛔ Force-cancelled\n")
    except Exception as exc:
        logger.exception("[pipeline_run][matlab] failed (run_id=%s)", run_id)
        emit(f"Error: {exc}\n")
    finally:
        duration_ms = int((time.time() - run_started_at) * 1000)
        with _active_runs_lock:
            entry = _active_runs.pop(run_id, None)
        was_force = bool(entry and entry.get("force_cancelled"))
        if cancel_event.is_set():
            cancelled = True
        if was_force:
            # A force-cancel that killed the sidecar surfaces here as a
            # plain RuntimeError from run_command (process exited before
            # completion) — reclassify it as a cancellation, not a failure.
            cancelled = True
        logger.info(
            "[pipeline_run][matlab] finished (run_id=%s success=%s cancelled=%s) "
            "in %d ms",
            run_id,
            success,
            cancelled,
            duration_ms,
        )
        push_message(
            {
                "type": "run_done",
                "run_id": run_id,
                "success": success and not cancelled,
                "duration_ms": duration_ms,
                "cancelled": cancelled,
                "force_cancelled": was_force,
                # The runs MATLAB stored meanwhile (no node known here).
                "reports": matlab_reports_since(run_started_at, None),
            }
        )
        notify_records_changed()


def _run_matlab_command_in_thread(
    run_id: str,
    command: str,
    warnings: list[str],
) -> None:
    """Background execution of an ALREADY-GENERATED MATLAB command (single
    function or whole pipeline — this is transport-agnostic, just text)
    through the standalone sidecar. The Stage 4 fallback-ladder tier: used
    when a caller has some OTHER host-side dispatch option too (VS Code's
    dagPanel.ts trying the MathWorks terminal first) but that option isn't
    available right now, before finally falling back to clipboard-copy.
    Pushes real run_output/run_done — the caller doesn't synthesize
    anything for this tier (unlike the terminal-dispatch tier, which must,
    since nothing else drives that path)."""
    _drive_matlab_in_thread(run_id, lambda: (command, list(warnings)))


def _run_matlab_function_in_thread(
    run_id: str,
    function_name: str,
    params: dict,
    db: DatabaseManager,
) -> None:
    """Background execution of a SINGLE MATLAB function node through the
    standalone sidecar — the browser/standalone counterpart to the VS Code
    host's generate-then-dispatch path in ``dagPanel.ts::handleMatlabRun``,
    and the single-node sibling of ``_run_matlab_pipeline_in_thread``.

    Command generation happens *inside* the thread on purpose: it reads the
    DB and the canvas wiring and can fail, and a failure has to reach the
    user as ``run_output``/``run_done`` on this ``run_id``. Raising it out
    of the ``start_run`` RPC instead would leave the node's Run button stuck
    on "⏳ Running…" with no console output.
    """

    def make_command() -> "tuple[str, list[str]]":
        from scistack_gui.services.matlab_command_service import (
            generate_matlab_command,
        )

        result = generate_matlab_command(function_name, db, params)
        return result["command"], list(
            (result.get("warnings") or []) + (result.get("diagnostics") or [])
        )

    logger.info(
        "[run_thread][matlab] single-node run via sidecar (run_id=%s fn=%s)",
        run_id,
        function_name,
    )
    _drive_matlab_in_thread(run_id, make_command)


def _drive_matlab_in_thread(
    run_id: str,
    make_command: "Callable[[], tuple[str, list[str]]]",
) -> None:
    """Shared body for every sidecar-driven MATLAB run: register the run so
    it can be cancelled, obtain the script, drive it through the kept-warm
    engine relaying stdout as ``run_output``, and always finish with exactly
    one ``run_done`` + ``dag_updated``.

    ``make_command`` is a callable rather than a string so callers that must
    *generate* the script (per-function, per-pipeline) get their generation
    failures reported through the same run console as an execution failure,
    instead of as an RPC error the frontend can't attribute to the run.
    """
    from scistack_gui.matlab import sidecar as matlab_sidecar

    def emit(text: str):
        push_message({"type": "run_output", "run_id": run_id, "text": text})

    cancel_event = _register_run(
        run_id, threading.current_thread(), matlab_sidecar=True
    )
    run_started_at = time.time()

    success = False
    try:
        # Generate BEFORE handing the database over: generation reads the DB
        # (variants, wiring) and needs our own connection.
        command, warnings = make_command()
        for w in warnings:
            emit(f"⚠ {w}\n")
        # MATLAB opens the same .duckdb file itself. In browser/standalone
        # mode nothing otherwise releases our connection (only the JSON-RPC
        # server drops it between requests), so without this hand-off MATLAB
        # would fail on its first scidb.configure_database call — locked
        # out by us.
        with external_db_access("MATLAB"):
            success = _drive_sidecar(matlab_sidecar, command, emit)
    except Exception as exc:
        logger.exception("[run_thread][matlab] failed (run_id=%s)", run_id)
        emit(f"Error: {exc}\n")
    finally:
        duration_ms = int((time.time() - run_started_at) * 1000)
        with _active_runs_lock:
            entry = _active_runs.pop(run_id, None)
        was_force = bool(entry and entry.get("force_cancelled"))
        cancelled = was_force or cancel_event.is_set()
        logger.info(
            "[run_thread][matlab] finished (run_id=%s success=%s cancelled=%s) "
            "in %d ms",
            run_id,
            success,
            cancelled,
            duration_ms,
        )
        push_message(
            {
                "type": "run_done",
                "run_id": run_id,
                "success": success and not cancelled,
                "duration_ms": duration_ms,
                "cancelled": cancelled,
                "force_cancelled": was_force,
                # The runs MATLAB stored meanwhile (no node known here).
                "reports": matlab_reports_since(run_started_at, None),
            }
        )
        notify_records_changed()


def _drive_sidecar(matlab_sidecar, command: str, emit) -> bool:
    """Start (or reuse) the kept-warm engine and run ``command`` on it,
    relaying stdout through ``emit``. Returns whether MATLAB succeeded.

    Called with the DuckDB file already handed over to MATLAB — see
    ``_drive_matlab_in_thread``.
    """
    sidecar = matlab_sidecar.get_sidecar()
    if not sidecar.start():
        emit(
            "Error: MATLAB is required here, but 'matlab' is not on PATH. "
            "Add it, or run this from VS Code with the MathWorks MATLAB "
            "extension installed.\n"
        )
        return False
    health = sidecar.check_health()
    if health:
        # A setup problem, not a pipeline failure — say so before the first
        # py.* call turns it into a confusing scidb traceback.
        emit(f"Error: {health}\n")
        raise RuntimeError(health)
    success = sidecar.run_command(command, emit)
    if not success:
        emit("✗ MATLAB reported an error — see log above\n")
    return success


def start_matlab_sidecar_run(
    command: str, run_id: str, warnings: "list[str] | None" = None
) -> dict:
    """Drive an already-generated MATLAB command (single function or
    whole pipeline) through the standalone sidecar. Called from the VS
    Code extension's dagPanel.ts as the fallback-ladder's Tier 3, when
    Tier 2 (the MathWorks terminal) isn't available — see
    plan-matlab-pipeline-execution.md Stage 4.

    Cheaply reports unavailability up front (``sidecar_available=False``,
    no thread spawned) when ``matlab`` isn't on PATH, so the caller can
    fall through to its clipboard-copy fallback instead of waiting.
    """
    from scistack_gui.matlab import sidecar as matlab_sidecar

    if not matlab_sidecar.sidecar_capable():
        logger.info(
            "[run_service] MATLAB sidecar unavailable ('matlab' not on PATH) "
            "for run_id=%s",
            run_id,
        )
        return {"run_id": run_id, "sidecar_available": False}

    _start_run_thread(
        run_id,
        _run_matlab_command_in_thread,
        (run_id, command, warnings or []),
        db=None,  # MATLAB opens the file itself
        matlab_sidecar=True,
    )
    return {"run_id": run_id, "sidecar_available": True}


def start_pipeline_run(
    pipeline_id: str,
    mode: str = "all",
    target: str = "",
    skip_computed: bool = True,
    run_id: "str | None" = None,
    host_can_dispatch_matlab: bool = False,
) -> dict:
    """Spawn a background pipeline run (called from api/scopes and the
    JSON-RPC handler). Validates the mode/target shape up front so bad
    requests fail synchronously.

    MATLAB routing: if ``pipeline_id``'s scope (or any pipeline it uses)
    contains a MATLAB function node, Python's own ``Pipeline._run`` can't
    execute it (see ``execution_service.pipeline_has_matlab_steps`` — it
    can only silently skip such steps, not run them).

    ``host_can_dispatch_matlab=True`` (set only by ``server.py``'s
    JSON-RPC handler — the VS Code extension has a privileged host,
    ``dagPanel.ts``, sitting between the webview and this process) skips
    spawning any thread here and instead returns
    ``host_execution_required=True`` (with the SAME ``run_id`` the caller
    already has), so ``dagPanel.ts`` generates the script itself and
    dispatches it to the MathWorks terminal (Stage 2) or clipboard.

    Plain HTTP callers (``api/scopes.py`` — browser/standalone mode, no
    such privileged host exists) get ``host_can_dispatch_matlab=False``
    (the default): MATLAB steps are driven directly here through the
    standalone sidecar (Stage 3, ``_run_matlab_pipeline_in_thread``). Both
    paths emit ``run_output``/``run_done`` tagged with the same
    ``run_id``, so the frontend's run console doesn't need to know which
    path served it.
    """
    from scistack_gui.runtime.db import get_db
    from scistack_gui.services.execution_service import pipeline_has_matlab_steps

    if mode not in ("all", "until", "endpoints", "show"):
        raise ValueError(f"unknown run mode {mode!r}")
    if mode in ("until", "show") and not target:
        raise ValueError(f"mode={mode!r} requires a target step name")

    from scistack_gui.runtime.db import get_db

    rid = run_id or str(uuid.uuid4())[:8]
    db = get_db()
    if pipeline_has_matlab_steps(db, pipeline_id):
        if mode == "show":
            raise ValueError(
                "mode='show' is not supported for a MATLAB-containing "
                "pipeline (MATLAB Pipeline.m has no show() equivalent)"
            )
        if host_can_dispatch_matlab:
            logger.info(
                "[run_service] pipeline %s contains MATLAB step(s) — routing to "
                "host-side execution (run_id=%s)",
                pipeline_id,
                rid,
            )
            return {
                "run_id": rid,
                "host_execution_required": True,
                "language": "matlab",
            }
        logger.info(
            "[run_service] pipeline %s contains MATLAB step(s) — routing to "
            "standalone MATLAB sidecar (run_id=%s)",
            pipeline_id,
            rid,
        )
        _start_run_thread(
            rid,
            _run_matlab_pipeline_in_thread,
            (rid, pipeline_id, mode, target, skip_computed, db),
            db=db,
            matlab_sidecar=True,
        )
        return {"run_id": rid}

    _start_run_thread(
        rid,
        _run_pipeline_in_thread,
        (rid, pipeline_id, mode, target, skip_computed, db),
        db=db,
    )
    return {"run_id": rid}


# ---------------------------------------------------------------------------
# Cancel APIs (called from server.py JSON-RPC handlers)
# ---------------------------------------------------------------------------


def cancel_run(run_id: str) -> dict:
    """Cooperatively cancel a running for_each.

    Sets the cancel event so the worker thread breaks between combos.
    Safe: completed combos are saved, in-flight combo finishes normally.

    Returns:
        ``{"ok": True, "cancelled": True}`` on success,
        ``{"ok": False, "error": "unknown run_id"}`` if the run isn't active.
    """
    logger.info("[cancel_run] Attempting cooperative cancel for run_id=%s", run_id)
    with _active_runs_lock:
        entry = _active_runs.get(run_id)
        if entry is None:
            logger.warning(
                "[cancel_run] Unknown run_id=%s (not in active runs)", run_id
            )
            return {"ok": False, "error": f"unknown run_id: {run_id}"}
        logger.debug(
            "[cancel_run] Setting cancelled flag and event for run_id=%s", run_id
        )
        entry["cancelled"] = True
        entry["event"].set()
    logger.info("[cancel_run] Cooperative cancel requested for run_id=%s", run_id)
    return {"ok": True, "cancelled": True, "force": False}


def force_cancel_run(run_id: str) -> dict:
    """Force-cancel a running for_each by injecting KeyboardInterrupt (or,
    for a MATLAB-sidecar pipeline run, killing the MATLAB process itself).

    Sets the cooperative cancel event AND calls
    ``ctypes.pythonapi.PyThreadState_SetAsyncExc`` to raise
    ``KeyboardInterrupt`` in the worker thread. Best-effort:

    - Won't interrupt code blocked in C extensions, native syscalls,
      or threading primitives that don't poll for interrupts.
    - When that fails, the user must restart the Python subprocess via
      the existing ``scistack.restartPython`` command.

    A MATLAB-sidecar run (``_run_matlab_pipeline_in_thread``, tagged
    ``matlab_sidecar: True`` in the registry) is a different shape: the
    worker thread is just blocked waiting on a queue for output from a
    SEPARATE MATLAB process — injecting an exception into that thread would
    only stop Python from waiting, not stop MATLAB from computing. Real
    cancellation there means killing the MATLAB process directly
    (``matlab_sidecar.MatlabSidecar.stop()``), which closes its stdout and
    unblocks the worker thread's queue wait with a clean "process exited"
    error — no ctypes injection needed or attempted.

    Returns:
        ``{"ok": True, "cancelled": True, "force": True, "best_effort": True}``
        on success,
        ``{"ok": False, "error": "..."}`` if the run isn't active or the
        ctypes injection failed unexpectedly.
    """
    logger.info("[force_cancel_run] Attempting force cancel for run_id=%s", run_id)
    with _active_runs_lock:
        entry = _active_runs.get(run_id)
        if entry is None:
            logger.warning(
                "[force_cancel_run] Unknown run_id=%s (not in active runs)", run_id
            )
            return {"ok": False, "error": f"unknown run_id: {run_id}"}
        logger.debug(
            "[force_cancel_run] Setting cancelled and force_cancelled flags for run_id=%s",
            run_id,
        )
        entry["cancelled"] = True
        entry["force_cancelled"] = True
        entry["event"].set()
        thread = entry["thread"]
        is_matlab_sidecar = bool(entry.get("matlab_sidecar"))

    if is_matlab_sidecar:
        from scistack_gui.matlab import sidecar as matlab_sidecar

        logger.info(
            "[force_cancel_run] MATLAB sidecar run — killing the MATLAB "
            "process directly (run_id=%s)",
            run_id,
        )
        matlab_sidecar.get_sidecar().stop()
        return {
            "ok": True,
            "cancelled": True,
            "force": True,
            "best_effort": True,
            "injected": False,
        }

    tid = thread.ident
    if tid is None:
        logger.warning(
            "[force_cancel_run] Could not resolve thread id for run_id=%s (thread not started?)",
            run_id,
        )
        return {
            "ok": True,
            "cancelled": True,
            "force": True,
            "best_effort": True,
            "injected": False,
            "warning": "thread id not available",
        }

    logger.info(
        "[force_cancel_run] Injecting KeyboardInterrupt into thread tid=%s (run_id=%s)",
        tid,
        run_id,
    )
    # PyThreadState_SetAsyncExc takes (long thread_id, PyObject* exc) and
    # returns the number of threads modified. Returns:
    #   0  → invalid thread id (worker likely already exited)
    #   1  → success
    #  >1  → catastrophic; immediately undo by passing NULL
    n = ctypes.pythonapi.PyThreadState_SetAsyncExc(
        ctypes.c_long(tid),
        ctypes.py_object(KeyboardInterrupt),
    )
    if n == 0:
        logger.warning(
            "[force_cancel_run] Injection failed - thread tid=%s no longer exists (run_id=%s)",
            tid,
            run_id,
        )
        return {
            "ok": True,
            "cancelled": True,
            "force": True,
            "best_effort": True,
            "injected": False,
            "warning": "thread no longer running",
        }
    if n > 1:
        # Undo the over-broad injection per Python docs.
        logger.error(
            "[force_cancel_run] Injection affected %d threads - rolling back (run_id=%s)",
            n,
            run_id,
        )
        ctypes.pythonapi.PyThreadState_SetAsyncExc(ctypes.c_long(tid), ctypes.c_long(0))
        return {
            "ok": False,
            "error": f"PyThreadState_SetAsyncExc affected {n} threads (rolled back)",
        }

    logger.info(
        "[force_cancel_run] Successfully injected KeyboardInterrupt into tid=%s (run_id=%s)",
        tid,
        run_id,
    )
    return {
        "ok": True,
        "cancelled": True,
        "force": True,
        "best_effort": True,
        "injected": True,
    }

