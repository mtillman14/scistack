"""The run report: everything about one run of a function, for verifying it.

``.claude/plan-run-report-popup.md`` (GitHub issue #17). After a run, the
researcher needs to see what it did: each input and output described at every
schema-key combination, the settings used, the exclusions in force, NaNs and
other missing data. This module is the ONE owner of that report. The GUI
popup, ``Inspector`` and ``scidb run-report`` read it, and none of them
recomputes a status, a count or a sentence.

It is read **from the database afterwards** (user decision 2026-11-15), so it
describes what a run left behind rather than what it saw in passing:

* the run's invocations, their input and output records and the
  identity-bearing options come from the provenance graph (``_run`` →
  ``_run_invocation`` → ``_invocation_input`` / ``_invocation_output``);
* counts, timing and the options that are not identity come from
  ``_run_summary`` (``scidb.provenance.run_summary``, written by the run);
* failed and no-data locations come from ``_run_outcome`` rows naming the run;
* exclusions in force are read from the append-only override history as of
  the run's start;
* what is inside the cells is ``scidb.inspect.cells``' answer.

Two calls, by cost:

* :func:`run_report` — queries only. Header, settings, exclusions, the
  input and output variables with record counts, and the attention items
  that need no data.
* :func:`run_report_data` — loads the run's records. Per variable: columns,
  shapes, sizes, cell findings; per combination: every input's and output's
  shape and findings; and the attention items only the data can raise.

Limits, stated in the report's ``notes`` where they apply:

* A combination that was already up to date has an outcome (``run_outcomes``)
  but no inputs or outputs here: the run did not touch it, and its outputs
  belong to the earlier run that computed them.
* A run that saved nothing lists no inputs or outputs. When it skipped
  combinations it still has a ``_run`` row (the skip refresh records the run
  on their existing outputs), so its header (time, origin, step) is shown.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from scidb.model.exceptions import NotFoundError
from scidb.model.log import Log
from scidb.provenance import query as provenance_query
from scidb.provenance.narrowing import zero_text
from scidb.provenance.run_summary import RunSummary, run_summaries, run_summary, verdict_legend

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

#: Attention severities. ``problem`` = look before trusting the result;
#: ``note`` = worth knowing.
PROBLEM = "problem"
NOTE = "note"

#: Row statuses of the per-combination table, and their one wording.
COMPUTED = "computed"
FAILED = "failed"
NO_DATA = "no_data"
STATUS_LABELS = {
    COMPUTED: "Computed",
    FAILED: "Failed",
    NO_DATA: "No data",
}

#: Rows of the per-combination table returned by default.
DEFAULT_ROW_LIMIT = 2000
#: Input records above which variants are not resolved (an upstream walk).
_VARIANT_RECORD_CAP = 20_000
#: Distinct variants / shapes listed per variable.
_LIST_MAX = 6

#: The kinds of a function argument, as the report's Inputs list them.
INPUT_VARIABLE = "variable"
INPUT_PARAMETER = "parameter"
INPUT_CONSTANT = "constant"
INPUT_PATH = "path_input"
INPUT_KINDS = (INPUT_VARIABLE, INPUT_PARAMETER, INPUT_CONSTANT, INPUT_PATH)
INPUT_KIND_LABELS = {
    INPUT_VARIABLE: "Variable",
    INPUT_PARAMETER: "Parameter",
    INPUT_CONSTANT: "Constant",
    INPUT_PATH: "Path input",
}


@dataclass
class Attention:
    """One thing to look at. ``text`` is THE wording."""

    severity: str
    kind: str
    text: str
    variable: str | None = None

    def to_dict(self) -> dict:
        return {
            "severity": self.severity,
            "kind": self.kind,
            "text": self.text,
            "variable": self.variable,
        }


@dataclass
class RunReport:
    summary: RunSummary
    #: The ``_run`` row: ``timestamp``, ``origin``, ``step``, ``where``; or
    #: ``None`` values when the run has no ``_run`` row (it saved nothing and
    #: skipped nothing).
    run: dict
    #: ``function_versions`` ([{hash, invocations, source}]), ``run_options``
    #: ([label]), ``constants`` ({param: [value text]}), ``path_inputs``,
    #: ``selectors``, plus the summary's non-identity settings.
    settings: dict
    #: Every argument of the function, one row per parameter:
    #: ``{param, kind}`` with ``kind`` one of :data:`INPUT_KINDS`; a variable
    #: adds ``variable, records, locations, through_glue, variants,
    #: selectors``; a parameter / constant / path input adds ``name`` (its
    #: declared name, if any) and ``values`` (as text).
    inputs: list[dict]
    #: [{variable, records, locations, new_records, resaved_records,
    #: data_kind, variants}]; ``variants`` are the variant cards holding this
    #: run's records ({card_id, ordinal, selection, distinguishing,
    #: is_default, records}).
    outputs: list[dict]
    #: Exclusions in force when the run started ([Override.to_dict()]).
    exclusions: list[dict]
    #: Expected / Not expected marks on the outputs ([Mark.to_dict()]).
    marks: list[dict]
    attention: list[Attention] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    #: What the run did at each combination: ``scidb.provenance.run_outcomes``.
    outcomes: dict | None = None
    #: "What looks odd?": the anomaly findings the run stored.
    findings: list[dict] = field(default_factory=list)
    #: Where the run produced nothing, by reason, failures first:
    #: [{status, status_label, reason, count, locations (at most 20)}].
    not_produced: list[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "outcomes": self.outcomes,
            "not_produced": list(self.not_produced),
            "findings": list(self.findings),
            "verdict_legend": verdict_legend(),
            "summary": self.summary.to_dict(),
            "run": dict(self.run),
            "settings": self.settings,
            "inputs": self.inputs,
            "outputs": self.outputs,
            "exclusions": self.exclusions,
            "marks": self.marks,
            "attention": [a.to_dict() for a in self.attention],
            "notes": list(self.notes),
        }


@dataclass
class RunReportData:
    run_id: str
    schema_keys: list[str]
    #: {variable: {role, records, nbytes, columns: {col: {dtypes, shapes,
    #: cells}}}}; ``shapes`` is [{shape, count}], most common first.
    variables: dict[str, dict]
    #: [{location, status, status_label, reason, inputs: {param: {...}},
    #: outputs: {variable: {...}}}]
    rows: list[dict]
    total_rows: int
    status_counts: dict[str, int]
    attention: list[Attention] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "schema_keys": list(self.schema_keys),
            "variables": self.variables,
            "rows": self.rows,
            "total_rows": self.total_rows,
            "truncated": len(self.rows) < self.total_rows,
            "status_counts": dict(self.status_counts),
            "status_labels": dict(STATUS_LABELS),
            "attention": [a.to_dict() for a in self.attention],
            "notes": list(self.notes),
        }


# ---------------------------------------------------------------------------
# The run's graph (shared by both calls)
# ---------------------------------------------------------------------------


@dataclass
class _RunGraph:
    """The invocations of one run and what each read and wrote."""

    run_row: dict
    invocation_ids: list[str]
    #: provenance_query.invocation_edges_batch's result.
    edges: dict
    #: {invocation_id: [(output_type, record_id)]}: the record this run left
    #: at each output slot.
    outputs: dict[str, list[tuple[str, str]]]
    #: {record_id: {key: value}} for every input and output record.
    locations: dict[str, dict]
    #: {record_id: number of saves up to and including this run}.
    save_counts: dict[str, int]
    #: {invocation_id: (function_hash, run_options_label)}
    invocations: dict[str, tuple[str | None, str]]
    #: Every call of the run, the skipped ones too.
    all_invocation_ids: list[str] = field(default_factory=list)


def _run_graph(db: "DatabaseManager", summary: RunSummary) -> _RunGraph:
    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    rows = duck.fetchall(
        "SELECT r.timestamp, r.where_clause, r.origin FROM _run r WHERE r.run_id = ?",
        [summary.run_id],
    )
    if not rows:
        return _RunGraph(
            run_row={"timestamp": None, "where": None, "origin": None, "step": None},
            invocation_ids=[], edges={}, outputs={}, locations={}, save_counts={},
            invocations={},
        )
    run_ts, where_clause, origin = rows[0]
    step = None
    if duck.table_exists("_run_step"):
        step_rows = duck.fetchall("SELECT step FROM _run_step WHERE run_id = ?", [summary.run_id])
        step = step_rows[0][0] if step_rows else None
    run_row = {"timestamp": run_ts, "where": where_clause, "origin": origin, "step": step}

    # The run's own invocations: a glue hop or a `__save__` activity recorded
    # in the same run is not a call of the function.
    inv_rows = duck.fetchall(
        "SELECT i.invocation_id, i.function_hash, i.distribute, i.as_table, "
        "i.for_columns, i.across_variants, i.iteration_level "
        "FROM _run_invocation ri JOIN _invocation i ON i.invocation_id = ri.invocation_id "
        "WHERE ri.run_id = ? AND i.function_name = ? ORDER BY i.invocation_id",
        [summary.run_id, summary.function_name],
    )
    invocations = {
        inv: (fn_hash, provenance_query.run_options_label(dist, at, fc, av, lvl))
        for inv, fn_hash, dist, at, fc, av, lvl in inv_rows
    }
    inv_ids = all_ids = list(invocations)

    # An invocation's output slots append across runs, so "what this run
    # wrote" is, per slot location and type, the record with the newest save
    # at or before the run's own timestamp (both written from one clock).
    out_rows = provenance_query._chunked_in(
        duck,
        "SELECT io.invocation_id, rec.type, rec.schema_id, io.output_record_id, "
        "MAX(rs.timestamp), COUNT(rs.timestamp) "
        "FROM _invocation_output io "
        "JOIN _record rec ON rec.record_id = io.output_record_id "
        "JOIN _record_save rs ON rs.record_id = io.output_record_id "
        "WHERE io.invocation_id IN ({ph}) AND rs.timestamp <= ? "
        "GROUP BY io.invocation_id, rec.type, rec.schema_id, io.output_record_id",
        inv_ids,
        tail_params=[run_ts],
    ) if inv_ids else []
    newest: dict[tuple, tuple] = {}
    for inv, out_type, schema_id, rid, last_save, n_saves in out_rows:
        slot = (inv, out_type, schema_id)
        if slot not in newest or last_save > newest[slot][1]:
            newest[slot] = (rid, last_save, int(n_saves), schema_id)

    # A skipped (already up to date) combination is on `_run_invocation` too:
    # the skip refresh records the run on its EXISTING outputs
    # (`foreach_save.record_skipped_only`) so step name and declared names do
    # not lag. Its newest save predates this run's start; the run did not
    # write it, so it is counted (summary.up_to_date), not listed.
    from scidb.provenance.run_summary import run_local_start

    start = run_local_start(summary)
    if start is not None:
        start_text = start.isoformat()
        written = {slot: v for slot, v in newest.items() if str(v[1]) >= start_text}
        computed_invs = {slot[0] for slot in written}
        skipped = [inv for inv in inv_ids if inv not in computed_invs]
        if skipped:
            Log.debug(
                f"[run_report] run={summary.run_id}: {len(skipped)} of {len(inv_ids)} "
                f"invocation(s) only skipped (newest output save before the run "
                f"started at {start_text}); counted, not listed"
            )
        newest = written
        inv_ids = [inv for inv in inv_ids if inv in computed_invs]
        invocations = {inv: invocations[inv] for inv in inv_ids}
    edges = provenance_query.invocation_edges_batch(duck, inv_ids)

    outputs: dict[str, list[tuple[str, str]]] = {}
    save_counts: dict[str, int] = {}
    schema_of: dict[str, Any] = {}
    for (inv, out_type, _sid), (rid, _ts, n_saves, schema_id) in sorted(
        newest.items(), key=lambda kv: (kv[0][0], kv[0][1], str(kv[0][2]))
    ):
        outputs.setdefault(inv, []).append((out_type, rid))
        save_counts[rid] = n_saves
        schema_of[rid] = schema_id

    input_rids = {
        _source_rid(v) for e in edges.values() for v in e["var_inputs"]
    }
    if input_rids:
        for rid, schema_id in provenance_query._chunked_in(
            duck,
            "SELECT record_id, schema_id FROM _record WHERE record_id IN ({ph})",
            sorted(input_rids),
        ):
            schema_of[rid] = schema_id
    by_schema = provenance_query._schema_locations(duck, schema_of.values(), schema_keys)
    locations = {
        rid: {k: str(v) for k, v in by_schema.get(sid, {}).items()}
        for rid, sid in schema_of.items()
    }
    return _RunGraph(
        run_row=run_row, invocation_ids=inv_ids, edges=edges, outputs=outputs,
        locations=locations, save_counts=save_counts, invocations=invocations,
        all_invocation_ids=all_ids,
    )


def _source_rid(var_input: dict) -> str:
    """The record that holds an input's data: a glued input's edge binds a
    virtual record, and the data is its source's."""
    return var_input.get("glue_source_record_id") or var_input["record_id"]


def _require_summary(db: "DatabaseManager", run_id: str) -> RunSummary:
    summary = run_summary(db._duck, run_id)
    if summary is None:
        from scidb.provenance.run_lifecycle import run_state

        state = run_state(db._duck, run_id)
        if state is not None:
            # Started, with no summary: still running, or it crashed.
            Log.info(f"[run_report] run={run_id} has no summary; lifecycle state={state.state}")
            raise NotFoundError(
                f"Run {run_id!r} of {state.function_name} has no report: "
                f"{state.status_line()}"
            )
        raise NotFoundError(
            f"No run {run_id!r} is recorded in this database. Runs are recorded "
            f"from 2026-11-15 on; `scidb run-report <function>` lists them."
        )
    return summary


# ---------------------------------------------------------------------------
# run_report: queries only
# ---------------------------------------------------------------------------


def run_reports(
    db: "DatabaseManager",
    function_name: str | None = None,
    *,
    outputs: "list[str] | None" = None,
    limit: int = 50,
) -> list[RunSummary]:
    """The recorded runs of a function, newest first (the report picker)."""
    name = getattr(function_name, "__name__", function_name)
    return run_summaries(db._duck, name, outputs=outputs, limit=limit)


def run_place_changes(db: "DatabaseManager", run_id: str, location: "dict[str, str]") -> dict:
    """``run_outcomes.place_changes`` of one stored run."""
    from scidb.provenance.run_outcomes import place_changes

    summary = _require_summary(db, run_id)
    return place_changes(db, summary, _run_graph(db, summary), location)


def run_report(db: "DatabaseManager", run_id: str) -> RunReport:
    """The report of one run, without loading any data."""
    t0 = time.perf_counter()
    summary = _require_summary(db, run_id)
    duck = db._duck
    graph = _run_graph(db, summary)
    t_graph = time.perf_counter()

    settings = _settings(duck, summary, graph)
    inputs = _input_cards(duck, graph, summary.run_id)
    outputs = _output_cards(db, summary, graph)
    exclusions = _exclusions_in_force(db, summary)
    marks = _marks(db, summary)
    t_cards = time.perf_counter()

    notes: list[str] = []
    if not graph.invocation_ids:
        notes.append(
            "This run saved nothing, so it has no inputs or outputs to describe."
        )
    if summary.up_to_date:
        n = summary.up_to_date
        notes.append(
            f"{n} combination{' was' if n == 1 else 's were'} already up to date "
            f"and not recomputed. Their outputs belong to the earlier runs that "
            f"computed them and are not listed here."
        )
    attention = _summary_attention(db, summary, graph, outputs)
    outcomes, findings = _outcomes_and_findings(db, summary, graph, notes)
    t_changes = time.perf_counter()
    report = RunReport(
        summary=summary,
        run={**graph.run_row, "timestamp": _text(graph.run_row["timestamp"])},
        settings=settings,
        inputs=inputs,
        outputs=outputs,
        exclusions=exclusions,
        marks=marks,
        attention=attention,
        notes=notes,
        outcomes=outcomes,
        findings=findings,
        not_produced=_not_produced(db, summary),
    )
    Log.info(
        f"[run_report] run={run_id} fn={summary.function_name}: "
        f"outcomes in {(t_changes - t_cards) * 1000:.1f} ms; "
        f"{len(graph.invocation_ids)} invocation(s), {len(inputs)} input(s), "
        f"{len(outputs)} output(s), {len(exclusions)} exclusion(s), "
        f"{len(attention)} attention item(s); graph "
        f"{(t_graph - t0) * 1000:.1f} ms, cards {(t_cards - t_graph) * 1000:.1f} ms, "
        f"total {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return report


def _text(value: Any) -> Any:
    return value.isoformat() if hasattr(value, "isoformat") else value


def _outcomes_and_findings(db: "DatabaseManager", summary: RunSummary, graph: _RunGraph, notes: list[str]):
    """What the run did at each combination (``run_outcomes``) and the
    findings. A section that cannot be computed becomes a note, never a
    refused report.

    How the step stands today is not here: until 2026-12-23 the report also
    carried ``status.run_verdict``, which judges the step NOW, so editing a
    function changed what an old run's report said."""
    from scidb.provenance.findings import findings_of_run
    from scidb.provenance.run_outcomes import run_outcomes

    outcomes = None
    try:
        outcomes = run_outcomes(db, summary, graph)
    except Exception as e:
        Log.warn(
            f"[run_report] run={summary.run_id}: outcomes not computed: {type(e).__name__}: {e}", exc_info=True
        )
        notes.append(f"The outcomes could not be computed: {type(e).__name__}: {e}")
    try:
        found = findings_of_run(db, summary.run_id)
    except Exception as e:
        Log.warn(f"[run_report] run={summary.run_id}: findings not read: {type(e).__name__}: {e}")
        found = []
    return outcomes, found


def _settings(duck, summary: RunSummary, graph: _RunGraph) -> dict:
    hashes: dict[str, int] = {}
    labels: dict[str, int] = {}
    for fn_hash, label in graph.invocations.values():
        if fn_hash:
            hashes[fn_hash] = hashes.get(fn_hash, 0) + 1
        labels[label] = labels.get(label, 0) + 1
    constants: dict[str, list[str]] = {}
    path_inputs: dict[str, list[str]] = {}
    selectors: dict[str, list[str]] = {}
    declared: dict[str, str] = {}
    for e in graph.edges.values():
        for param, value in (e.get("constants") or {}).items():
            _add_distinct(constants, param, repr(value))
        for param, spec in (e.get("path_inputs") or {}).items():
            _add_distinct(path_inputs, param, str(spec))
        for param, sel in (e.get("selectors") or {}).items():
            _add_distinct(selectors, param, str(sel))
        declared.update(e.get("declared_names") or {})
    return {
        "function_versions": [
            {
                "hash": h,
                "invocations": n,
                "source": provenance_query.function_source(duck, h),
            }
            for h, n in sorted(hashes.items(), key=lambda kv: -kv[1])
        ],
        "run_options": [label for label, _n in sorted(labels.items(), key=lambda kv: -kv[1])],
        "constants": constants,
        "declared_names": declared,
        "path_inputs": path_inputs,
        "selectors": selectors,
        "where": graph.run_row["where"] or summary.settings.get("where"),
        "locations": summary.settings.get("locations"),
        "on_error": summary.settings.get("on_error"),
        "skip_computed": summary.settings.get("skip_computed"),
        "save": summary.settings.get("save"),
        "non_default": list(summary.settings.get("non_default") or []),
    }


def _add_distinct(target: dict[str, list[str]], key: str, value: str) -> None:
    values = target.setdefault(key, [])
    if value not in values:
        values.append(value)


def _path_folders(duck, run_id: str) -> dict[str, list[str]]:
    """``{PathInput name: [the real folders this run read it from]}``; an input
    in the project folder, or a run from before 2026-12-26, has none."""
    if not duck.table_exists("_run_path_folder"):
        return {}
    out: dict[str, list[str]] = {}
    for name, folder in duck.fetchall(
        "SELECT path_input, folder FROM _run_path_folder WHERE run_id = ? ORDER BY ALL", [run_id]
    ):
        out.setdefault(name, []).append(folder)
    return out


def _path_input_name(spec) -> "str | None":
    from scidb.inspect.graph import parse_path_input

    return (parse_path_input(str(spec)) or {}).get("name")


def _input_cards(duck, graph: _RunGraph, run_id: str) -> list[dict]:
    """One row per argument of the function, every kind (variables first,
    then parameters / constants, then path inputs; each by name)."""
    by_param: dict[str, dict] = {}
    others: dict[str, dict] = {}
    selectors: dict[str, list[str]] = {}
    folders = _path_folders(duck, run_id)
    for e in graph.edges.values():
        declared = e.get("declared_names") or {}
        for param, value in (e.get("constants") or {}).items():
            row = others.setdefault(param, {
                "param": param,
                "kind": INPUT_PARAMETER if declared.get(param) else INPUT_CONSTANT,
                "name": declared.get(param),
                "values": [],
            })
            _add_distinct(row, "values", repr(value))
        for param, spec in (e.get("path_inputs") or {}).items():
            row = others.setdefault(param, {
                "param": param, "kind": INPUT_PATH, "name": declared.get(param), "values": [],
            })
            _add_distinct(row, "values", str(spec))
            row["folders"] = folders.get(_path_input_name(spec), [])
        for param, sel in (e.get("selectors") or {}).items():
            _add_distinct(selectors, param, str(sel))
        for v in e["var_inputs"]:
            card = by_param.setdefault(
                v["param_name"],
                {
                    "param": v["param_name"],
                    "kind": INPUT_VARIABLE,
                    "variable": v["variable_type"],
                    "through_glue": bool(v.get("glue_chain")),
                    "_rids": set(),
                    "_edge_rids": set(),
                },
            )
            card["_rids"].add(_source_rid(v))
            card["_edge_rids"].add(v["record_id"])
    cards = []
    n_all = sum(len(c["_edge_rids"]) for c in by_param.values())
    for param in sorted(by_param):
        card = by_param[param]
        rids = card.pop("_rids")
        edge_rids = card.pop("_edge_rids")
        card["records"] = len(rids)
        card["locations"] = len({_loc_key(graph.locations.get(r, {})) for r in rids})
        card["variants"] = (
            _variants(duck, edge_rids) if n_all <= _VARIANT_RECORD_CAP else None
        )
        card["selectors"] = selectors.get(param, [])
        cards.append(card)
    order = {INPUT_PARAMETER: 0, INPUT_CONSTANT: 0, INPUT_PATH: 1}
    for param in sorted(others, key=lambda p: (order[others[p]["kind"]], p)):
        if param not in by_param:
            cards.append(others[param])
    for c in cards:
        c["kind_label"] = INPUT_KIND_LABELS[c["kind"]]
    Log.debug(f"[run_report] inputs: {[(c['param'], c['kind']) for c in cards]}")
    return cards


def _variants(duck, record_ids) -> list[dict]:
    """The distinct variants (accumulated branch params) among some records,
    most common first, at most ``_LIST_MAX``."""
    params = provenance_query.branch_params_batch(duck, sorted(record_ids))
    counts: dict[tuple, int] = {}
    for rid in record_ids:
        key = tuple(sorted((str(k), repr(v)) for k, v in (params.get(rid) or {}).items()))
        counts[key] = counts.get(key, 0) + 1
    ordered = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    return [
        {"params": {k: v for k, v in key}, "records": n}
        for key, n in ordered[:_LIST_MAX]
    ] + (
        [{"more": len(ordered) - _LIST_MAX}] if len(ordered) > _LIST_MAX else []
    )


def _loc_key(location: dict) -> tuple:
    return tuple(sorted(location.items()))


def _output_cards(db: "DatabaseManager", summary: RunSummary, graph: _RunGraph) -> list[dict]:
    by_type: dict[str, set] = {}
    for outs in graph.outputs.values():
        for out_type, rid in outs:
            by_type.setdefault(out_type, set()).add(rid)
    # Every output the run listed, written or not, in its `outputs=` order.
    from scidb.model.figure_identity import is_figure_type

    names = list(summary.output_types) + sorted(set(by_type) - set(summary.output_types))
    cards = []
    for name in names:
        rids = by_type.get(name, set())
        new = sum(1 for r in rids if graph.save_counts.get(r, 1) <= 1)
        cards.append({
            "variable": name,
            # What it is called on screen: a figure's type is SciStack's own.
            "label": "Figure" if is_figure_type(name) else name,
            "records": len(rids),
            "locations": len({_loc_key(graph.locations.get(r, {})) for r in rids}),
            # Saved for the first time by this run, vs. the same record (same
            # content, same lineage) saved again.
            "new_records": new,
            "resaved_records": len(rids) - new,
            "data_kind": _data_kind(db, name),
            "variants": _run_variants(db, name, rids),
        })
    return cards


def _data_kind(db: "DatabaseManager", name: str) -> dict:
    """What the output's data is (``sciduckdb.describe_data_kind``)."""
    from sciduckdb import describe_data_kind

    try:
        store = db.record_store
        return describe_data_kind(store.dtype_meta(name), store.stored_column_types(name))
    except Exception as e:  # a report is never refused over a description
        Log.debug(f"[run_report] data kind of {name} not read: {type(e).__name__}: {e}")
        return {"summary": "unknown", "columns": []}


def _run_variants(db: "DatabaseManager", name: str, rids: set) -> list[dict]:
    """The variant cards (V-numbers) that hold this run's records of *name*,
    oldest V first. The light card build (``detail=False``): the same
    grouping and numbering as the Variants popup and the canvas."""
    if not rids:
        return []
    from scidb.inspect.variant_cards import build_variant_cards, card_label

    t0 = time.perf_counter()
    try:
        cards = build_variant_cards(db, name, include_runs=False, detail=False).cards
    except Exception as e:  # no cards (raw / unreadable): say nothing rather than fail
        Log.debug(f"[run_report] variants of {name} not built: {type(e).__name__}: {e}")
        return []
    out = []
    for c in cards:
        n = len(rids & set(c.record_ids))
        if n:
            out.append({
                "card_id": c.card_id,
                "ordinal": c.ordinal,
                "label": card_label(c),
                "selection": c.selection,
                "distinguishing": dict(c.distinguishing),
                "is_default": c.is_default,
                "records": n,
            })
    out.sort(key=lambda v: v["ordinal"])
    Log.debug(
        f"[run_report] {name}: run's {len(rids)} record(s) in "
        f"{['V' + str(v['ordinal']) for v in out]} ({(time.perf_counter() - t0) * 1000:.1f} ms)"
    )
    return out


def _exclusions_in_force(db: "DatabaseManager", summary: RunSummary) -> list[dict]:
    """The exclusions that governed when the run started: per keyset the
    newest row at or before the start, kept when it excludes."""
    Log.debug(
        f"[run_report] exclusions as of {summary.started_at} UTC for run={summary.run_id}"
    )
    from scidb.store.exclusions import changed_at_utc, override_history

    start = summary.started_at
    current: dict[tuple, Any] = {}
    for o in override_history(db):
        at = changed_at_utc(o.changed_at)
        if at is not None and start is not None and at > start:
            continue
        current[_loc_key(o.keys)] = o  # oldest first, so the newest wins
    return [
        o.to_dict()
        for _k, o in sorted(current.items())
        if not o.included
    ]


def _marks(db: "DatabaseManager", summary: RunSummary) -> list[dict]:
    if not summary.output_types:
        return []
    from scidb.provenance.expectation import marks

    try:
        return [m.to_dict() for m in marks(db, list(summary.output_types))]
    except Exception as e:  # a report is never refused over its marks
        Log.debug(f"[run_report] marks not read for {summary.output_types}: {e}")
        return []


def _summary_attention(
    db: "DatabaseManager", summary: RunSummary, graph: _RunGraph, outputs: list[dict]
) -> list[Attention]:
    out: list[Attention] = []
    s = summary
    if s.cancelled:
        out.append(Attention(PROBLEM, "cancelled", "The run was cancelled before it finished."))
    if s.stopped:
        out.append(Attention(
            PROBLEM, "stopped",
            "The run stopped at the first error (on_error=stop); later combinations did not run.",
        ))
    if s.verdict == "nothing_ran" and not s.total and s.notes.get("narrowing"):
        out.append(Attention(PROBLEM, "zero_combinations", zero_text(s.notes["narrowing"])))
    for g in s.notes.get("failures") or []:
        n = g.get("count") or 0
        times = f"{n} combination{'' if n == 1 else 's'}"
        if g.get("no_data"):
            out.append(Attention(NOTE, "no_data", f"No input data at {times}: {g.get('reason')}"))
        else:
            label = g.get("blame_label") or "Failed"
            out.append(Attention(PROBLEM, "failed", f"{label} at {times}: {g.get('reason')}"))
    for name, skips in (s.notes.get("output_skips") or {}).items():
        for skip in skips:
            n = skip.get("count") or 0
            detail = skip.get("detail") or skip.get("reason") or "no output returned"
            out.append(Attention(
                NOTE, "output_skipped",
                f"{name} was not written at {n} combination{'' if n == 1 else 's'}: {detail}",
                variable=name,
            ))
    for g in s.notes.get("save_skips") or []:
        n = int(g.get("count") or 0)
        where = "; ".join(
            ", ".join(f"{k}={v}" for k, v in loc.items()) for loc in (g.get("locations") or [])[:3]
        )
        more = "; …" if n > 3 else ""
        out.append(Attention(
            PROBLEM, "not_saved",
            f"{g.get('variable')} was computed but NOT saved at {n} "
            f"location{'' if n == 1 else 's'} ({where}{more}): {g.get('reason')}",
            variable=g.get("variable"),
        ))
    for by_row in _row_order_warnings(db._duck, graph):
        out.append(Attention(PROBLEM, "numbered_by_row", by_row))
    for mixed in _mixed_saves(db, s.output_types, graph):
        out.append(Attention(PROBLEM, "mixed_saves", mixed))
    if s.settings.get("save") is False:
        out.append(Attention(NOTE, "draft", "This was a draft run (save=False): nothing was stored."))
    elif s.computed and not s.saved_records:
        out.append(Attention(
            PROBLEM, "nothing_saved",
            f"{s.computed} combination{'' if s.computed == 1 else 's'} computed, "
            f"but no record was saved.",
        ))
    if len({h for h, _l in graph.invocations.values() if h}) > 1:
        out.append(Attention(
            NOTE, "function_versions",
            "The run's records come from more than one version of the function.",
        ))
    # Expected locations are hidden from the GUI since GitHub #28: the verdict
    # (status.run_verdict) answers "what is still missing" with the planned
    # locations instead. _expectation_attention stays for the CLI (fence).
    return out


def _mixed_saves(db: "DatabaseManager", variables, graph: _RunGraph) -> list[str]:
    """The places this run saved at whose results are mixed NOW."""
    from scidb.provenance.mixed import mixed_saves, notes_of

    mine = set(graph.invocation_ids)
    return notes_of(
        m for name in variables or () for m in mixed_saves(db, name) if m.invocation_ids & mine
    )


def _row_order_warnings(duck, graph: _RunGraph) -> list[str]:
    """The distinct ``row_order_warning`` texts of the run's calls."""
    from scifor.distribute import row_order_warning

    rows = provenance_query._chunked_in(
        duck,
        "SELECT invocation_id, distribute FROM scidb_invocation() WHERE invocation_id IN ({ph})",
        list(graph.invocation_ids),
    )
    texts = (
        row_order_warning(
            distribute,
            reads_file=bool(graph.edges.get(inv, {}).get("path_inputs")),
            reads_data=bool(graph.edges.get(inv, {}).get("var_inputs")),
        )
        for inv, distribute in rows
    )
    return sorted({t for t in texts if t})


def _expectation_attention(db: "DatabaseManager", variables: list[str]) -> list[Attention]:
    """Locations each output is expected to have and lacks NOW
    (``expectation()``, the one owner of "should exist")."""
    from scidb.provenance import expectation as ex

    out = []
    for name in variables:
        t0 = time.perf_counter()
        try:
            n = ex.expectation(db, name).counts.get(ex.MISSING_UNEXPECTED, 0)
        except Exception as e:  # an unregistered output of a failed run
            Log.debug(f"[run_report] expectation({name}) not available: {e}")
            continue
        Log.debug(
            f"[run_report] expectation({name}): {n} missing-unexpected in "
            f"{(time.perf_counter() - t0) * 1000:.1f} ms"
        )
        if n:
            out.append(Attention(
                PROBLEM, "missing_locations",
                f"{name} still lacks {n} location{'' if n == 1 else 's'} it is "
                f"expected to have (see Expected locations).",
                variable=name,
            ))
    return out


# ---------------------------------------------------------------------------
# run_report_data: loads the run's records
# ---------------------------------------------------------------------------


def run_report_data(
    db: "DatabaseManager",
    run_id: str,
    *,
    status: str | None = None,
    limit: int = DEFAULT_ROW_LIMIT,
) -> RunReportData:
    """What the run's records hold: per variable and per combination.

    *status* keeps one row status (``computed`` / ``failed`` / ``no_data``);
    *limit* caps the rows returned (``total_rows`` is the uncapped count).
    """
    from scidb.inspect.cells import record_cells

    if status is not None and status not in STATUS_LABELS:
        raise ValueError(f"status must be one of {sorted(STATUS_LABELS)}, got {status!r}")
    t0 = time.perf_counter()
    summary = _require_summary(db, run_id)
    graph = _run_graph(db, summary)
    schema_keys = list(db.dataset_schema_keys)

    # Which records of which variable, and in which role.
    wanted: dict[str, set] = {}
    roles: dict[str, str] = {}
    for e in graph.edges.values():
        for v in e["var_inputs"]:
            wanted.setdefault(v["variable_type"], set()).add(_source_rid(v))
            roles.setdefault(v["variable_type"], "input")
    for outs in graph.outputs.values():
        for out_type, rid in outs:
            wanted.setdefault(out_type, set()).add(rid)
            roles[out_type] = "both" if roles.get(out_type) == "input" else "output"
    t_graph = time.perf_counter()

    cells: dict[str, Any] = {}
    notes: list[str] = []
    for variable in sorted(wanted):
        try:
            cells.update(record_cells(db, variable, wanted[variable]))
        except Exception as e:  # one unreadable variable must not hide the rest
            Log.warn(
                f"[run_report] run={run_id}: could not read {variable}: "
                f"{type(e).__name__}: {e}"
            )
            notes.append(f"{variable} could not be read: {type(e).__name__}: {e}")
    t_load = time.perf_counter()

    variables = {
        name: _variable_profile(roles[name], [cells[r] for r in sorted(rids) if r in cells], len(rids))
        for name, rids in sorted(wanted.items())
    }
    rows = _computed_rows(graph, cells, schema_keys)
    rows += _outcome_rows(db, summary, schema_keys)
    status_counts = {k: 0 for k in STATUS_LABELS}
    for row in rows:
        status_counts[row["status"]] += 1
    for name, profile in variables.items():
        profile["data_kind"] = _data_kind(db, name)
    attention = _data_attention(variables, rows)
    if status is not None:
        rows = [r for r in rows if r["status"] == status]
    rows.sort(key=lambda r: [str(r["location"].get(k, "")) for k in schema_keys])
    total = len(rows)
    data = RunReportData(
        run_id=run_id,
        schema_keys=schema_keys,
        variables=variables,
        rows=rows[: max(int(limit), 0)],
        total_rows=total,
        status_counts=status_counts,
        attention=attention,
        notes=notes,
    )
    Log.info(
        f"[run_report] data run={run_id} fn={summary.function_name}: "
        f"{len(wanted)} variable(s), {sum(len(r) for r in wanted.values())} record(s), "
        f"{total} row(s) {status_counts}, {len(attention)} attention item(s); graph "
        f"{(t_graph - t0) * 1000:.1f} ms, load {(t_load - t_graph) * 1000:.1f} ms, "
        f"total {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return data


def _variable_profile(role: str, records: list, n_wanted: int) -> dict:
    """One variable's records in the run, column by column."""
    from scicanonicalhash._cells import CellStats

    columns: dict[str, dict] = {}
    for rec in records:
        for col, stats in rec.cells.items():
            entry = columns.setdefault(
                col, {"_stats": CellStats(), "_shapes": {}, "_dtypes": {}}
            )
            _merge_stats(entry["_stats"], stats)
            shape = rec.shapes.get(col)
            shape_text = shape.shape_text if shape is not None else f"{rec.n_rows} rows"
            entry["_shapes"][shape_text] = entry["_shapes"].get(shape_text, 0) + 1
            if shape is not None and shape.kind != "blank":
                entry["_dtypes"][shape.dtype] = entry["_dtypes"].get(shape.dtype, 0) + 1
    from scidb.provenance.findings import comparable_shape

    out_columns = {}
    for col, entry in columns.items():
        shapes = sorted(entry["_shapes"].items(), key=lambda kv: (-kv[1], kv[0]))
        # The part of the shapes the data kind fixes (findings.comparable_shape).
        fixed: dict[tuple, int] = {}
        for shape_text, n in shapes:
            key = comparable_shape(shape_text)
            if key is not None:
                fixed[key] = fixed.get(key, 0) + n
        ordered_fixed = sorted(fixed.items(), key=lambda kv: (-kv[1], kv[0]))
        out_columns[col] = {
            "dtypes": [d for d, _n in sorted(entry["_dtypes"].items(), key=lambda kv: -kv[1])],
            "shapes": [{"shape": s, "count": n} for s, n in shapes[:_LIST_MAX]],
            "distinct_shapes": len(shapes),
            "fixed_shapes": [{"shape": words, "count": n} for (_k, words), n in ordered_fixed[:_LIST_MAX]],
            "distinct_fixed_shapes": len(ordered_fixed),
            "cells": entry["_stats"].to_dict(),
        }
    return {
        "role": role,
        "records": n_wanted,
        "records_with_data": len(records),
        "nbytes": sum(r.nbytes for r in records) or None,
        "columns": out_columns,
    }


def _merge_stats(into, other) -> None:
    """Add *other*'s counts into *into* (two ``CellStats``)."""
    into.cells += other.cells
    into.array_cells += other.array_cells
    into.elements += other.elements
    into.nan_elements += other.nan_elements
    for bound, pick in (("min_length", min), ("max_length", max)):
        a, b = getattr(into, bound), getattr(other, bound)
        setattr(into, bound, b if a is None else a if b is None else pick(a, b))
    for kind, n in other.kinds.items():
        into.kinds[kind] += n


def _side(records: list) -> dict:
    """What one argument or one output held at one combination: its one
    record's description, or a summary of several (a pooled input)."""
    if len(records) == 1:
        return {**records[0].to_dict(), "records": 1}
    shapes: dict[str, int] = {}
    for r in records:
        shapes[r.shape_text()] = shapes.get(r.shape_text(), 0) + 1
    ordered = sorted(shapes.items(), key=lambda kv: (-kv[1], kv[0]))
    shape_text = (
        ordered[0][0] if len(ordered) == 1
        else f"{len(ordered)} shapes ({', '.join(s for s, _n in ordered[:3])}"
        + ("…)" if len(ordered) > 3 else ")")
    )
    nan = sum(r.nan_elements for r in records)
    problems = sum(r.problems for r in records)
    return {
        "records": len(records),
        "shape_text": f"{len(records)} records: {shape_text}",
        "nbytes": sum(r.nbytes for r in records) or None,
        "value": "",
        "dtype": "",
        "nan_elements": nan,
        "problems": problems,
        "findings": (
            f"{problems} suspect cell{'' if problems == 1 else 's'}" if problems else ""
        ),
        "columns": {},
    }


def _computed_rows(graph: _RunGraph, cells: dict, schema_keys: list[str]) -> list[dict]:
    rows = []
    for inv in graph.invocation_ids:
        outs = graph.outputs.get(inv, [])
        if not outs:
            continue  # the invocation's records were all saved by other runs
        edges = graph.edges.get(inv) or {"var_inputs": []}
        inputs: dict[str, list] = {}
        for v in edges["var_inputs"]:
            rec = cells.get(_source_rid(v))
            if rec is not None:
                inputs.setdefault(v["param_name"], []).append(rec)
        # One row per output location: a distributed call writes many.
        by_location: dict[tuple, dict] = {}
        for out_type, rid in outs:
            location = graph.locations.get(rid, {})
            entry = by_location.setdefault(_loc_key(location), {"location": location, "outputs": {}})
            if rid in cells:
                entry["outputs"].setdefault(out_type, []).append(cells[rid])
        input_side = {param: _side(recs) for param, recs in sorted(inputs.items())}
        for entry in by_location.values():
            rows.append({
                "location": {k: entry["location"][k] for k in schema_keys if k in entry["location"]},
                "status": COMPUTED,
                "status_label": STATUS_LABELS[COMPUTED],
                "reason": "",
                "inputs": input_side,
                "outputs": {t: _side(recs) for t, recs in sorted(entry["outputs"].items())},
            })
    return rows


def _outcome_rows(db: "DatabaseManager", summary: RunSummary, schema_keys: list[str]) -> list[dict]:
    """The run's failed and no-data locations (``_run_outcome``)."""
    from scidb.provenance.outcomes import NO_DATA as OUTCOME_NO_DATA
    from scidb.provenance.outcomes import TABLE, error_label

    duck = db._duck
    if not duck.table_exists(TABLE):
        return []
    key_cols = "".join(f'"{k}", ' for k in schema_keys)
    rows = duck.fetchall(
        f"SELECT {key_cols}outcome, blame, reason FROM {TABLE} "
        f"WHERE run_id = ? AND outcome IN ('failed', 'no_data')",
        [summary.run_id],
    )
    n = len(schema_keys)
    out = []
    for row in rows:
        outcome, blame, reason = row[n:]
        no_data = outcome == OUTCOME_NO_DATA
        status = NO_DATA if no_data else FAILED
        out.append({
            "location": {k: str(v) for k, v in zip(schema_keys, row[:n]) if v is not None},
            "status": status,
            "status_label": STATUS_LABELS[status],
            "reason": (
                (reason or "No input data here") if no_data else f"{error_label(blame)}: {reason}"
            ),
            "inputs": {},
            "outputs": {},
        })
    return out


def _not_produced(db: "DatabaseManager", summary: RunSummary) -> list[dict]:
    """:func:`_outcome_rows` grouped by reason, failures first, then the
    largest group."""
    groups: dict[tuple[str, str], dict] = {}
    for row in _outcome_rows(db, summary, list(db.dataset_schema_keys)):
        g = groups.setdefault((row["status"], row["reason"]), {
            "status": row["status"], "status_label": row["status_label"],
            "reason": row["reason"], "count": 0, "locations": [],
        })
        g["count"] += 1
        if len(g["locations"]) < 20:
            g["locations"].append(row["location"])
    return sorted(groups.values(), key=lambda g: (g["status"] != FAILED, -g["count"]))


def _is_dict_kind(profile: dict) -> bool:
    summary = (profile.get("data_kind") or {}).get("summary", "")
    return summary.startswith("dict") or summary.startswith("nested dict")


def _data_attention(variables: dict, rows: list[dict]) -> list[Attention]:
    """What looks odd in the run's records, judged by each variable's data
    kind (user decision 2026-12-02): a shape is compared only in the part
    its kind fixes (``findings.comparable_shape``: never a vector's length),
    and a dict is odd when its field set differs between locations (a field
    blank at some records, present at others)."""
    from scicanonicalhash._cells import BLANK

    out: list[Attention] = []
    for name, profile in variables.items():
        is_output = profile["role"] in ("output", "both")
        role = "Output" if is_output else "Input"
        severity = PROBLEM if is_output else NOTE
        is_dict = _is_dict_kind(profile)
        n_records = profile.get("records_with_data") or 0
        missing_fields = []
        for col, info in profile["columns"].items():
            label = name if len(profile["columns"]) == 1 else f"{name}.{col}"
            cells = info["cells"]
            blank = (cells.get("kinds") or {}).get(BLANK, 0)
            if is_dict and 0 < blank:
                missing_fields.append(f"{col} ({blank} of {n_records})")
            other_problems = cells["problems"] - (blank if is_dict else 0)
            if other_problems or cells["nan_elements"]:
                out.append(Attention(
                    severity, "cells", f"{role} {label}: {cells['description']}", variable=name,
                ))
            if info.get("distinct_fixed_shapes", 0) > 1:
                shown = ", ".join(f"{s['shape']} ({s['count']})" for s in info["fixed_shapes"])
                more = "…" if info["distinct_fixed_shapes"] > len(info["fixed_shapes"]) else ""
                out.append(Attention(
                    severity, "shapes",
                    f"{role} {label} differs across its records: {shown}{more}",
                    variable=name,
                ))
        if missing_fields:
            out.append(Attention(
                severity, "fields",
                f"{role} {name} does not have the same fields at every location; missing: "
                f"{', '.join(missing_fields[:_LIST_MAX])}{'…' if len(missing_fields) > _LIST_MAX else ''}",
                variable=name,
            ))
        Log.debug(
            f"[run_report] odd? {name}: kind={(profile.get('data_kind') or {}).get('summary')} "
            f"dict={is_dict} missing_fields={len(missing_fields)}"
        )
        if profile["records_with_data"] < profile["records"]:
            n = profile["records"] - profile["records_with_data"]
            out.append(Attention(
                NOTE, "no_stored_data",
                f"{name}: {n} record{'' if n == 1 else 's'} hold no stored data "
                f"(lineage only, or cleared).",
                variable=name,
            ))
    introduced = carried = 0
    for row in rows:
        if row["status"] != COMPUTED:
            continue
        in_bad = any(s["nan_elements"] or s["problems"] for s in row["inputs"].values())
        out_bad = any(s["nan_elements"] or s["problems"] for s in row["outputs"].values())
        if out_bad and not in_bad:
            introduced += 1
        elif out_bad and in_bad:
            carried += 1
    if introduced:
        out.append(Attention(
            PROBLEM, "introduced",
            f"At {introduced} combination{'' if introduced == 1 else 's'} the output has "
            f"NaN, blank or constant cells although no input there does.",
        ))
    if carried:
        out.append(Attention(
            NOTE, "carried",
            f"At {carried} combination{'' if carried == 1 else 's'} both an input and the "
            f"output have NaN, blank or constant cells.",
        ))
    out.sort(key=lambda a: a.severity != PROBLEM)
    return out
