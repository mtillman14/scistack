"""``scidb`` CLI — thin rendering shell over scidb.inspect.

Read commands (status, vars, schema, pipeline, variants, trace, runs,
state, locations, show, sql, exclusions, inventory) open the database strictly read-only via
``Inspector``. Write commands (exclude, include — and future declarative
writes) are registered with ``_write_handler`` instead of ``_handler``,
which routes them through ``mutate.Mutator`` (a per-invocation read-write
session with lock-contention mapped to a one-line error). That split is the
whole write seam: new write capabilities add a Mutator method + a
``_write_handler`` command and inherit session handling, audit logging, and
error mapping (see mutate.py's checklist).

Every command supports ``--json`` (machine-readable ``dataclasses.asdict``
output). Also mountable as the ``scistack db`` alias via ``add_db_subparser``.
"""

from __future__ import annotations

import argparse
import ast
import dataclasses
import json
import os
import sys
import time
from pathlib import Path

from scidb.model.exceptions import DatabaseLockedError
from scidb.model.log import Log
from scidb.inspect import render
from scidb.inspect.api import Inspector
from scidb.inspect.mutate import Mutator, lock_errors_mapped
from scidb.inspect.pick import PickAborted, drill_down


class CLIError(Exception):
    """User-facing CLI failure; message printed to stderr, exit code 1."""


# ---------------------------------------------------------------------------
# Database discovery
# ---------------------------------------------------------------------------


def _config_db(start: Path) -> str | None:
    """``db = "…"`` from the project's ``scistack.toml`` at *start*.

    The config file and its location have one owner
    (``scifor.project.config.project_config_at``): the root itself, never a parent
    folder, and never a ``pyproject.toml`` (packaging only, 2026-10-08).
    """
    from scifor.project.config import (
        project_config_at,
        read_scistack_section,
        resolve_config_path,
    )
    from scifor.project.machine import unresolvable_here

    config = project_config_at(start)
    if config is None:
        Log.debug(f"scidb cli: no scistack.toml at {start}")
        return None
    db = (read_scistack_section(config) or {}).get("db")
    if not db:
        return None
    if not isinstance(db, str):
        Log.warn(f"scidb cli: {config} db must be a string, got {db!r}; ignoring it")
        return None
    # A configured db that names nothing on this machine (an unmapped
    # `{root}`, another system's absolute path) is an error, never a reason
    # to fall through to the next rule and open a different database.
    reason = unresolvable_here(db)
    if reason is not None:
        raise CLIError(
            f"{config}: db = {db!r} cannot be found on this machine: {reason}. "
            "Pass --db PATH or set SCIDB_DATABASE."
        )
    # The one reader of config paths (scifor.project.config): machine roots,
    # Windows separators, relative to the project root.
    resolved = resolve_config_path(config.parent, db)
    if not resolved.is_absolute():
        resolved = resolved.resolve()
    Log.debug(f"scidb cli: {config} db = {db!r} -> {resolved}")
    return str(resolved)


def resolve_db_path(db_flag: str | None, cwd: Path | None = None) -> tuple[str, str]:
    """Resolve the database path → (path, source). Discovery order:
    --db flag > SCIDB_DATABASE env > scistack.toml db > single
    *.duckdb in cwd.
    """
    cwd = cwd or Path.cwd()
    if db_flag:
        return str(db_flag), "--db flag"
    env = os.environ.get("SCIDB_DATABASE")
    if env:
        return env, "SCIDB_DATABASE env var"
    from_config = _config_db(cwd)
    if from_config:
        return from_config, "scistack.toml db"
    candidates = sorted(cwd.glob("*.duckdb"))
    if len(candidates) == 1:
        return str(candidates[0]), "single *.duckdb in cwd"
    if len(candidates) > 1:
        names = ", ".join(c.name for c in candidates)
        raise CLIError(
            f"Multiple .duckdb files in {cwd}: {names}. "
            f"Pick one with --db or set SCIDB_DATABASE."
        )
    raise CLIError(
        "No database found. Pass --db PATH, set SCIDB_DATABASE, add "
        'db = "..." to scistack.toml, or run in a '
        "directory containing exactly one .duckdb file."
    )


def _parse_kv(pairs: list[str]) -> dict[str, str]:
    """Parse ``key=value`` args. Values stay strings — schema key values are
    stored as strings (zero-padded keys like "01" must survive verbatim)."""
    out: dict[str, str] = {}
    for pair in pairs:
        if "=" not in pair:
            raise CLIError(f"Expected key=value, got {pair!r}")
        key, value = pair.split("=", 1)
        out[key] = value
    return out


def _parse_kv_lists(pairs: list[str]) -> dict[str, list[str]]:
    """Like _parse_kv, but repeated keys accumulate into lists
    (``subject=S01 subject=S02`` → {"subject": ["S01", "S02"]})."""
    out: dict[str, list[str]] = {}
    for pair in pairs:
        if "=" not in pair:
            raise CLIError(f"Expected key=value, got {pair!r}")
        key, value = pair.split("=", 1)
        out.setdefault(key, []).append(value)
    return out


def _coerce_non_schema(metadata: dict, schema_keys) -> dict:
    """Literal-eval NON-schema values so ``low_hz=20`` matches the stored
    int 20 (branch-param matching is exact-typed equality). Schema-key values
    are returned verbatim: schema columns are stored as strings and
    zero-padded values like "01" must never be auto-converted."""
    out: dict = {}
    for key, value in metadata.items():
        if key in schema_keys:
            out[key] = value
        else:
            try:
                out[key] = ast.literal_eval(value)
            except (ValueError, SyntaxError):
                out[key] = value
    return out


_STYLE_PRESETS = {"default": render.DEFAULT_STYLE, "ascii": render.ASCII_STYLE}


def _resolve_style(args) -> render.RenderStyle:
    name = getattr(args, "style", None) or os.environ.get("SCIDB_STYLE") or "default"
    preset = _STYLE_PRESETS.get(name)
    if preset is None:
        raise CLIError(
            f"Unknown render style {name!r}; choose from {sorted(_STYLE_PRESETS)}"
        )
    if _want_color(getattr(args, "no_color", False), sys.stdout.isatty()):
        preset = render.with_ansi_colors(preset)
    return preset


def _want_color(no_color: bool, isatty: bool) -> bool:
    """Color state tags only on a real terminal, and never under --no-color
    (piped/captured output stays byte-plain — including --json and -o files)."""
    return isatty and not no_color


def _as_payload(result):
    """A result's JSON shape.

    ``dataclasses.asdict`` silently drops ``@property`` values, so a dataclass
    whose headline numbers are derived (``LocationTree.total`` / ``green`` /
    ``verdict``) would serialize without them. Its own ``to_dict`` wins when it
    has one — which keeps those numbers defined once, on the tree, instead of
    recomputed at every edge that serializes it.
    """
    to_dict = getattr(result, "to_dict", None)
    return to_dict() if callable(to_dict) else dataclasses.asdict(result)


def _emit_json(result) -> None:
    if isinstance(result, list):
        payload = [_as_payload(r) for r in result]
    else:
        payload = _as_payload(result)
    print(json.dumps(payload, indent=2, default=str))


# ---------------------------------------------------------------------------
# Command handlers
# ---------------------------------------------------------------------------


def _cmd_verify(insp: Inspector, args) -> None:
    """Compare this database's history with the exporter's (scidb.project.verify).
    Exit code 0 when everything reproduced (within tolerance), 2 when
    anything differs, did not run, or is not comparable."""
    from scidb.project.verify import verify

    root = Path(args.project) if args.project else Path(str(insp._db.dataset_db_path)).parent
    report = verify(insp._db, root=root, against=args.against, rtol=args.rtol, atol=args.atol)
    args._exit_code = 0 if report.ok else 2
    if args.json:
        _emit_json(report)  # its own to_dict (adds "ok")
        return
    print(f"verified against {report.against}")
    print(
        f"  values compared within rtol={report.rtol:g}, atol={report.atol:g}"
        if report.data else "  exact comparison (the exporter's data is not available: "
        "export WITH data and verify --against the bundle for a tolerance)"
    )
    for c, n in report.counts.items():
        if n:
            print(f"  {c:20s} {n}")
    if report.new:
        print(f"  {'new (yours only)':20s} {report.new}")
    for e in report.first_divergences:
        where = ", ".join(f"{k}={v}" for k, v in sorted(e["location"].items())) or "dataset"
        diff = f", max |diff| {e['max_abs_diff']:.3g}" if e.get("compared_values") else ""
        print(f"  first divergence: {e['function']} -> {e['type']} at {where}{diff}")
    for fn in report.code_changed:
        print(f"  code changed: {fn}")
    for e in report.not_run[:10]:
        where = ", ".join(f"{k}={v}" for k, v in sorted(e["location"].items())) or "dataset"
        print(f"  not run: {e['function']} -> {e['type']} at {where}")
    print("OK: everything reproduced" if report.ok else "DIFFERENCES found (exit code 2)")


def _cmd_status(insp: Inspector, args) -> None:
    """``scidb status``: the database overview; ``scidb status FN`` (or
    ``--run RID``): that step's verdict. One subcommand, one owner of the
    name; the verdict path lives in ``_cmd_step_status``."""
    if getattr(args, "function", None) or getattr(args, "run", None):
        Log.debug(f"scidb cli status: step verdict (function={args.function!r}, run={args.run!r})")
        _cmd_step_status(insp, args)
        return
    Log.debug("scidb cli status: database overview")
    overview = insp.overview()
    if args.json:
        _emit_json(overview)
    else:
        print(render.render_overview(overview))


def _cmd_vars(insp: Inspector, args) -> None:
    if args.type:
        detail = insp.variable(args.type)
        _emit_json(detail) if args.json else print(
            render.render_variable_detail(detail)
        )
    else:
        variables = insp.variables()
        _emit_json(variables) if args.json else print(
            render.render_variables(variables)
        )


def _cmd_schema(insp: Inspector, args) -> None:
    tree = insp.schema_tree()
    if args.json:
        _emit_json(tree)
    elif args.tree:
        print(render.render_schema_tree(tree, style=_resolve_style(args)))
    else:
        print(render.render_schema_summary(tree))


def _cmd_pipeline(insp: Inspector, args) -> None:
    graph = insp.pipeline(output_type=args.type)
    style = _resolve_style(args)
    if args.json or args.format == "json":
        text = json.dumps(dataclasses.asdict(graph), indent=2, default=str)
    elif args.format == "tree":
        text = render.render_pipeline_tree(
            graph,
            expand_variants=args.variants,
            include_values=args.values,
            style=style,
        )
    elif args.format == "mermaid":
        text = render.render_pipeline_mermaid(graph, style=style)
    else:  # dot
        text = render.render_pipeline_dot(graph, style=style)
    if args.output is not None:
        Path(args.output).write_text(text + "\n")
        print(f"wrote {args.output}", file=sys.stderr)
    else:
        print(text)


def _cmd_variants(insp: Inspector, args) -> None:
    if getattr(args, "cards", False):
        # One card per FULL-CHAIN variant (upstream settings included) — the
        # object the GUI Variants popup shows.
        cards = insp.variant_cards(args.name)
        if args.json:
            _emit_json(cards)
        else:
            print(
                render.render_variant_cards(
                    cards, max_locations=None if getattr(args, "locations", False) else 4
                )
            )
        return
    history = bool(getattr(args, "history", False))
    variants = insp.variants(args.name, include_history=history)
    if args.json:
        _emit_json(variants)
    elif getattr(args, "flat", False):
        print(render.render_variants_table(variants))
    else:
        # Two-level by default (2026-09-22): a second TOPOLOGY and a second
        # VARIANT are different news, and the flat table cannot tell them
        # apart. `--flat` keeps the old one row per variant.
        print(
            render.render_topologies(
                args.name,
                insp.topologies(args.name, include_history=history),
                db=insp._db,
                max_locations=99999 if getattr(args, "locations", False) else 4,
            )
        )


def _stderr_chooser(title: str, labels) -> int:
    """Numbered menu on stderr, choice from stdin — stdout stays clean so
    ``$(scidb pick …)`` captures only the record_id."""
    print(title, file=sys.stderr)
    for i, label in enumerate(labels, 1):
        print(f"  {i}. {label}", file=sys.stderr)
    while True:
        sys.stderr.write(f"choice [1-{len(labels)}, q to cancel]: ")
        sys.stderr.flush()
        try:
            raw = input().strip()
        except EOFError:
            raise PickAborted()
        if raw.lower() in ("q", "quit"):
            raise PickAborted()
        if raw.isdigit() and 1 <= int(raw) <= len(labels):
            return int(raw) - 1
        print(f"invalid choice: {raw!r}", file=sys.stderr)


def _cmd_pick(insp: Inspector, args) -> None:
    schema_keys = insp._db.dataset_schema_keys
    metadata = _coerce_non_schema(_parse_kv(args.metadata), schema_keys)
    type_name = args.type

    try:
        if type_name is None:
            if not args.interactive:
                raise CLIError(
                    "pick needs a variable type (or --interactive to choose one)"
                )
            variables = [v for v in insp.variables() if v.record_count > 0]
            if not variables:
                raise CLIError("No variables with records in this database")
            idx = _stderr_chooser(
                "Select variable:",
                [f"{v.name}   ({v.record_count} records)" for v in variables],
            )
            type_name = variables[idx].name

        candidates = insp.pick(type_name, **metadata)
        if not candidates:
            raise CLIError(f"No {type_name} records match {metadata or '(any)'}")

        if args.json:
            _emit_json(candidates)
        elif args.table:
            print(render.render_pick_table(candidates, schema_keys))
        elif args.interactive:
            chosen = drill_down(candidates, schema_keys, _stderr_chooser)
            print(chosen.record_id)
        elif len(candidates) == 1:
            print(candidates[0].record_id)
        else:
            # Ambiguous non-interactive pick must fail so $(…) gets nothing —
            # the disambiguation table goes to stderr.
            print(render.render_pick_table(candidates, schema_keys), file=sys.stderr)
            raise CLIError(
                f"{len(candidates)} records match — narrow with schema keys / "
                f"branch params, or use --interactive / --table / --json."
            )
    except PickAborted:
        raise CLIError("selection cancelled")


def _cmd_exclusions(insp: Inspector, args) -> None:
    exclusions = insp.exclusions(history=args.history)
    if args.json:
        _emit_json(exclusions)
    else:
        print(
            render.render_exclusions(
                exclusions, insp._db.dataset_schema_keys, history=args.history
            )
        )


def _cmd_expected(insp: Inspector, args) -> None:
    import csv

    from scidb.provenance.expectation import STATUSES

    statuses = None
    if args.status:
        statuses = [s.strip() for s in args.status.split(",") if s.strip()]
        unknown = [s for s in statuses if s not in STATUSES]
        if unknown:
            raise CLIError(f"Unknown status {unknown}; choose from {list(STATUSES)}")
    result = insp.expectation(args.type)
    if args.csv:
        header, body = result.table(problems_only=args.problems, statuses=statuses)
        with open(args.csv, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(header)
            writer.writerows(body)
        print(f"wrote {len(body)} row(s) to {args.csv}", file=sys.stderr)
    if args.json:
        print(json.dumps(result.to_dict(problems_only=args.problems, statuses=statuses), indent=2, default=str))
    else:
        print(
            render.render_expectation(
                result, _resolve_style(args), problems_only=args.problems,
                statuses=statuses, by=args.by,
            )
        )


def _split_csv(text):
    return None if not text else [k.strip() for k in text.split(",") if k.strip()]


def _cmd_coverage(insp: Inspector, args) -> None:
    cov = insp.coverage(_split_csv(args.by), _split_csv(args.vars))
    if args.json:
        print(json.dumps(cov.to_dict(), indent=2, default=str))
    else:
        print(render.render_coverage(cov, _resolve_style(args), funnel_only=args.funnel))


def _cmd_follow(insp: Inspector, args) -> None:
    fol = insp.follow(_split_csv(args.vars), **_parse_kv(args.schema))
    if args.json:
        print(json.dumps(fol.to_dict(), indent=2, default=str))
    else:
        print(render.render_follow(fol, _resolve_style(args)))


def _cmd_nans(insp: Inspector, args) -> None:
    from scicanonicalhash._cells import PROBLEM_KINDS

    kinds = _split_csv(args.kind)
    if kinds:
        unknown = [k for k in kinds if k not in PROBLEM_KINDS]
        if unknown:
            raise CLIError(f"Unknown kind {unknown}; choose from {list(PROBLEM_KINDS)}")
    profile = insp.cell_profile(
        args.type, columns=_split_csv(args.columns), location=_parse_kv(args.schema)
    )
    if args.json:
        payload = profile.to_dict()
        if kinds:
            payload["problems"] = [p for p in payload["problems"] if p["kind"] in kinds]
        print(json.dumps(payload, indent=2, default=str))
    else:
        print(render.render_cell_profile(profile, by=args.by, kinds=kinds))


def _cmd_run_report(insp: Inspector, args) -> None:
    import csv

    runs = insp.run_reports(args.function, limit=args.limit if args.list else 1)
    if args.list:
        if args.json:
            print(json.dumps([r.to_dict() for r in runs], indent=2, default=str))
        else:
            print(render.render_run_reports(runs))
        return
    run_id = args.run or (runs[0].run_id if runs else None)
    if run_id is None:
        raise CLIError(
            f"No run of {args.function!r} is recorded. Runs are recorded from "
            f"2026-11-15 on; `scidb runs --fn {args.function}` lists older ones."
        )
    report = insp.run_report(run_id)
    data = None
    if args.locations or args.csv:
        data = insp.run_report_data(run_id, status=args.status, limit=args.limit)
    if args.csv:
        header, body = render.run_report_table(data)
        with open(args.csv, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(header)
            writer.writerows(body)
        print(f"wrote {len(body)} row(s) to {args.csv}", file=sys.stderr)
    if args.json:
        payload = report.to_dict()
        if data is not None:
            payload["data"] = data.to_dict()
        print(json.dumps(payload, indent=2, default=str))
    else:
        print(render.render_run_report(report, data))


def _cmd_keys(insp: Inspector, args) -> None:
    settings = insp.key_expectations(history=args.history)
    if args.json:
        # History rows are plain dicts; the current settings are KeySettings.
        print(json.dumps(settings, indent=2, default=str)) if args.history else _emit_json(settings)
        return
    if args.history:
        if not settings:
            print("(no schema key expectations ever set)")
            return
        rows = [
            [
                h["key"],
                h["sharing"] or "automatic",
                ", ".join(h["values"]) if h["values"] else "",
                h["declared_at"],
                h["source"],
            ]
            for h in settings
        ]
        print(render.format_table(["key", "sharing", "values", "declared", "source"], rows))
        return
    print(render.render_key_expectations(settings))


def _cmd_set_key(mut: Mutator, args) -> None:
    from scidb.provenance.expectation import PER_PARENT, SHARED, parse_values_text

    sharing = {"shared": SHARED, "per-parent": PER_PARENT, "auto": None}[args.sharing]
    values = None
    if args.values:
        try:
            values = parse_values_text(args.values)
        except ValueError as e:
            raise CLIError(str(e))
    result = mut.set_key_expectation(args.key, sharing, values)
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_mark(mut: Mutator, args) -> None:
    result = mut.mark_expectation(
        args.type, args.expected, args.reason, **_parse_kv(args.schema)
    )
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_unmark(mut: Mutator, args) -> None:
    result = mut.unmark_expectation(args.type, args.reason or "", **_parse_kv(args.schema))
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_marks(insp: Inspector, args) -> None:
    marks = insp.expectation_marks(args.type, history=args.history)
    if args.json:
        print(json.dumps(marks, indent=2, default=str)) if args.history else _emit_json(marks)
        return
    if args.history:
        if not marks:
            print("(no expectation marks ever written)")
            return
        keys = insp._db.dataset_schema_keys
        used = [k for k in keys if any(k in h["keys"] for h in marks)]
        rows = [
            [
                h["variable"],
                *[h["keys"].get(k, "*") for k in used],
                ("expected" if h["expected"] else "not expected") if h["active"] else "unmarked",
                h["reason"],
                h["changed_at"],
            ]
            for h in marks
        ]
        print(render.format_table(["variable", *used, "mark", "reason", "when"], rows))
        return
    print(render.render_expectation_marks(marks, insp._db.dataset_schema_keys))


def _cmd_step_status(insp: Inspector, args) -> None:
    """``scidb status FN``: the step verdict (scidb.provenance.status)."""
    if args.run:
        v = insp.run_verdict(args.run)
    else:
        v = insp.step_status(args.function, call_id=args.call_id)
    if getattr(args, "json", False):
        print(json.dumps(v.to_dict(location_limit=args.limit), indent=2, default=str))
        return
    print(f"{v.function_name}: {v.status_line()}")
    for r in v.reasons:
        where = "; ".join(
            ", ".join(f"{k}={val}" for k, val in loc.items()) for loc in r.locations[:3]
        )
        print(f"  {r.text()}" + (f"  e.g. {where}" if where else ""))
    for note in v.notes:
        print(f"  note: {note}")


def _cmd_inventory(insp: Inspector, args) -> None:
    from scidb.provenance.inventory import write_inventory_csv

    def _split(text):
        return None if text is None else [k.strip() for k in text.split(",") if k.strip()]

    inv = insp.inventory(_split(args.keys), _split(args.planning))
    missing_only = not args.all
    collapse = not args.expand
    if args.csv:
        n = write_inventory_csv(inv, args.csv, missing_only=missing_only, collapse=collapse)
        print(f"wrote {n} row(s) to {args.csv}", file=sys.stderr)
    if args.json:
        print(json.dumps(inv.to_dict(missing_only=missing_only, collapse=collapse), indent=2))
    else:
        print(render.render_inventory(inv, missing_only=missing_only, collapse=collapse))


def _cmd_exclude(mut: Mutator, args) -> None:
    result = mut.exclude_schema(
        args.reason, variable=getattr(args, "variable", None), **_parse_kv(args.schema)
    )
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_pin(mut: Mutator, args) -> None:
    selection = _parse_variant(args.variant)
    if not selection:
        raise CLIError("pin needs at least one --variant KEY=VALUE (a card's selection)")
    result = mut.pin_variant(args.name, selection, args.reason)
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_unpin(mut: Mutator, args) -> None:
    result = mut.release_pin(args.name, args.reason)
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_key_types(insp: Inspector, args) -> None:
    rows_in = insp.schema_key_types(history=args.history)
    if args.json:
        _emit_json(rows_in)
        return
    if args.history:
        if not rows_in:
            print("(no schema key types ever declared)")
            return
        rows = [
            [r["key"], r["key_type"] or "(cleared)", r["declared_at"], r["source"]]
            for r in rows_in
        ]
        print(render.format_table(["key", "type", "declared", "source"], rows))
        return
    rows = [
        [r["key"], r["key_type"] or "undeclared", r["loads_as"], str(r["n_values"])]
        for r in rows_in
    ]
    print(render.format_table(["key", "type", "loads as", "values"], rows))


_KEY_TYPE_CHOICES = {"numeric": "numeric", "string": "string", "none": None}


def _cmd_set_key_type(mut: Mutator, args) -> None:
    result = mut.set_schema_key_type(
        args.key, _KEY_TYPE_CHOICES[args.type], confirm_respelling=args.confirm
    )
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_pins(insp: Inspector, args) -> None:
    pins = insp.variant_pins(args.name, history=args.history)
    if args.json:
        _emit_json(pins)
        return
    if not pins:
        print("(no pins)" if args.history else "(no active pins)")
        return
    rows = [
        [
            p.variable,
            ", ".join(f"{k}={v}" for k, v in p.selection.items()),
            p.pinned_at,
            p.released_at or ("active" if p.active else ""),
            p.reason,
        ]
        for p in pins
    ]
    print(
        render.format_table(
            ["variable", "selection", "pinned", "released", "reason"], rows
        )
    )


def _delete_targets(args) -> list[dict]:
    """The ``delete-variant`` flags as ``variant_delete`` targets."""
    targets: list[dict] = []
    for card_id in args.card:
        targets.append({"variable": args.name, "card_id": card_id})
    selection = _parse_variant(args.variant)
    if selection:
        targets.append({"variable": args.name, "selection": selection})
    for pair in args.constant:
        key, eq, value = pair.partition("=")
        fn, _dot, param = key.rpartition(".")
        if not eq or not fn or not param:
            raise CLIError(f"--constant expects FN.PARAM=VALUE, got {pair!r}")
        targets.append({"function": fn, "param": param, "value": _literal(value)})
    for pair in args.parameter:
        name, sep, value = pair.partition("=")
        if not sep:
            raise CLIError(f"--parameter expects NAME=VALUE, got {pair!r}")
        targets.append({"parameter": name, "value": _literal(value)})
    if not targets:
        raise CLIError(
            "delete-variant needs --card, --variant, --constant or --parameter"
        )
    return targets


def _literal(text: str):
    try:
        return ast.literal_eval(text)
    except (ValueError, SyntaxError):
        return text


def _cmd_delete_variant(mut: Mutator, args) -> None:
    from scidb.store.variant_delete import delete_plan

    targets = _delete_targets(args)
    plan = delete_plan(mut._db, targets)
    if not args.yes:
        # A dry run is the default: the plan is printed and nothing is touched.
        if args.json:
            _emit_json(plan)
        else:
            print(render.render_delete_plan(plan))
            print("\nNothing was deleted. Re-run with --yes to delete exactly this.")
        return
    result = mut.delete_variant(
        targets, args.reason, expect_fingerprint=args.fingerprint or plan.fingerprint
    )
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_clear_data(mut: Mutator, args) -> None:
    from scidb.store.clear_data import ClearRefused, clear_plan

    plan = clear_plan(mut._db)
    if plan.has_canvas:
        raise CLIError(
            "this database has a GUI canvas, and part of it may still come only "
            "from the run history a clear deletes. Clear it from the GUI "
            "(SciStack: Clear All Data), which stores the canvas first. Nothing "
            "was deleted."
        )
    if not args.yes:
        # A dry run is the default: the plan is printed and nothing is touched.
        if args.json:
            _emit_json(plan)
        else:
            print(render.render_clear_plan(plan))
            print("\nNothing was deleted. Re-run with --yes to delete exactly this.")
        return
    try:
        result = mut.clear_data(
            args.reason,
            expect_fingerprint=args.fingerprint or plan.fingerprint,
            backup=args.backup,
        )
    except ClearRefused as exc:
        raise CLIError(str(exc)) from exc
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def seam_fallback_counts(log_paths, since: str = "") -> "list[dict]":
    """Group the ``[seam_fallback]`` lines of *log_paths* by ``(stage,
    exc_type)``, most frequent first: ``{stage, exc_type, count, fns,
    first, last, example}``. Lines older than *since* (a ``YYYY-MM-DD``
    or ``YYYY-MM-DD HH:MM:SS`` prefix) are skipped. The format is read by
    its writer's owner, ``scifor.failures.parse_seam_fallback``."""
    from scifor.failures import SEAM_FALLBACK_TAG, parse_seam_fallback

    groups: dict = {}
    for path in log_paths:
        try:
            handle = open(path, encoding="utf-8", errors="replace")
        except OSError:
            continue
        with handle:
            for line in handle:
                if SEAM_FALLBACK_TAG not in line:
                    continue
                rec = parse_seam_fallback(line)
                if rec is None or (since and rec["time"] and rec["time"] < since):
                    continue
                g = groups.setdefault(
                    (rec["stage"], rec["exc_type"]),
                    {"stage": rec["stage"], "exc_type": rec["exc_type"], "count": 0,
                     "fns": {}, "first": rec["time"], "last": rec["time"],
                     "example": rec["message"]},
                )
                g["count"] += 1
                g["fns"][rec["fn"]] = g["fns"].get(rec["fn"], 0) + 1
                g["last"] = rec["time"] or g["last"]
    out = sorted(groups.values(), key=lambda g: (-g["count"], g["stage"]))
    for g in out:
        g["fns"] = [fn for fn, _ in sorted(g["fns"].items(), key=lambda kv: -kv[1])]
    return out


def _seam_log_paths() -> "list[Path]":
    """The debug log beside the database (``[seam_fallback]`` is a WARN in
    it), plus rotated copies (``scistack-debug.log.1`` ...), oldest first."""
    current = Log.get_path()
    if not current:
        return []
    base = Path(current)
    rotated = sorted(
        base.parent.glob(base.name + ".*"),
        key=lambda p: -int(p.suffix[1:]) if p.suffix[1:].isdigit() else 0,
    )
    return [p for p in rotated if p.suffix[1:].isdigit()] + [base]


def _cmd_seams(insp: Inspector, args) -> None:
    paths = _seam_log_paths()
    groups = seam_fallback_counts(paths, since=args.since or "")
    Log.info(
        f"scidb seams: {sum(g['count'] for g in groups)} hedged failure(s) in "
        f"{len(groups)} group(s) from {[str(p) for p in paths]}"
    )
    if args.json:
        _emit_json(groups)
        return
    if not groups:
        print("(no [seam_fallback] lines: every failure named its cause)")
        return
    rows = [
        [g["count"], g["stage"], g["exc_type"], ", ".join(g["fns"][:3]),
         g["last"], (g["example"] or "")[:60]]
        for g in groups
    ]
    print(render.format_table(["count", "stage", "exception", "functions", "last", "example"], rows))
    print(
        "\nEach row is a step with no check for this cause: the GUI showed "
        "these as 'probable'. Add a diagnose= check (and a regression test) "
        "for the top rows."
    )


def _cmd_tombstones(insp: Inspector, args) -> None:
    stones = insp.tombstones(args.name)
    if args.json:
        _emit_json(stones)
        return
    if not stones:
        print("(no deletions)")
        return
    rows = [
        [
            t.tombstone_id,
            t.deleted_at,
            ", ".join(f"{k}={v}" for k, v in t.by_variable.items()),
            t.trash_state or "hard (not undoable)",
            t.reason,
        ]
        for t in stones
    ]
    print(render.format_table(["tombstone", "deleted", "records", "trash", "reason"], rows))


def _cmd_restore_deleted(mut: Mutator, args) -> None:
    from scidb.store.trash import TrashConflict

    try:
        result = mut.restore_deleted(args.tombstone_id)
    except TrashConflict as exc:
        raise CLIError(str(exc)) from exc
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_purge_trash(mut: Mutator, args) -> None:
    from scidb.store import trash

    days = args.older_than_days
    wanted = set(args.tombstone_ids) if args.tombstone_ids else None
    cutoff_note = f" older than {days} day(s)" if days is not None else ""
    from datetime import datetime, timedelta

    cutoff = datetime.now() - timedelta(days=days) if days is not None else None
    candidates = [
        e for e in trash.entries(mut._db, trash.STATE_TRASHED)
        if (wanted is None or e.tombstone_id in wanted)
        and (cutoff is None or datetime.fromisoformat(e.updated_at) <= cutoff)
    ]
    if not args.yes:
        for e in candidates:
            print(f"{e.tombstone_id}  {e.updated_at}  {e.bytes} bytes  {e.trash_dir}")
        print(
            f"\n{len(candidates)} trashed delete(s){cutoff_note} would be purged "
            "(no longer undoable). Nothing was purged. Re-run with --yes."
        )
        return
    result = mut.purge_trash(list(wanted) if wanted else None, older_than_days=days)
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_include(mut: Mutator, args) -> None:
    result = mut.include_schema(
        args.reason, variable=getattr(args, "variable", None), **_parse_kv(args.schema)
    )
    _emit_json(result) if args.json else print(render.render_mutation_result(result))


def _cmd_sql(insp: Inspector, args) -> None:
    result = insp.sql(args.query)
    if args.json:
        _emit_json(result)
    else:
        # Spell NULL out here rather than in format_table: elsewhere a None is
        # an absent field and blank reads better, but `sql` reports what the
        # database holds, where blank is ambiguous with an empty string and a
        # NULL is often the answer being looked for.
        rows = [["NULL" if v is None else v for v in row] for row in result.rows]
        print(render.format_table(result.columns, rows))
        print(f"({result.row_count} rows)")


def _parse_variant(pairs: list[str]) -> dict:
    """``--variant KEY=VALUE`` (repeatable) → a selection dict.

    Keys are the pin vocabulary ``load()`` honours, in either spelling:
    ``Code:grSides`` / ``__code__.grSides``, ``Run:loader`` /
    ``__run__.loadGaitRiteOneFile``, or a branch param (``bandpass.low_hz``).
    ``scidb.model.variant.normalize_selection`` canonicalizes them, so the display
    spelling a user reads off the Plot Studio picker can be pasted here.

    Repeating a key accumulates a list, which scidb already reads as
    membership — ``--variant Code:f=3f9c2ab --variant Code:f=a81d04e`` means "either".

    Values: code/run pins are strings by nature (``a81d04e``, ``distribute=true``,
    ``latest``) and stay verbatim; a branch-param value is literal-eval'd so
    ``low_hz=20`` matches the stored int, the same rule ``_coerce_non_schema``
    applies to a non-schema filter.
    """
    from scidb.model.variant import (
        CODE_COLUMN_PREFIX,
        CODE_PIN_PREFIX,
        LATEST_COLUMN_NAME,
        RUN_COLUMN_PREFIX,
        RUN_PIN_PREFIX,
    )

    literal_free = (
        CODE_COLUMN_PREFIX,
        RUN_COLUMN_PREFIX,
        CODE_PIN_PREFIX,
        RUN_PIN_PREFIX,
    )
    out: dict = {}
    for pair in pairs or []:
        if "=" not in pair:
            raise CLIError(
                f"Expected KEY=VALUE for --variant, got {pair!r} "
                f"(e.g. --variant Code:grSides=a81d04e)"
            )
        key, value = pair.split("=", 1)
        if key == LATEST_COLUMN_NAME:
            parsed: object = value.lower() not in ("false", "0", "no")
        elif key.startswith(literal_free):
            parsed = value
        else:
            try:
                parsed = ast.literal_eval(value)
            except (ValueError, SyntaxError):
                parsed = value
        if key in out:
            existing = out[key]
            out[key] = (
                [*existing, parsed] if isinstance(existing, list) else [existing, parsed]
            )
        else:
            out[key] = parsed
    return out


def _cmd_trace(insp: Inspector, args) -> None:
    if args.type is None and args.record_id is None:
        raise CLIError(
            "trace needs a variable type (plus key=val filters) or --record-id"
        )
    metadata = _coerce_non_schema(
        _parse_kv(args.metadata), insp._db.dataset_schema_keys
    )
    selection = _parse_variant(args.variant)
    try:
        tree = insp.provenance(
            args.type,
            selection=selection or None,
            record_id=args.record_id,
            include_runs=args.runs,
            include_audit=args.audit,
            **metadata,
        )
    except ValueError as exc:
        # `--record-id` together with `--variant` is a contradiction the API
        # refuses; surface it as a usage error rather than a traceback.
        raise CLIError(str(exc))
    if args.json:
        _emit_json(tree)
    else:
        print(
            render.render_trace(
                tree, style=_resolve_style(args), show_runs=args.runs
            )
        )
    if getattr(args, "intent", False):
        # Intent vs fact for every function in the traced chain, root first —
        # "the data does not reflect the canvas" is usually one hop away.
        seen: list[str] = []
        for n in tree.nodes:
            fn_name = getattr(n, "function_name", None)
            if fn_name and fn_name not in seen:
                seen.append(fn_name)
        reports = [insp.intent(fn_name) for fn_name in seen]
        if args.json:
            _emit_json(reports)
        else:
            for report in reports:
                print()
                print(render.render_intent(report))


def _cmd_report(insp: Inspector, args) -> None:
    if args.json:
        _emit_json(
            insp.report(fn=args.fn, variable=args.var, all_versions=args.all_versions)
        )
        return
    out_dir = args.output or (
        f"scidb-report-{Path(insp._db.dataset_db_path).stem}-{time.strftime('%Y%m%d')}"
    )
    index = insp.write_report(
        out_dir,
        fn=args.fn,
        variable=args.var,
        all_versions=args.all_versions,
        copy_artifacts=not args.no_copy,
        embed=args.embed,
    )
    print(f"Report written: {index}")


def _cmd_runs(insp: Inspector, args) -> None:
    runs = insp.runs(fn=args.fn, limit=args.limit)
    if args.json:
        _emit_json(runs)
    else:
        print(render.render_runs_table(runs))



def _cmd_intent(insp: Inspector, args) -> None:
    report = insp.intent(args.fn, origin=args.origin, scope=args.scope)
    if args.json:
        _emit_json(report)
    else:
        print(render.render_intent(report))

def _cmd_state(insp: Inspector, args) -> None:
    if args.pathinput:
        if not args.fn:
            raise CLIError("state --pathinput requires a function name")
        grid = _parse_kv_lists(args.metadata)
        states = insp.pathinput_state(args.fn, **grid)
    else:
        if args.metadata:
            raise CLIError("key=value grid args only apply with --pathinput")
        states = insp.node_state(args.fn)
    if args.json:
        _emit_json(states)
    else:
        print(
            render.render_node_states(
                states, show_missing=args.missing, style=_resolve_style(args)
            )
        )


def _cmd_locations(insp: Inspector, args) -> None:
    # Branch-param values are literal-eval'd (low_hz=20 must match the stored
    # int), and no key here is ever a schema key — a location filter is the
    # positional grid, a variant is `fn.param`.
    variant = _coerce_non_schema(_parse_kv(args.variant or []), [])
    grid = _parse_kv_lists(args.metadata)
    tree = insp.locations(
        args.type, variant=variant or None, problems_only=args.problems, **grid
    )
    if args.json:
        _emit_json(tree)
    else:
        print(
            render.render_location_tree(
                tree, style=_resolve_style(args), depth=args.depth
            )
        )


def _cmd_show(insp: Inspector, args) -> None:
    metadata = _coerce_non_schema(
        _parse_kv(args.metadata), insp._db.dataset_schema_keys
    )
    if args.types:
        preview = insp.preview(args.type, location=metadata, limit=args.rows)
        if args.json:
            _emit_json(preview)
        else:
            print(render.render_data_preview(preview))
        return
    records = insp.records(
        args.type,
        latest=not args.versions,
        include_excluded=args.include_excluded,
        include_values=args.values,
        **metadata,
    )
    if args.json:
        _emit_json(records)
    else:
        print(render.render_records(records, insp._db.dataset_schema_keys))


# ---------------------------------------------------------------------------
# Parser wiring
# ---------------------------------------------------------------------------


def _add_global_args(
    parser: argparse.ArgumentParser, suppress_defaults: bool = False
) -> None:
    """Add the global flags.

    ``suppress_defaults=True`` is for the copies attached to subcommand
    parsers: since Python 3.9 a subparser parses into a *fresh* namespace and
    copies every value back, so a subcommand-level default (db=None,
    json=False) would clobber a flag parsed before the subcommand. With
    default=SUPPRESS, a flag the user didn't pass after the subcommand never
    enters the sub-namespace and the root-parsed value survives.
    """
    d = {"default": argparse.SUPPRESS} if suppress_defaults else {}
    parser.add_argument(
        "--db", **d, help="Path to the .duckdb database (else discovered)."
    )
    parser.add_argument(
        "--json",
        action="store_true",
        **d,
        help="Emit machine-readable JSON instead of tables.",
    )
    parser.add_argument(
        "--no-color",
        action="store_true",
        **d,
        help="Disable colored output (Phase 1 output is uncolored).",
    )
    parser.add_argument(
        "--style",
        choices=["default", "ascii"],
        **d,
        help="Render style preset (or set SCIDB_STYLE). "
        "'ascii' avoids Unicode box-drawing characters.",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        **d,
        help="Verbose logging (facade call timing etc.).",
    )


def _global_parent() -> argparse.ArgumentParser:
    """Global flags as a parents=[] parser so they are accepted both before
    and after the subcommand (``scidb --json vars`` and ``scidb vars --json``)."""
    parent = argparse.ArgumentParser(add_help=False)
    _add_global_args(parent, suppress_defaults=True)
    return parent


def _add_commands(
    sub: argparse._SubParsersAction, parent: argparse.ArgumentParser
) -> None:
    p = sub.add_parser(
        "status",
        parents=[parent],
        help="Database overview: counts, size, last activity. With FN (or --run): "
        "did that step work? The verdict and its reasons.",
    )
    p.add_argument("function", nargs="?", default=None,
                   help="A function name: print its step verdict instead of the overview.")
    p.add_argument("--run", default=None, help="A stored run id instead (its verdict).")
    p.add_argument("--call-id", default=None, help="Restrict the verdict to one call site.")
    p.add_argument("--limit", type=int, default=200, help="Verdict locations per output in --json.")
    p.set_defaults(_handler=_cmd_status)

    from scidb.project.verify import DEFAULT_ATOL, DEFAULT_RTOL

    p = sub.add_parser(
        "verify",
        parents=[parent],
        help="Compare your re-run with the exporter's history (never runs code).",
    )
    p.add_argument("--against", default=None,
                   help="A run-history folder or a .sciproject bundle (default: the imported run "
                   "history in .scistack/imported/run-history/).")
    p.add_argument("--project", default=None, help="Project folder (default: the database's folder).")
    p.add_argument("--rtol", type=float, default=DEFAULT_RTOL,
                   help=f"Relative tolerance when the exporter's data is available (default {DEFAULT_RTOL:g}).")
    p.add_argument("--atol", type=float, default=DEFAULT_ATOL,
                   help=f"Absolute tolerance (default {DEFAULT_ATOL:g}).")
    p.set_defaults(_handler=_cmd_verify)

    p = sub.add_parser(
        "vars", parents=[parent], help="List variable types, or detail for one."
    )
    p.add_argument(
        "type", nargs="?", default=None, help="Variable type name for a detailed view."
    )
    p.set_defaults(_handler=_cmd_vars)

    p = sub.add_parser(
        "schema", parents=[parent], help="Schema keys and realized hierarchy."
    )
    p.add_argument(
        "--tree", action="store_true", help="Render the full hierarchy tree."
    )
    p.set_defaults(_handler=_cmd_schema)

    p = sub.add_parser(
        "pipeline",
        parents=[parent],
        help="The pipeline DAG: functions, variables, variants, state.",
    )
    p.add_argument(
        "--type",
        default=None,
        help="Restrict to this variable type and everything upstream.",
    )
    p.add_argument(
        "--variants",
        action="store_true",
        help="Expand each step into one line per constants variant.",
    )
    p.add_argument(
        "--values",
        action="store_true",
        help="Show input params and PathInput specs per step.",
    )
    p.add_argument(
        "--format",
        choices=["tree", "mermaid", "dot", "json"],
        default="tree",
        help="Output format (default: tree).",
    )
    p.add_argument(
        "-o", "--output", default=None, help="Write output to a file instead of stdout."
    )
    p.set_defaults(_handler=_cmd_pipeline)

    p = sub.add_parser(
        "variants",
        parents=[parent],
        help="Coexisting variants of a variable type or function, by topology.",
    )
    p.add_argument("name", help="Variable type or function name.")
    p.add_argument(
        "--flat",
        action="store_true",
        help="One row per variant instead of grouping by DAG topology.",
    )
    p.add_argument(
        "--locations",
        action="store_true",
        help="List every schema location rather than a sample.",
    )
    p.add_argument(
        "--history",
        action="store_true",
        help=(
            "Also list variants whose records were all deleted, cleared or "
            "superseded. Without it only the live database is shown."
        ),
    )
    p.add_argument(
        "--cards",
        action="store_true",
        help=(
            "One card per full-chain variant (upstream constants, code versions "
            "and run options included), with its selection, upstream steps, "
            "locations and runs."
        ),
    )
    p.set_defaults(_handler=_cmd_variants)

    p = sub.add_parser(
        "trace", parents=[parent], help="Full upstream provenance of one record."
    )
    p.add_argument(
        "type",
        nargs="?",
        default=None,
        help="Variable type name (omit when using --record-id).",
    )
    p.add_argument(
        "metadata",
        nargs="*",
        help="key=value filters. Schema-key values match verbatim; "
        "other values are parsed as Python literals "
        "(low_hz=20 matches the stored int 20).",
    )
    p.add_argument(
        "--record-id",
        default=None,
        help="Trace this exact record instead of resolving by metadata.",
    )
    p.add_argument(
        "--variant",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Pin a variant, repeatable. KEY is Code:<fn> / Run:<fn> / a "
        "branch param (bandpass.low_hz), or scidb's own __code__.<fn> / "
        "__run__.<fn>. Same selection load() honours, so this traces the "
        "records Variant(...) would load. Repeat a key for 'any of'.",
    )
    p.add_argument(
        "--runs",
        action="store_true",
        help="Take every node down to the runs that produced it (run id, "
        "when, who, where=, and the invocation/options each run used).",
    )
    p.add_argument(
        "--audit",
        action="store_true",
        help="Append the execution audit (who ran it, when, where=).",
    )
    p.add_argument(
        "--intent",
        action="store_true",
        help="Append intent vs fact for every function in the chain: what the "
        "canvas states, what provenance recorded, which wins (see `intent`).",
    )
    p.set_defaults(_handler=_cmd_trace)

    p = sub.add_parser(
        "report",
        parents=[parent],
        help="Collect endpoint (plot_/stat_) records "
        "into a self-contained HTML report folder "
        "(figures + per-test stats tables + provenance).",
    )
    p.add_argument(
        "--fn", default=None, help="Only this endpoint function (e.g. plot_gait)."
    )
    p.add_argument(
        "--var",
        default=None,
        help="Only this output variable type. NOTE: filters on the "
        "PRODUCING fn prefix, so only endpoint-produced "
        "records of the type appear.",
    )
    p.add_argument(
        "-o",
        "--output",
        default=None,
        help="Output directory (default: ./scidb-report-<dbname>-<date>).",
    )
    p.add_argument(
        "--all-versions",
        action="store_true",
        help="Include superseded record versions (default: latest per variant).",
    )
    p.add_argument(
        "--no-copy",
        action="store_true",
        help="Link original artifact paths instead of copying "
        "them into <outdir>/artifacts/ (report not portable).",
    )
    p.add_argument(
        "--no-embed",
        dest="embed",
        action="store_false",
        default=True,
        help="Never inline images into index.html (always link).",
    )
    p.set_defaults(_handler=_cmd_report)

    p = sub.add_parser(
        "runs", parents=[parent], help="Execution audit log (_run), newest first."
    )
    p.add_argument("--fn", default=None, help="Only runs of this function.")
    p.add_argument(
        "-n", "--limit", type=int, default=50, help="Maximum rows (default: 50)."
    )
    p.set_defaults(_handler=_cmd_runs)

    p = sub.add_parser(
        "intent",
        parents=[parent],
        help="Intent vs fact for one function: what the canvas states, what "
        "provenance recorded, and which wins under a given run origin.",
    )
    p.add_argument("fn", help="Function name.")
    p.add_argument(
        "--origin",
        default="gui",
        choices=["gui", "script", "replay"],
        help="Resolve as this kind of run would (default: gui). A script run "
        "reads source only, so GUI statements show as 'not read'.",
    )
    p.add_argument("--scope", default="global", help="Pipeline scope (default: global).")
    p.set_defaults(_handler=_cmd_intent)

    p = sub.add_parser(
        "state", parents=[parent], help="Green/red run state per pipeline function."
    )
    p.add_argument(
        "fn", nargs="?", default=None, help="Function name (omit for all functions)."
    )
    p.add_argument(
        "metadata",
        nargs="*",
        help="Iteration grid for --pathinput (repeat keys for "
        "lists: subject=S01 subject=S02).",
    )
    p.add_argument(
        "--missing",
        action="store_true",
        help="List the missing schema combos per red node.",
    )
    p.add_argument(
        "--pathinput",
        action="store_true",
        help="Discovery-based check for a PathInput loader: "
        "files on disk ∩ grid − exclusions vs realized.",
    )
    p.set_defaults(_handler=_cmd_state)

    p = sub.add_parser(
        "locations",
        parents=[parent],
        help="Per-location status for one variable: green/amber/red/grey.",
    )
    p.add_argument("type", help="Variable type name.")
    p.add_argument(
        "metadata",
        nargs="*",
        help="Iteration grid for PathInput discovery (repeat keys for lists: "
        "subject=S01 subject=S02). Only consulted for loader-produced variables.",
    )
    p.add_argument(
        "--variant",
        action="append",
        metavar="fn.param=value",
        help="Pin a branch param or code version (repeatable): "
        "bandpass.low_hz=20, __code__=latest.",
    )
    p.add_argument(
        "--problems",
        action="store_true",
        help="Only the branches holding an amber or red location "
        "(counts stay intact).",
    )
    p.add_argument(
        "--depth",
        type=int,
        default=0,
        metavar="N",
        help="Stop printing below depth N (0 = whole tree).",
    )
    p.set_defaults(_handler=_cmd_locations)

    p = sub.add_parser(
        "show", parents=[parent], help="Records at a location (latest per variant)."
    )
    p.add_argument("type", help="Variable type name.")
    p.add_argument(
        "metadata",
        nargs="*",
        help="key=value filters (schema keys and branch params; "
        "values are matched as strings).",
    )
    p.add_argument(
        "--versions",
        action="store_true",
        help="Show every saved version, not just the latest per variant.",
    )
    p.add_argument(
        "--include-excluded",
        action="store_true",
        help="Include records marked excluded.",
    )
    p.add_argument(
        "--values",
        action="store_true",
        help="Add a compact value preview per record (storage form).",
    )
    p.add_argument(
        "--types",
        action="store_true",
        help="Show each column's stored and loaded types, non-blank count and "
        "sample values, then the first rows, as a function receives them.",
    )
    p.add_argument(
        "--rows",
        type=int,
        default=20,
        help="With --types: how many rows to show (default 20).",
    )
    p.set_defaults(_handler=_cmd_show)

    p = sub.add_parser(
        "sql",
        parents=[parent],
        help="Read-only SQL escape hatch (rendered as a table).",
    )
    p.add_argument("query", help="The SELECT to run (writes fail: read-only).")
    p.set_defaults(_handler=_cmd_sql)

    p = sub.add_parser(
        "pick",
        parents=[parent],
        help="Resolve a variable output to its record_id "
        "(prints only the id — composable in $(…)).",
    )
    p.add_argument(
        "type",
        nargs="?",
        default=None,
        help="Variable type (omit with --interactive to choose one).",
    )
    p.add_argument(
        "metadata", nargs="*", help="key=value filters (same rules as show/trace)."
    )
    p.add_argument(
        "-i",
        "--interactive",
        action="store_true",
        help="Drill down via menus (variable → schema keys → "
        "variant); menus on stderr, record_id on stdout.",
    )
    p.add_argument(
        "--table",
        action="store_true",
        help="List all candidates as a table instead of selecting.",
    )
    p.set_defaults(_handler=_cmd_pick)

    p = sub.add_parser(
        "exclusions",
        parents=[parent],
        help="List currently-excluded schema combinations.",
    )
    p.add_argument(
        "--history",
        action="store_true",
        help="Every exclusion and re-inclusion ever written, oldest first.",
    )
    p.set_defaults(_handler=_cmd_exclusions)

    p = sub.add_parser(
        "expected",
        parents=[parent],
        help="Which locations a variable should have, and whether each matches: "
        "present / missing unexpectedly / unexpectedly present / missing as "
        "expected / excluded, each with why.",
    )
    p.add_argument("type", help="Variable type.")
    p.add_argument(
        "--problems", action="store_true",
        help="Only the rows that do not match the expectation.",
    )
    p.add_argument(
        "--status", default=None,
        help="Comma-separated statuses to show (present, missing_unexpected, "
        "present_unexpected, missing_expected, excluded).",
    )
    p.add_argument(
        "--by", default=None, metavar="KEY",
        help="Counts per value of this schema key instead of one row per location.",
    )
    p.add_argument(
        "--csv", default=None, metavar="PATH",
        help="Also write the table (follows --problems and --status) as CSV.",
    )
    p.set_defaults(_handler=_cmd_expected)

    p = sub.add_parser(
        "coverage",
        parents=[parent],
        help="Which variables have which values of a schema key, in pipeline "
        "order, with the drop-out funnel (each cell summarises `expected`).",
    )
    p.add_argument(
        "--by", required=True, help="Comma-separated schema key(s), e.g. subject."
    )
    p.add_argument("--vars", default=None, help="Comma-separated variables (default: all).")
    p.add_argument(
        "--funnel", action="store_true",
        help="Only the funnel: how many values each variable has data for.",
    )
    p.set_defaults(_handler=_cmd_coverage)

    p = sub.add_parser(
        "run-report",
        parents=[parent],
        help="Everything about one run of a function, for verifying it: counts, "
        "settings, exclusions in force, each input and output with shapes, "
        "sizes and NaN / blank / constant cells, per combination.",
    )
    p.add_argument("function", help="Function name.")
    p.add_argument("--run", default=None, metavar="ID", help="A run id (default: the newest).")
    p.add_argument("--list", action="store_true", help="List the function's recorded runs.")
    p.add_argument(
        "--locations", action="store_true",
        help="Read the run's records: shapes, sizes and suspect cells per "
        "variable and per combination (loads data).",
    )
    p.add_argument(
        "--status", default=None,
        help="With --locations / --csv: only these combinations (computed, failed, no_data).",
    )
    p.add_argument("--limit", type=int, default=2000, help="Rows (or, with --list, runs) to return.")
    p.add_argument(
        "--csv", default=None, metavar="PATH",
        help="Write the per-combination table as CSV (implies reading the records).",
    )
    p.set_defaults(_handler=_cmd_run_report)

    p = sub.add_parser(
        "nans",
        parents=[parent],
        help="What is inside a variable's cells: NaN values in arrays, all-NaN, "
        "blank, empty and constant cells, per column and location.",
    )
    p.add_argument("type", help="Variable type.")
    p.add_argument("schema", nargs="*", help="key=value: only this location.")
    p.add_argument("--columns", default=None, help="Comma-separated data columns.")
    p.add_argument(
        "--kind", default=None,
        help="Comma-separated problem kinds to list (all_nan, partial_nan, "
        "blank, empty, constant).",
    )
    p.add_argument(
        "--by", default=None, metavar="KEY",
        help="Counts per value of this schema key instead of one row per cell.",
    )
    p.set_defaults(_handler=_cmd_nans)

    p = sub.add_parser(
        "follow",
        parents=[parent],
        help="One location through every variable in pipeline order: its "
        "status and why at each, and where it is first missing.",
    )
    p.add_argument("schema", nargs="+", help="key=value schema keys, e.g. subject=S07 trial=2.")
    p.add_argument("--vars", default=None, help="Comma-separated variables (default: all).")
    p.set_defaults(_handler=_cmd_follow)

    p = sub.add_parser(
        "keys",
        parents=[parent],
        help="How each schema key's values are expected (shared or per parent, "
        "declared values), automatic rules applied.",
    )
    p.add_argument("--history", action="store_true", help="Every setting ever written.")
    p.set_defaults(_handler=_cmd_keys)

    p = sub.add_parser(
        "set-key",
        parents=[parent],
        help="State how a schema key's values are expected (write).",
    )
    p.add_argument("key", help="Schema key, e.g. trial.")
    p.add_argument(
        "sharing", choices=["shared", "per-parent", "auto"],
        help="shared: every parent has the same values; per-parent: only the "
        "values found under each parent; auto: the automatic rule.",
    )
    p.add_argument(
        "--values", default=None,
        help="Declared values of a shared key: comma-separated, with ranges "
        "like 1..5 or 01..12 (a leading zero keeps the width).",
    )
    p.set_defaults(_write_handler=_cmd_set_key)

    p = sub.add_parser(
        "mark",
        parents=[parent],
        help="Mark a variable Expected or Not expected at a combination "
        "(write; omitted keys are wildcards; changes no run).",
    )
    p.add_argument("type", help="Variable type.")
    p.add_argument("schema", nargs="+", help="key=value schema keys (values verbatim).")
    which = p.add_mutually_exclusive_group(required=True)
    which.add_argument("--expected", dest="expected", action="store_true")
    which.add_argument("--not-expected", dest="expected", action="store_false")
    p.add_argument("--reason", required=True, help="Why (stored with the mark).")
    p.set_defaults(_write_handler=_cmd_mark)

    p = sub.add_parser(
        "unmark",
        parents=[parent],
        help="Take back the mark on exactly this combination (write; history kept).",
    )
    p.add_argument("type", help="Variable type.")
    p.add_argument("schema", nargs="+", help="key=value schema keys of the exact mark.")
    p.add_argument("--reason", default="", help="Why (optional).")
    p.set_defaults(_write_handler=_cmd_unmark)

    p = sub.add_parser(
        "marks",
        parents=[parent],
        help="Current Expected / Not expected marks.",
    )
    p.add_argument("type", nargs="?", default=None, help="Only this variable's own marks.")
    p.add_argument("--history", action="store_true", help="Every mark and unmark ever written.")
    p.set_defaults(_handler=_cmd_marks)

    p = sub.add_parser(
        "inventory",
        parents=[parent],
        help="Schema-key combinations with no data (the product of each "
        "key's values minus what _schema holds).",
    )
    p.add_argument(
        "--keys",
        default=None,
        help="Comma-separated schema keys to cross (default: every schema key "
        "not in --planning).",
    )
    p.add_argument(
        "--planning",
        default=None,
        help="Comma-separated planning keys: the inventory runs separately for "
        "each existing combination of their values (e.g. a study arm), never "
        "crossed. Each group crosses only the values found in it. Default: "
        "the declared planning keys (Schema Keys dialog).",
    )
    p.add_argument(
        "--all",
        action="store_true",
        help="Every combination with a status column (present/missing/excluded), "
        "not only the missing ones.",
    )
    p.add_argument(
        "--expand",
        action="store_true",
        help="One row per combination. By default a block whose combinations "
        "all have one status (e.g. every minute of a missing session) is one "
        "row with '(all)' in the deeper key columns.",
    )
    p.add_argument(
        "--csv",
        default=None,
        metavar="PATH",
        help="Also write the table as CSV (follows --all and --expand).",
    )
    p.set_defaults(_handler=_cmd_inventory)

    p = sub.add_parser(
        "exclude",
        parents=[parent],
        help="Exclude a schema combination from every analysis "
        "(write; omitted keys are wildcards).",
    )
    p.add_argument(
        "schema", nargs="+", help="key=value schema keys (values verbatim strings)."
    )
    p.add_argument(
        "--reason",
        required=True,
        help="Why this data is excluded (stored in the audit trail).",
    )
    p.add_argument(
        "--variable",
        default=None,
        help="Scope the exclusion to one variable (only it is bad or absent here; "
        "every step reading it skips the location).",
    )
    p.set_defaults(_write_handler=_cmd_exclude)

    p = sub.add_parser(
        "include",
        parents=[parent],
        help="Re-include a previously excluded combination (write; history preserved).",
    )
    p.add_argument(
        "schema", nargs="+", help="key=value schema keys of the exact excluded keyset."
    )
    p.add_argument(
        "--reason",
        required=True,
        help="Why this data is re-included (stored in the audit trail).",
    )
    p.add_argument(
        "--variable",
        default=None,
        help="Re-include for one variable only (a scoped include).",
    )
    p.set_defaults(_write_handler=_cmd_include)

    p = sub.add_parser(
        "pin",
        parents=[parent],
        help="Make one variant the DEFAULT of a variable (write; hides nothing).",
    )
    p.add_argument("name", help="Variable type.")
    p.add_argument(
        "--variant",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="The variant's selection, e.g. from `scidb variants X --cards` "
        "(repeatable).",
    )
    p.add_argument(
        "--reason", required=True, help="Why this is the default (audit trail)."
    )
    p.set_defaults(_write_handler=_cmd_pin)

    p = sub.add_parser(
        "unpin",
        parents=[parent],
        help="Release a variable's pinned default (write; the pin row is kept).",
    )
    p.add_argument("name", help="Variable type.")
    p.add_argument("--reason", required=True, help="Why (audit trail).")
    p.set_defaults(_write_handler=_cmd_unpin)

    p = sub.add_parser(
        "delete-variant",
        parents=[parent],
        help="REALLY delete variant(s) and everything computed from them "
        "(write; prints the plan and stops unless --yes; leaves a tombstone).",
    )
    p.add_argument("name", nargs="?", default=None, help="Variable type (for --card/--variant).")
    p.add_argument("--card", action="append", default=[], help="A card id from `variants X --cards`.")
    p.add_argument(
        "--variant", action="append", default=[], metavar="KEY=VALUE",
        help="Delete every card whose selection matches (repeatable).",
    )
    p.add_argument(
        "--constant", action="append", default=[], metavar="FN.PARAM=VALUE",
        help="Delete everything built with this constant value (every variable).",
    )
    p.add_argument(
        "--parameter", action="append", default=[], metavar="NAME=VALUE",
        help="Delete everything built from this Parameter value (every variable).",
    )
    p.add_argument("--reason", required=True, help="Why (stored on the tombstone).")
    p.add_argument("--yes", action="store_true", help="Delete, rather than only plan.")
    p.add_argument(
        "--fingerprint", default=None,
        help="Refuse unless the plan still has this fingerprint (from a dry run).",
    )
    p.set_defaults(_write_handler=_cmd_delete_variant)

    p = sub.add_parser(
        "clear-data",
        parents=[parent],
        help="REALLY delete every record and its run history, keeping the "
        "pipeline and the run log (write; prints the plan and stops unless "
        "--yes; leaves a tombstone). Refused for a GUI project for now.",
    )
    p.add_argument("--reason", required=True, help="Why (stored on the tombstone).")
    p.add_argument("--yes", action="store_true", help="Delete, rather than only plan.")
    p.add_argument(
        "--fingerprint", default=None,
        help="Refuse unless the plan still has this fingerprint (from a dry run).",
    )
    p.add_argument(
        "--backup", action="store_true",
        help="Copy the database to <name>.duckdb.bak-<timestamp> first.",
    )
    p.set_defaults(_write_handler=_cmd_clear_data)

    p = sub.add_parser(
        "seams",
        parents=[parent],
        help="Count the hedged ('probable') failures in the log, by step and exception.",
    )
    p.add_argument(
        "--since", default="", help="Only lines at or after this time (YYYY-MM-DD[ HH:MM:SS])."
    )
    p.set_defaults(_handler=_cmd_seams)

    p = sub.add_parser(
        "tombstones", parents=[parent], help="Every variant deletion ever made."
    )
    p.add_argument("name", nargs="?", default=None, help="Only those touching this variable.")
    p.set_defaults(_handler=_cmd_tombstones)

    p = sub.add_parser(
        "restore-deleted",
        parents=[parent],
        help="Undo a delete-variant from its trash (write; all or nothing).",
    )
    p.add_argument("tombstone_id", help="From `scidb tombstones`.")
    p.set_defaults(_write_handler=_cmd_restore_deleted)

    p = sub.add_parser(
        "purge-trash",
        parents=[parent],
        help="Delete trashed rows for good, so those deletes can no longer be "
        "undone (write; lists and stops unless --yes).",
    )
    p.add_argument("tombstone_ids", nargs="*", help="Only these (default: every trashed delete).")
    p.add_argument("--older-than-days", type=float, default=None)
    p.add_argument("--yes", action="store_true", help="Purge, rather than only list.")
    p.set_defaults(_write_handler=_cmd_purge_trash)

    p = sub.add_parser(
        "pins", parents=[parent], help="Active variant pins (the defaults)."
    )
    p.add_argument("name", nargs="?", default=None, help="Only this variable.")
    p.add_argument(
        "--history", action="store_true", help="Every pin ever made, released too."
    )
    p.set_defaults(_handler=_cmd_pins)

    p = sub.add_parser(
        "key-types",
        parents=[parent],
        help="Declared schema-key types (numeric/string), stored in the database.",
    )
    p.add_argument(
        "--history", action="store_true", help="Every declaration ever written."
    )
    p.set_defaults(_handler=_cmd_key_types)

    p = sub.add_parser(
        "set-key-type",
        parents=[parent],
        help="Declare a schema key numeric or string, or clear it (write).",
    )
    p.add_argument("key", help="Schema key, e.g. trial.")
    p.add_argument("type", choices=sorted(_KEY_TYPE_CHOICES), help="'none' clears it.")
    p.add_argument(
        "--confirm",
        action="store_true",
        help="Accept a change that re-spells stored values ('001' -> 1); rows "
        "already saved keep their spelling, so re-run the loaders after.",
    )
    p.set_defaults(_write_handler=_cmd_set_key_type)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scidb",
        description="Inspect a scidb database (read-only).",
    )
    _add_global_args(parser)
    _add_commands(parser.add_subparsers(dest="command"), _global_parent())
    return parser


def add_db_subparser(sub: argparse._SubParsersAction) -> None:
    """Mount these commands as the ``scistack db`` alias (owning-layer rule:
    scistack/__main__.py calls this; all logic stays in scidb)."""
    db_parser = sub.add_parser("db", help="Inspect a scidb database (read-only).")
    _add_global_args(db_parser)
    _add_commands(db_parser.add_subparsers(dest="db_command"), _global_parent())
    db_parser.set_defaults(_dispatch=dispatch)


def dispatch(args: argparse.Namespace) -> int:
    """Run a parsed inspect command. Shared by ``scidb`` and ``scistack db``.

    Read commands (``_handler``) get a read-only Inspector; write commands
    (``_write_handler``) get a per-invocation read-write Mutator — the seam
    every future write capability plugs into.
    """
    handler = getattr(args, "_handler", None)
    write_handler = getattr(args, "_write_handler", None)
    if handler is None and write_handler is None:
        build_parser().print_help()
        return 1
    if args.verbose:
        Log.set_level("DEBUG")
    else:
        # stdout carries the command's results; keep stderr quiet unless
        # something is actually wrong. The file sink keeps the INFO narrative.
        Log.set_level("WARN", sink="console")
    try:
        db_path, source = resolve_db_path(args.db)
        if not Path(db_path).is_file():
            raise CLIError(f"Database not found: {db_path} (from {source})")
        # Same convention as configure_database: scistack.log next to the db file.
        if Log.get_path() is None:
            from scidb.model.log import attach_log_file

            attach_log_file(db_path)
        mode = "write" if write_handler else "read-only"
        Log.info(f"scidb cli: db={db_path} (resolved via {source}, {mode})")
        if args.verbose:
            print(f"database: {db_path} (via {source}, {mode})", file=sys.stderr)
        if write_handler is not None:
            with Mutator.open(db_path) as mut, lock_errors_mapped(db_path):
                write_handler(mut, args)
        else:
            with Inspector.open(db_path) as insp:
                handler(insp, args)
        # A handler may choose the exit code (verify: 2 = differences found).
        return getattr(args, "_exit_code", 0)
    except (CLIError, DatabaseLockedError) as e:
        print(f"Error: {e}", file=sys.stderr)
        Log.error(f"scidb cli failed: {type(e).__name__}: {e}")
        return 1
    except ValueError as e:
        # Primitive-level validation (unknown key, already excluded, …).
        print(f"Error: {e}", file=sys.stderr)
        Log.error(f"scidb cli failed: {type(e).__name__}: {e}")
        return 1
    except Exception as e:
        # DuckDB lock contention, malformed db, unknown variable, bad filters…
        print(f"Error: {e}", file=sys.stderr)
        Log.error(f"scidb cli failed: {type(e).__name__}: {e}")
        return 1


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return dispatch(args)


if __name__ == "__main__":
    sys.exit(main())
