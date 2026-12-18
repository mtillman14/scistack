"""Pure renderers: Inspector dataclasses → terminal text.

No database access here — every function takes facade result objects and
returns a string. This keeps renderers unit-testable against hand-built
fixtures (golden-file friendly) and lets the CLI/GUI share the facade.

**Render style seam:** every presentation constant (tree glyphs, state-tag
wording, count formats, diagram colors) lives in `RenderStyle`; renderers
must not hardcode presentation literals. Tuning the output = editing
`DEFAULT_STYLE` (or passing another instance) — renderer logic and its
callers never change. Phase 3+ renderers must consume the same RenderStyle,
adding fields for any new presentation need.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace

from scidb.inspect.api import (
    DbOverview,
    ExclusionRecord,
    IntentReport,
    NodeStateSummary,
    PickCandidate,
    ProvenanceTree,
    RecordSummary,
    RunRecord,
    SchemaNode,
    SchemaTree,
    VariableDetail,
    VariableSummary,
    location_sample,
    variant_verdict,
)
from scidb.inspect.graph import FunctionNode, PipelineGraph, VariantSummary, parse_path_input
from scidb.inspect.mutate import MutationResult


@dataclass
class RenderStyle:
    """All presentation constants for the text/diagram renderers.

    Field defaults ARE the product's look — change them here (or pass a
    custom instance / preset) to retune every renderer at once.
    """

    # -- tree glyphs --------------------------------------------------------
    var_bullet: str = "● "  # top-level (root/isolated) variable
    branch_mid: str = "├─ "  # function under a variable, not last
    branch_last: str = "└─ "
    cont_mid: str = "│  "  # continuation prefixes under the above
    cont_last: str = "   "
    out_branch_mid: str = "├─▶ "  # output variable under a function
    out_branch_last: str = "└─▶ "
    out_cont_mid: str = "│   "
    out_cont_last: str = "    "
    back_ref_suffix: str = "  (↑ shown above)"  # repeated variable node
    back_ref_fn_fmt: str = "{name} (↑ shown above)"  # repeated function node
    input_marker: str = "◀"  # "param ◀ Type" lines (--values)
    variant_bullet: str = "· "  # per-variant lines (--variants)

    # -- suffix / label formats --------------------------------------------
    records_suffix_fmt: str = "    {n} records"  # pipeline tree nodes
    node_records_suffix_fmt: str = "  {n} records"  # schema tree nodes
    variants_suffix_fmt: str = "  {n} variants"
    variant_records_suffix_fmt: str = "   {n} records"  # --variants lines
    constants_set_fmt: str = "{k} = {{{vals}}}"  # low_hz = {20, 30}
    constants_single_fmt: str = "{k} = {v}"
    no_constants_label: str = "(no constants)"

    # -- state-tag wording ---------------------------------------------------
    tag_fmt: str = "[{tag}]"
    tag_unknown: str = "[state unknown]"
    stored_hash_note: str = ", last-run recipe"  # basis caveat on the tag
    missing_note_fmt: str = " — {missing}/{total} combos missing"

    # -- trace / state (Phase 3) ---------------------------------------------
    record_id_fmt: str = "record {rid}"
    id_abbrev_len: int = 8
    id_ellipsis: str = "…"
    label_sep: str = "    "  # between segments of a record/fn line
    saved_fmt: str = "saved {ts}"
    fn_hash_fmt: str = "fn_hash {h}"
    run_note_fmt: str = "(run {n}×, last {ts})"
    raw_tag: str = "  (raw save)"
    # -- down to the run (`trace --runs`) ------------------------------------
    code_version_fmt: str = "code {v}"
    call_id_fmt: str = "call {cid}"
    invocation_fmt: str = "invocation {inv}"
    run_options_fmt: str = "run options: {opts}"
    run_line_fmt: str = "run {rid}  {ts}"
    run_where_fmt: str = "  where {where}"
    run_variant_fmt: str = "  [{variant}]"  # per-run inv/hash when they differ
    reproduced_note_fmt: str = "  ({n} producing invocations)"
    no_runs_label: str = "(no tracked run)"
    const_join: str = "  "  # between k=v pairs on a constants line
    missing_line_fmt: str = "    missing  {combo}"
    missing_more_fmt: str = "    … +{n} more"
    missing_display_cap: int = 25

    # -- schema locations (the location picker's CLI half) -------------------
    # One mark per state. Amber and grey have no equivalent anywhere else in
    # this file because node state is binary; a location is not.
    loc_mark_green: str = "●"
    loc_mark_amber: str = "◐"
    loc_mark_red: str = "○"
    loc_mark_grey: str = "·"
    loc_counts_fmt: str = "  {green}/{total}"
    loc_version_fmt: str = "  [{version}]"
    loc_excluded_label: str = "  (not counted)"  # excluded, or marked Not expected
    loc_header_fmt: str = "{variable}: {green}/{total} locations green"
    loc_variant_fmt: str = "  variant: {variant}"
    loc_basis_fmt: str = "  denominator: {basis}"
    loc_depth_more_fmt: str = "{prefix}… +{n} deeper"

    # -- expected locations (`scidb expected`) --------------------------------
    # One mark per status, so the two reds and the two greens differ without
    # colour (D8). Status words come from scidb.provenance.expectation.
    exp_mark_present: str = "●"
    exp_mark_missing_expected: str = "◌"
    exp_mark_missing_unexpected: str = "✕"
    exp_mark_present_unexpected: str = "▲"
    exp_mark_excluded: str = "·"
    exp_row_limit: int = 200

    # -- terminal colors (empty = no color; see with_ansi_colors) -----------
    color_green: str = ""
    color_amber: str = ""
    color_red: str = ""
    color_unknown: str = ""
    color_reset: str = ""

    # -- diagram colors ------------------------------------------------------
    mermaid_green: str = "fill:#c9f2cf,stroke:#2e7d32"
    mermaid_red: str = "fill:#f8cdc9,stroke:#c62828"
    mermaid_unknown: str = "fill:#e8e8e8,stroke:#757575,stroke-dasharray: 4 3"
    dot_green: str = "#2e7d32"
    dot_red: str = "#c62828"
    dot_unknown: str = "#757575"


DEFAULT_STYLE = RenderStyle()

# Preset for terminals without Unicode box-drawing support; also the proof
# that the style seam works (test-covered).
ASCII_STYLE = RenderStyle(
    var_bullet="* ",
    branch_mid="+- ",
    branch_last="`- ",
    cont_mid="|  ",
    cont_last="   ",
    out_branch_mid="+-> ",
    out_branch_last="`-> ",
    out_cont_mid="|   ",
    out_cont_last="    ",
    back_ref_suffix="  (^ shown above)",
    back_ref_fn_fmt="{name} (^ shown above)",
    input_marker="<-",
    variant_bullet="- ",
    missing_note_fmt=" - {missing}/{total} combos missing",
    id_ellipsis="...",
    run_note_fmt="(run {n}x, last {ts})",
    missing_more_fmt="    ... +{n} more",
    loc_mark_green="+",
    loc_mark_amber="~",
    loc_mark_red="-",
    loc_mark_grey=".",
    exp_mark_present="+",
    exp_mark_missing_expected="o",
    exp_mark_missing_unexpected="x",
    exp_mark_present_unexpected="!",
    exp_mark_excluded=".",
    loc_depth_more_fmt="{prefix}... +{n} deeper",
)


def with_ansi_colors(style: RenderStyle) -> RenderStyle:
    """A copy of ``style`` with ANSI state colors enabled (TTY output)."""
    return replace(
        style,
        color_green="\x1b[32m",
        color_amber="\x1b[33m",
        color_red="\x1b[31m",
        color_unknown="\x1b[90m",
        color_reset="\x1b[0m",
    )


def format_table(headers: list[str], rows: list[list]) -> str:
    """Plain ASCII table. None renders as empty; everything else via str()."""
    cells = [[("" if v is None else str(v)) for v in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in cells:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    lines = [
        "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers)).rstrip(),
        "  ".join("-" * w for w in widths),
    ]
    for row in cells:
        lines.append("  ".join(c.ljust(widths[i]) for i, c in enumerate(row)).rstrip())
    return "\n".join(lines)


def _human_size(n_bytes: int) -> str:
    size = float(n_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024


def render_overview(o: DbOverview) -> str:
    lines = [
        f"database          {o.db_path}  ({_human_size(o.db_size_bytes)})",
        f"schema keys       {', '.join(o.schema_keys)}",
        f"schema locations  {o.n_schema_locations}",
        f"variables         {o.n_variables}",
        # Live first; everything ever recorded beside it (live-vs-history.md).
        f"records           {o.n_current_records} current, {o.n_records} recorded"
        + (f"  ({o.n_excluded_records} excluded)" if o.n_excluded_records else ""),
        f"invocations       {o.n_invocations} recorded",
        f"runs              {o.n_runs} recorded",
        f"last save         {o.last_save or '-'}",
        f"last run          {o.last_run or '-'}",
    ]
    return "\n".join(lines)


def render_variables(variables: list[VariableSummary]) -> str:
    if not variables:
        return "(no variables registered)"
    return format_table(
        ["variable", "keys", "records", "variants", "last saved", "dtype"],
        [
            [
                v.name,
                v.schema_level,
                v.record_count
                if not v.excluded_count
                else f"{v.record_count} (+{v.excluded_count} excl)",
                v.variant_count,
                v.last_saved,
                (v.dtype or "")[:40],
            ]
            for v in variables
        ],
    )


def render_variable_detail(v: VariableDetail) -> str:
    lines = [
        f"variable       {v.name}",
        f"keys           {v.schema_level or '-'}",
        f"dtype          {v.dtype or '-'}",
        f"description    {v.description or '-'}",
        f"records        {v.record_count}"
        + (f"  ({v.excluded_count} excluded)" if v.excluded_count else ""),
        f"variants       {v.variant_count}",
        f"last saved     {v.last_saved or '-'}",
        f"data columns   {', '.join(v.data_columns) or '-'}",
    ]
    if v.producers:
        produced = ", ".join(v.producers) + ("  (also saved directly)" if v.saved_directly else "")
    else:
        produced = "saved directly" if v.saved_directly else "-"
    lines += [
        f"produced by    {produced}",
        f"used by        {', '.join(v.consumers) or '-'}",
        f"fed by         {', '.join(v.fed_by) or '-'}",
        f"feeds          {', '.join(v.feeds) or '-'}",
    ]
    if v.records_by_level:
        lines.append("records by schema level:")
        for level, n in sorted(v.records_by_level.items()):
            lines.append(f"  {level:<12} {n}")
    return "\n".join(lines)


def render_schema_summary(tree: SchemaTree) -> str:
    """Per-level rollup: how many realized locations and records at each level."""
    locations: dict[str, int] = {}
    records: dict[str, int] = {}

    def walk(node: SchemaNode):
        if node.schema_id is not None and node.schema_level is not None:
            locations[node.schema_level] = locations.get(node.schema_level, 0) + 1
            records[node.schema_level] = (
                records.get(node.schema_level, 0) + node.record_count
            )
        for c in node.children:
            walk(c)

    for root in tree.roots:
        walk(root)

    lines = [f"schema keys: {', '.join(tree.schema_keys)}"]
    if locations:
        # Report in hierarchy order (levels are schema key names).
        ordered = [k for k in tree.schema_keys if k in locations]
        ordered += [k for k in locations if k not in tree.schema_keys]
        lines.append(
            format_table(
                ["level", "locations", "records"],
                [[lvl, locations[lvl], records[lvl]] for lvl in ordered],
            )
        )
    else:
        lines.append("(no schema locations realized yet)")
    return "\n".join(lines)


def render_schema_tree(tree: SchemaTree, style: RenderStyle | None = None) -> str:
    s = style or DEFAULT_STYLE
    lines = [f"schema keys: {', '.join(tree.schema_keys)}"]

    def walk(node: SchemaNode, prefix: str, is_last: bool):
        branch = s.branch_last if is_last else s.branch_mid
        count = (
            s.node_records_suffix_fmt.format(n=node.record_count)
            if node.record_count
            else ""
        )
        lines.append(f"{prefix}{branch}{node.key}={node.value}{count}")
        child_prefix = prefix + (s.cont_last if is_last else s.cont_mid)
        for i, c in enumerate(node.children):
            walk(c, child_prefix, i == len(node.children) - 1)

    if not tree.roots:
        lines.append("(no schema locations realized yet)")
    for i, root in enumerate(tree.roots):
        walk(root, "", i == len(tree.roots) - 1)
    return "\n".join(lines)


def _loc_mark(state: str, s: RenderStyle) -> str:
    """The coloured dot for one location state."""
    mark = {
        "green": s.loc_mark_green,
        "amber": s.loc_mark_amber,
        "red": s.loc_mark_red,
        "grey": s.loc_mark_grey,
    }.get(state, s.loc_mark_grey)
    color = {
        "green": s.color_green,
        "amber": s.color_amber,
        "red": s.color_red,
        "grey": s.color_unknown,
    }.get(state, s.color_unknown)
    return f"{color}{mark}{s.color_reset}" if color else mark


def render_location_tree(tree, style: RenderStyle | None = None, depth: int = 0) -> str:
    """The ``scidb locations`` view: a status dot and roll-up per node.

    Counts are shown on interior nodes only. At a leaf they would always read
    ``1/1`` or ``0/1``, which is what the dot already says — the same reason the
    GUI pane omits them at the deepest level.

    ``depth`` caps how far down the tree prints (0 = no cap). A trial-level
    study is thousands of lines otherwise, and the interesting number is almost
    always the roll-up at the level above.
    """
    s = style or DEFAULT_STYLE
    lines = [
        _loc_mark(tree.verdict, s)
        + " "
        + s.loc_header_fmt.format(
            variable=tree.variable, green=tree.green, total=tree.total
        )
    ]
    if tree.counts.get("amber") or tree.counts.get("red") or tree.counts.get("grey"):
        parts = [
            f"{n} {name}"
            for name, n in (
                ("amber", tree.counts.get("amber", 0)),
                ("red", tree.counts.get("red", 0)),
                ("excluded", tree.counts.get("grey", 0)),
            )
            if n
        ]
        lines.append("  " + ", ".join(parts))
    if tree.variant:
        lines.append(
            s.loc_variant_fmt.format(
                variant=", ".join(f"{k}={v}" for k, v in sorted(tree.variant.items()))
            )
        )
    lines.append(s.loc_basis_fmt.format(basis=tree.basis))
    # Notes are caveats about what the count is worth, so they belong beside it
    # rather than at the bottom where a long tree would bury them.
    lines.extend(f"  ! {note}" for note in tree.notes)
    lines.append("")

    def walk(node, prefix: str, is_last: bool, level: int):
        branch = s.branch_last if is_last else s.branch_mid
        label = f"{prefix}{branch}{_loc_mark(node.state, s)} {node.key}={node.value}"
        if node.children:
            label += s.loc_counts_fmt.format(
                green=node.counts.get("green", 0),
                total=sum(node.counts.get(k, 0) for k in ("green", "amber", "red")),
            )
        if node.state == "grey" and not node.children:
            label += s.loc_excluded_label
        if node.code_version:
            label += s.loc_version_fmt.format(version=node.code_version)
        lines.append(label)

        child_prefix = prefix + (s.cont_last if is_last else s.cont_mid)
        if depth and level >= depth:
            if node.children:
                lines.append(
                    s.loc_depth_more_fmt.format(
                        prefix=child_prefix, n=_descendants(node)
                    )
                )
            return
        for i, child in enumerate(node.children):
            walk(child, child_prefix, i == len(node.children) - 1, level + 1)

    if not tree.roots:
        lines.append("(no schema locations)")
    for i, root in enumerate(tree.roots):
        walk(root, "", i == len(tree.roots) - 1, 1)
    return "\n".join(lines)


def _descendants(node) -> int:
    return len(node.children) + sum(_descendants(c) for c in node.children)


def render_topologies(name: str, topologies: list, db=None, max_locations: int = 4) -> str:
    """The two-level view: DAG shape, then the variants within it.

    Written 2026-09-22 for "why does this variable have more variants than I
    expected". The flat table cannot answer it — it shows variants and a
    second TOPOLOGY looks exactly like a second variant, so a node the user
    did not know existed reads as a run they forgot about.

    ``load:`` is the column that matters. A variant node state counts and the
    load path drops is invisible in every other view and is the shape of the
    bug this came from; here two otherwise-identical rows differ visibly.
    """
    if not topologies:
        return f"{name}: no pipeline variants"

    n_variants = sum(len(group) for _k, group in topologies)
    lines = [
        f"{name} — {len(topologies)} topology/ies, {n_variants} variant(s)",
    ]
    for (fn_name, input_types, output_type), group in topologies:
        inputs = ", ".join(f"{p}: {t}" for p, t in input_types) or "(no inputs)"
        lines.append("")
        lines.append(f"  topology  {fn_name}({inputs}) -> {output_type}")
        for i, v in enumerate(group, start=1):
            consts = (
                ", ".join(f"{k}={val}" for k, val in sorted(v.constants.items()))
                or "no constants"
            )
            head = f"    [{i}] {consts}"
            if v.run_options:
                head += f"   run={v.run_options}"
            if v.function_hash:
                head += f"   code={v.function_hash[:8]}"
            lines.append(head)
            lines.append(
                f"        {v.record_count} record(s)"
                + (
                    f"   first {v.first_saved}   last {v.last_saved}"
                    if v.first_saved
                    else ""
                )
            )
            _verdict, verdict_label = variant_verdict(v)
            lines.append(f"        {verdict_label}")
            if v.schema_ids:
                lines.append(
                    f"        {len(v.schema_ids)} location(s)"
                    + _location_sample(v.schema_ids, db, max_locations)
                )
    return "\n".join(lines)


def _location_sample(schema_ids, db, limit: int) -> str:
    """``   subject/session — S01/BL, S01/MID24, … (+18)``, or just a count.

    The SAMPLING is ``api.location_sample``'s, shared with the GUI's Variants
    panel; this function is only the text form of it. Two surfaces that each
    decided for themselves which locations to show would be two answers to
    "where is this variant" (CLAUDE.md NOTE 3).
    """
    sample = location_sample(db, schema_ids, limit)
    combos = sample["sample"]
    if not combos:
        return ""
    keys = "/".join(sample["keys"])
    shown = ", ".join("/".join(str(v) for v in c.values()) for c in combos)
    more = sample["total"] - len(combos)
    return f"   {keys} — {shown}" + (f", … (+{more})" if more > 0 else "")


def render_variants_table(variants: list[VariantSummary]) -> str:
    if not variants:
        return "(no pipeline variants)"
    # The run-options column appears only when it distinguishes something. In a
    # project that never flipped distribute/as_table every row would read
    # "distribute=false", which is a column of noise; where two rows differ ONLY
    # there, it is the column that explains why they are two rows.
    show_runs = len({v.run_options for v in variants if v.run_options}) > 1
    headers = ["output", "#", "function", "constants", "records", "call_id"]
    if show_runs:
        headers.insert(4, "run options")
    rows = []
    for v in variants:
        row = [
            v.output_type,
            v.output_num,
            v.function_name,
            ", ".join(f"{k}={val}" for k, val in sorted(v.constants.items())) or "-",
            v.record_count,
            v.call_id,
        ]
        if show_runs:
            row.insert(4, v.run_options or "-")
        rows.append(row)
    return format_table(headers, rows)


def render_variant_cards(result, max_locations: int | None = 4) -> str:
    """``scidb variants X --cards``: the text form of ``Inspector.variant_cards``,
    the same object the GUI Variants popup shows.

    Each card's header line carries only the axes that differ between cards
    (``result.varying_axes``); the full selection and the upstream steps follow
    underneath, so nothing that defines the variant is left out.
    """
    if not result.cards:
        extra = (
            f" ({result.excluded_record_count} excluded record(s))"
            if result.excluded_record_count
            else ""
        )
        return f"{result.variable}: no records{extra}"

    lines = [
        f"{result.variable} — {len(result.cards)} variant(s)"
        + (
            f"; they differ in {', '.join(result.varying_axes)}"
            if result.varying_axes
            else ""
        )
        + ("; produced by different functions" if result.producer_varies else "")
    ]
    if result.excluded_record_count:
        lines.append(
            f"  ({result.excluded_record_count} excluded record(s) are on no card)"
        )
    if result.default_selection is not None:
        lines.append(
            f"  default (pin(s) on {', '.join(result.default_sources)}): "
            + ", ".join(f"{k}={v}" for k, v in result.default_selection.items())
        )
    for card in result.cards:
        head = (
            ", ".join(f"{k}={v}" for k, v in card.distinguishing.items())
            or "only variant"
        )
        # DEFAULT only means something once a pin narrows it; with no pin every
        # current card is a default and marking them all would be noise.
        pinned_view = result.default_selection is not None
        mark = (
            "PINNED "
            if card.is_pinned
            else ("DEFAULT " if pinned_view and card.is_default else "")
        )
        lines.append("")
        # V{n}: the variant number the GUI popup and canvas node print too.
        lines.append(f"  [V{card.ordinal}] {mark}{head}   ({card.card_id})")
        if card.pin_conflict:
            lines.append(f"      note: {card.pin_conflict}")
        lines.append(
            f"      {card.function_name or 'direct save'} · {card.record_count} "
            f"record(s) · {len(card.locations)} location(s)"
            + (
                f" · first {card.first_saved} · last {card.last_saved}"
                if card.first_saved
                else ""
            )
        )
        lines.append(f"      {card.verdict.upper()}: {card.verdict_label}")
        if not card.selection_exact:
            lines.append(
                f"      selection also matches card(s) {', '.join(card.overlaps_with)}"
            )
        selection = ", ".join(f"{k}={v}" for k, v in card.selection.items())
        lines.append(f"      selection: {selection or '(empty)'}")
        for step in card.upstream.steps:
            parts = [f"{step.function_name} -> {step.output_type}"]
            code = [c.version for c in step.code if c.version]
            if code:
                parts.append("code " + "/".join(code))
            for param, values in step.constants.items():
                parts.append(f"{param}=" + "|".join(values))
            for label in step.run_options:
                parts.append(label)
            if not step.uniform:
                parts.append("NOT UNIFORM")
            lines.append("      step  " + " · ".join(parts))
        if card.locations:
            keys = "/".join(card.location_keys)
            shown = card.locations if max_locations is None else card.locations[:max_locations]
            text = ", ".join(
                "/".join(str(loc.get(k, "")) for k in card.location_keys) for loc in shown
            )
            more = len(card.locations) - len(shown)
            lines.append(
                f"      locations  {keys} — {text}" + (f", … (+{more})" if more > 0 else "")
            )
        if card.runs:
            newest = card.runs[0]
            lines.append(
                f"      runs  {len(card.runs)}; newest {newest.run_id[:8]} "
                f"{newest.timestamp}"
            )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Pipeline renderers
# ---------------------------------------------------------------------------


def _state_tag(state: str, counts: dict, basis: str, s: RenderStyle) -> str:
    """Shared tag wording for pipeline nodes and the state command."""
    if state == "unknown":
        return s.tag_unknown
    color = {"green": s.color_green, "red": s.color_red}.get(state, s.color_unknown)
    tag = f"{color}{state}{s.color_reset}" if color else state
    if state == "red" and counts.get("missing"):
        total = counts.get("up_to_date", 0) + counts["missing"]
        tag += s.missing_note_fmt.format(missing=counts["missing"], total=total)
    if basis == "stored_hash":
        tag += s.stored_hash_note
    return s.tag_fmt.format(tag=tag)


def _fn_state_tag(fn: FunctionNode, s: RenderStyle) -> str:
    return _state_tag(fn.state, fn.state_counts, fn.state_basis, s)


def _fn_label_lines(
    fn: FunctionNode, expand_variants: bool, include_values: bool, s: RenderStyle
) -> list[str]:
    head = f"{fn.function_name}  {_fn_state_tag(fn, s)}"
    if fn.variant_count > 1:
        head += s.variants_suffix_fmt.format(n=fn.variant_count)
    lines = [head]
    if expand_variants:
        seen = set()
        for v in fn.variants:
            const_str = (
                ", ".join(f"{k}={val}" for k, val in sorted(v.constants.items()))
                or s.no_constants_label
            )
            if const_str in seen:
                continue
            seen.add(const_str)
            n = sum(
                x.record_count
                for x in fn.variants
                if sorted(x.constants.items()) == sorted(v.constants.items())
            )
            lines.append(
                f"{s.variant_bullet}{const_str}"
                + s.variant_records_suffix_fmt.format(n=n)
            )
    elif fn.constants:
        lines.append(
            "   ".join(
                s.constants_set_fmt.format(k=k, vals=", ".join(vals))
                if len(vals) > 1
                else s.constants_single_fmt.format(k=k, v=vals[0])
                for k, vals in fn.constants.items()
            )
        )
    if include_values:
        for param, var_type in sorted(fn.input_params.items()):
            lines.append(f"{param} {s.input_marker} {var_type}")
        for param, template in sorted(fn.path_inputs.items()):
            lines.append(f"{param} {s.input_marker} PathInput({template!r})")
    return lines


def render_pipeline_tree(
    graph: PipelineGraph,
    expand_variants: bool = False,
    include_values: bool = False,
    style: RenderStyle | None = None,
) -> str:
    s = style or DEFAULT_STYLE
    if not graph.functions and not graph.variables:
        return "(empty pipeline)"

    fns = {f.id: f for f in graph.functions}
    variables = {v.id: v for v in graph.variables}
    consumers: dict[str, list[str]] = {}
    for e in graph.edges:
        if e.source in variables and e.target in fns:
            consumers.setdefault(e.source, [])
            if e.target not in consumers[e.source]:
                consumers[e.source].append(e.target)

    lines: list[str] = []
    visited_vars: set[str] = set()
    visited_fns: set[str] = set()

    def emit_var(var_id: str) -> None:
        # Top-level roots only; downstream variables are emitted by emit_fn.
        v = variables[var_id]
        count = s.records_suffix_fmt.format(n=v.record_count) if v.record_count else ""
        lines.append(f"{s.var_bullet}{v.name}{count}")
        visited_vars.add(var_id)
        child_fns = consumers.get(var_id, [])
        for i, fid in enumerate(child_fns):
            emit_fn(fid, "", i == len(child_fns) - 1)

    def emit_fn(fid: str, prefix: str, is_last: bool) -> None:
        fn = fns[fid]
        branch = s.branch_last if is_last else s.branch_mid
        cont = s.cont_last if is_last else s.cont_mid
        if fid in visited_fns:
            lines.append(
                prefix + branch + s.back_ref_fn_fmt.format(name=fn.function_name)
            )
            return
        visited_fns.add(fid)
        label_lines = _fn_label_lines(fn, expand_variants, include_values, s)
        lines.append(f"{prefix}{branch}{label_lines[0]}")
        for extra in label_lines[1:]:
            lines.append(f"{prefix}{cont}  {extra}")
        outs = fn.output_types
        for j, out in enumerate(outs):
            out_branch = s.out_branch_last if j == len(outs) - 1 else s.out_branch_mid
            out_cont = s.out_cont_last if j == len(outs) - 1 else s.out_cont_mid
            v = variables[f"var__{out}"]
            count = (
                s.records_suffix_fmt.format(n=v.record_count) if v.record_count else ""
            )
            lines.append(f"{prefix}{cont}{out_branch}{out}{count}")
            if v.id in visited_vars:
                if consumers.get(v.id):
                    lines[-1] += s.back_ref_suffix
                continue
            visited_vars.add(v.id)
            child_fns = consumers.get(v.id, [])
            for i, cfid in enumerate(child_fns):
                emit_fn(cfid, prefix + cont + out_cont, i == len(child_fns) - 1)

    # Roots: source variables (no producer, has consumers), then loader
    # functions with no variable inputs, then anything left unvisited.
    roots = [v.id for v in graph.variables if not v.produced_by and consumers.get(v.id)]
    for var_id in roots:
        emit_var(var_id)
    for fn in graph.functions:
        if not fn.input_params and fn.id not in visited_fns:
            emit_fn(fn.id, "", True)
    for fn in graph.functions:
        if fn.id not in visited_fns:
            emit_fn(fn.id, "", True)

    isolated = [
        v
        for v in graph.variables
        if v.id not in visited_vars and not v.produced_by and not v.consumed_by
    ]
    if isolated:
        lines.append("")
        lines.append("not in any pipeline step:")
        for v in isolated:
            count = (
                s.records_suffix_fmt.format(n=v.record_count) if v.record_count else ""
            )
            lines.append(f"{s.var_bullet}{v.name}{count}")
    return "\n".join(lines)


def _mermaid_id(node_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", node_id)


def render_pipeline_mermaid(
    graph: PipelineGraph, style: RenderStyle | None = None
) -> str:
    s = style or DEFAULT_STYLE
    lines = ["flowchart TD"]
    for v in graph.variables:
        label = f"{v.name}<br/>{v.record_count} records" if v.record_count else v.name
        lines.append(f'    {_mermaid_id(v.id)}(["{label}"])')
    state_classes: dict[str, list[str]] = {"green": [], "red": [], "unknown": []}
    for f in graph.functions:
        label = f.function_name
        if f.variant_count > 1:
            label += f"<br/>{f.variant_count} variants"
        lines.append(f'    {_mermaid_id(f.id)}[["{label}"]]')
        state_classes[f.state].append(_mermaid_id(f.id))
    for e in graph.edges:
        arrow = f"-->|{e.param}|" if e.param else "-->"
        lines.append(f"    {_mermaid_id(e.source)} {arrow} {_mermaid_id(e.target)}")
    lines.append(f"    classDef stgreen {s.mermaid_green}")
    lines.append(f"    classDef stred {s.mermaid_red}")
    lines.append(f"    classDef stunknown {s.mermaid_unknown}")
    for state, ids in state_classes.items():
        if ids:
            lines.append(f"    class {','.join(ids)} st{state}")
    return "\n".join(lines)


def render_pipeline_dot(graph: PipelineGraph, style: RenderStyle | None = None) -> str:
    s = style or DEFAULT_STYLE
    colors = {"green": s.dot_green, "red": s.dot_red, "unknown": s.dot_unknown}
    lines = [
        "digraph pipeline {",
        "    rankdir=TB;",
        '    node [fontname="Helvetica"];',
    ]
    for v in graph.variables:
        label = f"{v.name}\\n{v.record_count} records" if v.record_count else v.name
        lines.append(f'    "{v.id}" [shape=ellipse label="{label}"];')
    for f in graph.functions:
        label = f.function_name
        if f.variant_count > 1:
            label += f"\\n{f.variant_count} variants"
        lines.append(
            f'    "{f.id}" [shape=box label="{label}" color="{colors[f.state]}"];'
        )
    for e in graph.edges:
        attrs = f' [label="{e.param}"]' if e.param else ""
        lines.append(f'    "{e.source}" -> "{e.target}"{attrs};')
    lines.append("}")
    return "\n".join(lines)


def _abbrev(identifier: str, s: RenderStyle) -> str:
    if len(identifier) <= s.id_abbrev_len:
        return identifier
    return identifier[: s.id_abbrev_len] + s.id_ellipsis


def render_runs_table(runs: list[RunRecord]) -> str:
    if not runs:
        return "(no runs recorded)"
    has_run_meta = any(r.run_id is not None for r in runs)
    headers = ["timestamp", "function"]
    if has_run_meta:
        headers.append("invocations")
        # Which surfaces the run read (gui / script / replay). "?" for a row
        # older than the column: unknown, never assumed.
        headers.append("origin")
    headers.append("where")
    rows = []
    for r in runs:
        row = [r.timestamp, r.function_name]
        if has_run_meta:
            row.append(r.n_invocations)
            row.append(r.origin or "?")
        row.append(r.where_clause or "-")
        rows.append(row)
    return format_table(headers, rows)


def _run_lines(n, prefix: str, s: RenderStyle) -> list[str]:
    """The identity + execution block under one trace node's function line.

    Two layers, and the split matters. The first names the *call*: which
    invocation, which call site, which run options — the three things that make
    two records at one schema location different records rather than a
    duplicate. The second lists the *executions* of that call, one line each,
    because a record reproduced by several runs has several answers to "which
    run produced this" and picking one would be the same silent choice this
    whole feature exists to undo.

    A run whose invocation or function hash differs from the node's headline
    one is tagged in place — that is a record reproduced by genuinely different
    code or flags, and it must not read as another run of the same thing.
    """
    lines: list[str] = []
    identity = []
    if n.invocation_id:
        identity.append(s.invocation_fmt.format(inv=_abbrev(n.invocation_id, s)))
    if n.call_id:
        identity.append(s.call_id_fmt.format(cid=_abbrev(n.call_id, s)))
    if n.run_options:
        identity.append(s.run_options_fmt.format(opts=n.run_options))
    if identity:
        line = prefix + s.label_sep.join(identity)
        if len(n.invocation_ids) > 1:
            line += s.reproduced_note_fmt.format(n=len(n.invocation_ids))
        lines.append(line)
    if n.function_name is None:
        return lines  # a raw save has no invocation and no run
    if not n.runs:
        lines.append(prefix + s.no_runs_label)
        return lines
    for run in n.runs:
        line = prefix + s.run_line_fmt.format(
            rid=_abbrev(run.run_id, s), ts=run.timestamp
        )
        if run.invocation_id != n.invocation_id or run.function_hash != n.function_hash:
            line += s.run_variant_fmt.format(
                variant=f"{_abbrev(run.invocation_id, s)}"
                + (f" {run.run_options}" if run.run_options else "")
            )
        if run.where_clause:
            line += s.run_where_fmt.format(where=run.where_clause)
        lines.append(line)
    return lines


def render_trace(
    tree: ProvenanceTree, style: RenderStyle | None = None, show_runs: bool = False
) -> str:
    s = style or DEFAULT_STYLE
    nodes = {n.record_id: n for n in tree.nodes}
    lines: list[str] = []
    visited: set[str] = set()

    def record_label(n) -> str:
        head = n.variable
        schema_str = " ".join(f"{k}={v}" for k, v in n.schema.items())
        if schema_str:
            head += f"  {schema_str}"
        parts = [head, s.record_id_fmt.format(rid=_abbrev(n.record_id, s))]
        if n.saved:
            parts.append(s.saved_fmt.format(ts=n.saved))
        label = s.label_sep.join(parts)
        if n.function_name is None:
            label += s.raw_tag
        return label

    def emit_producer(n, prefix: str) -> None:
        # The record's producing-function block, then its inputs recursively.
        if n.function_name is None:
            return
        fn_parts = [n.function_name]
        if n.function_hash:
            fn_parts.append(s.fn_hash_fmt.format(h=_abbrev(n.function_hash, s)))
        if show_runs and n.code_version:
            fn_parts.append(s.code_version_fmt.format(v=n.code_version))
        if n.run_count:
            fn_parts.append(s.run_note_fmt.format(n=n.run_count, ts=n.last_run or "?"))
        lines.append(f"{prefix}{s.branch_last}{s.label_sep.join(fn_parts)}")
        inner = prefix + s.cont_last
        if n.constants:
            lines.append(
                inner
                + "  "
                + s.const_join.join(f"{k}={v}" for k, v in sorted(n.constants.items()))
            )
        if show_runs:
            lines.extend(_run_lines(n, inner + "  ", s))
        for param, spec in sorted(n.path_inputs.items()):
            info = parse_path_input(spec)
            shown = info["template"] if info else spec
            lines.append(f"{inner}  {param} {s.input_marker} PathInput({shown!r})")
        for i, inp in enumerate(n.inputs):
            last = i == len(n.inputs) - 1
            branch = s.branch_last if last else s.branch_mid
            cont = s.cont_last if last else s.cont_mid
            child = nodes.get(inp.record_id)
            if child is None:  # beyond max_depth — id only
                lines.append(
                    f"{inner}{branch}{inp.param} {s.input_marker} {inp.variable}"
                    f"{s.label_sep}"
                    + s.record_id_fmt.format(rid=_abbrev(inp.record_id, s))
                )
                continue
            lines.append(
                f"{inner}{branch}{inp.param} {s.input_marker} {record_label(child)}"
            )
            if child.record_id in visited:
                lines[-1] += s.back_ref_suffix
                continue
            visited.add(child.record_id)
            emit_producer(child, inner + cont)

    if tree.selection:
        # The CANONICAL pin, not what the user typed: `Code:grSides=a81d04e` and
        # `__code__.grSides=a81d04e` are the same selection, and seeing which one it
        # resolved to is how a typo that silently selected nothing becomes
        # visible.
        lines.append(
            "variant: "
            + "  ".join(f"{k}={v}" for k, v in sorted(tree.selection.items()))
        )
    if len(tree.matched_record_ids) > 1:
        # The pin named several records — one per schema location, normally.
        # Tracing roots at one of them; saying so beats a tree that silently
        # describes a single subject when the user asked about a variant.
        lines.append(
            f"({len(tree.matched_record_ids)} records match; tracing "
            f"{_abbrev(tree.root_record_id, s)})"
        )
    root = nodes[tree.root_record_id]
    lines.append(record_label(root))
    visited.add(root.record_id)
    emit_producer(root, "")

    if tree.audit:
        lines.append("")
        lines.append("runs that produced this record:")
        lines.append(render_runs_table(tree.audit))
    return "\n".join(lines)


def render_node_states(
    states: list[NodeStateSummary],
    show_missing: bool = False,
    style: RenderStyle | None = None,
) -> str:
    s = style or DEFAULT_STYLE
    if not states:
        return "(no pipeline functions recorded)"
    has_configs = any(st.constants for st in states)
    headers = ["function", "state", "basis", "up-to-date", "missing"]
    if has_configs:
        headers.insert(1, "config")
    rows = []
    for st in states:
        row = [
            st.function_name,
            _state_tag(
                st.state,
                {"up_to_date": st.up_to_date, "missing": st.missing},
                # basis note is its own column here — keep tags short
                basis="",
                s=s,
            ),
            st.state_basis,
            st.up_to_date,
            st.missing,
        ]
        if has_configs:
            row.insert(
                1,
                s.const_join.join(
                    f"{k}={v}" for k, v in sorted((st.constants or {}).items())
                )
                or "-",
            )
        rows.append(row)
    lines = [format_table(headers, rows)]
    if show_missing:
        for st in states:
            if not st.missing_combos:
                continue
            lines.append(f"{st.function_name}:")
            for combo in st.missing_combos[: s.missing_display_cap]:
                combo_str = " ".join(f"{k}={v}" for k, v in combo.items())
                lines.append(s.missing_line_fmt.format(combo=combo_str))
            overflow = len(st.missing_combos) - s.missing_display_cap
            if overflow > 0:
                lines.append(s.missing_more_fmt.format(n=overflow))
    return "\n".join(lines)


def render_pick_table(candidates: list[PickCandidate], schema_keys: list[str]) -> str:
    if not candidates:
        return "(no matching records)"
    used_keys = [k for k in schema_keys if any(k in c.schema for c in candidates)]
    param_keys = sorted({k for c in candidates for k in c.branch_params})
    headers = [*used_keys, *param_keys, "function", "saved", "record_id"]
    rows = [
        [
            *[c.schema.get(k, "") for k in used_keys],
            *[c.branch_params.get(k, "-") for k in param_keys],
            c.function_name or "(raw)",
            c.saved,
            c.record_id,
        ]
        for c in candidates
    ]
    return format_table(headers, rows)


def render_exclusions(
    exclusions: list[ExclusionRecord], schema_keys: list[str], history: bool = False
) -> str:
    if not exclusions:
        return "(no schema exclusions)"
    used_keys = [k for k in schema_keys if any(k in e.schema for e in exclusions)]
    return format_table(
        [*(["action"] if history else []), *used_keys, "reason", "since"],
        [
            [
                *((["include" if e.included else "exclude"]) if history else []),
                # Wildcard keys (omitted at exclude time) render as *.
                *[e.schema.get(k, "*") for k in used_keys],
                e.reason,
                e.changed_at,
            ]
            for e in exclusions
        ],
    )


def render_inventory(inv, missing_only: bool, collapse: bool = True) -> str:
    """``scidb inventory``: a counts line, then the table the chosen view shows
    (columns and rows from ``scidb.provenance.inventory.inventory_table``)."""
    from scidb.provenance.inventory import EXCLUDED, MISSING, PRESENT, inventory_table

    def tally(c):
        return f"{c[PRESENT]} present, {c[MISSING]} missing, {c[EXCLUDED]} excluded"

    if inv.planning:
        head = (
            f"{inv.product_size} combination(s) of {', '.join(inv.keys)} for each "
            f"{', '.join(inv.planning)} ({len(inv.strata)} groups): {tally(inv.counts)}"
        )
        head += "".join(
            f"\n  {s.label()}: {s.product_size} combination(s): {tally(s.counts)}"
            for s in inv.strata
        )
    else:
        sizes = " × ".join(f"{len(inv.levels[k])} {k}" for k in inv.keys)
        head = (
            f"{inv.product_size} combination(s) of {sizes or '(none)'}: "
            f"{tally(inv.counts)}"
        )
    columns, rows = inventory_table(inv, missing_only, collapse=collapse)
    if not rows:
        empty = "(nothing missing)" if missing_only else "(no combinations)"
        return f"{head}\n{empty}"
    return f"{head}\n{format_table(columns, [list(r) for r in rows])}"


def render_delete_plan(plan) -> str:
    """``scidb delete-variant`` without ``--yes``: what WOULD be deleted."""
    lines = [
        f"Would delete {plan.total_records} record(s) (cannot be undone; a "
        f"tombstone is kept)   fingerprint {plan.fingerprint}"
    ]
    for variable, n in plan.by_variable.items():
        down = plan.downstream_by_variable.get(variable, 0)
        lines.append(
            f"  {variable:<24} {n:>6}"
            + (f"   ({down} computed from the deleted records)" if down else "")
        )
    for variable, locs in plan.lost_locations.items():
        if locs:
            shown = ", ".join(
                "/".join(str(v) for v in loc.values()) for loc in locs[:6]
            )
            more = len(locs) - 6
            lines.append(
                f"  {variable}: nothing left at {len(locs)} location(s): {shown}"
                + (f", … (+{more})" if more > 0 else "")
            )
    lines.append(
        f"  {len(plan.invocation_ids)} invocation(s) and {len(plan.run_ids)} run(s) "
        f"left with nothing are deleted too"
    )
    if plan.pins_to_release:
        lines.append(f"  pins released: {', '.join(plan.pins_to_release)}")
    for w in plan.warnings:
        lines.append(f"  warning: {w}")
    return "\n".join(lines)


def render_clear_plan(plan) -> str:
    """``scidb clear-data`` without ``--yes``: what WOULD be deleted."""
    lines = [
        f"Would delete {plan.total_records} record(s) and their run history "
        f"(cannot be undone; a tombstone is kept)   fingerprint {plan.fingerprint}"
    ]
    for variable, n in plan.by_variable.items():
        lines.append(f"  {variable:<24} {n:>6}")
    rows = {t: n for t, n in plan.table_rows.items() if n}
    if rows:
        lines.append("  rows by table: " + ", ".join(f"{t}={n}" for t, n in rows.items()))
    lines.append(
        f"  kept: the run log ({plan.runs_kept} run(s)), variable registrations, "
        f"schema exclusions, pins (released), tombstones, every GUI table"
    )
    if plan.pins_to_release:
        lines.append(f"  pins released: {', '.join(plan.pins_to_release)}")
    for w in plan.warnings:
        lines.append(f"  warning: {w}")
    return "\n".join(lines)


def render_mutation_result(result: MutationResult) -> str:
    target = " ".join(f"{k}={v}" for k, v in result.target.items()) or "-"
    lines = [f"{result.operation}: {target}", f"reason: {result.reason}"]
    if result.detail:
        lines.append(result.detail)
    return "\n".join(lines)


def render_records(records: list[RecordSummary], schema_keys: list[str]) -> str:
    if not records:
        return "(no matching records)"
    # Only show schema columns that at least one record uses.
    used_keys = [k for k in schema_keys if any(k in r.schema for r in records)]
    has_previews = any(r.value_preview is not None for r in records)
    headers = ["record_id", *used_keys, "saved", "v", "excluded"]
    if has_previews:
        headers.append("value")
    rows = []
    for r in records:
        row = [
            r.record_id,
            *[r.schema.get(k, "") for k in used_keys],
            r.timestamp,
            r.schema_version,
            "yes" if r.excluded else "",
        ]
        if has_previews:
            row.append(r.value_preview)
        rows.append(row)
    return format_table(headers, rows)


def render_intent(report: IntentReport) -> str:
    """Intent, fact and the Decision for one function, as text.

    Three blocks, in the order a reader needs them: what the last run WAS
    (origin), what each field RESOLVES to and from where, and the statements
    this origin does not read. A field flagged ``lost`` — history recorded a
    selection, the winner carries none — is the shape of a dropped selection
    and is marked so it cannot be skimmed past.
    """
    from scidb.provenance.intent import describe_columns

    lines = [f"{report.function_name} — intent vs fact (origin={report.origin}, scope={report.scope})"]
    if report.last_run:
        lines.append(
            f"  last run: {report.last_run.get('timestamp') or '?'} "
            f"origin={report.last_run.get('origin') or '?'}"
        )
    else:
        lines.append("  last run: (none recorded)")

    if not report.fields:
        lines.append("  (no statements and no recorded fact)")
    else:
        rows = []
        for f in report.fields:
            if f.aspect == "columns":
                shown = describe_columns(f.value)
                recorded = describe_columns(f.recorded) if f.recorded else "-"
            else:
                shown = repr(f.value)
                recorded = repr(f.recorded) if f.recorded is not None else "-"
            rows.append(
                [
                    f"{f.aspect}" + (f".{f.key}" if f.key else ""),
                    shown,
                    f.surface + (f"@{f.scope}" if f.scope and f.surface != "history" else ""),
                    recorded,
                    "LOST" if f.lost else "",
                ]
            )
        lines.append(format_table(["field", "resolves to", "from", "history recorded", ""], rows))

    if report.unread:
        lines.append(f"  not read by a {report.origin} run ({len(report.unread)} statement(s)):")
        for s in report.unread:
            key = f".{s['key']}" if s.get("key") else ""
            lines.append(f"    {s['aspect']}{key} = {s['value']!r}  [{s['surface']}@{s['scope']}]")
    if not report.statements:
        lines.append("  (no statements in the intent store for this function)")
    return "\n".join(lines)


def render_data_preview(preview) -> str:
    """A variable's columns and first rows, as text (``scidb show --types``)."""
    where = " ".join(f"{k}={v}" for k, v in preview.location.items()) or "all locations"
    head = (
        f"{preview.variable} at {where}: {preview.n_records} record(s), "
        f"{preview.n_rows} row(s)"
    )
    columns = format_table(
        ["column", "stored", "loaded", "non-blank", "inside cells", "samples"],
        [
            [
                c.name,
                c.stored_type,
                ", ".join(f"{t} x{n}" for t, n in c.loaded_types.items()),
                f"{c.non_null}/{c.n_rows}",
                (c.cells or {}).get("description", ""),
                " | ".join(c.samples),
            ]
            for c in preview.columns
        ],
    )
    names = list(preview.rows[0]) if preview.rows else []
    rows = format_table(names, [[row[n] for n in names] for row in preview.rows]) if names else ""
    parts = [head]
    if preview.note:
        parts.append(preview.note)
    if preview.missing_columns:
        parts.append(f"Not columns of this variable: {preview.missing_columns}")
    parts += [columns, rows]
    if preview.truncated:
        parts.append(f"(first {len(preview.rows)} of {preview.n_rows} rows)")
    return "\n\n".join(p for p in parts if p)


# ---------------------------------------------------------------------------
# Expected locations (`scidb expected`, `keys`, `marks`)
# ---------------------------------------------------------------------------


def _exp_mark(status: str, style: RenderStyle) -> str:
    from scidb.provenance import expectation as ex

    mark = {
        ex.PRESENT: style.exp_mark_present,
        ex.MISSING_EXPECTED: style.exp_mark_missing_expected,
        ex.MISSING_UNEXPECTED: style.exp_mark_missing_unexpected,
        ex.PRESENT_UNEXPECTED: style.exp_mark_present_unexpected,
        ex.EXCLUDED: style.exp_mark_excluded,
    }[status]
    color = {
        ex.OK: style.color_green,
        ex.PROBLEM: style.color_red,
        ex.EXCLUDED: style.color_unknown,
    }[ex.TONE[status]]
    return f"{color}{mark}{style.color_reset}" if color else mark


def render_expectation(
    result,
    style: RenderStyle = DEFAULT_STYLE,
    problems_only: bool = False,
    statuses=None,
    by: str | None = None,
) -> str:
    """``scidb expected``: a summary, the key settings, notes, then the table
    (its layout owned by ``Expectation.table``) or counts per value of *by*."""
    from scidb.provenance import expectation as ex

    tones = result.tone_counts()
    c = result.counts
    lines = [
        f"{result.variable}: {tones[ex.OK]} as expected, {tones[ex.PROBLEM]} not, "
        f"{tones[ex.EXCLUDED]} excluded",
        "  " + ", ".join(
            f"{_exp_mark(s, style)} {ex.STATUS_LABELS[s].lower()} {c[s]}" for s in ex.STATUSES
        ),
        f"  keys: {'/'.join(result.keys) or '-'} ({result.keys_rule})",
    ]
    lines += [f"  {s.describe()}" for s in result.settings]
    lines += [f"  note: {n}" for n in result.notes]
    lines.append("")
    if by:
        rows = [[value, *[n[s] or "" for s in ex.STATUSES]] for value, n in result.by(by)]
        lines.append(format_table([by, *[ex.STATUS_LABELS[s] for s in ex.STATUSES]], rows))
        return "\n".join(lines)
    rows = result.rows
    if problems_only:
        rows = [r for r in rows if r.tone == ex.PROBLEM]
    if statuses:
        rows = [r for r in rows if r.status in statuses]
    if not rows:
        lines.append("(no rows)" if not problems_only else "(nothing unexpected)")
        return "\n".join(lines)
    header, body = result.table(problems_only=problems_only, statuses=statuses)
    shown = body[: style.exp_row_limit]
    marked = [[_exp_mark(r.status, style), *cells] for r, cells in zip(rows, shown)]
    lines.append(format_table(["", *header], marked))
    if len(body) > len(shown):
        lines.append(f"… +{len(body) - len(shown)} more (use --json or --csv for all)")
    return "\n".join(lines)


def render_key_expectations(settings: list) -> str:
    """``scidb keys``: each schema key's effective expectation setting."""
    rows = [
        [
            s.key,
            s.sharing,
            "every value in the database" if s.values is None else ", ".join(s.values),
            "stated" if s.rule == "stated" else f"automatic ({s.rule.replace('_', ' ')})",
        ]
        for s in settings
    ]
    return format_table(["key", "sharing", "values", "set by"], rows)


def render_expectation_marks(marks: list, schema_keys: list[str]) -> str:
    """``scidb marks``: the current Expected / Not expected marks."""
    if not marks:
        return "(no expectation marks)"
    used = [k for k in schema_keys if any(k in m.keys for m in marks)]
    rows = [
        [
            m.variable,
            *[m.keys.get(k, "*") for k in used],
            "expected" if m.expected else "not expected",
            m.reason,
            m.changed_at,
        ]
        for m in marks
    ]
    return format_table(["variable", *used, "mark", "reason", "since"], rows)


def _tone_mark(tone: str, style: RenderStyle, problems: int = 0) -> str:
    """A coverage/follow cell: the status marks reused per tone."""
    from scidb.provenance import expectation as ex
    from scidb.provenance.coverage import EMPTY

    if tone == EMPTY:
        return ""
    if tone == ex.PROBLEM:
        text, color = style.exp_mark_missing_unexpected + (str(problems) if problems > 1 else ""), style.color_red
    elif tone == ex.EXCLUDED:
        text, color = style.exp_mark_excluded, style.color_unknown
    else:
        text, color = style.exp_mark_present, style.color_green
    return f"{color}{text}{style.color_reset}" if color else text


def render_coverage(cov, style: RenderStyle = DEFAULT_STYLE, funnel_only: bool = False) -> str:
    """``scidb coverage``: one row per value of the by-keys, one column per
    variable (pipeline order), then the funnel. A problem cell shows how many
    of its locations are problems."""
    from scidb.provenance import expectation as ex

    funnel = cov.funnel()
    lines = []
    if not funnel_only:
        rows = []
        for value in cov.values:
            row = list(value)
            for v in cov.variables:
                cell = cov.cell(v, value)
                if cell.tone == ex.OK and cell.present == 0:
                    row.append(style.exp_mark_missing_expected)  # only missing as expected
                else:
                    row.append(_tone_mark(cell.tone, style, cell.problems))
            rows.append(row)
        rows.append([*(["with data"] + [""] * (len(cov.by) - 1)),
                     *[f"{n}/{total}" for _, n, total in funnel]])
        lines.append(format_table([*cov.by, *cov.variables], rows))
        lines.append(
            f"{style.exp_mark_present} as expected   {style.exp_mark_missing_unexpected}N "
            f": that many not as expected   {style.exp_mark_missing_expected} missing as expected   "
            f"{style.exp_mark_excluded} excluded   (details: scidb expected VARIABLE --by "
            f"{','.join(cov.by)})"
        )
    else:
        lines.append(format_table(
            ["variable", f"{'/'.join(cov.by)} with data", "expected"],
            [[v, n, total] for v, n, total in funnel],
        ))
    for name, why in cov.skipped.items():
        lines.append(f"skipped {name}: {why}")
    return "\n".join(lines)


def render_follow(fol, style: RenderStyle = DEFAULT_STYLE) -> str:
    """``scidb follow``: the location at every variable, in pipeline order."""
    where = ", ".join(f"{k}={v}" for k, v in fol.location.items())
    lines = [where]
    width = max((len(s.variable) for s in fol.steps), default=0)
    for s in fol.steps:
        note = f" (no {', '.join(s.ignored_keys)})" if s.ignored_keys else ""
        mark = _tone_mark(s.tone, style) or " "
        lines.append(f"  {mark} {s.variable.ljust(width)}{note}  {s.summary}")
    if fol.lost_at:
        lines.append(
            "first missing although an input has it: " + ", ".join(fol.lost_at)
        )
    else:
        lines.append("not lost between variables")
    for name, why in fol.skipped.items():
        lines.append(f"  skipped {name}: {why}")
    return "\n".join(lines)


def render_cell_profile(
    profile, by: str | None = None, kinds=None, limit: int = 200
) -> str:
    """``scidb nans``: per column what is inside the cells, then the suspect
    cells (or counts per value of *by*). Wording: ``scicanonicalhash._cells``."""
    from scicanonicalhash._cells import PROBLEM_KINDS, PROBLEM_LABELS

    where = " ".join(f"{k}={v}" for k, v in profile.location.items()) or "all locations"
    lines = [f"{profile.variable} at {where}: {profile.n_rows} row(s)"]
    for col, stats in profile.columns.items():
        lines.append(f"  {col}: {stats.describe()}")
    if profile.missing_columns:
        lines.append(f"  not columns of this variable: {profile.missing_columns}")
    problems = [p for p in profile.problems if not kinds or p.kind in kinds]
    lines.append("")
    if not problems:
        lines.append("(no suspect cells)")
        return "\n".join(lines)
    if by:
        counts: dict[str, dict[str, int]] = {}
        for p in problems:
            counts.setdefault(p.location.get(by, ""), {k: 0 for k in PROBLEM_KINDS})[p.kind] += 1
        lines.append(format_table(
            [by, *[PROBLEM_LABELS[k] for k in PROBLEM_KINDS]],
            [[v, *[c[k] or "" for k in PROBLEM_KINDS]] for v, c in counts.items()],
        ))
        return "\n".join(lines)
    keys = [k for k in profile.schema_keys if any(k in p.location for p in problems)]
    shown = problems[:limit]
    lines.append(format_table(
        [*keys, "column", "problem", "detail"],
        [[*[p.location.get(k, "") for k in keys], p.column, p.label, p.detail] for p in shown],
    ))
    if len(problems) > len(shown):
        lines.append(f"… +{len(problems) - len(shown)} more (use --json for all)")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Run report (scidb.provenance.run_report owns every word shown here)
# ---------------------------------------------------------------------------


def _duration_text(ms) -> str:
    if ms is None:
        return "?"
    return f"{ms} ms" if ms < 1000 else f"{ms / 1000:.1f} s"


def render_run_reports(runs: list) -> str:
    """``scidb run-report FN --list``: the recorded runs, newest first."""
    if not runs:
        return "(no runs recorded; runs are recorded from 2026-11-15 on)"
    return format_table(
        ["run", "started (UTC)", "duration", "function", "outputs", "result"],
        [
            [
                r.run_id,
                str(r.started_at)[:19],
                _duration_text(r.duration_ms),
                r.function_name,
                ", ".join(r.output_types),
                r.status_line(),
            ]
            for r in runs
        ],
    )


def _location_filter_text(locations) -> str:
    if not locations:
        return "every location"
    parts = []
    for prefix in locations.get("include") or []:
        parts.append("/".join(f"{k}={v}" for k, v in prefix))
    text = "; ".join(parts) if parts else "every location"
    for key, values in (locations.get("exclude_levels") or {}).items():
        text += f"; without {key} in [{', '.join(str(v) for v in values)}]"
    return locations.get("text") or text


def render_run_report(report, data=None, limit: int = 200) -> str:
    """One run: header, attention, settings, exclusions, inputs, outputs
    and, when *data* (a ``RunReportData``) is given, what the records hold."""
    s = report.summary
    lines = [
        f"{s.function_name}  run {s.run_id}"
        + (f"  (log: run={s.group_id})" if s.group_id else ""),
        f"  started {str(s.started_at)[:19]} UTC, took {_duration_text(s.duration_ms)}"
        + (f", origin {report.run['origin']}" if report.run.get("origin") else "")
        + (f", step {report.run['step']}" if report.run.get("step") else ""),
        f"  {s.status_line()}",
    ]
    for note in report.notes + (data.notes if data is not None else []):
        lines.append(f"  note: {note}")

    attention = list(report.attention) + (list(data.attention) if data is not None else [])
    lines += ["", "Needs attention"]
    if not attention:
        lines.append(
            "  Nothing flagged." if data is not None
            else "  Nothing flagged without reading the data (add --locations)."
        )
    for a in attention:
        lines.append(f"  {'!' if a.severity == 'problem' else '-'} {a.text}")

    st = report.settings
    lines += ["", "Settings used"]
    for v in st["function_versions"]:
        captured = "code stored" if v["source"]["units"] else "code not stored"
        lines.append(f"  function version {v['hash'][:12]} ({v['invocations']} call(s), {captured})")
    for label in st["run_options"]:
        lines.append(f"  run options: {label}")
    for param, values in st["constants"].items():
        name = st["declared_names"].get(param)
        shown = ", ".join(values[:6]) + (f", … (+{len(values) - 6})" if len(values) > 6 else "")
        lines.append(f"  {param}{f' ({name})' if name else ''} = {shown}")
    for param, specs in st["path_inputs"].items():
        lines.append(f"  {param} = PathInput {'; '.join(specs)}")
    for param, sels in st["selectors"].items():
        lines.append(f"  {param} selection: {'; '.join(sels)}")
    lines.append(f"  where: {st['where'] or '-'}")
    lines.append(f"  locations: {_location_filter_text(st['locations'])}")
    lines.append(
        f"  on_error={st['on_error'] or '?'}, skip_computed={st['skip_computed']}, save={st['save']}"
    )

    lines += ["", "Exclusions in force when it ran"]
    if not report.exclusions:
        lines.append("  (none)")
    for e in report.exclusions:
        where = " ".join(f"{k}={v}" for k, v in e["keys"].items()) or "(everything)"
        lines.append(f"  {where}: {e['reason']} ({str(e['changed_at'])[:10]})")
    if report.marks:
        lines += ["", "Expected / Not expected marks on the outputs"]
        for m in report.marks:
            where = " ".join(f"{k}={v}" for k, v in m["keys"].items())
            word = "expected" if m["expected"] else "not expected"
            lines.append(f"  {m['variable']} {where}: {word} ({m['reason']})")

    profiles = data.variables if data is not None else {}
    lines += ["", "Inputs"]
    # Constants, Parameters and path inputs are listed under the settings above.
    var_inputs = [c for c in report.inputs if c.get("kind", "variable") == "variable"]
    if not var_inputs:
        lines.append("  (no variable inputs recorded)")
    for card in var_inputs:
        glue = ", through glue" if card["through_glue"] else ""
        lines.append(
            f"  {card['param']} <- {card['variable']}: {card['records']} record(s) at "
            f"{card['locations']} location(s){glue}"
        )
        for v in card["variants"] or []:
            if "more" in v:
                lines.append(f"      … +{v['more']} more variant(s)")
            elif v["params"]:
                params = ", ".join(f"{k}={val}" for k, val in v["params"].items())
                lines.append(f"      variant ({v['records']} record(s)): {params}")
        lines += _profile_lines(profiles.get(card["variable"]))
    lines += ["", "Outputs"]
    if not report.outputs:
        lines.append("  (none)")
    for card in report.outputs:
        lines.append(
            f"  {card['variable']}: {card['records']} record(s) at {card['locations']} "
            f"location(s); {card['new_records']} new, {card['resaved_records']} saved again unchanged"
        )
        lines += _profile_lines(profiles.get(card["variable"]))

    if data is not None:
        lines += ["", f"Combinations ({data.total_rows})"]
        header, body = run_report_table(data)
        lines.append(format_table(header, body[:limit]))
        if data.total_rows > min(limit, len(body)):
            lines.append(f"… +{data.total_rows - min(limit, len(body))} more (use --csv or --json for all)")
    return "\n".join(lines)


def _profile_lines(profile) -> list[str]:
    if not profile:
        return []
    out = []
    for col, info in profile["columns"].items():
        shapes = ", ".join(f"{s['shape']} ×{s['count']}" for s in info["shapes"])
        dtypes = "/".join(info["dtypes"]) or "?"
        out.append(f"      {col} [{dtypes}] shapes: {shapes}; {info['cells']['description']}")
    return out


def run_report_table(data) -> tuple[list[str], list[list]]:
    """The per-combination table as ``(header, rows)``: THE flat form, for
    the terminal and the CSV. One shape and one findings column per input
    argument and per output variable."""
    params = sorted({p for row in data.rows for p in row["inputs"]})
    outs = sorted({v for row in data.rows for v in row["outputs"]})
    header = [*data.schema_keys, "status"]
    for name in params:
        header += [f"in {name}", f"in {name} findings"]
    for name in outs:
        header += [f"out {name}", f"out {name} findings"]
    header.append("why")
    body = []
    for row in data.rows:
        line = [*[row["location"].get(k, "") for k in data.schema_keys], row["status_label"]]
        for group, names in ((row["inputs"], params), (row["outputs"], outs)):
            for name in names:
                side = group.get(name)
                if side is None:
                    line += ["", ""]
                else:
                    shape = side["shape_text"]
                    if side.get("value"):
                        shape = f"{side['value']} ({shape})"
                    line += [shape, side["findings"]]
        line.append(row["reason"])
        body.append(line)
    return header, body
