"""scidb's DB-aware extension of scifor.Merge.

The container (.tables, .to_key(), .__name__) lives entirely in
scifor.Merge now -- this subclass restores only the one DB-only method with
no scifor equivalent: .to_csv(), which loads each constituent variable type
from the database and inner-joins on shared schema keys (schema-id-keyed
export), as opposed to scifor's Merge.to_csv() (inherited by this class
unless overridden), which does a generic in-memory pd.merge join of
DataFrames and has no notion of loading from a database at all.

Mirrors the same "unify the container, subclass for DB-only surface"
pattern as column_selection.py.
"""

from typing import Any

from scifor import Merge as _SciforMerge


class Merge(_SciforMerge):
    """``scifor.Merge`` plus a DB-aware ``.to_csv()``. See module docstring."""

    def to_csv(self, filename: str, *args: Any, **kwargs: Any) -> None:
        """Export the merged variables to a CSV file in flat table format.

        Each constituent is loaded independently and inner-joined on its
        shared schema keys, producing one row per schema_id with one value
        column per constituent (scalar variables) or per table column. Every
        constituent must reduce to one row per schema_id. ``filename`` must
        end with ``.csv``. ``kwargs`` mirror ``load()`` (``where=``,
        ``version=``, ``db=``, metadata).

        Example:
            # subject,trial,StepLength,Speed
            Merge(StepLength, Speed, name="gait").to_csv("gait.csv", subject=[1, 2])
        """
        from scidb.csv_export import export_csv

        export_csv(self, filename, *args, **kwargs)


# ---------------------------------------------------------------------------
# A Merge constituent as data (.claude/plan-merge-constituent-wrappers.md)
#
#   {"type": "Gait", "columns": ["stride"], "excl": ["x"],
#    "wrappers": [{"kind": "fixed", "values": {...}},
#                 {"kind": "variant", "values": {...}},
#                 {"kind": "across_variants"}]}
#
# ``wrappers`` is OUTERMOST FIRST; ``columns`` [] = every data column; ``excl``
# is omitted when empty. The GUI stores it per Merge port (config
# ``mergeInputs``) and builds the run and the identity key from it with
# :func:`constituent_from_spec`, so the canvas key IS ``Merge.to_key()``.
# :func:`constituent_spec_from_key` reads a recorded spelling back.
# ---------------------------------------------------------------------------

WRAPPER_KINDS = ("fixed", "variant", "across_variants")


def constituent_from_spec(spec: dict, resolve) -> Any:
    """The constituent object a spec describes, around ``resolve(spec["type"])``.

    The run passes the registry's class lookup; the GUI's identity key passes
    a name stub (:func:`name_stub`). One builder, so both agree.
    """
    from scifor import ColumnSelection, Fixed

    from scidb.model.across_variants import AcrossVariants
    from scidb.model.variant import Variant

    obj = resolve(spec["type"])
    columns = list(spec.get("columns") or [])
    excl = list(spec.get("excl") or [])
    if columns or excl:
        obj = ColumnSelection(obj, columns or None, excl_columns=excl or None)
    for wrapper in reversed(list(spec.get("wrappers") or [])):
        kind = wrapper.get("kind")
        values = dict(wrapper.get("values") or {})
        if kind == "fixed":
            obj = Fixed(obj, **values)
        elif kind == "variant":
            obj = Variant(obj, **values)
        elif kind == "across_variants":
            obj = AcrossVariants(obj)
        else:
            raise ValueError(
                f"Unknown Merge constituent wrapper {kind!r}; expected one of "
                f"{list(WRAPPER_KINDS)}."
            )
    return obj


def name_stub(name: str) -> type:
    """A bare class named *name*: enough for every ``to_key()`` (they read
    ``__name__``), with no registry or database needed."""
    return type(str(name), (), {})


def constituent_key(spec: dict) -> str:
    """The identity spelling of one constituent spec (``to_key()`` of what
    :func:`constituent_from_spec` builds)."""
    obj = constituent_from_spec(spec, name_stub)
    return obj.to_key() if hasattr(obj, "to_key") else obj.__name__


def _split_top_level(body: str) -> "tuple[str, str]":
    """``(first argument, the rest)`` of a call's argument text, splitting at
    the first comma outside brackets and quotes."""
    depth = 0
    quote = ""
    for i, ch in enumerate(body):
        if quote:
            if ch == quote and body[i - 1] != "\\":
                quote = ""
        elif ch in "'\"":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and depth == 0:
            return body[:i].strip(), body[i + 1 :].strip()
    return body.strip(), ""


def _literal_kwargs(text: str) -> dict:
    """``k=v, ...`` (each ``v`` a Python literal) as a dict; raises ValueError.
    Keys may be dotted (``bandpass.low_hz=20``: a namespaced branch_param),
    which Python keyword syntax would not accept."""
    import ast
    import re

    out: dict = {}
    rest = text.strip()
    while rest:
        item, rest = _split_top_level(rest)
        m = re.fullmatch(r"([A-Za-z_][\w.]*)\s*=\s*(.+)", item, flags=re.S)
        if not m:
            raise ValueError(f"not a key=value pair: {item!r}")
        out[m.group(1)] = ast.literal_eval(m.group(2))
    return out


_WRAPPER_PREFIXES = {"Fixed(": "fixed", "Variant(": "variant", "AcrossVariants(": "across_variants"}


def constituent_spec_from_key(key: str) -> "dict | None":
    """THE parser of one constituent's ``to_key()`` spelling into a spec, or
    ``None`` for a shape a spec cannot describe (a for_columns selection, a
    DataFrame, a value that is not a Python literal). Round trip:
    ``constituent_key(constituent_spec_from_key(k)) == k``."""
    import ast
    import re

    text = (key or "").strip()
    wrappers: list[dict] = []
    try:
        while True:
            prefix = next((p for p in _WRAPPER_PREFIXES if text.startswith(p)), None)
            if prefix is None or not text.endswith(")"):
                break
            inner, rest = _split_top_level(text[len(prefix) : -1])
            kind = _WRAPPER_PREFIXES[prefix]
            entry: dict = {"kind": kind}
            if kind != "across_variants":
                entry["values"] = _literal_kwargs(rest)
            elif rest:
                return None
            wrappers.append(entry)
            text = inner
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", text):
            spec: dict = {"type": text, "columns": [], "wrappers": wrappers}
            return spec
        m = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_]*)\[(.*)\]", text, flags=re.S)
        if not m:
            return None
        call = ast.parse(f"f({m.group(2)})", mode="eval").body
        if not isinstance(call, ast.Call) or len(call.args) != 1:
            return None
        columns = ast.literal_eval(call.args[0])
        options = {kw.arg: ast.literal_eval(kw.value) for kw in call.keywords}
    except (ValueError, SyntaxError):
        return None
    if options.get("iterate") is not False or "groups" in options:
        return None  # for_columns: refused inside a Merge
    if set(options) - {"iterate", "excl"}:
        return None
    if not isinstance(columns, list) or not all(isinstance(c, str) for c in columns):
        return None
    spec = {"type": m.group(1), "columns": columns, "wrappers": wrappers}
    excl = options.get("excl") or []
    if excl:
        spec["excl"] = [str(c) for c in excl]
    return spec
