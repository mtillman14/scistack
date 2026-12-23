"""``Keep``: give an input's function only the part of the data where a
derived key has one value.

    for_each(aggTableData,
             {"structVector": Keep(Normalized, joint_laterality="Ipsi")},
             [AggIpsi], subject=[], session=[], task=[])

This module is the wrapper and its place in an input's wrapper stack. What
the keys mean is ``scidb.store.derived_keys``'s, which rows and fields they
keep is ``scidb.run.keep_input``'s, and how a filter is stored on an edge is
``scidb.provenance.intent``'s (the ``columns`` aspect, beside the column
selection). Concept: docs/claude/derived-key-input-filters.md.
"""

from __future__ import annotations

import copy
from typing import Any

from scidb.model.input_spec import find_wrapper, spec_name


class Keep:
    """Wrapper that keeps the part of an input where its derived keys have the
    given values (several keys: all of them).

    * A field (column) whose key value is another one is blanked: ``NaN`` at
      the same size, ``None`` for text. Its name stays.
    * A record with no field left is not passed to the function.
    * A call with no record left does not run ("no data").

    Only this input is filtered; the function's other inputs are not. It may
    wrap a variable, ``MyVar["col"]``, ``MyVar.for_columns()``, ``Fixed``,
    ``Variant`` or ``AcrossVariants``, in any order. A key's definition is
    part of what a run did: change it, and the results are out of date.
    """

    def __init__(self, var_type: Any, /, **keys: Any):
        from scifor import EachOf, Merge, PathInput, PathOutput

        if isinstance(var_type, Merge):
            raise TypeError(
                "Keep cannot wrap a Merge: its columns come from several variables. "
                "Save the merged table as a variable first, then Keep that."
            )
        if isinstance(var_type, EachOf):
            raise TypeError(
                "Keep cannot wrap an EachOf, which must stay outermost: "
                'EachOf(Keep(A, side="L"), Keep(A, side="R")).'
            )
        if isinstance(var_type, (PathInput, PathOutput)):
            raise TypeError("Keep filters a variable's data, not a file path.")
        if not keys:
            raise ValueError('Keep needs at least one derived key, e.g. Keep(Angles, joint_side="L").')
        for key, value in keys.items():
            if isinstance(value, (list, tuple, set, dict)) or value is None:
                raise TypeError(
                    f"Keep takes one value per key; {key} was given {value!r}. "
                    f"Use one step (or one EachOf alternative) per value."
                )
        inner = find_wrapper(var_type, Keep)
        kept = dict(inner.keys) if inner is not None else {}
        for key, value in keys.items():
            if kept.get(key, str(value)) != str(value):
                raise ValueError(f"Keep was given two values for {key}: {kept[key]!r} and {value!r}.")
            kept[key] = str(value)
        self.var_type = without_keep(var_type) if inner is not None else var_type
        self.keys = dict(sorted(kept.items()))
        #: ``{key: its definition as it is now}``; ``settle_keeps`` fills it.
        self.definitions: "dict[str, dict] | None" = None

    @property
    def text(self) -> str:
        """``joint_laterality = Ipsi``: how the filter reads in a log or a chip."""
        return ", ".join(f"{k} = {v}" for k, v in self.keys.items())

    def _spelled(self, inner: str) -> str:
        return f"Keep({inner}, {', '.join(f'{k}={v!r}' for k, v in self.keys.items())})"

    def to_key(self) -> str:
        """Canonical spelling for the version keys."""
        inner = self.var_type
        if not isinstance(inner, type) and hasattr(inner, "to_key"):
            return self._spelled(inner.to_key())
        return self._spelled(getattr(inner, "__name__", repr(inner)))

    @property
    def __name__(self) -> str:
        return self._spelled(spec_name(self.var_type))


def _rewrapped(spec: Any, leaf) -> Any:
    """*spec*'s wrapper stack rebuilt without its ``Keep``, around
    ``leaf(innermost)``. Copies: the caller's objects are not changed."""
    from scidb.model.input_spec import _wrapper_table

    if isinstance(spec, Keep):
        return _rewrapped(spec.var_type, leaf)
    for wrapper, attr in _wrapper_table().items():
        if isinstance(spec, wrapper):
            out = copy.copy(spec)
            setattr(out, attr, _rewrapped(getattr(spec, attr), leaf))
            return out
    return leaf(spec)


def without_keep(spec: Any) -> Any:
    """*spec* with its ``Keep`` taken out, every other wrapper in place: what
    is LOADED. *spec* itself when it has none."""
    return _rewrapped(spec, lambda inner: inner) if find_wrapper(spec, Keep) is not None else spec


def without_keeps(inputs: dict) -> dict:
    """:func:`without_keep` for every input."""
    return {param: without_keep(spec) for param, spec in inputs.items()}


def settle_keeps(inputs: dict, db: Any = None) -> dict:
    """*inputs* ready to run: every ``Keep`` innermost, so that code asking
    "is this input a ``Fixed``?" sees the other wrappers, and carrying the
    current definition of its keys. Refuses (``DerivedKeyRefused``) a key the
    project does not have and a value the key never gives."""
    from scifor import Merge

    for param, spec in inputs.items():
        if isinstance(spec, Merge) and any(find_wrapper(t, Keep) is not None for t in spec.tables):
            raise TypeError(
                f"Input '{param}': Keep cannot be inside a Merge. Save the filtered "
                f"data as a variable first, then Merge that."
            )
    keeps = {p: k for p, s in inputs.items() if (k := find_wrapper(s, Keep)) is not None}
    if not keeps:
        return inputs
    from scidb.store.derived_keys import current_definitions

    out = dict(inputs)
    for param, keep in keeps.items():
        definitions = current_definitions(keep.keys, db, context=f"input '{param}'")

        def leaf(inner, keep=keep, definitions=definitions):
            settled = Keep(inner, **keep.keys)
            settled.definitions = definitions
            return settled

        out[param] = _rewrapped(inputs[param], leaf)
    return out
