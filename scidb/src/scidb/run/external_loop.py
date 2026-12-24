"""The seam for a caller that runs ``for_each``'s loop ITSELF.

``scidb.for_each`` is prepare -> loop -> save in one call. The MATLAB bridge
(``scimatlab.bridge``) cannot do that: MATLAB runs the user's function, so
Python does the phases on either side of MATLAB's loop in two RPCs. That
bridge used to import six private ``scidb.run.foreach`` functions directly
(cleanup-audit F2), so any internal rename or signature change in
``foreach.py`` could break MATLAB with nothing in scidb saying it was a
contract.

This module IS that contract: the names below are what an external loop may
use, and the only ones. The logic stays in ``scidb.run.foreach`` (one owner);
these are re-exports under public names, so changing one of them is visibly
changing a published seam. ``scimatlab/tests/test_bridge_private_imports.py``
fails if the bridge imports anything private from scidb again.

* :func:`prepare` — everything before the loop (binding, loading, combo
  expansion); returns the ``_ForEachState`` the save consumes. It takes the
  call's options bundled: :class:`RunOptions`, :class:`RunSelection`,
  :class:`RunContext` (``scidb.run.foreach_call``).
* :func:`save_resolved` — everything after it, from the loop's result table.
* :func:`build_skip_hook` — the ``skip_computed`` pre-combo filter.
* :func:`resolve_skip_computed` — ``None`` (not given) -> scidb's default.
* :func:`resolve_for_columns` — ``for_columns()`` -> concrete column lists.
* :func:`endpoint_policy` — the plot_/stat_ endpoint rules.
* :func:`with_figure_path`, :func:`settle_figure_template` — where a ``plot_``
  step's figure is saved (the default path, ``{auto}``, the plot folder).
* :func:`covers_as_called` — what a run was going to cover, for the record of
  one that fails while preparing.
* :func:`apply_introspect` — the ``introspect=`` columns on a result table.
"""

from __future__ import annotations

from scidb.run.foreach import _apply_introspect as apply_introspect
from scidb.run.foreach_call import RunContext, RunSelection, resolve_skip_computed
from scidb.run.foreach_config import RunOptions
from scidb.run.foreach import _build_skip_hook as build_skip_hook
from scidb.run.foreach import _endpoint_policy as endpoint_policy
from scidb.run.foreach import _for_each_prepare as prepare
from scidb.run.foreach import _for_each_save_resolved as save_resolved
from scidb.run.foreach import _resolve_for_columns as resolve_for_columns
from scidb.run.foreach_prepare import covers_as_called, settle_figure_template
from scidb.model.figure_identity import FIGURE_PATH_PARAM, with_figure_path
from scidb.project.entities import declared_spelling, declared_values_from_text
from scidb.model.parameter import declared_input_names
from scidb.model.keep import settle_keeps
from scidb.run.keep_input import NOTHING_KEPT

# The run's record (counts, timing, failed locations): an external loop makes
# one at prepare and finishes it after its save, as scidb.for_each does.
from scidb.provenance.run_summary import RunRecorder

__all__ = [
    "FIGURE_PATH_PARAM",
    "NOTHING_KEPT",
    "RunContext",
    "RunOptions",
    "RunRecorder",
    "RunSelection",
    "apply_introspect",
    "build_skip_hook",
    "covers_as_called",
    "declared_input_names",
    "declared_spelling",
    "declared_values_from_text",
    "endpoint_policy",
    "prepare",
    "resolve_for_columns",
    "resolve_skip_computed",
    "save_resolved",
    "settle_figure_template",
    "settle_keeps",
    "with_figure_path",
]
