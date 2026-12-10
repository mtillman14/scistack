"""
Schema-depth joins.

Two variables can share a plot only if their schema levels can be joined.
A variable lives at a SET of schema keys (the keys its records name). The tree
of keys is only a default (docs/claude/branched-schema-keys.md); what can join
what is decided by comparing those sets, so a person-level variable can attach
to a cross-branch Purchase even though its keys are not a prefix of the key
list. On a linear schema the sets are prefixes, as before:

* identical key sets → a straight merge on all of them;
* one a subset of the other → **broadcast**: the smaller variable's value is
  repeated across every row of the larger that shares its keys (subject-level
  Mass against trial-level Speed; a person-level age against a Purchase);
* otherwise → refuse, and say why (no record names both).

Answering this question is also what lets the GUI populate its measure list
honestly instead of offering combinations that cannot be built. The join
itself is ``scistackplot.reduce.layers`` (one owner for every source).
"""

from __future__ import annotations

# The rule lives with the join it decides (`scistackplot.reduce.layers`, which
# pairs a layer's x and y slots for every source); re-exported here, where the
# GUI's candidate lists have always asked for it.
from scistackplot.reduce.layers import JoinKind, join_kind, joinable

__all__ = ["JoinKind", "join_kind", "joinable"]
