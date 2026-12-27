"""Ticking a Parameter's values from a tab, as its node does."""

from scistack_gui.services.parameter_service import edit_in_tab


def untick(db, name, *values, tab="main"):
    result = edit_in_tab(db, name, "untick", list(values), canvas=tab)
    assert result["ok"], result


def tick(db, name, *values, tab="main"):
    result = edit_in_tab(db, name, "tick", list(values), canvas=tab)
    assert result["ok"], result
