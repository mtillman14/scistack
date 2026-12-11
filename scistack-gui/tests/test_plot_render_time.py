"""A plot renders in one layout, searches its text size only when asked,
and a newer request from the same panel stops an older one
(.claude/plan-plot-render-time.md, Stages 3 and 4).

scistack-debug.log 2026-12-10: auto text size searched 6 layouts of a
130k-line figure (535 s), and a second resolve waited 372.79 s behind it.
Integration tests over a real database.
"""

from __future__ import annotations

import pytest

pytest.importorskip("scistackplot")
matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

from scistack_gui.services import plot_service  # noqa: E402

EXPORT = {"mode": "export"}


@pytest.fixture
def spec(populated_db):
    plot_service.invalidate()
    yield plot_service.describe(populated_db, "RawSignal")["spec"]
    plot_service.invalidate()


def _text_meta(result: dict) -> dict:
    return result["figures"][0]["figure"]["layout"]["meta"]["text_sizes"]


def test_a_new_plot_is_drawn_at_the_default_reference_without_a_search(populated_db, spec):
    assert spec["style"]["text"].get("base") is None, "a new plot is auto"
    result = plot_service.resolve_figures(populated_db, spec, figure_index=0, preview=EXPORT)
    assert result["ok"], result
    auto = _text_meta(result)["auto"]
    assert auto["searched"] is False
    assert auto["reference"] == 10.0, "print's default reference (textsize.DEFAULT_REFERENCE)"
    assert auto["layouts"] == 0, "no trial layout: the render is the only layout"
    assert "auto_text" not in result["figures"][0], "only a search answers auto_text"


def test_auto_size_text_searches_once_and_answers_the_reference(populated_db, spec):
    result = plot_service.resolve_figures(
        populated_db, spec, figure_index=0, preview={**EXPORT, "autosize_text": True}
    )
    assert result["ok"], result
    auto = result["figures"][0]["auto_text"]
    assert auto["searched"] is True
    assert auto["layouts"] >= 1
    low, high = auto["span"]
    assert low <= auto["reference"] <= high
    assert _text_meta(result)["auto"]["reference"] == auto["reference"], (
        "the preview is drawn at the searched size"
    )


def test_a_newer_request_from_the_same_panel_supersedes_an_older_one(populated_db, spec):
    plot_service._note_request("panel-a", 5)
    stale = plot_service.resolve_figures(
        populated_db, spec, figure_index=0, preview=EXPORT, view_id="panel-a", seq=4
    )
    assert stale["ok"] is False and stale["superseded"] is True, stale
    current = plot_service.resolve_figures(
        populated_db, spec, figure_index=0, preview=EXPORT, view_id="panel-a", seq=5
    )
    assert current["ok"], current
    other_panel = plot_service.resolve_figures(
        populated_db, spec, figure_index=0, preview=EXPORT, view_id="panel-b", seq=1
    )
    assert other_panel["ok"], "another panel's requests are never stale against panel-a's"
