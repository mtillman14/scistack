"""The layers-and-levels journey in a real browser (layers plan, Stage 12).

Open Plot Studio on a trial-level signal → "One figure per subject" → Summary
→ add each trial's peak time as an axis line (the user's example). Each step is checked on the
real ``/api/plot/resolve`` reply the built bundle receives: one figure per
subject, the caption naming the roles, a band, and the mean peak time with
its spread drawn as layout shapes. Opt-in like every e2e test (gui_e2e.py). Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_layers_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, gui_server, node, open_canvas, page, seed  # noqa: E402,F401 (page is a fixture)

log = logging.getLogger(__name__)

MODULE = textwrap.dedent(
    '''
    import numpy as np

    from scidb import BaseVariable


    class KneeAngle(BaseVariable):
        pass


    class BodyMass(BaseVariable):
        pass


    class PeakTime(BaseVariable):
        pass


    class Events(BaseVariable):
        pass


    def peak_time(angle):
        return float(np.argmax(np.asarray(angle, dtype=float)))
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from layer_steps import BodyMass, Events, KneeAngle, PeakTime, peak_time

    db = configure_database({db!r}, ["subject", "trial"])
    for s in ("1", "2"):
        BodyMass.save(70.0 + int(s), subject=s)
        for t in ("1", "2", "3"):
            # Each trial peaks at a different sample, so the peak times vary.
            KneeAngle.save(np.sin(np.linspace(0, 3, 20) - 0.3 * int(t)) + int(t), subject=s, trial=t)
            # Event times along the trace (workflow 2): int(t) + 1 of them.
            Events.save([2.0 + 4.0 * i for i in range(int(t) + 1)], subject=s, trial=t)
    for_each(peak_time, {{"angle": KneeAngle}}, [PeakTime], subject=[], trial=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("layers")
    (project / "layer_steps.py").write_text(MODULE)
    db = project / "layers.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "layer_steps.py")]) as srv:
        yield srv


def _resolved(response) -> dict:
    assert response.status == 200, response.text()[:2000]
    body = response.json()
    assert body.get("ok") is True, body.get("error")
    return body


def test_one_figure_per_subject_summary_and_an_axis_line(page, server):
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()

    # Plot Studio opens on Step by step; the rail is the Advanced view.
    page.get_by_text("Advanced", exact=True).first.click()
    level = page.get_by_test_id("figure-level-select")
    level.wait_for(timeout=STEP_TIMEOUT_MS)
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        level.select_option("subject")
    body = _resolved(resolved.value)
    log.info("[journey] level=subject -> %d figure(s)", body["figure_count"])
    assert body["figure_count"] == 2, "one figure per subject"
    caption = body["figures"][0]["figure"]["layout"]["meta"]["caption"]
    assert caption[0] == {"key": "Separate figures", "value": "subject"}
    page.get_by_test_id("role-caption").wait_for(timeout=STEP_TIMEOUT_MS)

    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        # Individual / Summary is the layer's own, on its row (Stage 8).
        page.get_by_test_id("layer-draw-select").first.select_option("summary")
    spec = json.loads(resolved.value.request.post_data or "{}").get("spec", {})
    # Summary flips the layer's line to a band, on the layer (layers.setSummary).
    assert [layer.get("summary") for layer in spec.get("layers", [])] == [True], "Summary is the layer's own (Stage 1)"
    assert [layer["kind"] for layer in spec.get("layers", [])] == ["band"]
    # The Data group's Layers section shows that one layer.
    assert page.get_by_test_id("layer-row").count() == 1
    _resolved(resolved.value)

    # The user's example: each trial's peak time on its trace's axis. In
    # Summary the trials are averaged, so it is one mean line and its SD band.
    # The resolve CARRYING the axis line: one still in flight from the
    # previous step can land first (found 2026-12-10, full e2e run).
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and "axis_line" in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS) as resolved:
        # "+ Add layer" → Event / axis lines (Stage 8: one add control).
        page.get_by_test_id("add-layer").select_option("axis:PeakTime")
    body = _resolved(resolved.value)
    sent = json.loads(resolved.value.request.post_data or "{}").get("spec", {})
    axis_lines = [layer for layer in sent.get("layers", []) if layer["kind"] == "axis_line"]
    assert [layer["slots"]["value"]["variable"] for layer in axis_lines] == ["PeakTime"]
    shapes = body["figures"][0]["figure"]["layout"].get("shapes", [])
    lines = [s for s in shapes if str(s.get("name", "")).startswith("reference:PeakTime")]
    bands = [s for s in shapes if str(s.get("name", "")).startswith("reference-band:PeakTime")]
    log.info("[journey] peak-time lines on figure 1: %s, bands: %d", [s.get("x0") for s in lines], len(bands))
    assert len(lines) == 1 and len(bands) == 1, "Summary: the mean peak time and its spread"
    assert 0 <= lines[0]["x0"] <= 19, "drawn on the trace's own sample axis"
    assert page.smoke_errors == [], page.smoke_errors


def test_event_lines_and_the_type_first_add_layer(page, server):
    """plan-plot-per-layer-reduction, Stage 8, both workflows of 2026-12-10:

    * workflow 2, clicked through: one figure per trial, then "+ Add layer"
      → Event / axis lines → Events (a 1-D vector): one vertical line per
      event on that trial's trace;
    * workflow 1's first step: "+ Add layer" offers the plot TYPE first,
      greys a type that cannot go on top of the first layer with the
      reason, and a type that can opens the variable picker.
    """
    # The panel's own [layers] lines, so a step that does nothing says why.
    page.on("console", lambda m: "[layers]" in m.text and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_text("Advanced", exact=True).first.click()
    level = page.get_by_test_id("figure-level-select")
    level.wait_for(timeout=STEP_TIMEOUT_MS)
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        level.select_option("trial")
    _resolved(resolved.value)

    add = page.get_by_test_id("add-layer")
    add.wait_for(timeout=STEP_TIMEOUT_MS)
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and "axis_line" in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS) as resolved:
        add.select_option("axis:Events")
    body = _resolved(resolved.value)
    sent = json.loads(resolved.value.request.post_data or "{}").get("spec", {})
    assert [l["slots"]["value"]["variable"] for l in sent["layers"] if l["kind"] == "axis_line"] == ["Events"]
    shapes = body["figures"][0]["figure"]["layout"].get("shapes", [])
    lines = sorted(s.get("x0") for s in shapes if str(s.get("name", "")).startswith("reference:Events"))
    log.info("[journey] event lines on figure 1: %s", lines)
    # Figure 1 is subject 1, trial 1: two events, at 2 and 6.
    assert lines == [2.0, 6.0], "one vertical line per event of the trial"

    # Workflow 1's first step: the type first. A bar cannot go on top of a
    # line (a categorical x axis): greyed, with the backend's reason.
    bar = add.locator("option[value=bar]")
    assert bar.is_disabled()
    assert "categorical" in (bar.get_attribute("title") or "")
    assert not add.locator("option[value=scatter]").is_disabled()
    add.select_option("scatter")
    # The picker opens on its first step (VariantDagPopup, pick mode).
    page.get_by_text("Which variable?").first.wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.smoke_errors == [], page.smoke_errors
