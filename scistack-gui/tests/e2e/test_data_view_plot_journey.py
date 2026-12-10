"""▦ Data → "Plot…" in a real browser (.claude/plan-data-view-plot-at-level.md).

A dict of vectors saved per trial. Right-click its cell on a SUBJECT row →
Plot Studio opens with one figure per subject, ON that subject, one panel per
dict key. Then a TRIAL cell's pane button → one figure per trial, on that
trial. Each step is checked on the real ``/api/plot/resolve`` request and
reply the built bundle sends and receives. Opt-in like every e2e test
(gui_e2e.py). Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_data_view_plot_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, gui_server, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

log = logging.getLogger(__name__)

MODULE = textwrap.dedent(
    '''
    import numpy as np

    from scidb import BaseVariable


    class JointAngles(BaseVariable):
        pass


    class PeakKnee(BaseVariable):
        pass


    def peak_knee(angles):
        return float(np.max(np.asarray(angles["knee"], dtype=float)))
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from plot_at_steps import JointAngles, PeakKnee, peak_knee

    db = configure_database({db!r}, ["subject", "trial"])
    for s in ("1", "2"):
        for t in ("1", "2", "3"):
            x = np.linspace(0, 3, 20)
            JointAngles.save(
                {{"hip": np.sin(x) + int(t), "knee": np.cos(x) + int(t)}},
                subject=s, trial=t,
            )
    # A step, so the canvas has nodes to wait for.
    for_each(peak_knee, {{"angles": JointAngles}}, [PeakKnee], subject=[], trial=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("plot_at")
    (project / "plot_at_steps.py").write_text(MODULE)
    db = project / "plot_at.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "plot_at_steps.py")]) as srv:
        yield srv


def _resolve(response) -> tuple[dict, dict]:
    """(the request's params, the reply) of one /api/plot/resolve."""
    assert response.status == 200, response.text()[:2000]
    body = response.json()
    assert body.get("ok") is True, body.get("error")
    return json.loads(response.request.post_data or "{}"), body


def _panels(body: dict) -> int:
    """Subplots in the figure sent: one x axis per panel."""
    layout = body["figures"][0]["figure"]["layout"]
    return sum(1 for key in layout if key.startswith("xaxis"))


def _open_data_view(page, server):
    open_canvas(page, server)
    page.get_by_role("button", name="▦ Data").click()
    view = page.get_by_test_id("data-view")
    view.wait_for(timeout=STEP_TIMEOUT_MS)
    page.wait_for_function(
        "[...document.querySelectorAll('[data-testid=\"data-view\"] tfoot td')].some(td => td.innerText.includes('/'))"
    )
    return view


def _row(view, text: str):
    return view.locator("tbody tr").filter(has_text=text).first


def test_plot_a_subject_then_a_trial_from_the_data_view(page, server):
    view = _open_data_view(page, server)

    # Right-click the dict's cell on subject 2 → "Plot… (one figure per subject)".
    cell = _row(view, "subject 2").locator('td[data-variable="JointAngles"]')
    cell.click(button="right")
    item = page.get_by_test_id("data-view-menu").get_by_role("button")
    assert "one figure per subject" in item.inner_text()
    log.info("[journey] menu: %s", screenshot(page, server, "1-data-view-menu"))
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        item.click()
    sent, body = _resolve(resolved.value)
    log.info(
        "[journey] subject: figure_at=%s level=%s -> figure %d of %d, %d panel(s)",
        sent.get("figure_at"), sent["spec"].get("figure_level"),
        body["figure_index"], body["figure_count"], _panels(body),
    )
    assert sent["figure_at"] == {"subject": "2"}
    assert sent["spec"]["figure_level"] == "subject"
    assert "location_filter" not in sent["spec"] or not sent["spec"]["location_filter"].get("include")
    assert body["figure_count"] == 2, "one figure per subject, unfiltered"
    assert body["figure_index"] == 1, "opened ON subject 2"
    assert _panels(body) == 2, "one panel per dict key (hip, knee)"
    page.locator(".js-plotly-plot").first.wait_for(timeout=STEP_TIMEOUT_MS)
    log.info("[journey] studio: %s", screenshot(page, server, "2-studio-per-subject"))
    assert page.smoke_errors == [], page.smoke_errors

    # Close the modal studio and plot one trial from its cell pane.
    page.keyboard.press("Escape")
    page.reload()
    view = _open_data_view(page, server)
    subject = _row(view, "subject 1")
    subject.locator("button").first.click()  # expand ▸
    _row(view, "trial 2").locator('td[data-variable="JointAngles"]').click()
    button = page.get_by_test_id("data-view-plot")
    assert "one figure per trial" in button.inner_text()
    log.info("[journey] pane: %s", screenshot(page, server, "3-cell-pane"))
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        button.click()
    sent, body = _resolve(resolved.value)
    log.info(
        "[journey] trial: figure_at=%s -> figure %d of %d, %d panel(s)",
        sent.get("figure_at"), body["figure_index"], body["figure_count"], _panels(body),
    )
    assert sent["figure_at"] == {"subject": "1", "trial": "2"}
    assert sent["spec"]["figure_level"] == "trial"
    assert body["figure_count"] == 6
    assert body["figure_index"] == 1, "subject 1, trial 2"
    assert _panels(body) == 2
    page.locator(".js-plotly-plot").first.wait_for(timeout=STEP_TIMEOUT_MS)
    log.info("[journey] studio: %s", screenshot(page, server, "4-studio-per-trial"))
    assert page.smoke_errors == [], page.smoke_errors
