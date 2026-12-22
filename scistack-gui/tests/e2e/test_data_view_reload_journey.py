"""Many changes while the Data view is loading cost one more load, not one each.

2026-12-22 (scistack-debug.log): every exclusion, delete and ``dag_updated``
sent its own data_view build while the earlier ones were still running, all on
the one database connection. The view now keeps one load out and one waiting
(frontend DAG/latestOnly.ts, the canvas's gate), and drops the answer for a
variable the user has left. Opt-in like every e2e test (gui_e2e.py):

    pytest scistack-gui/tests/e2e/test_data_view_reload_journey.py -v -rs
"""

from __future__ import annotations

import json
import logging

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, api_post, page  # noqa: E402,F401 (page is a fixture)
from test_data_view_plot_journey import _open_data_view, server  # noqa: E402,F401 (a fixture)

log = logging.getLogger(__name__)

#: How long to wait for a request that should not come.
SETTLE_MS = 3000


def _asked(request) -> dict:
    return json.loads(request.post_data or "{}")


def test_changes_during_a_load_cost_one_more_load(page, server):
    view = _open_data_view(page, server)
    page.wait_for_timeout(SETTLE_MS)  # the opening loads are over

    sent: list = []
    held: list = []
    holding = True

    def on_load(route):
        if _asked(route.request).get("part") != "view":
            route.continue_()
            return
        sent.append(_asked(route.request).get("variables"))
        if holding:
            held.append(route)
        else:
            route.continue_()

    page.route(lambda url: url.endswith("/api/data-view"), on_load)

    # Each change pushes dag_updated; the first load stays out until all of
    # them, and the click on a variable, have happened.
    notices: list = []
    page.on("request", lambda r: notices.append(r.url) if "/api/pipeline?" in r.url else None)
    for trial in ("1", "2", "3"):
        api_post(server, "inventory/exclude",
                 {"columns": ["subject", "trial"], "row": ["1", trial], "reason": "test"})
    page.wait_for_timeout(SETTLE_MS)
    assert notices, "no dag_updated reached the page"
    assert sent == [None], f"loads out at once: {sent}"
    view.locator("th", has_text="PeakKnee").first.click()
    page.wait_for_timeout(500)
    assert len(sent) == 1, f"loads out at once: {sent}"

    holding = False
    held[0].continue_()
    view.get_by_text("All variables").first.wait_for(timeout=STEP_TIMEOUT_MS)
    page.wait_for_timeout(SETTLE_MS)  # anything still queued would be sent by now
    log.info("step reload: data view loads sent: %s", sent)
    assert sent == [None, ["PeakKnee"]]
    assert page.smoke_errors == [], page.smoke_errors
