"""Quick switches between hypothesis tabs cost two canvas builds, not one each.

2026-12-18 (scistack-debug.log): switching hypothesis tabs lagged for minutes.
Every switch sent its own get_pipeline while the earlier ones were still being
built: 22 at once, each 4-8 minutes on the one database connection. The canvas
now keeps one refresh out and one waiting (frontend latestOnly.ts), and the
server runs one build per canvas (pipeline_service.get_pipeline_graph).
Plan: .claude/plan-get-pipeline-pileup.md.

Opt-in: see gui_e2e.py. Run from the workspace root:

    pytest scistack-gui/tests/e2e/test_gui_tab_switch_journey.py -v -rs
"""

from __future__ import annotations

import logging
import time

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import (  # noqa: E402,F401 (page is a fixture)
    STEP_TIMEOUT_MS,
    api_get,
    api_post,
    gui_server,
    node,
    open_canvas,
    page,
    seed,
    server_log_lines,
)
from test_gui_smoke import MODULE, SEED  # noqa: E402

logger = logging.getLogger(__name__)

#: How long to wait for a request that should not come.
SETTLE_MS = 3000


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("tabs")
    (project / "smoke_steps.py").write_text(MODULE)
    db = project / "tabs.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "smoke_steps.py")]) as srv:
        yield srv


def _canvas_request(url: str) -> bool:
    # run_states=false is Plot Studio's picker build, not a canvas refresh.
    return "/api/pipeline?" in url and "run_states=false" not in url


def test_quick_tab_switches_send_two_canvas_builds(page, server):
    for name in ("Alpha", "Beta", "Gamma"):
        api_post(server, "hypotheses", {"name": name})
    first = api_get(server, "hypotheses")["hypotheses"][0]["name"]
    open_canvas(page, server)

    sent: list[str] = []
    page.on("request", lambda r: sent.append(r.url) if _canvas_request(r.url) else None)

    # The first build stays out until every click has landed: stands in for the
    # real project's slow build. A fixed delay raced the clicks, and a reply
    # that beats a click rightly sends another build (v0.4.71's CI).
    held: list = []
    clicking = True
    page.route(_canvas_request, lambda r: held.append(r) if clicking else r.continue_())

    order = ["Alpha", "Beta", "Gamma", "Alpha", "Beta", first]
    t0 = time.monotonic()
    for name in order:
        page.get_by_text(name, exact=True).first.click()
    logger.info("step switch_tabs: %d switches in %.2fs", len(order), time.monotonic() - t0)

    clicking = False
    assert len(held) == 1, f"{len(held)} builds out at once: {sent}"
    held[0].continue_()

    # The seeded pipeline is on the first hypothesis; the others are empty.
    node(page, "function", "smoke_double").wait_for(timeout=STEP_TIMEOUT_MS)
    page.wait_for_timeout(SETTLE_MS)  # anything still queued would be sent by now
    logger.info("step switch_tabs: canvas requests sent: %s", sent)

    assert len(sent) <= 2, (
        f"{len(order)} quick tab switches sent {len(sent)} canvas builds: {sent}\n"
        + server_log_lines(server, r"get_pipeline|canvas refresh")
    )
    assert "stood in for" in server_log_lines(server, r"canvas refresh #"), server_log_lines(
        server, r"canvas refresh #"
    )
    for kind, label in (("variable", "SmokeRaw"), ("variable", "SmokeOut")):
        assert node(page, kind, label).is_visible(), f"{kind} {label} not on the canvas"
    assert page.smoke_errors == [], page.smoke_errors
