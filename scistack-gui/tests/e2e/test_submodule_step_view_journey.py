"""A submodule's bar, its "why" line and its Step view, in a real browser
(.claude/plan-submodule-step-view.md).

The user: "A submodule was red and I couldn't tell why. And there were 44
records in the output variables and I couldn't easily tell the status of each."
Here ``sv_double`` and ``sv_check`` (which raises at subject 3) sit in one.
"""

from __future__ import annotations

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from playwright.sync_api import expect  # noqa: E402

from gui_e2e import (  # noqa: E402,F401
    STEP_TIMEOUT_MS, api_get, api_post, fit_view, gui_server, node, open_canvas, page, screenshot, seed,
)
from test_step_view_journey import MODULE, SEED  # noqa: E402

# One more step, outside the submodule, that reads what comes out of it. The
# plot step reads SvMid, which would make it an output too: left out.
MODULE = MODULE + """
class SvEnd(BaseVariable):
    pass


def sv_after(checked):
    return checked + 1.0
"""
_PLOT = 'for_each(plot_sv, {{"signal": SvMid, "path": shared}}, subject=[])'
assert _PLOT in SEED
SEED = SEED.replace(_PLOT, 'for_each(sv_after, {{"checked": SvOut}}, [SvEnd], subject=[])').replace(
    "import SvMid,", "import SvEnd, SvMid,").replace("sv_check, sv_double", "sv_after, sv_check, sv_double")


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("substepview")
    (project / "sv_steps.py").write_text(MODULE)
    db = project / "sv.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "sv_steps.py")]) as srv:
        graph = api_get(srv, "pipeline")
        ids = {n["data"]["label"]: n["id"] for n in graph["nodes"]}
        api_post(srv, "pipelines/main/extract", {
            "name": "sub",
            "node_ids": [ids[x] for x in ("sv_double", "SvMid", "sv_check")],
        })
        yield srv


def _cells(page, variable: str) -> list[tuple[str, str]]:
    cells = page.locator(f'[data-testid="submodule-now"] td[data-variable="{variable}"]')
    cells.first.wait_for(timeout=STEP_TIMEOUT_MS)
    return [(c.get_attribute("data-state"), "".join(c.inner_text().split())) for c in cells.all()]


def _name(page, testid: str, text: str) -> None:
    page.get_by_test_id(testid).filter(has_text=text).wait_for(timeout=STEP_TIMEOUT_MS)


def test_why_it_is_red_every_record_and_each_step(page, server):  # noqa: F811
    open_canvas(page, server, min_nodes=2)
    fit_view(page)
    sub = page.locator('[data-testid="node-submodule"][data-label="sub"]')
    sub.wait_for(timeout=STEP_TIMEOUT_MS)
    # On the node: the bar and why, before anything is opened.
    tones = {b.get_attribute("data-tone"): b.get_attribute("data-count") for b in sub.locator("[data-tone]").all()}
    assert tones == {"ok": "2", "failed": "1"}
    why = sub.get_by_test_id("submodule-why")
    assert why.inner_text().startswith("sv_check: ✕ 1 failed")
    screenshot(page, server, "submodule_node")

    sub.click(button="right")
    page.get_by_role("button", name="Step view…").click()
    _name(page, "submodule-name", "sub")
    lines = page.get_by_test_id("submodule-step")
    assert [x.get_attribute("data-name") for x in lines.all()] == ["sv_double", "sv_check"]
    page.get_by_test_id("submodule-steps").get_by_text("latest run").first.wait_for(timeout=STEP_TIMEOUT_MS)
    # Every record that comes out, the failed one naming its step.
    assert _cells(page, "SvOut") == [("present", "✓"), ("present", "✓"), ("failed", "✕sv_check")]
    assert "sv_check" in page.get_by_test_id("starts-at").inner_text()
    screenshot(page, server, "submodule_view")

    # A count keeps its rows; the switch adds a column and changes no count.
    standing = page.get_by_test_id("submodule-now").get_by_test_id("step-standing")
    before = standing.inner_text()
    standing.locator('[data-standing="failed"]').click()
    page.wait_for_function("document.querySelectorAll('[data-testid=\"submodule-now\"] td[data-variable=\"SvOut\"]').length === 1")
    standing.locator('[data-standing="failed"]').click()
    assert page.locator('[data-testid="submodule-now"] td[data-variable="SvMid"]').count() == 0
    page.get_by_test_id("show-inside").check()
    assert [s for s, _t in _cells(page, "SvMid")] == ["present"] * 3
    assert standing.inner_text() == before


def test_a_step_opens_here_and_leads_back(page, server):  # noqa: F811
    open_canvas(page, server, min_nodes=2)
    fit_view(page)
    sub = page.locator('[data-testid="node-submodule"][data-label="sub"]')
    sub.get_by_test_id("submodule-why").click()
    page.locator('[data-testid="submodule-step"][data-name="sv_double"]').click()
    _name(page, "step-name", "sv_double")
    assert page.get_by_test_id("step-path").inner_text() == "1 of 2 in sub"
    assert page.get_by_test_id("step-not-on-canvas").count() == 0
    assert sub.is_visible()  # the canvas stayed
    page.get_by_test_id("step-next").click()
    _name(page, "step-name", "sv_check")
    # Its input leads to the step inside that made it.
    page.get_by_test_id("step-now").locator("th", has_text="SvMid").click()
    _name(page, "step-name", "sv_double")
    page.get_by_test_id("step-up").click()
    _name(page, "submodule-name", "sub")

    page.locator('[data-testid="submodule-step"][data-name="sv_check"]').click()
    page.get_by_test_id("open-on-canvas").click()
    node(page, "function", "sv_check").wait_for(timeout=STEP_TIMEOUT_MS)
    _name(page, "step-name", "sv_check")
    page.get_by_test_id("open-on-canvas").wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    assert "in the path through" in page.get_by_test_id("step-path").inner_text()
    screenshot(page, server, "submodule_step_on_canvas")


def test_an_input_made_in_a_submodule_opens_it(page, server):  # noqa: F811
    open_canvas(page, server, min_nodes=2)
    fit_view(page)
    node(page, "function", "sv_after").click(button="right")
    page.get_by_role("button", name="Step view…").click()
    page.get_by_test_id("step-now").locator("th", has_text="SvOut").click()
    _name(page, "submodule-name", "sub")
    page.get_by_test_id("step-came-from").click()
    _name(page, "step-name", "sv_after")
    # While the panel is open, a click on the submodule follows.
    page.locator('[data-testid="node-submodule"][data-label="sub"]').click(position={"x": 60, "y": 8})
    _name(page, "submodule-name", "sub")


def test_a_level_set_on_one_tab_stays_on_that_tab(page, server):  # noqa: F811
    """.claude/plan-per-tab-step-settings.md: one submodule, two tabs."""
    other = api_post(server, "hypotheses", {"name": "Other tab"})["pipeline_id"]
    main = next(h["name"] for h in api_get(server, "hypotheses")["hypotheses"] if h["pipeline_id"] == "main")
    sub_id = next(p["pipeline_id"] for p in api_get(server, "pipelines")["pipelines"] if p["name"] == "sub")
    api_post(server, f"pipelines/{other}/uses", {"child_pipeline_id": sub_id})
    open_canvas(page, server, min_nodes=2)

    def subject_box(tab: str):
        page.get_by_text(tab, exact=True).first.click()
        sub = page.locator('[data-testid="node-submodule"][data-label="sub"]')
        sub.wait_for(timeout=STEP_TIMEOUT_MS)
        fit_view(page)
        sub.dblclick(position={"x": 60, "y": 8})
        step = node(page, "function", "sv_double")
        step.wait_for(timeout=STEP_TIMEOUT_MS)
        fit_view(page)
        step.click(position={"x": 40, "y": 8})  # the header: the counts open the Data window
        page.get_by_test_id("settings-tab").filter(has_text=f"apply to the {tab} tab only").wait_for(
            timeout=STEP_TIMEOUT_MS)
        return page.get_by_role("checkbox", name="subject", exact=True)

    box = subject_box("Other tab")
    expect(box).to_be_checked()
    with page.expect_response(lambda r: r.url.endswith("/config") and r.request.method == "PUT") as saved:
        box.click()
    assert saved.value.ok
    expect(box).not_to_be_checked()
    expect(subject_box(main)).to_be_checked()  # the first tab keeps its automatic level
    expect(subject_box("Other tab")).not_to_be_checked()
    screenshot(page, server, "settings_per_tab")
