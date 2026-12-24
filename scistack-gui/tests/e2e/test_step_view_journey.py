"""The step view below the canvas, in a real browser (.claude/plan-step-view.md).

Two steps: ``sv_double`` (SvRaw -> SvMid) and ``sv_check`` (SvMid -> SvOut),
which raises at subject 3. The user opens a step, reads what its last run did
and how it stands now, walks to its neighbours, and sees the view open by
itself after a run.
"""

from __future__ import annotations

import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, fit_view, gui_server, node, open_canvas, page, run, screenshot, seed  # noqa: E402,F401

MODULE = textwrap.dedent(
    '''
    import numpy as np

    from scidb import BaseVariable


    class SvRaw(BaseVariable):
        pass


    class SvMid(BaseVariable):
        pass


    class SvOut(BaseVariable):
        pass


    def sv_double(signal):
        return np.asarray(signal, dtype=float) * 2.0


    def sv_check(signal):
        if signal[0] > 5:
            raise ValueError("too big")
        return signal + 1.0
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from sv_steps import SvMid, SvOut, SvRaw, sv_check, sv_double

    db = configure_database({db!r}, ["subject"])
    for s in ("1", "2", "3"):
        SvRaw.save(np.arange(5.0) + float(s), subject=s)
    for_each(sv_double, {{"signal": SvRaw}}, [SvMid], subject=[])
    for_each(sv_check, {{"signal": SvMid}}, [SvOut], subject=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("stepview")
    (project / "sv_steps.py").write_text(MODULE)
    db = project / "sv.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "sv_steps.py")]) as srv:
        yield srv


def _open(page, label: str) -> None:
    node(page, "function", label).click(button="right")
    page.get_by_role("button", name="Step view…").click()
    page.get_by_test_id("step-last-run-body").wait_for(timeout=STEP_TIMEOUT_MS)


def _name(page, label: str) -> None:
    page.get_by_test_id("step-name").filter(has_text=label).wait_for(timeout=STEP_TIMEOUT_MS)


def _cells(page, variable: str) -> list[str]:
    cells = page.locator(f'[data-testid="step-now"] td[data-variable="{variable}"]')
    cells.first.wait_for(timeout=STEP_TIMEOUT_MS)
    return [cells.nth(i).get_attribute("data-state") for i in range(cells.count())]


def test_last_run_and_now_side_by_side_and_walking_the_pipeline(page, server):
    open_canvas(page, server)
    _open(page, "sv_check")
    failed = page.get_by_test_id("run-not-produced")
    assert "too big" in failed.inner_text() and "subject=3" in failed.inner_text()
    assert _cells(page, "SvMid") == ["present"] * 3
    assert _cells(page, "SvOut") == ["present", "present", "failed"]
    # The node's bar shows the same three locations.
    bar = node(page, "function", "sv_check").get_by_test_id("coverage-bar")
    parts = bar.locator("div")
    assert [(parts.nth(i).get_attribute("data-tone"), parts.nth(i).get_attribute("data-count"))
            for i in range(parts.count())] == [("ok", "2"), ("failed", "1")]
    screenshot(page, server, "step_view_failed_step")

    # Its input leads to the step that made it.
    page.get_by_test_id("step-now").locator("th", has_text="SvMid").click()
    _name(page, "sv_double")
    assert _cells(page, "SvRaw") == ["present"] * 3
    # An input no step made says so.
    page.get_by_test_id("step-now").locator("th", has_text="SvRaw").click()
    assert "saved by hand" in page.get_by_test_id("step-input-source").inner_text()
    # The arrow goes on in pipeline order, and a click on the canvas is followed.
    assert page.get_by_test_id("step-prev").is_disabled()
    page.get_by_test_id("step-next").click()
    _name(page, "sv_check")
    fit_view(page)  # the arrow centred sv_check; the other node may be out of sight
    node(page, "function", "sv_double").click()
    _name(page, "sv_double")
    assert page.smoke_errors == [], page.smoke_errors


def test_the_step_view_opens_after_a_run(page, server):
    # Registered after the fixture's own script, so it wins: every-run on.
    page.add_init_script("try { localStorage.setItem('scistack.runReport.autoOpen', 'on') } catch (e) {}")
    open_canvas(page, server)
    assert page.get_by_test_id("step-view").count() == 0
    run(page, server, "sv_check")
    page.get_by_test_id("step-last-run-body").wait_for(timeout=STEP_TIMEOUT_MS)
    _name(page, "sv_check")
    # This run's failure, with its traceback, and the badge leads here too.
    last = page.get_by_test_id("step-last-run")
    last.get_by_text("ValueError").first.wait_for(timeout=STEP_TIMEOUT_MS)
    assert "too big" in last.inner_text()
    screenshot(page, server, "step_view_after_run")
    assert page.smoke_errors == [], page.smoke_errors


def test_a_run_of_several_steps_opens_on_its_summary(page, server):
    page.add_init_script("try { localStorage.setItem('scistack.runReport.autoOpen', 'on') } catch (e) {}")
    open_canvas(page, server)
    node(page, "function", "sv_check").click(button="right")
    page.get_by_role("button", name="Run until here").click()
    page.get_by_role("button", name="▶ Run", exact=True).last.click()  # the plan dialog
    rows = page.get_by_test_id("run-summary-row")
    rows.nth(1).wait_for(timeout=STEP_TIMEOUT_MS)
    texts = [rows.nth(i).inner_text() for i in range(rows.count())]
    assert len(texts) == 2 and "sv_double" in texts[0] and "sv_check" in texts[1], texts
    assert "1 failed" in texts[1], texts
    screenshot(page, server, "step_view_run_summary")
    # A line opens its step on that run, and the summary is one click back.
    rows.nth(1).click()
    _name(page, "sv_check")
    page.get_by_test_id("step-last-run-body").wait_for(timeout=STEP_TIMEOUT_MS)
    page.get_by_role("button", name="Run summary").click()
    rows.nth(1).wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.smoke_errors == [], page.smoke_errors
