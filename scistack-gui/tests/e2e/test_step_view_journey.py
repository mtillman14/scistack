"""The step view below the canvas, in a real browser (.claude/plan-step-view.md).

Two steps: ``sv_double`` (SvRaw -> SvMid) and ``sv_check`` (SvMid -> SvOut),
which raises at subject 3. The user opens a step, reads what its last run did
(The Diff) and how it stands now, filters the table by both, walks the path
through the step they clicked, and sees the view open by itself after a run.
"""

from __future__ import annotations

import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from playwright.sync_api import expect  # noqa: E402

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


    def plot_sv(signal, path):
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt

        fig, ax = plt.subplots()
        ax.plot(signal)
        return fig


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
    from scidb import PathOutput, configure_database, for_each
    from sv_steps import SvMid, SvOut, SvRaw, plot_sv, sv_check, sv_double

    db = configure_database({db!r}, ["subject"])
    for s in ("1", "2", "3"):
        SvRaw.save(np.arange(5.0) + float(s), subject=s)
    for_each(sv_double, {{"signal": SvRaw}}, [SvMid], subject=[])
    for_each(sv_check, {{"signal": SvMid}}, [SvOut], subject=[])
    shared = PathOutput({project!r} + "/all.png", name="sv")
    for_each(plot_sv, {{"signal": SvMid, "path": shared}}, subject=[])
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


def _outcomes(page) -> list[str]:
    cells = page.locator('[data-testid="step-now"] td[data-outcome]')
    return [cells.nth(i).get_attribute("data-outcome") for i in range(cells.count())]


def _tile(page, which: str, tile: str):
    return page.get_by_test_id(which).locator(f'[data-tile="{tile}"]')


def test_the_diff_tiles_filter_the_table(page, server):
    open_canvas(page, server)
    _open(page, "sv_check")
    assert _cells(page, "SvOut") == ["present", "present", "failed"]
    assert page.get_by_test_id("diff-title").inner_text() == "The Diff: Latest Run"
    # Every combination is in one tile, 0 or not, and all start on.
    tiles = page.get_by_test_id("diff-tiles").locator("[data-tile]")
    counts = {tiles.nth(i).get_attribute("data-tile"): tiles.nth(i).get_attribute("data-count") for i in range(tiles.count())}
    assert len(counts) == 9 and counts["new"] == "2" and counts["error"] == "1", counts
    assert {v for k, v in counts.items() if k not in ("new", "error")} == {"0"}, counts
    assert all(tiles.nth(i).get_attribute("aria-pressed") == "true" for i in range(tiles.count()))
    assert page.get_by_test_id("diff-total").inner_text() == "Total: 3 combos"
    assert _outcomes(page) == ["new", "new", "error"]
    # The row gives the message; the old verdict line and its buttons are gone.
    assert "too big" in page.locator('[data-testid="step-now"] td[data-outcome="error"]').inner_text()
    assert page.get_by_test_id("step-now-verdict").count() == 0
    screenshot(page, server, "step_view_tiles")
    # Only the failure: hide all, then one part of its tile.
    page.get_by_test_id("diff-tiles-all").click()
    page.get_by_text("No location matches the filter.").wait_for(timeout=STEP_TIMEOUT_MS)
    assert _outcomes(page) == []
    part = page.get_by_test_id("diff-tiles").locator('[data-part="error/user_code"]')
    assert part.inner_text() == "1 User Code Error"
    part.click()
    assert _outcomes(page) == ["error"]
    # The title switches all its parts: off, then on.
    _tile(page, "diff-tiles", "error").click()
    assert _outcomes(page) == []
    _tile(page, "diff-tiles", "error").click()
    assert _outcomes(page) == ["error"]
    # Nothing here replaced a result.
    page.get_by_test_id("diff-tiles-only").click()
    assert _outcomes(page) == []
    page.get_by_test_id("diff-tiles-all").click()
    _tile(page, "diff-tiles", "error").click()
    screenshot(page, server, "step_view_only_failures")
    # Today's states filter the same rows: a row needs one of its own on.
    now = page.get_by_test_id("step-standing")
    assert now.inner_text() == "2 of 3 up to date · ✕ 1 failed (User Code Error)"
    page.get_by_test_id("diff-tiles-all").click()  # some are on: hides all
    page.get_by_test_id("diff-tiles-all").click()
    now.locator('[data-standing="failed"]').click()
    assert _outcomes(page) == ["error"]
    now.locator('[data-standing="failed"]').click()
    assert len(_outcomes(page)) == 3
    # A row says in full what the run did there.
    page.locator('[data-testid="step-now"] td[data-outcome="error"]').click()
    assert "too big" in page.get_by_test_id("run-pane").inner_text()
    # The input's column names the argument it feeds.
    assert page.get_by_test_id("input-feeds").inner_text().strip() == "signal"
    page.get_by_test_id("diff-tiles-all").click()  # some are on: hides all
    page.get_by_test_id("diff-tiles-all").click()
    assert len(_outcomes(page)) == 3
    # What it read, wrote and was set to: one aligned line each.
    page.get_by_text("Inputs, outputs and settings of this run").click()
    assert "SvMid" in page.get_by_test_id("run-report-input").inner_text()
    assert "SvOut" in page.get_by_test_id("run-report-output").inner_text()
    assert "at default" in page.get_by_test_id("run-report-defaults").inner_text()
    page.get_by_test_id("run-report-defaults").scroll_into_view_if_needed()
    screenshot(page, server, "step_view_details")
    # An input's name opens its data: one table, named and typed columns.
    page.get_by_test_id("run-report-input").get_by_role("button", name="SvMid").click()
    head = page.locator('th[data-column="SvMid"]')
    head.wait_for(timeout=STEP_TIMEOUT_MS)
    assert head.inner_text().split("\n") == ["SvMid", "DOUBLE[]"]
    screenshot(page, server, "data_preview_one_table")
    assert page.smoke_errors == [], page.smoke_errors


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
    # The arrows walk the path of the step that was opened; a click on the
    # canvas starts the path through the clicked one.
    assert page.get_by_test_id("step-path").inner_text() == "1 of 2 in the path through sv_check"
    assert page.get_by_test_id("step-prev").is_disabled()
    page.get_by_test_id("step-next").click()
    _name(page, "sv_check")
    fit_view(page)  # the arrow centred sv_check; the other node may be out of sight
    node(page, "function", "sv_double").click()
    _name(page, "sv_double")
    assert page.get_by_test_id("step-path").inner_text() == "1 of 3 in the path through sv_double"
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


def test_a_plot_step(page, server):
    """Its figures are files: what drew them, what they are called, and that
    three of them went to one (user, 2026-12-26)."""
    open_canvas(page, server)
    _open(page, "plot_sv")
    page.get_by_test_id("figure-file").first.wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.get_by_test_id("step-figures-per").inner_text() == "One figure per: subject"
    assert page.get_by_test_id("step-shared-files").inner_text() == (
        "⚠ 3 figures are saved to 1 file, so each subject overwrites the last. "
        "Add {subject} to the file name, or draw one figure of everything."
    )
    now = page.get_by_test_id("step-now")
    assert now.get_by_text("Figure_sv").count() == 0 and now.locator("th", has_text="Figure").count() == 1
    files = page.get_by_test_id("figure-file")
    assert [files.nth(i).get_attribute("data-file-state") for i in range(3)] == ["overwritten", "overwritten", "ok"]
    assert "Drawn for the first time" in _tile(page, "diff-tiles", "new").inner_text()
    assert page.get_by_test_id("diff-tiles-only").inner_text() == "Picture changed"
    page.get_by_test_id("figure-file").last.scroll_into_view_if_needed()
    screenshot(page, server, "step_view_plot")
    with page.expect_popup() as figure:
        files.nth(2).get_by_role("button", name="Open").click()
    assert "all.png" in figure.value.url
    assert page.smoke_errors == [], page.smoke_errors


def test_a_chip_and_the_steps_tab_open_the_step_view_on_their_rows(page, server):
    """A function node leads to the Step view, never the Data view
    (.claude/plan-function-nodes-step-view.md)."""
    open_canvas(page, server)
    step = node(page, "function", "sv_check")
    step.click(button="right")
    page.get_by_role("button", name="Step view…").wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.get_by_role("button", name="Data view").count() == 0
    page.keyboard.press("Escape")

    chip = step.get_by_test_id("verdict-chip")
    assert "1 failed" in chip.inner_text()
    chip.dispatch_event("click")
    _name(page, "sv_check")
    assert _cells(page, "SvOut") == ["failed"], "only what the chip counts"
    page.get_by_test_id("diff-tiles").wait_for(timeout=STEP_TIMEOUT_MS)
    expect(page.locator('[data-testid="step-now"] td[data-variable="SvOut"]')).to_be_in_viewport()
    failed = page.locator('[data-standing="failed"]')
    assert failed.get_attribute("aria-pressed") == "true"
    screenshot(page, server, "step_view_from_chip")
    failed.click()
    assert _cells(page, "SvOut") == ["present", "present", "failed"]
    # The same chip again, with the view already open: filtered again.
    chip.dispatch_event("click")
    page.locator('[data-standing="failed"][aria-pressed="true"]').wait_for(timeout=STEP_TIMEOUT_MS)
    assert _cells(page, "SvOut") == ["failed"]

    # The left panel: a step, then a variable listed under it.
    page.get_by_test_id("step-view").get_by_title("Close", exact=True).click()
    panel = page.get_by_test_id("side-panel")
    panel.get_by_role("tab", name="Steps").click()
    panel.get_by_text("sv_check", exact=True).click()
    _name(page, "sv_check")
    assert _cells(page, "SvOut") == ["failed"]
    panel.get_by_text("sv_double", exact=True).click()
    _name(page, "sv_double")
    assert _cells(page, "SvMid") == ["present"] * 3
    assert page.get_by_test_id("data-view").count() == 0
    panel.locator("div", has=page.get_by_text("sv_check", exact=True)).last.get_by_text("▸").click()
    panel.get_by_text("SvOut", exact=False).last.click()
    page.get_by_test_id("data-view").wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.smoke_errors == []
