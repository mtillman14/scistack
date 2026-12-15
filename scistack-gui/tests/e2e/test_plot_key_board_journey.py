"""The key board in a real browser (.claude/plan-plot-studio-key-board.md).

One place says where each key goes: Separate figures and Separate panels
(the whole figure), Separate lines and Averaged together (the selected
layer). The journey is the one scistack-debug.log (2026-12-14) took 18
configurations to make across three controls: choose the figures, then what
a line is, then what is averaged; here each is one move, and each move says
what it will draw before it is made.

KneeAngle = sin(linspace(0, 3, 20)) + 10*subject_index + session_index +
0.1*trial_index, so a line's first sample is worked out by hand. Opt-in like
every e2e test (gui_e2e.py). Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_key_board_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import BOARD_JS, STEP_TIMEOUT_MS, board, board_move, gui_server, node, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

log = logging.getLogger(__name__)

MODULE = textwrap.dedent(
    '''
    from scidb import BaseVariable


    class KneeAngle(BaseVariable):
        pass


    class KneeTwice(BaseVariable):
        pass


    # One step, so KneeAngle is a node of the pipeline canvas.
    def knee_twice(angle):
        import numpy as np

        return np.asarray(angle, dtype=float) * 2
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from board_steps import KneeAngle, KneeTwice, knee_twice

    db = configure_database({db!r}, ["subject", "session", "trial"])
    for i, s in enumerate(("1", "2")):
        for j, e in enumerate(("post", "pre")):
            for k, t in enumerate(("1", "2", "3")):
                KneeAngle.save(np.sin(np.linspace(0, 3, 20)) + 10.0 * i + j + 0.1 * k, subject=s, session=e, trial=t)
    for_each(knee_twice, {{"angle": KneeAngle}}, [KneeTwice], subject=[], session=[], trial=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("board")
    (project / "board_steps.py").write_text(MODULE)
    db = project / "board.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "board_steps.py")]) as srv:
        yield srv


#: The board, the controls it replaced, and the figure, as the browser has them.
DOM = """() => {
  const q = id => document.querySelector(`[data-testid="${id}"]`)
  const top = el => (el ? Math.round(el.getBoundingClientRect().top) : null)
  const plot = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)[0]
  return {
    board: __BOARD__,
    tops: { board: top(q('key-board')), tabs: top(q('rail-tab-layers')), layers: top(q('layers-list-section')) },
    replaced: ['one-figure-per', 'figure-level-select', 'layer-group-by', 'panel-keys'].filter(id => q(id)),
    status: q('board-status') ? q('board-status').textContent.trim() : null,
    targets: [...document.querySelectorAll('[data-testid="board-target"]')].map(t => [t.dataset.row, t.dataset.available === '1', t.textContent.trim()]),
    figure: plot && plot.data ? {
      lines: plot.data.filter(t => t.type === 'scatter' && (t.mode || '').includes('lines') && t.y && t.y.length === 20)
        .map(t => ({ first: Math.round(t.y[0] * 1000) / 1000, axis: t.yaxis || 'y' })),
    } : null,
    members: [...document.querySelectorAll('[data-testid="board-member"]')].map(m => ({
      title: m.querySelector('summary').textContent.trim(),
      rows: [...m.querySelectorAll('tbody tr')].map(tr => [...tr.children].map(td => td.textContent.trim())),
    })),
  }
}""".replace("__BOARD__", BOARD_JS)


def dom(page, server, step: str) -> dict:
    seen = page.evaluate(DOM)
    screenshot(page, server, f"board-{step}")
    log.info("[board dom] %s: %s", step, json.dumps(seen))
    return seen


def wait(page, condition: str) -> None:
    try:
        page.wait_for_function(f"(js) => {{ const d = eval(js)(); return {condition} }}", arg=DOM, timeout=30_000)
    except Exception as exc:
        raise AssertionError(f"never true: {condition}\ndom: {json.dumps(page.evaluate(DOM))}") from exc


def _body(response) -> dict:
    assert response.status == 200, response.text()[:2000]
    body = response.json()
    assert body.get("ok") is True, body.get("error")
    return body


def _firsts(seen: dict) -> list[float]:
    return sorted(line["first"] for line in seen["figure"]["lines"])


def test_three_moves_reach_the_figure_and_each_says_what_it_will_draw(page, server):
    page.on("console", lambda m: "[Plot Studio]" in m.text and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure && d.board && !d.board.pending")
    seen = dom(page, server, "1-opened")

    # One board, above the tabs; the three controls it replaced are gone.
    assert seen["replaced"] == [], seen["replaced"]
    assert seen["tops"]["tabs"] < seen["tops"]["board"] < seen["tops"]["layers"], seen["tops"]
    rows = seen["board"]["rows"]
    assert sorted(k for row in rows.values() for k in row) == ["session", "subject", "trial"], "every key is on the board, once"
    assert seen["board"]["order"] == ["subject", "session", "trial"]

    # (1) The figures: one per subject. Each key goes where it is put; no
    # other key moves with it.
    board_move(page, "subject", "figure")
    board_move(page, "session", "mark")
    board_move(page, "trial", "mark")
    wait(page, "d.board.rows.figure.join() === 'subject' && d.board.rows.mark.join() === 'session,trial'")
    seen = dom(page, server, "2-per-subject")
    assert seen["board"]["counts"] == {
        "figure": "2 figures", "panel": "1 panel per figure", "mark": "6 lines per panel", "average": "nothing averaged",
    }, seen["board"]["counts"]
    wait(page, "d.figure.lines.length === 6")
    assert _firsts(dom(page, server, "2b-six-lines")) == [0.0, 0.1, 0.2, 1.0, 1.1, 1.2], "subject 1: every record a line"

    # (2) Before the move: holding trial, every other row says what it would
    # draw. Averaging it leaves a line per session, the mean of 3 records.
    page.locator('[data-testid="board-chip"][data-key="trial"]').click()
    wait(page, "d.targets.length === 3")
    targets = {row: (ok, text) for row, ok, text in dom(page, server, "3-holding-trial")["targets"]}
    assert targets == {
        "figure": (True, "→ 6 figures"), "panel": (True, "→ 3 panels per figure"), "average": (True, "→ 3 records per line"),
    }, targets
    # The whole result of a row, under the board, while the pointer is on it.
    page.locator('[data-testid="board-row"][data-row="panel"]').hover()
    wait(page, "d.status.startsWith('trial → Separate panels: 2 figures × 3 panels × 2 lines, in every layer')")
    page.locator('[data-testid="board-row"][data-row="average"]').hover()
    wait(page, "d.status === 'trial → Averaged together: 2 figures × 1 panel × 2 lines, 3 records each.'")
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        page.locator('[data-testid="board-target"][data-row="average"]').click()
    sent = json.loads(resolved.value.request.post_data)["spec"]
    assert sent["figure_by"] == ["subject"] and sent["layers"][0]["group_by"] == ["subject", "session"], sent
    assert _body(resolved.value)["figure_count"] == 2
    wait(page, "!d.board.pending && d.board.rows.average.join() === 'trial' && d.figure.lines.length === 2")
    seen = dom(page, server, "4-trial-averaged")
    assert seen["status"] == "Now: 2 figures × 1 panel × 2 lines, 3 records each."
    assert seen["board"]["counts"]["mark"] == "2 lines per panel"
    assert seen["board"]["counts"]["average"] == "3 records per line"
    # Subject 1: post = mean(0, 0.1, 0.2), pre = mean(1, 1.1, 1.2).
    assert _firsts(seen) == [0.1, 1.1]

    # (3) "What is in each line?": the records each line averages.
    page.get_by_test_id("board-inspect").click()
    wait(page, "d.members.length === 2")
    members = dom(page, server, "5-members")["members"]
    assert [m["title"] for m in members] == ["session post: mean of 3 records", "session pre: mean of 3 records"]
    assert all(m["rows"] == [["1"], ["2"], ["3"]] for m in members), members
    page.get_by_test_id("board-inspect").click()

    # (4) By drag and drop: session becomes a panel each, for every layer.
    chip = page.locator('[data-testid="board-chip"][data-key="session"]')
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        chip.drag_to(page.locator('[data-testid="board-row"][data-row="panel"]'))
    sent = json.loads(resolved.value.request.post_data)["spec"]
    assert sent["roles"] == {"session": "facet"}, (sent["roles"], sent["figure_by"])
    wait(page, "!d.board.pending && d.board.rows.panel.join() === 'session' && d.figure.lines.length === 2")
    seen = dom(page, server, "6-session-panels")
    assert seen["board"]["counts"]["panel"] == "2 panels per figure"
    assert seen["board"]["counts"]["mark"] == "1 line per panel"
    assert len({line["axis"] for line in seen["figure"]["lines"]}) == 2, "a panel each"
    assert _firsts(seen) == [0.1, 1.1]
