"""Shared helpers for the browser tests (opt-in: needs Playwright).

``pip install playwright==<pin>`` (the pin: the ``e2e`` extra in
``scistack-gui/pyproject.toml``), then ``playwright install chromium``, then
``pytest scistack-gui/tests/e2e -v -rs``. Without Playwright every test here
skips. In the devcontainer, Chromium comes with the image
(``.devcontainer/Dockerfile``, ``PLAYWRIGHT_BROWSERS_PATH=/ms-playwright``):
its firewall blocks ``playwright install`` at run time. Each server runs on a free, non-default port; the page's WebSocket
follows it (``frontend/src/hooks/wsUrl.ts``).

Selectors are ``data-testid`` attributes (grug follow-up 12), so wording
changes in the GUI do not break these tests. Every step logs what it waits
on, so a failure names its step; the server's own log is in the project
folder (``server.log``) and is named in assertion messages.
"""

from __future__ import annotations

import json
import logging
import socket
import subprocess
import sys
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path

import pytest

try:  # the test modules skip themselves when it is missing
    from playwright import sync_api
except ImportError:  # pragma: no cover - opt-in dependency
    sync_api = None

logger = logging.getLogger("gui_e2e")

STEP_TIMEOUT_MS = 60_000


def free_port() -> int:
    """A port nothing is listening on, never the default 8765."""
    while True:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        if port != 8765:
            return port


def wait_http(url: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as r:
                if r.status == 200:
                    return
        except OSError as exc:  # not listening yet
            last = exc
        time.sleep(0.25)
    raise TimeoutError(f"server never answered {url}: {last}")


def seed(project: Path, script: str) -> None:
    """Run a seeding script in its own process (it must print SEEDED)."""
    t0 = time.monotonic()
    out = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=300, cwd=project
    )
    assert "SEEDED" in out.stdout, out.stderr[-3000:]
    logger.info("seeded %s in %.1fs", project, time.monotonic() - t0)


@contextmanager
def gui_server(project: Path, args: list[str]):
    """``python -m scistack_gui <args> --port <free> --no-browser`` in *project*."""
    port = free_port()
    url = f"http://127.0.0.1:{port}/"
    log_path = project / "server.log"
    log = log_path.open("w")
    proc = subprocess.Popen(
        [sys.executable, "-m", "scistack_gui", *args, "--port", str(port), "--no-browser"],
        cwd=project,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    try:
        t0 = time.monotonic()
        wait_http(url, timeout=120)
        logger.info("server up on %s in %.1fs (log: %s)", url, time.monotonic() - t0, log_path)
        yield {"project": project, "log": log_path, "url": url}
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()


def make_page():
    """Generator behind the ``page`` fixture (below): a Chromium page
    that records uncaught page errors and WebSocket frames (``page.smoke_errors``,
    ``page.smoke_frames``)."""
    with sync_api.sync_playwright() as pw:
        browser = pw.chromium.launch()
        pg = browser.new_page()
        # The Run report opens by itself when ANY run finishes (issue #17) and
        # floats over the right of the canvas. A run started by one test can
        # finish while the next test's page is connected (the server is per
        # module), so every page starts with auto-open off; a test of the
        # report itself turns it back on. Key: runReportTypes.AUTO_OPEN_STORAGE_KEY.
        pg.add_init_script(
            "try { localStorage.setItem('scistack.runReport.autoOpen', 'off') } catch (e) {}"
        )
        errors: list[str] = []
        frames: list[dict] = []
        pg.on("pageerror", lambda exc: errors.append(str(exc)))

        def on_ws(ws):
            def on_frame(payload):
                try:
                    frames.append(json.loads(payload))
                except (TypeError, ValueError):
                    pass

            ws.on("framereceived", on_frame)

        pg.on("websocket", on_ws)
        pg.set_default_timeout(STEP_TIMEOUT_MS)
        pg.smoke_errors = errors  # type: ignore[attr-defined]
        pg.smoke_frames = frames  # type: ignore[attr-defined]
        # Canvas builds still out (wait_canvas_settled).
        out: set = set()
        pg.smoke_canvas_out = out  # type: ignore[attr-defined]

        def _canvas(r) -> bool:
            return "/api/pipeline?" in r.url or r.url.endswith("/api/pipeline")

        pg.on("request", lambda r: out.add(r) if _canvas(r) else None)
        pg.on("requestfinished", lambda r: out.discard(r))
        pg.on("requestfailed", lambda r: out.discard(r))
        # The last plot asked for (plot_reply).
        pg.smoke_plot_asked = None  # type: ignore[attr-defined]

        def _on_plot(r) -> None:
            if "/api/plot/resolve" in r.url:
                pg.smoke_plot_asked = _plot_spec(r)  # type: ignore[attr-defined]

        pg.on("request", _on_plot)
        try:
            yield pg
        finally:
            if errors:
                logger.error("page errors: %s", errors)
            browser.close()


def open_canvas(page, server, min_nodes: int = 3) -> None:
    logger.info("step open_canvas: %s, waiting for >=%d canvas nodes", server["url"], min_nodes)
    page.goto(server["url"])
    page.wait_for_function(
        f"document.querySelectorAll('.react-flow__node').length >= {min_nodes}"
    )
    dismiss_graph_notice(page)


def pipeline_tab(page, name: str):
    """The tab strip's tab: a pipeline's name is also on its card in the
    Pipelines list, so not found by text."""
    return page.locator(f'[data-testid="pipeline-tab"][data-label="{name}"]')


def answer(page, text: str) -> None:
    """Type into the app's own question dialog (dialogs.tsx askText)."""
    page.get_by_role("textbox").last.fill(text)
    page.get_by_role("button", name="OK", exact=True).click()


def new_pipeline(page, name: str) -> None:
    """From the start screen, which a brand-new project opens on, to a canvas."""
    page.get_by_test_id("start-screen").get_by_test_id("pipeline-new").click()
    answer(page, name)
    page.wait_for_function("document.querySelector('.react-flow__pane') !== null")


def open_tab(page, name: str) -> None:
    pipeline_tab(page, name).get_by_text(name, exact=True).click()


#: How long open_canvas waits for the one-time graph notice before deciding
#: there is none.
NOTICE_WAIT_MS = 3_000


def wait_canvas_settled(page, quiet_ms: int = 1_000, timeout_s: float = STEP_TIMEOUT_MS / 1000) -> None:
    """Until no canvas build has been out for *quiet_ms*: a run's refresh
    lands some time after ``run_done``, later on a slow CI machine."""
    out = getattr(page, "smoke_canvas_out", None)
    if out is None:
        return
    deadline = time.monotonic() + timeout_s
    quiet_since = time.monotonic()
    while time.monotonic() < deadline:
        if out:
            quiet_since = time.monotonic()
        elif (time.monotonic() - quiet_since) * 1000 >= quiet_ms:
            return
        page.wait_for_timeout(100)
    logger.warning("wait_canvas_settled: %d canvas build(s) still out after %.0fs", len(out), timeout_s)


def dismiss_graph_notice(page) -> bool:
    """Close the modal graph notice (PipelineDAG's GraphWarnings: "Added from
    recorded runs" / "Nodes are wired the same") if it shows. A fresh
    project's first load adopts recorded steps onto the canvas and says so
    once; the overlay covers the whole page until "Got it".

    It waits for the canvas to finish refreshing first: the notice comes with
    a refresh, and a fixed wait missed it on CI (v0.4.71, the custom plot
    journey's right-click landed on the notice)."""
    wait_canvas_settled(page)
    button = page.get_by_role("button", name="Got it", exact=True)
    try:
        button.wait_for(state="visible", timeout=NOTICE_WAIT_MS)
    except Exception:
        return False
    title = page.get_by_text("Added from recorded runs").or_(page.get_by_text("wired the same")).first
    logger.info("step dismiss_graph_notice: %s", title.inner_text() if title.count() else "(untitled)")
    button.click()
    button.wait_for(state="detached")
    return True


def node(page, kind: str, label: str):
    """A canvas node by kind (``function``/``variable``) and label."""
    return page.locator(f'[data-testid="node-{kind}"][data-label="{label}"]').first


def select_node(node_loc) -> None:
    """Select a node, whatever the zoom. On a slow computer the canvas can be
    zoomed far out, and a click at a pixel offset opened the status popover
    instead of the settings (2026-12-26)."""
    node_loc.dispatch_event("click")


def wait_for_frame(page, kind: str, timeout_s: float = STEP_TIMEOUT_MS / 1000) -> dict | None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        hit = next((f for f in page.smoke_frames if f.get("type") == kind), None)
        if hit is not None:
            return hit
        page.wait_for_timeout(200)
    return None




#: How long a click may wait for its target to become clickable before the
#: test names what covers it (shorter than STEP_TIMEOUT_MS on purpose).
CLICK_TIMEOUT_MS = 15_000

_TOP_ELEMENT_JS = """
(el) => {
  const r = el.getBoundingClientRect();
  const top = document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2);
  if (!top) return 'nothing at the target point';
  const chain = [];
  for (let e = top; e && chain.length < 6; e = e.parentElement) {
    const id = e.getAttribute('data-testid');
    const cls = (e.className && typeof e.className === 'string') ? e.className : '';
    const st = e.getAttribute('style') || '';
    chain.push(`<${e.tagName.toLowerCase()}${id ? ' data-testid=' + id : ''}${cls ? ' class=' + cls : ''}${st ? ' style=' + st.slice(0, 160) : ''}>`);
  }
  return 'covered by: ' + chain.join(' < ') + '\\ntext: ' + (top.innerText || '').slice(0, 400);
}
"""


def screenshot(page, server, name: str) -> Path:
    """Save the page next to server.log and return the path."""
    path = Path(server["project"]) / f"{name}.png"
    try:
        page.screenshot(path=str(path), full_page=True)
    except Exception as exc:  # a diagnostic must never hide the real failure
        logger.warning("screenshot %s failed: %s", path, exc)
    return path


def click(page, server, locator, what: str, **kwargs) -> None:
    """``locator.click()``, but when something covers the target, fail naming
    the covering element (testid/class/style chain and its text) and save a
    screenshot, instead of a bare 60 s timeout."""
    logger.info("step click: %s", what)
    try:
        locator.click(timeout=CLICK_TIMEOUT_MS, **kwargs)
    except Exception as exc:
        try:
            cover = locator.evaluate(_TOP_ELEMENT_JS)
        except Exception as inner:
            cover = f"(could not inspect the target: {inner})"
        shot = screenshot(page, server, f"click-failed-{what.replace(' ', '-')}")
        raise AssertionError(
            f"could not click {what}: {type(exc).__name__}\n{cover}\n"
            f"screenshot: {shot}\nserver log: {server['log']}"
        ) from exc


def server_log_lines(server, pattern: str = r"ERROR|Traceback|Exception|\[plot\]|\[layers\]", last: int = 40) -> str:
    """The last *last* lines of the server log matching *pattern*: what a
    failure message carries so CI's own output says why, without the artifact."""
    import re

    try:
        lines = Path(server["log"]).read_text(errors="replace").splitlines()
    except OSError as exc:
        return f"(could not read {server['log']}: {exc})"
    matched = [line for line in lines if re.search(pattern, line)]
    return "\n".join(matched[-last:]) or "(no matching lines)"


def open_plot_studio(page, server, variable: str) -> None:
    """Click "Open Plot Studio →" for the selected variable and wait until the
    panel has LOADED (its Step by step / Advanced switch is drawn only then).

    On a timeout, fail with what the panel shows instead ("Loading…", "Could
    not open the plot panel: …", or why the variable cannot be plotted), the
    server's plot / error log lines and a screenshot. A CI run on 2026-12-09
    timed out on a bare `get_by_role("button", name="Advanced")` with nothing
    to say which of those it was."""
    t0 = time.monotonic()
    page.get_by_role("button", name="Open Plot Studio →").click()
    switch = page.get_by_role("group", name="View")
    try:
        switch.wait_for(timeout=60_000)
    except Exception as exc:
        shot = screenshot(page, server, f"plot-studio-not-loaded-{variable}")
        try:
            shown = page.evaluate("document.body.innerText").strip()[-1500:]
        except Exception as inner:
            shown = f"(could not read the page: {inner})"
        raise AssertionError(
            f"Plot Studio on {variable} never loaded in {time.monotonic() - t0:.0f}s: "
            f"{type(exc).__name__}\n--- page text (end) ---\n{shown}\n"
            f"--- server log (errors, [plot], [layers]) ---\n{server_log_lines(server)}\n"
            f"screenshot: {shot}\nserver log: {server['log']}"
        ) from exc
    logger.info("step open Plot Studio on %s: loaded in %.1fs", variable, time.monotonic() - t0)


def require_playwright() -> None:
    """Skip the calling test module without Playwright; FAIL instead when
    ``SCISTACK_E2E_REQUIRED`` is set (the CI gui-e2e job), so a broken install
    there can never pass as 'all skipped'."""
    import os

    if os.environ.get("SCISTACK_E2E_REQUIRED"):
        if sync_api is None:
            raise RuntimeError(
                "SCISTACK_E2E_REQUIRED is set but Playwright is not importable: "
                "pip install playwright && playwright install --with-deps chromium"
            )
        return
    pytest.importorskip("playwright.sync_api")


@pytest.fixture
def page():
    """The Chromium page each test drives. Test modules import it by name
    (``from gui_e2e import page``). It is not in a conftest.py: e2e/ has no
    ``__init__.py``, so a conftest here would be imported as the bare module
    ``conftest`` and shadow ``tests/conftest.py`` for every GUI test that
    does ``from conftest import RawSignal``."""
    yield from make_page()


# --- Journey helpers (the Best Player journeys) ------------------------------
# Gestures are named after what the user does. Each one waits for what the
# user would see (or for the server to have stored it, where the GUI does not
# show that) and logs how long it took, so a slow step shows in the CI log.


def api_get(server, path: str):
    with urllib.request.urlopen(server["url"] + "api/" + path, timeout=60) as r:
        return json.loads(r.read())


def api_post(server, path: str, body: dict):
    req = urllib.request.Request(
        server["url"] + "api/" + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def canvas_summary(server) -> dict:
    """What the canvas holds, as the server stores it: for failure messages."""
    try:
        p = api_get(server, "pipeline")
    except Exception as exc:  # a diagnostic must never hide the real failure
        return {"error": str(exc)}
    return {
        "nodes": [
            {"id": n["id"], "label": n["data"].get("label"), "run_state": n["data"].get("run_state")}
            for n in p["nodes"]
        ],
        "edges": [f'{e["source"]} -> {e["target"]}' for e in p["edges"]],
    }


def checkpoint(page, server, name: str, check) -> None:
    """Run *check* (returns a list of differences, [] when all is well),
    screenshot as ``<name>.png`` and log the outcome. On any difference, fail
    with the differences, the screenshot, the server log and the canvas."""
    t0 = time.monotonic()
    logger.info("[journey] %s: checking", name)
    diffs = check()
    shot = screenshot(page, server, name)
    if diffs:
        raise AssertionError(
            f"[journey] {name} failed:\n  " + "\n  ".join(map(str, diffs))
            + f"\nscreenshot: {shot}\nserver log: {server['log']}"
            + f"\ncanvas: {json.dumps(canvas_summary(server), indent=1)}"
        )
    logger.info("[journey] %s: ok in %.1fs (%s)", name, time.monotonic() - t0, shot)


def canvas_node(page, rf_type: str, text: str):
    """A canvas node by its React Flow type (``pathInputNode``,
    ``functionNode``, ``variableNode``) and visible text."""
    return page.locator(f".react-flow__node-{rf_type}").filter(has_text=text).first


def palette_tab(page, server, tab_id: str) -> None:
    """Open a palette tab. A node's settings panel replaces the palette while
    the node is selected, and can also switch back by itself (a canvas
    refresh), so act on whichever the user sees."""
    want = page.get_by_test_id(f"palette-tab-{tab_id}")
    back = page.get_by_test_id("panel-back-to-palette")
    deadline = time.monotonic() + 30
    while not want.is_visible():
        assert time.monotonic() < deadline, f"palette tab {tab_id} never showed"
        if back.is_visible():
            try:
                back.click(timeout=3000)
            except Exception as exc:  # it went away on its own: look again
                logger.info("back to palette went away before the click (%s)", type(exc).__name__)
        page.wait_for_timeout(200)
    click(page, server, want, f"{tab_id} tab")


def palette_item(page, label: str):
    return page.locator(f'[data-testid="palette-item"][data-label="{label}"]').first


def new_palette_entry(page, server, tab_id: str, button_title: str, placeholder: str, name: str) -> None:
    """The ``+`` on a palette tab: type a name, Enter, wait for the entry."""
    palette_tab(page, server, tab_id)
    page.get_by_title(button_title).click()
    page.get_by_placeholder(placeholder).fill(name)
    page.keyboard.press("Enter")
    palette_item(page, name).wait_for()
    logger.info("step new %s: %s", tab_id, name)


def place_from_palette(page, server, tab_id: str, label: str, fx: float, fy: float) -> None:
    """Drag a palette entry onto the canvas at (fx, fy) of the pane."""
    palette_tab(page, server, tab_id)
    item = palette_item(page, label)
    item.wait_for()
    pane = page.locator(".react-flow__pane").first
    box = pane.bounding_box()
    before = page.locator(".react-flow__node").count()
    zoom_out = page.locator(".react-flow__controls-zoomout")
    for _ in range(3):  # a fresh canvas zooms in on its first node: make room
        if zoom_out.is_disabled():  # React Flow disables it at the minimum zoom
            break
        zoom_out.click()
    item.drag_to(pane, target_position={"x": box["width"] * fx, "y": box["height"] * fy})
    page.wait_for_function(f"document.querySelectorAll('.react-flow__node').length > {before}")
    logger.info("step place %s %s", tab_id, label)


def move_node(page, node_loc, fx: float, fy: float) -> bool:
    """Drag a node by its top-left corner (clear of its buttons) so that
    corner lands at (fx, fy) of the pane. Returns whether it landed there.

    A drag right after a node was clicked or redrawn sometimes does not
    register (the node moves ~10 px). Some journeys' layouts rely on that, so
    this only logs it; a caller that needs the move retries."""
    box = node_loc.bounding_box()
    pane = page.locator(".react-flow__pane").first.bounding_box()
    tx, ty = pane["x"] + pane["width"] * fx, pane["y"] + pane["height"] * fy
    page.mouse.move(box["x"] + 3, box["y"] + 3)
    page.mouse.down()
    page.mouse.move(tx, ty, steps=12)
    page.mouse.up()
    page.wait_for_timeout(200)
    after = node_loc.bounding_box()
    landed = abs(after["x"] + 3 - tx) < 30 and abs(after["y"] + 3 - ty) < 30
    logger.info("[move_node] (%.0f, %.0f) -> (%.0f, %.0f), target (%.0f, %.0f), landed=%s",
                box["x"], box["y"], after["x"], after["y"], tx, ty, landed)
    return landed


def fit_view(page) -> None:
    page.locator(".react-flow__controls-fitview").click()
    page.wait_for_timeout(400)


def handle(node_loc, kind: str, handle_id: str | None = None):
    """A node's ``source`` or ``target`` handle; function inputs are
    ``in__<argument>``."""
    sel = f".react-flow__handle.{kind}" + (f'[data-handleid="{handle_id}"]' if handle_id else "")
    return node_loc.locator(sel).first


#: What is under a point of the page, and whether a line is being drawn: the
#: facts a failed ``connect`` needs (a covered or moved handle, a drag that a
#: redraw cancelled).
_AT_POINT_JS = """([x, y]) => {
  const e = document.elementFromPoint(x, y);
  const node = e && e.closest('.react-flow__node');
  return {
    handle: e?.getAttribute('data-handleid') ?? (e?.classList.contains('react-flow__handle') ? '(unnamed)' : null),
    element: e ? `${e.tagName.toLowerCase()}.${String(e.className?.baseVal ?? e.className).slice(0, 80)}` : null,
    node: node?.getAttribute('data-id') ?? null,
    drawing: document.querySelector('.react-flow__connection') !== null,
  };
}"""


def connect(page, server, src, dst, what: str) -> None:
    """Draw a line from handle *src* to handle *dst* with the mouse, then
    wait until the server has stored it.

    The canvas draws the line before the server has stored it (3-7 s while
    the graph is rebuilt, 2026-12-08); a ▶ Run in that window finds no line
    ("no output line is drawn"). A user is slower than that, a test is not,
    so wait for the stored line and log how long the window was."""
    before_drawn = page.locator(".react-flow__edge").count()
    before_stored = len(api_get(server, "pipeline")["edges"])
    a, b = src.bounding_box(), dst.bounding_box()
    start = [a["x"] + a["width"] / 2, a["y"] + a["height"] / 2]
    end = [b["x"] + b["width"] / 2, b["y"] + b["height"] / 2]
    page.mouse.move(*start)
    seen = {"start": page.evaluate(_AT_POINT_JS, start)}
    page.mouse.down()
    page.mouse.move(*end, steps=12)
    seen["end"] = page.evaluate(_AT_POINT_JS, end)
    page.mouse.up()
    try:
        page.wait_for_function(f"document.querySelectorAll('.react-flow__edge').length > {before_drawn}")
    except Exception as exc:
        shot = screenshot(page, server, "connect-failed")
        raise AssertionError(
            f"{what}: no line was drawn ({type(exc).__name__})\n"
            f"at the start, before the press: {seen['start']}\nat the end, before the release: {seen['end']}\n"
            f"source handle {a} -> now {src.bounding_box()}\ntarget handle {b} -> now {dst.bounding_box()}\n"
            f"screenshot: {shot}\nserver log: {server['log']}"
        ) from exc
    t0 = time.monotonic()
    while len(api_get(server, "pipeline")["edges"]) <= before_stored:
        assert time.monotonic() - t0 < STEP_TIMEOUT_MS / 1000, (
            f"{what}: drawn but never stored; server log: {server['log']}"
        )
        time.sleep(0.2)
    logger.info("step connect %s (stored %.1fs after it was drawn)", what, time.monotonic() - t0)


def run(page, server, fn_label: str, timeout_s: float = 180) -> dict:
    """▶ Run on a function node; returns the ``run_done`` frame."""
    page.smoke_frames.clear()
    t0 = time.monotonic()
    click(page, server, node(page, "function", fn_label).get_by_test_id("run-button").first, f"run {fn_label}")
    done = wait_for_frame(page, "run_done", timeout_s)
    assert done is not None, f"run {fn_label}: no run_done in {timeout_s}s; server log: {server['log']}"
    logger.info(
        "step run %s in %.1fs: success=%s completed=%s failed=%s",
        fn_label, time.monotonic() - t0, done.get("success"),
        done.get("completed_combos"), done.get("failed_combos"),
    )
    return done


_PLOTLY_JS = """() => [...document.querySelectorAll('.js-plotly-plot')].map(gd =>
  (gd.data || []).map(t => ({type: t.type, name: t.name ?? null, orientation: t.orientation ?? null,
                             x: t.x ? [...t.x] : null, y: t.y ? [...t.y] : null})))"""


def plotly_data(page) -> list[list[dict]]:
    """Every Plotly figure on the page: its traces' type, name, x and y."""
    return page.evaluate(_PLOTLY_JS)


_DB_VALUES_SCRIPT = r"""
import json, math, sys
import pandas as pd
import scidb
from scidb import BaseVariable
db_path, keys, names = sys.argv[1], json.loads(sys.argv[2]), sys.argv[3:]
scidb.configure_database(db_path, keys)
def plain(v):
    if isinstance(v, (pd.DataFrame, pd.Series)):
        return f"<{type(v).__name__} {getattr(v, 'shape', '')}>"
    try:
        f = float(v)
    except (TypeError, ValueError):
        return repr(v)[:80]
    return None if math.isnan(f) else f
out = {}
for name in names:
    df = type(name, (BaseVariable,), {}).load(as_df=True)
    out[name] = [{**{k: (None if pd.isna(r.get(k)) else str(r.get(k))) for k in keys if k in df.columns},
                  "value": plain(r["data"])} for r in df.to_dict("records")]
print("DBVALUES" + json.dumps(out))
"""


def db_values(project: Path, db_file: str, keys: list[str], names: list[str]) -> dict[str, list[dict]]:
    """Load variables straight from the database file, in a subprocess (the
    GUI server must have stopped: DuckDB locks the file). Each record is
    ``{key: str|None, ..., "value": float|None|"<DataFrame (r, c)>"}``."""
    t0 = time.monotonic()
    out = subprocess.run(
        [sys.executable, "-c", _DB_VALUES_SCRIPT, str(project / db_file), json.dumps(keys), *names],
        capture_output=True, text=True, timeout=300, cwd=project,
    )
    line = next((ln for ln in out.stdout.splitlines() if ln.startswith("DBVALUES")), None)
    assert line, f"db_values failed:\n{out.stderr[-3000:]}"
    logger.info("db_values %s in %.1fs", names, time.monotonic() - t0)
    return json.loads(line[len("DBVALUES"):])


# --- Plot Studio: the key board (KeyBoard.tsx) -----------------------------------

#: JS expression: the key board as the page shows it, or null. ``rows`` is
#: each row's keys (figure, panel: the whole figure's; mark, average: the
#: layer named by ``layer``), ``order`` every key outermost first, ``counts``
#: the text at each row's right edge, ``pending`` whether a move is waiting
#: for the backend's report.
BOARD_JS = """(() => {
  const b = document.querySelector('[data-testid="key-board"]');
  if (!b) return null;
  const rows = { figure: [], panel: [], mark: [], average: [] };
  for (const c of b.querySelectorAll('[data-testid="board-chip"]')) rows[c.dataset.row].push(c.dataset.key);
  const counts = {};
  for (const c of b.querySelectorAll('[data-testid="board-count"]')) counts[c.dataset.row] = c.textContent.trim();
  return {
    layer: b.dataset.layer, rows, counts, pending: b.dataset.pending === '1',
    order: b.dataset.order ? b.dataset.order.split(',') : [],
  };
})()"""

#: JS expression: the selected layer's lower half of the board in the shape
#: the journeys read a layer's split in: ``keys`` are the keys that split
#: its marks (the figure's, its own, the panels'), ``value`` the innermost
#: of its own ('' for one mark per figure), ``options`` every key it may be
#: split by and whether it is (``chosen``: in Separate lines).
GROUP_BY_JS = """(() => {
  const d = __BOARD__;
  if (!d) return null;
  const inside = d.order.filter(k => d.rows.mark.includes(k) || d.rows.average.includes(k));
  return {
    value: d.rows.mark.length ? d.rows.mark[d.rows.mark.length - 1] : '',
    keys: [...d.rows.figure, ...d.rows.mark, ...d.rows.panel],
    options: inside.map(k => ({ value: k, chosen: d.rows.mark.includes(k) })),
  };
})()""".replace("__BOARD__", BOARD_JS)


def _plot_spec(request) -> dict:
    return json.loads(request.post_data or "{}").get("spec", {})


def plot_reply(page, needle: str = ""):
    """Expect the ``/api/plot/resolve`` response to what the block does: the
    first for a plot that differs from the last one asked for before it (and
    whose request holds ``needle``).

    Plot Studio asks for the SAME plot again some 300 ms after its area changes
    size (``reuse_resolved``), which a move on the board can cause. On a slow
    machine that reply lands during the next action, and "any resolve" took it
    for the new one (CI v0.4.87: figure_level 'trial', not 'subject')."""
    before = page.smoke_plot_asked
    return page.expect_response(
        lambda r: "/api/plot/resolve" in r.url
        and needle in (r.request.post_data or "")
        and _plot_spec(r.request) != before,
        timeout=STEP_TIMEOUT_MS,
    )


def board(page) -> dict | None:
    """The key board as the page shows it (``BOARD_JS``)."""
    return page.evaluate(f"() => {BOARD_JS}")


def board_move(page, key: str, row: str):
    """Put ``key`` in ``row`` (figure, panel, mark, average) by a click on its
    chip and then on the row. Returns the ``/api/plot/resolve`` response, or
    None when the key is already there. Waits until the board shows it and
    has the backend's new report (a second move is refused until then)."""
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    chip = page.locator(f'[data-testid="board-chip"][data-key="{key}"]')
    chip.wait_for(timeout=STEP_TIMEOUT_MS)
    if chip.get_attribute("data-row") == row:
        return None
    chip.click()
    target = page.locator(f'[data-testid="board-target"][data-row="{row}"]')
    target.wait_for(timeout=STEP_TIMEOUT_MS)
    assert target.get_attribute("data-available") == "1", f"{key} cannot go to {row}: {target.inner_text()}"
    # The resolve that SENT the move: a move always writes `figure_by`, and
    # the opening plot's own resolve (it has none) can still be in flight.
    with plot_reply(page, '"figure_by"') as resolved:
        target.click()
    page.locator(f'[data-testid="board-chip"][data-key="{key}"][data-row="{row}"]').wait_for(timeout=STEP_TIMEOUT_MS)
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    logger.info("board: %s -> %s: %s", key, row, board(page))
    return resolved.value


def figures_by(page, keys: list[str]):
    """Make exactly ``keys`` a figure each ("Separate figures"). A key that
    leaves the figures becomes a line each, as the board puts it. Returns
    the last resolve response, or None when nothing had to change."""
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    last = None
    for key in keys:
        last = board_move(page, key, "figure") or last
    for key in [k for k in board(page)["rows"]["figure"] if k not in keys]:
        last = board_move(page, key, "mark") or last
    return last


def rail_tab(page, name: str) -> None:
    """Show Plot Studio's "layers" or "figure" tab (the rail's two levels of
    settings). A control of the other tab is in the DOM but hidden, so a
    click on it would wait out its timeout."""
    tab = page.get_by_test_id(f"rail-tab-{name}")
    if tab.get_attribute("aria-pressed") != "true":
        tab.click()


def group_down_to(page, level: str):
    """Move keys on the board until the selected layer's marks are split by
    exactly the keys inside the figure down to and including ``level`` (what
    "one mark per <level>" meant); the keys below it are averaged. Returns
    the last ``/api/plot/resolve`` response, or None when nothing changed."""
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    page.locator(f'[data-testid="board-chip"][data-key="{level}"]').wait_for(timeout=STEP_TIMEOUT_MS)
    offers = page.evaluate(f"() => ({GROUP_BY_JS} || {{options: []}}).options.map(o => [o.value, o.chosen])")
    keys = [key for key, _ in offers]
    assert level in keys, f"{level!r} is not inside the figure: {keys}"
    want = set(keys[: keys.index(level) + 1])
    last = None
    for key, chosen in reversed(offers):
        if chosen and key not in want:
            last = board_move(page, key, "average") or last
    for key, chosen in offers:
        if not chosen and key in want:
            last = board_move(page, key, "mark") or last
    return last


# --- the project's derived keys (the Derived keys window, the board's "Not used" row) ---
# .claude/plan-derived-keys-window.md. The project is the only owner of a
# key; a plot names the ones it uses (``spec.uses``).


def make_key(server, **body) -> dict:
    """Store one derived key in the project, as the window does
    (``POST /api/schema/derived-keys``, body ``DerivedKeyUpdate``). For a
    journey that is not ABOUT the window; make it before Plot Studio opens
    (the page learns of a key from the window's own event, or on opening)."""
    reply = api_post(server, "schema/derived-keys", body)
    logger.info("derived key stored: %s -> %s", body, [(k["name"], k["kind"]) for k in reply["keys"]])
    return reply


def stored_keys(server) -> dict:
    """The project's derived keys by name."""
    return {key["name"]: key for key in api_get(server, "schema/derived-keys")["keys"]}


def not_used(page) -> list[str]:
    """The keys in the board's "Not used" row."""
    return page.locator('[data-testid="board-unused-chip"]').evaluate_all("els => els.map(el => el.dataset.key)")


def use_key(page, key: str):
    """Use the project's derived key ``key`` in this plot: a click on its
    chip in "Not used". Returns the ``/api/plot/resolve`` response that
    carried it; waits until the key is a chip of the board."""
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    chip = page.locator(f'[data-testid="board-unused-chip"][data-key="{key}"]')
    chip.wait_for(timeout=STEP_TIMEOUT_MS)
    assert chip.is_enabled(), f"{key} cannot be used here: {chip.get_attribute('title')}"
    with plot_reply(page, f'"{key}"') as resolved:
        chip.click()
    page.locator(f'[data-testid="board-chip"][data-key="{key}"]').wait_for(timeout=STEP_TIMEOUT_MS)
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    logger.info("board: %s used: %s", key, board(page))
    return resolved.value


def unuse_key(page, key: str):
    """Stop using ``key``: a click on its chip, then on the "Not used" row.
    Returns the resolve response; waits until the chip is back in that row."""
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    page.locator(f'[data-testid="board-chip"][data-key="{key}"]').click()
    row = page.locator('[data-testid="board-row"][data-row="unused"]')
    with plot_reply(page) as resolved:
        row.click()
    page.locator(f'[data-testid="board-unused-chip"][data-key="{key}"]').wait_for(timeout=STEP_TIMEOUT_MS)
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    logger.info("board: %s not used: %s", key, board(page))
    return resolved.value


def board_nudge(page, key: str, direction: str, needle: str = ""):
    """Reorder ``key`` WITHIN its row: hold its chip, then "◀ outer"
    (``direction`` "earlier") or "inner ▶" ("later"). The first key of a row
    nests outermost. Returns the resolve response.

    ``needle``: text the resolve REQUEST must hold. Without it the first
    resolve to answer after the click is returned, which can be one sent
    before it (CI v0.4.63, 2026-12-17: the request read had no
    ``figure_by``); a caller that reads the request names what it moved."""
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    page.locator(f'[data-testid="board-chip"][data-key="{key}"]').click()
    button = page.get_by_test_id(f"board-{direction}")
    button.wait_for(timeout=STEP_TIMEOUT_MS)
    assert button.is_enabled(), f"{key} has no neighbour to move {direction} past: {board(page)}"
    with plot_reply(page, needle) as resolved:
        button.click()
    page.locator('[data-testid="key-board"][data-pending="0"]').wait_for(timeout=STEP_TIMEOUT_MS)
    logger.info("board: %s moved %s in its row: %s", key, direction, board(page))
    return resolved.value


def open_keys_window(page, where: str = "header"):
    """Open the Derived keys window: from the header's ⋯ menu, or ("board")
    from Plot Studio's key board. Returns the dialog; waits for its list."""
    with page.expect_response(lambda r: "/api/schema/derived-keys" in r.url and r.request.method == "GET", timeout=STEP_TIMEOUT_MS):
        if where == "header":
            page.get_by_test_id("header-more").click()
            page.get_by_test_id("derived-keys-button").click()
        else:
            page.get_by_test_id("board-derived-keys").click()
    dialog = page.get_by_test_id("derived-keys-dialog")
    dialog.get_by_test_id("derived-keys-list").wait_for(timeout=STEP_TIMEOUT_MS)
    return dialog


def keys_tab(dialog, kind: str) -> None:
    """Show one tab of the window: columns, where, variable or typed."""
    dialog.locator(f'[data-testid="derived-keys-tab"][data-kind="{kind}"]').click()
    dialog.locator(f'[data-testid="derived-keys-list"][data-kind="{kind}"]').wait_for(timeout=STEP_TIMEOUT_MS)


def key_saved(page):
    """Context: the window's next save (``POST /api/schema/derived-keys``)."""
    return page.expect_response(
        lambda r: r.url.endswith("/api/schema/derived-keys") and r.request.method == "POST", timeout=STEP_TIMEOUT_MS
    )


def type_and_save(page, locator, text: str) -> dict:
    """Type into one of the window's boxes and leave it (it saves on
    leaving). Returns the reply; fails with the refusal when refused."""
    with key_saved(page) as saved:
        locator.fill(text)
        locator.press("Enter")
    assert saved.value.status == 200, saved.value.text()[:1000]
    return saved.value.json()
