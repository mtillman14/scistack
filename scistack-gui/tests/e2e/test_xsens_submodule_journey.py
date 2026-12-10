"""The XSENS submodule journey: a loader over zero-padded files, a key type
changed to numeric, the data cleared, the steps re-run, and the submodule
must turn green.

Regression for AbilityForLife, ``scistack-debug.log`` 2026-12-08 (plan
``.claude/plan-e2e-xsens-submodule.md``). The user:

1. loaded ``6mwt-001.xlsx``... through a PathInput while ``trial`` was
   undeclared, so RawXSENS was saved at trial "001";
2. ran the filter step;
3. ticked Numeric for ``trial`` on the PathInput (new saves spell it "1");
4. cleared all data;
5. re-ran the submodule. Every step ran, but the loader stayed red, so the
   XSENS submodule stayed red: the loader's expected set still held the
   cleared "001" locations (fixed in ``scidb.provenance.query.
   realized_inputless_invocations``; unit test
   ``scidb/tests/test_cleared_loader_state.py``).

Every action is a gesture: clicks, typing, drags. The API is read only to wait
for what the GUI does not show. Each checkpoint (X1..X5) reads the DOM: node
states (``data-run-state``), the ▦ Data view's cells (``data-variable`` /
``data-state``), and the numbers in a cell's Preview. It compares them with
``xsens_oracle`` (plain Python), and saves ``<checkpoint>.png`` beside the
project's ``server.log``. After the server stops, the database file itself is
read and compared too.
"""

from __future__ import annotations

import json
import logging
import shutil
import subprocess
import sys
import time
from pathlib import Path

import gui_e2e as g
import xsens_oracle as oracle
from gui_e2e import page  # noqa: F401  (the fixture)

g.require_playwright()

logger = logging.getLogger("gui_e2e")

DB_NAME = "xsens"
DB_FILE = f"{DB_NAME}.duckdb"
SUBMODULE = "xsens"
LOADER, FILTER = "load_xsens", "filter_xsens"
RAW, FILTERED = "RawXSENS", "FilteredXSENS"
PATH_INPUT = "xsens_path"


# --- what the screen shows ---------------------------------------------------


def node_state(page, kind: str, label: str) -> str:
    """``data-run-state`` of a function (``function``) or submodule
    (``submodule``) node: green / pending / red / none."""
    loc = page.locator(f'[data-testid="node-{kind}"][data-label="{label}"]')
    if loc.count() == 0:
        return "(not on this canvas)"
    return loc.first.get_attribute("data-run-state") or "(no attribute)"


def wait_node_state(page, kind: str, label: str, want: str, timeout_s: float = 60) -> str:
    """Wait until the node shows *want* (the canvas refreshes after a run, a
    clear or a key-type change on its own schedule); return what it shows."""
    t0 = time.monotonic()
    state = node_state(page, kind, label)
    while state != want and time.monotonic() - t0 < timeout_s:
        page.wait_for_timeout(500)
        state = node_state(page, kind, label)
    logger.info("node %s %s: %s after %.1fs (wanted %s)", kind, label, state, time.monotonic() - t0, want)
    return state


def graph_notice(page) -> str | None:
    """The modal graph notice's text if one shows ("Added from recorded runs":
    the popup the stray second filter node raised), else None."""
    button = page.get_by_role("button", name="Got it", exact=True)
    if not button.is_visible():
        return None
    return page.locator("body").inner_text()[:600]


def open_data_view(page) -> None:
    page.get_by_role("button", name="▦ Data").click()
    dv = page.get_by_test_id("data-view")
    dv.wait_for()
    page.wait_for_function(
        "[...document.querySelectorAll('[data-testid=\"data-view\"] tfoot td')].some(td => td.innerText.includes('/'))"
    )
    dv.get_by_role("button", name="Expand all").click()
    count, t0 = -1, time.monotonic()
    while True:  # expanded when the row count stops changing
        page.wait_for_timeout(500)
        now = dv.locator("tbody tr").count()
        if now == count or time.monotonic() - t0 > 30:
            break
        count = now


def close_data_view(page) -> None:
    dv = page.get_by_test_id("data-view")
    dv.get_by_title("Close").first.click()
    dv.wait_for(state="detached")


def data_view_cells(page) -> dict[tuple[str, str], dict[str, str]]:
    """``{(subject, trial): {variable: state}}`` for every trial row of the
    open ▦ Data view, read from the cells' ``data-variable`` / ``data-state``."""
    rows = page.get_by_test_id("data-view").evaluate(
        """el => [...el.querySelectorAll('tbody tr')].map(tr => {
             const tds = [...tr.querySelectorAll('td')];
             const cells = {};
             for (const td of tds.slice(1)) {
               const v = td.getAttribute('data-variable');
               if (v) cells[v] = td.getAttribute('data-state');
             }
             return [(tds[0]?.innerText || '').replace(/[▾▸]/g, '').trim(), cells];
           })"""
    )
    out: dict = {}
    subject = None
    for loc, cells in rows:
        key, _, value = loc.partition(" ")
        if key == "subject":
            subject = value.strip()
        elif key == "trial" and subject is not None:
            out[(subject, value.strip())] = cells
    logger.info("data view: %d trial row(s): %s", len(out), out)
    return out


def preview_knee(page, server, variable: str, subject: str, trial: str) -> list[float] | str:
    """Click the ▦ Data cell of *variable* at (subject, trial), open Preview…,
    and read the ``knee`` column off the rows table: the values as a function
    receives them, straight from the database. A string says what went wrong."""
    dv = page.get_by_test_id("data-view")
    row_index = dv.evaluate(
        """(el, args) => {
             const [subject, trial] = args;
             let current = null;
             const trs = [...el.querySelectorAll('tbody tr')];
             for (let i = 0; i < trs.length; i++) {
               const text = (trs[i].querySelector('td')?.innerText || '').replace(/[▾▸]/g, '').trim();
               if (text.startsWith('subject ')) current = text.slice(8).trim();
               else if (current === subject && text === 'trial ' + trial) return i;
             }
             return -1;
           }""",
        [subject, trial],
    )
    if row_index < 0:
        return f"no row for subject {subject} trial {trial}"
    cell = dv.locator("tbody tr").nth(row_index).locator(f'td[data-variable="{variable}"]')
    g.click(page, server, cell, f"{variable} cell at {subject}/{trial}")
    g.click(page, server, dv.get_by_role("button", name="Preview…"), f"Preview {variable} {subject}/{trial}")
    rows = page.get_by_test_id("data-preview-rows")
    rows.wait_for()
    table = rows.evaluate(
        """t => ({head: [...t.querySelectorAll('thead th')].map(th => th.innerText.trim()),
                  body: [...t.querySelectorAll('tbody tr')].map(tr =>
                          [...tr.querySelectorAll('td')].map(td => td.innerText.trim()))})"""
    )
    preview = page.get_by_test_id("data-preview")
    preview.get_by_title("Close").first.click()
    preview.wait_for(state="detached")
    logger.info("preview %s %s/%s: %s", variable, subject, trial, table)
    if "knee" not in table["head"]:
        return f"no knee column in the preview: {table['head']}"
    i = table["head"].index("knee")
    try:
        return [float(r[i]) for r in table["body"]]
    except ValueError:
        return f"knee cells are not numbers: {[r[i] for r in table['body']]}"


# --- gestures -----------------------------------------------------------------


def select_all_nodes(page) -> int:
    """Shift-drag a box over the whole pane (React Flow's box select)."""
    g.fit_view(page)
    pane = page.locator(".react-flow__pane").first.bounding_box()
    page.keyboard.down("Shift")
    page.mouse.move(pane["x"] + 5, pane["y"] + 5)
    page.mouse.down()
    page.mouse.move(pane["x"] + pane["width"] - 5, pane["y"] + pane["height"] - 5, steps=15)
    page.mouse.up()
    page.keyboard.up("Shift")
    page.wait_for_timeout(300)
    n = page.locator(".react-flow__node.selected").count()
    logger.info("step select all: %d node(s) selected", n)
    return n


def descend(page, server) -> None:
    sub = page.locator(f'[data-testid="node-submodule"][data-label="{SUBMODULE}"]')
    sub.first.dblclick(position={"x": 6, "y": 6})
    g.node(page, "function", LOADER).wait_for()
    logger.info("step descend into %s", SUBMODULE)


def ascend(page) -> None:
    page.get_by_title("Go back to main").click()
    page.locator(f'[data-testid="node-submodule"][data-label="{SUBMODULE}"]').first.wait_for()
    logger.info("step back to main")


def run_submodule(page, server, timeout_s: float = 240) -> dict:
    """▶ Run on the submodule node, then ▶ Run in its plan preview: the
    user's ``start_pipeline_run``. Returns the ``run_done`` frame."""
    page.smoke_frames.clear()
    sub = page.locator(f'[data-testid="node-submodule"][data-label="{SUBMODULE}"]').first
    g.click(page, server, sub.get_by_role("button", name="▶ Run"), "submodule ▶ Run")
    dialog = page.get_by_role("dialog").filter(has_text=f"Run {SUBMODULE}")
    run_btn = dialog.get_by_role("button", name="▶ Run")
    t0 = time.monotonic()
    while run_btn.is_disabled():  # enabled once the plan is loaded
        assert time.monotonic() - t0 < 60, f"plan never became runnable: {dialog.inner_text()}"
        page.wait_for_timeout(300)
    logger.info("plan preview: %s", dialog.inner_text().replace("\n", " | "))
    g.click(page, server, run_btn, "plan ▶ Run")
    done = g.wait_for_frame(page, "run_done", timeout_s)
    assert done is not None, f"submodule run: no run_done in {timeout_s}s; server log: {server['log']}"
    logger.info("step run submodule in %.1fs: %s", time.monotonic() - t0, done)
    return done


def boxes_overlap(a, b) -> bool:
    """Whether two Playwright bounding boxes overlap."""
    return (a["x"] < b["x"] + b["width"] and b["x"] < a["x"] + a["width"]
            and a["y"] < b["y"] + b["height"] and b["y"] < a["y"] + a["height"])


def uncover_path_input(page) -> None:
    """Drag the submodule aside until it no longer covers the PathInput."""
    sub = page.locator(f'[data-testid="node-submodule"][data-label="{SUBMODULE}"]').first
    path_input = g.canvas_node(page, "pathInputNode", PATH_INPUT)
    for attempt in (1, 2, 3):
        g.move_node(page, sub, 0.55, 0.35)
        sub_box, pi_box = sub.bounding_box(), path_input.bounding_box()
        covered = boxes_overlap(sub_box, pi_box)
        logger.info("[journey] uncover attempt %d: submodule %s, PathInput %s, covered=%s",
                    attempt, sub_box, pi_box, covered)
        if not covered:
            return
        page.wait_for_timeout(300)
    raise AssertionError(f"the submodule still covers the PathInput: submodule {sub_box}, PathInput {pi_box}")


def declare_trial_numeric(page, server) -> None:
    """Select the PathInput, tick Numeric on ``trial``, confirm the respelling."""
    g.canvas_node(page, "pathInputNode", PATH_INPUT).click(position={"x": 6, "y": 6})
    box = page.get_by_test_id("key-numeric-trial")
    box.wait_for()
    g.click(page, server, box, "Numeric on trial")
    confirm = page.get_by_role("button", name="Declare numeric")
    confirm.wait_for()
    g.click(page, server, confirm, "Declare numeric")
    t0 = time.monotonic()
    while not box.is_checked():
        assert time.monotonic() - t0 < 30, "Numeric never showed as ticked"
        page.wait_for_timeout(300)
    logger.info("step trial numeric: ticked after %.1fs", time.monotonic() - t0)


def clear_all_data(page, server) -> str:
    g.click(page, server, page.get_by_test_id("header-more"), "⋯ menu")
    g.click(page, server, page.get_by_role("menuitem", name="Clear data…"), "Clear data…")
    page.get_by_text("type clear to confirm", exact=False).wait_for()
    page.get_by_label("keep a backup copy", exact=False).uncheck()
    page.get_by_text("type clear to confirm", exact=False).locator("input").fill("clear")
    g.click(page, server, page.get_by_role("button", name="Clear data", exact=True), "Clear data")
    done = page.get_by_text("The pipeline is kept.", exact=False)
    done.wait_for(timeout=120_000)
    text = done.inner_text()
    page.get_by_role("button", name="Close", exact=True).click()
    logger.info("step clear: %s", text)
    return text


# --- the database file -----------------------------------------------------------

_DB_SCRIPT = r"""
import json, sys
import scidb
from scidb import BaseVariable
db_path, names = sys.argv[1], sys.argv[2:]
scidb.configure_database(db_path, ["subject", "trial"])
out = {}
for name in names:
    try:
        df = type(name, (BaseVariable,), {}).load(as_df=True)
    except Exception as exc:
        out[name] = {"error": f"{type(exc).__name__}: {exc}"}
        continue
    out[name] = {f"{r['subject']}/{r['trial']}": [float(x) for x in r["data"]["knee"]]
                 for r in df.to_dict("records")}
print("XSENSDB" + json.dumps(out))
"""


def db_knee(project: Path) -> dict:
    """``{variable: {"subject/trial": [knee...]}}`` loaded from the database
    file in a subprocess (the server must have stopped: DuckDB locks it)."""
    out = subprocess.run(
        [sys.executable, "-c", _DB_SCRIPT, str(project / DB_FILE), RAW, FILTERED],
        capture_output=True, text=True, timeout=300, cwd=project,
    )
    line = next((ln for ln in out.stdout.splitlines() if ln.startswith("XSENSDB")), None)
    assert line, f"reading the database failed:\n{out.stderr[-3000:]}"
    return json.loads(line[len("XSENSDB"):])


# --- checks -------------------------------------------------------------------


def expect_cells(cells: dict, spelling: str, state: str) -> list[str]:
    """Every oracle location shows *state* for both variables, and no other
    trial row holds data."""
    diffs = []
    want = set(oracle.locations(spelling))
    for loc in sorted(want):
        got = cells.get(loc)
        if got is None:
            diffs.append(f"no ▦ Data row for {loc}")
            continue
        for var in (RAW, FILTERED):
            if got.get(var) != state:
                diffs.append(f"{var} at {loc}: {got.get(var)}, expected {state}")
    for loc, got in cells.items():
        if loc not in want and "present" in got.values():
            diffs.append(f"data at an unexpected location {loc}: {got}")
    return diffs


def expect_values(page, server, spelling: str) -> list[str]:
    """The Preview's numbers for both variables at two locations equal the
    oracle's (the first and the last file)."""
    diffs = []
    locs = oracle.locations(spelling)
    disk = oracle.locations("disk")
    for (subject, trial), (_, disk_trial) in [(locs[0], disk[0]), (locs[-1], disk[-1])]:
        for var, expected in ((RAW, oracle.raw), (FILTERED, oracle.filtered)):
            got = preview_knee(page, server, var, subject, trial)
            want = expected(subject, disk_trial)
            if isinstance(got, str) or not oracle.close(got, want):
                diffs.append(f"{var} at {subject}/{trial}: preview {got}, expected {want}")
    return diffs


# --- the journey -----------------------------------------------------------------


def test_xsens_submodule_green_after_numeric_clear_rerun(page, tmp_path_factory):  # noqa: F811
    t_start = time.monotonic()
    project = tmp_path_factory.mktemp("xsens") / "xsens"
    project.mkdir(parents=True)
    files = oracle.write_files(project)
    logger.info("[journey] wrote %d zero-padded file(s), e.g. %s", len(files), files[0])

    with g.gui_server(project, []) as srv:
        page.goto(srv["url"])

        # 1. No database yet: the wizard creates xsens with schema subject, trial.
        #    trial is undeclared, as it was in the real project.
        page.get_by_text("Create new database").click()
        page.get_by_placeholder("/path/to/my_study").fill(str(project))
        page.get_by_placeholder("my_study (.duckdb appended automatically)").fill(DB_NAME)
        page.get_by_placeholder("subject, session, trial", exact=False).fill(", ".join(oracle.KEYS))
        page.get_by_role("button", name="Create Database").click()
        page.wait_for_function("document.querySelector('.react-flow__pane') !== null")
        g.dismiss_graph_notice(page)

        # 2. The step code, then the pipeline on main: PathInput -> load_xsens
        #    -> RawXSENS -> filter_xsens -> FilteredXSENS.
        shutil.copy(oracle.STEPS_PY, project / "src" / DB_NAME / "xsens_steps.py")
        page.get_by_role("button", name="Refresh Code").click()
        g.palette_tab(page, srv, "function")
        for fname in (LOADER, FILTER):
            g.palette_item(page, fname).wait_for()
        g.new_palette_entry(page, srv, "pathInput", "New path input", "param name…", PATH_INPUT)
        g.place_from_palette(page, srv, "pathInput", PATH_INPUT, 0.1, 0.4)
        path_input = g.canvas_node(page, "pathInputNode", PATH_INPUT)
        path_input.click(position={"x": 6, "y": 6})
        template = page.get_by_placeholder("{subject}/{trial}.csv")
        template.fill(oracle.TEMPLATE)
        template.press("Enter")
        g.place_from_palette(page, srv, "function", LOADER, 0.3, 0.4)
        g.place_from_palette(page, srv, "function", FILTER, 0.65, 0.4)
        for vname in (RAW, FILTERED):
            g.new_palette_entry(page, srv, "variable", "New variable type", "VariableName…", vname)
        g.place_from_palette(page, srv, "variable", RAW, 0.48, 0.4)
        g.place_from_palette(page, srv, "variable", FILTERED, 0.85, 0.4)
        layout = [("pathInputNode", PATH_INPUT, 0.02, 0.45), ("functionNode", LOADER, 0.2, 0.45),
                  ("variableNode", RAW, 0.42, 0.45), ("functionNode", FILTER, 0.6, 0.45),
                  ("variableNode", FILTERED, 0.82, 0.45)]
        for rf_type, text, fx, fy in layout:
            g.move_node(page, g.canvas_node(page, rf_type, text), fx, fy)
        g.fit_view(page)
        fn_load, fn_filter = g.node(page, "function", LOADER), g.node(page, "function", FILTER)
        var_raw = g.canvas_node(page, "variableNode", RAW)
        var_filtered = g.canvas_node(page, "variableNode", FILTERED)
        g.connect(page, srv, g.handle(path_input, "source"), g.handle(fn_load, "target", "in__filepath"),
                  "xsens_path -> load_xsens")
        g.connect(page, srv, g.handle(fn_load, "source"), g.handle(var_raw, "target"), "load_xsens -> RawXSENS")
        g.connect(page, srv, g.handle(var_raw, "source"), g.handle(fn_filter, "target", "in__raw"),
                  "RawXSENS -> filter_xsens")
        g.connect(page, srv, g.handle(fn_filter, "source"), g.handle(var_filtered, "target"),
                  "filter_xsens -> FilteredXSENS")

        # 3. Extract the five nodes to the xsens submodule (the user's
        #    extract_to_submodule), then go into it.
        assert select_all_nodes(page) == 5, "box select should take all five nodes"
        g.click(page, srv, page.get_by_role("button", name="⧉ Extract 5 nodes to submodule"), "Extract")
        page.get_by_placeholder("submodule name…").fill(SUBMODULE)
        page.get_by_placeholder("submodule name…").press("Enter")
        page.locator(f'[data-testid="node-submodule"][data-label="{SUBMODULE}"]').first.wait_for()
        g.dismiss_graph_notice(page)
        descend(page, srv)

        # 4. Run the two steps one at a time, inside the submodule.
        runs = {fname: g.run(page, srv, fname) for fname in (LOADER, FILTER)}
        notices_after_first_runs = graph_notice(page)
        if notices_after_first_runs:
            g.dismiss_graph_notice(page)

        def x1():
            diffs = [f"{f}: {d}" for f, d in runs.items() if not d.get("success") or d.get("failed_combos")]
            for fname in (LOADER, FILTER):
                if (s := wait_node_state(page, "function", fname, "green")) != "green":
                    diffs.append(f"{fname} is {s} after its first run, expected green")
            n_filters = page.locator(f'[data-testid="node-function"][data-label="{FILTER}"]').count()
            if n_filters != 1:
                diffs.append(f"{n_filters} {FILTER} node(s) in the submodule, expected 1")
            open_data_view(page)
            diffs += expect_cells(data_view_cells(page), "disk", "present")
            diffs += expect_values(page, srv, "disk")
            close_data_view(page)
            return diffs

        g.checkpoint(page, srv, "X1-first-runs-saved-at-001", x1)

        # 5. Back on main, where the PathInput feeds the submodule's input
        #    port (extract keeps it outside): tick Numeric for trial, confirm.
        ascend(page)
        # Extract drops the submodule node on top of the PathInput: drag it
        # aside, as a user would, to reach the PathInput. Right after the
        # ascend the drag sometimes does not register (CI, 2026-12-10), so
        # drag until the PathInput is uncovered.
        uncover_path_input(page)
        g.fit_view(page)
        declare_trial_numeric(page, srv)

        def x2():
            box = page.get_by_test_id("key-numeric-trial")
            return [] if box.is_checked() else ["Numeric is not ticked for trial"]

        g.checkpoint(page, srv, "X2-trial-numeric", x2)

        # 6. ⋯ > Clear data…, typed confirmation.
        clear_text = clear_all_data(page, srv)

        def x3():
            diffs = []
            if "Deleted" not in clear_text:
                diffs.append(f"clear said {clear_text!r}")
            if (s := wait_node_state(page, "submodule", SUBMODULE, "red")) != "red":
                diffs.append(f"submodule is {s} after the clear, expected red")
            return diffs

        g.checkpoint(page, srv, "X3-cleared", x3)

        # 7. Re-run the submodule from main (the user's start_pipeline_run).
        rerun = run_submodule(page, srv)
        notice_after_rerun = graph_notice(page)
        if notice_after_rerun:
            g.dismiss_graph_notice(page)

        def x4():
            diffs = []
            if not rerun.get("success") or rerun.get("failed_combos"):
                diffs.append(f"re-run report: {rerun}")
            if notice_after_rerun:
                diffs.append(f"a graph notice showed after the re-run: {notice_after_rerun!r}")
            # THE regression: the submodule turns green.
            if (s := wait_node_state(page, "submodule", SUBMODULE, "green")) != "green":
                diffs.append(f"submodule {SUBMODULE} is {s} after the re-run, expected green")
            descend(page, srv)
            for fname in (LOADER, FILTER):
                if (s := wait_node_state(page, "function", fname, "green")) != "green":
                    diffs.append(f"{fname} is {s} after the re-run, expected green")
            n_filters = page.locator(f'[data-testid="node-function"][data-label="{FILTER}"]').count()
            if n_filters != 1:
                diffs.append(f"{n_filters} {FILTER} node(s) in the submodule, expected 1")
            open_data_view(page)
            cells = data_view_cells(page)
            diffs += expect_cells(cells, "numeric", "present")
            stale = [loc for loc in cells if loc in set(oracle.locations("disk")) - set(oracle.locations("numeric"))]
            if stale:
                diffs.append(f"cleared '00x' locations still listed after the clear: {stale}")
            diffs += expect_values(page, srv, "numeric")
            close_data_view(page)
            return diffs

        g.checkpoint(page, srv, "X4-rerun-green", x4)
        assert page.smoke_errors == [], page.smoke_errors

    # 8. The server has stopped: the database file itself.
    stored = db_knee(project)
    diffs = []
    for var, expected in ((RAW, oracle.raw), (FILTERED, oracle.filtered)):
        got = stored.get(var, {})
        if "error" in got:
            diffs.append(f"{var}: {got['error']}")
            continue
        want = {f"{s}/{t}": expected(s, d) for (s, t), (_, d) in
                zip(oracle.locations("numeric"), oracle.locations("disk"))}
        if sorted(got) != sorted(want):
            diffs.append(f"{var} locations with data {sorted(got)}, expected {sorted(want)}")
        diffs += [f"{var} at {k}: {got.get(k)} != {v}" for k, v in want.items()
                  if k in got and not oracle.close(got[k], v)]
    assert diffs == [], "X5 database:\n  " + "\n  ".join(diffs) + f"\nserver log: {project / 'server.log'}"
    logger.info("[journey] xsens done in %.1fs", time.monotonic() - t_start)
