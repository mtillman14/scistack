"""The function node's "↩ Use last-run code" button, in the browser.

A database copied to a machine whose ``.m`` files are behind (edits never
pulled) reads "code changed" for every function edited since (afl.duckdb,
PC -> Mac, 2026-12-12). The node then offers to put the file back to the
version that made the stored data (``scimatlab.restore``).

The seed is what MATLAB's bridge writes (no MATLAB needed): rfcDouble.m ran
as V1, was edited to V2 and ran again. The checkout on disk is still V1.
Every check reads the DOM; the file on disk is read at the end.
"""

from __future__ import annotations

import logging
import time

import gui_e2e as g
from gui_e2e import page  # noqa: F401  (the fixture)

g.require_playwright()

logger = logging.getLogger("gui_e2e")

V1 = "function out = rfcDouble(x)\nout = x * 2;\nend"
V2 = "function out = rfcDouble(x)\nout = x * 3;\nend"

SEED = f'''
import json
import numpy as np, pandas as pd
from scidb.store.database import configure_database
from scifor import matlab_loop
from scimatlab.bridge import for_each_prepare, for_each_save, register_matlab_variable
from scimatlab.source_hash import hash_source_bytes

db = configure_database("rfc.duckdb", ["subject"])
raw = register_matlab_variable("RfcRaw")
register_matlab_variable("RfcOut")
db.save_variable(raw, np.array([1.0, 2.0]), subject=1)
for text, gain in (({V1!r}, 2.0), ({V2!r}, 3.0)):
    prep = for_each_prepare(
        "rfcDouble", hash_source_bytes(text.encode("utf-8")),
        {{"x": {{"kind": "var_type", "type_name": "RfcRaw"}}}}, ["RfcOut"],
        {{"subject": [1]}}, db=db, source_text=text,
    )
    desc = {{
        "fn_name": "rfcDouble", "fn_nargin": -1, "fn_nargout": 1, "call_nargout": 1,
        "outputs": {{"kind": "default"}},
        "metadata": [{{"key": "subject", "values": {{"numbers": [0, 1]}}}}],
        "schema_keys": [],
        "options": {{"where": [], "locations": "", "record_id_column": ""}},
        "inputs": [],
    }}
    plan = json.loads(matlab_loop.plan(json.dumps(desc), np.asarray([1.0], dtype="<f8").tobytes())["json"])
    matlab_loop.assemble(plan["token"], json.dumps({{
        "completed": 1, "skipped": 0, "elapsed": 0.1, "failures": [], "stop": [],
        "output_skips": [], "group_columns": [], "no_data_groups": [], "distribute_from_column": 0,
    }}))
    matlab_loop.close(plan["token"], "")
    rows = [{{**dict(c.items()), "RfcOut": np.array([1.0, 2.0]) * gain}} for c in prep["full_combos"]]
    for_each_save(prep["handle"], [pd.DataFrame(rows)], save=True)
db.close()
print("SEEDED")
'''


def _fn_node(page):
    return page.locator('[data-testid="node-function"][data-label="rfcDouble"]')


def test_use_last_run_code_clears_code_changed(page, tmp_path_factory):  # noqa: F811
    project = tmp_path_factory.mktemp("restore") / "proj"
    (project / "matlab").mkdir(parents=True)
    m_file = project / "matlab" / "rfcDouble.m"
    m_file.write_text(V1)  # the checkout that is behind
    (project / "scistack.toml").write_text('[matlab]\nsources = ["matlab"]\n')
    g.seed(project, SEED)

    with g.gui_server(project, [str(project / "rfc.duckdb"), "--project", str(project)]) as srv:
        g.open_canvas(page, srv, min_nodes=2)
        node = _fn_node(page)
        node.wait_for()
        chip = node.get_by_test_id("verdict-chip")
        chip.wait_for()
        logger.info("[journey] R1 chip=%r", chip.inner_text())
        assert "code changed" in chip.inner_text()
        button = node.get_by_test_id("restore-code-chip")
        assert button.inner_text() == "↩ Use last-run code"
        assert "would become" in (button.get_attribute("title") or "")
        g.screenshot(page, srv, "R1-offered")

        # Where: the step view, on the out-of-date rows only.
        chip.click()
        cells = page.locator('[data-testid="step-now"] td[data-variable="RfcOut"]')
        cells.first.wait_for()
        assert {cells.nth(i).get_attribute("data-state") for i in range(cells.count())} == {"outdated"}
        assert page.get_by_test_id("data-view").count() == 0

        # Cancel writes nothing.
        button.click()
        page.get_by_role("button", name="Cancel", exact=True).click()
        assert m_file.read_text() == V1

        button.click()
        page.get_by_role("button", name="Use last-run code", exact=True).click()
        t0 = time.monotonic()
        while node.get_by_test_id("restore-code-chip").count() and time.monotonic() - t0 < 30:
            page.wait_for_timeout(300)
        logger.info("[journey] R2 after %.1fs: button=%d chip=%d", time.monotonic() - t0,
                    node.get_by_test_id("restore-code-chip").count(),
                    node.get_by_test_id("verdict-chip").count())
        g.screenshot(page, srv, "R2-restored")
        assert node.get_by_test_id("restore-code-chip").count() == 0, "the offer is gone"
        assert node.get_by_test_id("verdict-chip").count() == 0, "no longer code changed"
        assert m_file.read_text() == V2
        assert list(m_file.parent.glob("*.bak")) == [], "V1 is in the database: nothing to keep"
        assert page.smoke_errors == []
        logger.info("[journey] server log:\n%s", g.server_log_lines(srv, r"\[restore\]|ERROR|Traceback"))
