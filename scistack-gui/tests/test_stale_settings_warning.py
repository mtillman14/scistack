"""Settings saved on a node from an older session reach the user.

Before 2026-12-20 a node config saved under a FRESH node's id (before
2026-09-15, graduation left it behind) was reported only by a WARN in the
log, on every canvas build: 19x in the 2026-12-18 log for the user's
``pandas.read_excel`` nodes. The canvas reply now carries a
``stale_settings`` warning, shown by the same popup as wiring ambiguities.
Plan: .claude/plan-gui-state-one-owner.md, stage 1.
"""

from scistack_gui.services.layout_service import put_node_config
from scistack_gui.services.pipeline_service import get_pipeline_graph


def _warnings(db):
    return get_pipeline_graph(db, run_states=False).get("warnings") or []


def test_the_canvas_reply_carries_the_stale_settings_warning(populated_db):
    put_node_config(populated_db, "fn__bandpass_filter__ab12cd", {"schemaLevel": ["subject"]})
    stale = [w for w in _warnings(populated_db) if w["kind"] == "stale_settings"]
    assert len(stale) == 1
    assert stale[0]["function_name"] == "bandpass_filter"
    assert "from an older session" in stale[0]["message"]


def test_no_warning_without_stale_settings(populated_db):
    assert not [w for w in _warnings(populated_db) if w["kind"] == "stale_settings"]
