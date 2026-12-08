"""The committed frontend bundles are built from the frontend source as it is.

The bundles are committed (scistack_gui/static for the standalone server,
extension/dist/webview for VS Code), and CI's gui-e2e job and every release
use them as they are. A frontend change committed without a rebuild was
invisible: 0b147b8a changed the Data view but the bundle stayed at v0.4.28,
so the browser tests checked the old UI (2026-12-08,
.claude/plan-e2e-bundle-freshness.md).

The hash's one owner is frontend/scripts/source-hash.mjs: the build stamps
it into BUILD_SOURCE.json, this test runs the same script and compares.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from scistack_gui.app import bundle_stamp

logger = logging.getLogger(__name__)

GUI = Path(__file__).resolve().parents[1]
FRONTEND = GUI / "frontend"
BUNDLES = {
    "standalone": GUI / "scistack_gui" / "static",
    "webview": GUI / "extension" / "dist" / "webview",
}
REBUILD = {
    "standalone": "cd scistack-gui/frontend && npm run build",
    "webview": "cd scistack-gui/extension && npm run build:webview",
}


@pytest.fixture(scope="module")
def source() -> dict:
    node = shutil.which("node")
    if node is None:
        if os.environ.get("CI"):
            pytest.fail("node is not on PATH in CI: the bundle freshness check cannot run")
        pytest.skip("node is not on PATH: cannot hash the frontend source")
    out = subprocess.run(
        [node, str(FRONTEND / "scripts" / "source-hash.mjs")],
        capture_output=True, text=True, check=True, timeout=60,
    )
    result = json.loads(out.stdout)
    logger.info("frontend source %s (%d files)", result["hash"][:12], len(result["files"]))
    return result


def _differences(stamped: dict, now: dict) -> list[str]:
    """The source files that differ between the stamp and now."""
    names = sorted(set(stamped) | set(now))
    return [
        f"{n} ({'added' if n not in stamped else 'removed' if n not in now else 'changed'})"
        for n in names if stamped.get(n) != now.get(n)
    ]


@pytest.mark.parametrize("target", sorted(BUNDLES))
def test_the_committed_bundle_is_built_from_the_current_source(target, source):
    bundle = BUNDLES[target]
    logger.info("%s bundle: %s", target, bundle_stamp(bundle))
    stamp_file = bundle / "BUILD_SOURCE.json"
    assert stamp_file.is_file(), (
        f"{target} bundle has no BUILD_SOURCE.json: rebuild it with `{REBUILD[target]}`"
    )
    stamp = json.loads(stamp_file.read_text(encoding="utf-8"))
    if stamp["hash"] == source["hash"]:
        return
    changed = _differences(stamp.get("files", {}), source["files"])
    pytest.fail(
        f"The {target} bundle is out of date: it was built from source "
        f"{stamp['hash'][:12]} (commit {stamp.get('commit')}), the source is now "
        f"{source['hash'][:12]}. Rebuild it with `{REBUILD[target]}` and commit the "
        f"bundle. {len(changed)} file(s) differ: {changed[:10]}"
    )


def test_the_stamp_names_what_changed(tmp_path):
    """A stale stamp's message lists the files, so the failure says where to look."""
    assert _differences({"src/a.ts": "1", "src/b.ts": "2"}, {"src/a.ts": "9", "src/c.ts": "3"}) == [
        "src/a.ts (changed)", "src/b.ts (removed)", "src/c.ts (added)",
    ]


def test_bundle_stamp_never_raises(tmp_path):
    assert "no BUILD_SOURCE.json" in bundle_stamp(tmp_path)
    (tmp_path / "BUILD_SOURCE.json").write_text("{not json")
    assert "unreadable" in bundle_stamp(tmp_path)
    (tmp_path / "BUILD_SOURCE.json").write_text(json.dumps({"hash": "ab" * 32, "target": "standalone", "commit": "x"}))
    assert bundle_stamp(tmp_path) == "source abababababab (standalone, commit x)"


def test_editing_a_source_file_changes_the_hash_and_a_test_file_does_not(tmp_path, source):
    """The rules of what counts, run through the one owner on a copy."""
    copy = tmp_path / "frontend"
    shutil.copytree(FRONTEND, copy, ignore=shutil.ignore_patterns("node_modules", "dist"))

    def hash_of() -> str:
        out = subprocess.run(
            [shutil.which("node"), str(copy / "scripts" / "source-hash.mjs")],
            capture_output=True, text=True, check=True, timeout=60,
        )
        return json.loads(out.stdout)["hash"]

    base = hash_of()
    assert base == source["hash"], "a copy of the same source hashes the same"
    (copy / "src" / ".DS_Store").write_bytes(b"junk")
    tests = sorted((copy / "src").glob("*.test.ts"))
    tests[0].write_text(tests[0].read_text() + "\n// edited\n")
    assert hash_of() == base, "dotfiles and tests are not bundle inputs"
    main = copy / "src" / "main.tsx"
    main.write_bytes(main.read_bytes().replace(b"\n", b"\r\n"))
    assert hash_of() == base, "a CRLF (Windows) checkout is the same source"
    main.write_text(main.read_text() + "\n// edited\n")
    assert hash_of() != base, "a source edit changes the hash"
