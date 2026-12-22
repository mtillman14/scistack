"""Run the guard tests: the ones that scan the repository's own source.

    python tools/guard_tests.py          # run them, a few files at a time
    python tools/guard_tests.py --list   # only name them

A guard ("raw lineage SQL lives in these modules", "only sciduckdb touches
.con") can fail on ANY change, so choosing tests by the module that changed
never picks it: v0.4.72 failed CI on test_live_view_guard.py that way. They
are found by what they do, so a new guard needs no registration. A few
ordinary tests match too; that costs seconds.
"""

from __future__ import annotations

import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
SCANS = re.compile(r"glob\(|ast\.parse|os\.walk|ls-files|import_layers|inspect\.getsource")
#: Out of its own tests/ folder, to source code. A test that stays inside it
#: reads its own fixtures (csv-stats' slow model tests), not the source tree.
CLIMBS = re.compile(r"parents\[[1-9]\]|\.parent\.parent|import_layers|[\w)]\.__file__")
WORKERS = 4


def guard_tests() -> list[str]:
    out = []
    for path in sorted(REPO.glob("*/tests/test_*.py")):
        text = path.read_text(encoding="utf-8")
        if "__file__" in text and SCANS.search(text) and CLIMBS.search(text):
            out.append(path.relative_to(REPO).as_posix())
    return out


def _run(path: str) -> tuple[str, int, str, float]:
    start = time.perf_counter()
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", path],
        cwd=REPO, capture_output=True, text=True,
    )
    return path, done.returncode, done.stdout + done.stderr, time.perf_counter() - start


def main() -> int:
    paths = guard_tests()
    if "--list" in sys.argv[1:]:
        print("\n".join(paths))
        return 0
    failed = []
    with ThreadPoolExecutor(WORKERS) as pool:
        for done in as_completed([pool.submit(_run, p) for p in paths]):
            path, code, output, seconds = done.result()
            lines = output.strip().splitlines()
            print(f"{'ok  ' if code == 0 else 'FAIL'} {seconds:5.1f}s {path}: {lines[-1] if lines else ''}", flush=True)
            if code:
                failed.append(path)
                print(output)
    print(f"{len(paths) - len(failed)} of {len(paths)} guard test files passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
