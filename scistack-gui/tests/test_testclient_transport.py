"""Which HTTP library the TestClient runs on.

starlette >=1.9 deprecates running starlette.testclient (and so
fastapi.testclient, which every test here uses through conftest.py) on plain
httpx: it warns on every run and drops the fallback in its next major release.
Its testclient imports ``httpx2 as httpx`` when httpx2 is installed, so CI
installs httpx2 (.github/workflows/ci.yml). This test fails if that install
goes missing, before starlette's major release turns the warning into a
collection error for the whole suite.

Locally: ``pip install httpx2``.
"""

import starlette.testclient as starlette_testclient


def test_testclient_runs_on_httpx2():
    transport = starlette_testclient.httpx.__name__
    assert transport == "httpx2", (
        f"starlette.testclient is running on {transport!r}, which starlette "
        "deprecates; install httpx2"
    )
