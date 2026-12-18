"""get_pipeline_graph runs one build per canvas, with one queued behind it.

2026-12-18 (scistack-debug.log): switching hypothesis tabs took minutes. Every
tab switch and every ``dag_updated`` started its own graph build on its own
thread; 22 ran at once on the one DuckDB connection and each took 4-8 minutes,
about 90% of it lock wait. Plan: .claude/plan-get-pipeline-pileup.md.
"""

from __future__ import annotations

import logging
import threading
import time

import pytest

from scistack_gui.services import pipeline_service


class _Builds:
    """Stands in for the real build: counts calls, each held until released."""

    def __init__(self, monkeypatch):
        self.calls: list[str] = []
        self.started = threading.Semaphore(0)
        self.release = threading.Semaphore(0)
        self.fail_next = False
        monkeypatch.setattr(pipeline_service, "_build_pipeline_graph", self._build)

    def _build(self, db, pipeline_id, *, run_states, include_history):
        n = len(self.calls) + 1
        self.calls.append(pipeline_id)
        self.started.release()
        assert self.release.acquire(timeout=10)
        if self.fail_next:
            self.fail_next = False
            raise RuntimeError("build failed")
        return {"build": n, "nodes": [{"id": pipeline_id}]}


class _Requests:
    def __init__(self, db):
        self.db = db
        self.results: list = []
        self.threads: list[threading.Thread] = []

    def send(self, scope="main", n=1):
        def run():
            try:
                self.results.append(pipeline_service.get_pipeline_graph(self.db, scope))
            except Exception as exc:  # noqa: BLE001 - the test inspects it
                self.results.append(exc)

        for _ in range(n):
            t = threading.Thread(target=run, daemon=True)
            t.start()
            self.threads.append(t)

    def join(self):
        for t in self.threads:
            t.join(timeout=10)
            assert not t.is_alive()


def _wait_for(condition):
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.005)


def _queued_waiters(scope="main"):
    return sum(b.waiters for k, b in pipeline_service._queued.items() if k[1] == scope)


@pytest.fixture
def builds(monkeypatch):
    return _Builds(monkeypatch)


def test_requests_during_a_build_share_one_following_build(builds, caplog):
    caplog.set_level(logging.INFO, logger=pipeline_service.logger.name)
    db = object()
    req = _Requests(db)
    req.send()
    assert builds.started.acquire(timeout=10)
    req.send(n=5)
    _wait_for(lambda: _queued_waiters() == 5)

    builds.release.release()  # the first build
    assert builds.started.acquire(timeout=10)
    builds.release.release()  # the one the five share
    req.join()

    assert builds.calls == ["main", "main"]
    assert sorted(r["build"] for r in req.results) == [1, 2, 2, 2, 2, 2]
    # Each request owns its reply.
    second = [r for r in req.results if r["build"] == 2]
    assert len({id(r) for r in second}) == 5
    assert not pipeline_service._running and not pipeline_service._queued
    text = caplog.text
    assert "built in" in text and "for 5 request(s); waited" in text
    assert text.count("shared a queued build with 4 other request(s)") == 4


def test_a_request_never_gets_a_build_that_started_before_it(builds):
    """The running build may predate the write the request reacts to."""
    req = _Requests(object())
    req.send()
    assert builds.started.acquire(timeout=10)
    req.send()
    _wait_for(lambda: _queued_waiters() == 1)
    builds.release.release()
    assert builds.started.acquire(timeout=10)
    # The second request's build is now the RUNNING one: a third request
    # must queue behind it, not join it.
    req.send()
    _wait_for(lambda: _queued_waiters() == 1)
    builds.release.release()
    assert builds.started.acquire(timeout=10)
    builds.release.release()
    req.join()
    assert sorted(r["build"] for r in req.results) == [1, 2, 3]


def test_other_scopes_and_databases_do_not_share(builds):
    db = object()
    req = _Requests(db)
    req.send("main")
    req.send("pipe_other")
    other = _Requests(object())
    other.send("main")
    for _ in range(3):
        assert builds.started.acquire(timeout=10)
    for _ in range(3):
        builds.release.release()
    req.join()
    other.join()
    assert sorted(builds.calls) == ["main", "main", "pipe_other"]


def test_a_failed_build_fails_its_sharers_and_frees_the_canvas(builds):
    req = _Requests(object())
    req.send()
    assert builds.started.acquire(timeout=10)
    req.send(n=2)
    _wait_for(lambda: _queued_waiters() == 2)
    builds.release.release()
    assert builds.started.acquire(timeout=10)
    builds.fail_next = True
    builds.release.release()
    req.join()
    assert sum(isinstance(r, RuntimeError) for r in req.results) == 2
    assert not pipeline_service._running and not pipeline_service._queued

    req.send()
    assert builds.started.acquire(timeout=10)
    builds.release.release()
    req.join()
    assert req.results[-1]["build"] == 3


def test_the_real_build_still_answers(populated_db):
    graph = pipeline_service.get_pipeline_graph(populated_db, "main")
    assert graph["nodes"]
    assert not pipeline_service._running and not pipeline_service._queued
