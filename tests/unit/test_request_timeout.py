"""Request timeout middleware returns the errors envelope before a proxy 504."""

import asyncio
import time
from typing import Any, Awaitable, Callable

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.request_timeout import RequestTimeoutMiddleware, _retiring

Message = dict[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]


def _app(timeout_seconds: float) -> FastAPI:
    app = FastAPI()

    @app.get("/slow")
    async def slow():
        await asyncio.sleep(30)
        return {"ok": True}

    @app.get("/fast")
    async def fast():
        return {"ok": True}

    app.add_middleware(RequestTimeoutMiddleware, timeout_seconds=timeout_seconds)
    return app


@pytest.mark.unit
def test_slow_request_returns_timeout_envelope():
    client = TestClient(_app(0.05))
    response = client.get("/slow")
    assert response.status_code == 404
    assert response.json() == {
        "errors": [
            {
                "kind": "NotFound",
                "method": "GET",
                "route": "/api",
                "message": "Request Timeout.",
            }
        ]
    }


@pytest.mark.unit
def test_fast_request_is_unchanged():
    client = TestClient(_app(5))
    response = client.get("/fast")
    assert response.status_code == 200
    assert response.json() == {"ok": True}


@pytest.mark.unit
def test_timeout_response_does_not_wait_for_cleanup():
    app = FastAPI()

    @app.get("/slow")
    async def slow():
        try:
            await asyncio.sleep(30)
        finally:
            await asyncio.sleep(1)

    app.add_middleware(RequestTimeoutMiddleware, timeout_seconds=0.05)
    started = time.monotonic()
    response = TestClient(app).get("/slow")
    elapsed = time.monotonic() - started
    assert response.status_code == 404
    assert elapsed < 0.5


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cleanup_task_is_held_until_it_finishes() -> None:
    """The cleanup task started after a timeout response stays strongly referenced
    (so it cannot be garbage-collected before it cancels the inner request), and
    removes itself once cleanup is done."""
    inner_cancelled = asyncio.Event()
    cleanup_may_finish = asyncio.Event()

    async def slow_app(scope: Message, receive: Receive, send: Send) -> None:
        try:
            await asyncio.sleep(30)
        finally:
            inner_cancelled.set()
            await cleanup_may_finish.wait()

    sent: list[Message] = []

    async def send(message: Message) -> None:
        sent.append(message)

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    # _retiring is module-global: compare against a snapshot so a cleanup task left
    # by another test cannot change the counts seen here.
    before = set(_retiring)
    middleware = RequestTimeoutMiddleware(slow_app, timeout_seconds=0.05)
    await middleware({"type": "http", "method": "GET", "path": "/slow"}, receive, send)

    # The timeout response went out before cleanup finished.
    assert sent[0]["status"] == 404
    started = _retiring - before
    assert len(started) == 1
    retire_task = next(iter(started))
    await asyncio.wait_for(inner_cancelled.wait(), timeout=1)
    assert retire_task in _retiring

    cleanup_may_finish.set()
    await asyncio.wait_for(retire_task, timeout=1)
    await asyncio.sleep(0)  # let the done callback run
    assert retire_task not in _retiring


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inner_request_is_cancelled_when_timeout_response_send_fails() -> None:
    """If sending the timeout response raises (client already gone), the inner
    request is still cancelled, so its database query does not keep running."""
    inner_cancelled = asyncio.Event()

    async def slow_app(scope: Message, receive: Receive, send: Send) -> None:
        try:
            await asyncio.sleep(30)
        finally:
            inner_cancelled.set()

    async def send(message: Message) -> None:
        raise OSError("client disconnected")

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    middleware = RequestTimeoutMiddleware(slow_app, timeout_seconds=0.05)
    with pytest.raises(OSError):
        await middleware({"type": "http", "method": "GET", "path": "/slow"}, receive, send)

    await asyncio.wait_for(inner_cancelled.wait(), timeout=1)


@pytest.mark.unit
def test_zero_timeout_disables_the_limit():
    app = FastAPI()

    @app.get("/slow")
    async def slow():
        await asyncio.sleep(0.05)
        return {"ok": True}

    app.add_middleware(RequestTimeoutMiddleware, timeout_seconds=0)
    response = TestClient(app).get("/slow")
    assert response.status_code == 200
    assert response.json() == {"ok": True}
