"""Request timeout middleware returns the errors envelope before a proxy 504."""

import asyncio
import time
from typing import Any, Awaitable, Callable

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.request_timeout import RequestTimeoutMiddleware, _retire, _retiring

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
@pytest.mark.asyncio
async def test_retire_ignores_a_finished_task() -> None:
    async def finished() -> None:
        return None

    task = asyncio.create_task(finished())
    await task
    await _retire(task)
    assert task.done()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_retire_swallows_a_non_cancel_error() -> None:
    async def fails_after_cancel() -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise RuntimeError("cleanup failed")

    task = asyncio.create_task(fails_after_cancel())
    await asyncio.sleep(0)
    await _retire(task)
    assert task.done()
    assert isinstance(task.exception(), RuntimeError)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_finished_inner_exception_propagates() -> None:
    async def boom(scope: Message, receive: Receive, send: Send) -> None:
        raise RuntimeError("query failed")

    async def send(message: Message) -> None:
        return None

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    middleware = RequestTimeoutMiddleware(boom, timeout_seconds=5)
    with pytest.raises(RuntimeError, match="query failed"):
        await middleware({"type": "http", "method": "GET", "path": "/boom"}, receive, send)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cancelling_the_middleware_cancels_the_inner_request() -> None:
    inner_cancelled = asyncio.Event()

    async def slow_app(scope: Message, receive: Receive, send: Send) -> None:
        try:
            await asyncio.sleep(30)
        finally:
            inner_cancelled.set()

    async def send(message: Message) -> None:
        return None

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    middleware = RequestTimeoutMiddleware(slow_app, timeout_seconds=5)
    running = asyncio.create_task(
        middleware({"type": "http", "method": "GET", "path": "/slow"}, receive, send)
    )
    await asyncio.sleep(0)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    await asyncio.wait_for(inner_cancelled.wait(), timeout=1)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_timeout_after_response_started_does_not_send_another_status() -> None:
    sent: list[Message] = []

    async def started_then_hangs(scope: Message, receive: Receive, send: Send) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await asyncio.sleep(30)

    async def send(message: Message) -> None:
        sent.append(message)

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    middleware = RequestTimeoutMiddleware(started_then_hangs, timeout_seconds=0.05)
    await middleware({"type": "http", "method": "GET", "path": "/slow"}, receive, send)
    assert [message.get("status") for message in sent] == [200]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_late_inner_send_is_dropped_after_timeout() -> None:
    release_send = asyncio.Event()
    sent: list[Message] = []

    async def sends_twice(scope: Message, receive: Receive, send: Send) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"late"})

    async def send(message: Message) -> None:
        sent.append(message)
        if message["type"] == "http.response.start":
            await release_send.wait()

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    middleware = RequestTimeoutMiddleware(sends_twice, timeout_seconds=0.05)
    running = asyncio.create_task(
        middleware({"type": "http", "method": "GET", "path": "/slow"}, receive, send)
    )
    await asyncio.sleep(0.1)
    release_send.set()
    await asyncio.wait_for(running, timeout=1)
    assert sent[0]["status"] == 200
    assert all(message.get("body") != b"late" for message in sent)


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
