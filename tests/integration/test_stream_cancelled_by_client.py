"""A client that leaves while the server is blocked writing a response stream.

This end of a stream is unlike the others: grpc cancels its own write, nothing is raised inside the
response generator, and the event loop closes the generator afterwards from a task of its own. Only a
real connection with a full flow-control window gets there.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Callable, Iterator
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

import grpc
import pytest

from grpc_server_kit import GrpcApp
from grpc_server_kit.aio.interceptors import (
    AsyncContextInterceptor,
    AsyncExceptionHandlerInterceptor,
    AsyncRequestLoggerInterceptor,
    AsyncTracingInterceptor,
    HeaderConfig,
)

pytestmark = pytest.mark.integration

_REQUEST_ID: ContextVar[str | None] = ContextVar("request_id", default=None)
_CURRENT_SPAN: ContextVar[object] = ContextVar("current_span", default=None)
_HANDLER_VALUE: ContextVar[str | None] = ContextVar("handler_value", default=None)

# Far more than a flow-control window, so that the write blocks as soon as the client stops reading.
_CHUNK = b"x" * 1_000_000


@dataclass
class Span:
    """A span that records its attributes."""

    attributes: dict[str, Any] = field(default_factory=dict)
    ended: bool = False

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[key] = value

    def record_exception(self, exception: Exception) -> None:
        raise AssertionError(f"a cancelled stream is not an error, got {exception!r}")


class ContextTracer:
    """A tracer that keeps the current span in a context variable, as OpenTelemetry does."""

    def __init__(self) -> None:
        self.spans: list[Span] = []

    @contextlib.contextmanager
    def start_as_current_span(self, _name: str) -> Iterator[Span]:
        span = Span()
        self.spans.append(span)
        token = _CURRENT_SPAN.set(span)
        try:
            yield span
        finally:
            _CURRENT_SPAN.reset(token)
            span.ended = True


def _bind_request_id(value: str) -> Callable[[], None]:
    token = _REQUEST_ID.set(value)
    return lambda: _REQUEST_ID.reset(token)


async def test__interceptor_chain__client_cancels_a_blocked_stream__every_layer_tears_down(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Arrange
    caplog.set_level(logging.INFO, logger="grpc_server_kit")
    tracer = ContextTracer()
    handler_errors: list[BaseException] = []
    handler_closed = asyncio.Event()

    async def big_stream(_request: bytes, _context: grpc.aio.ServicerContext[bytes, bytes]) -> AsyncIterator[bytes]:
        token = _HANDLER_VALUE.set("in the handler")
        try:
            while True:
                yield _CHUNK
        finally:
            try:
                _HANDLER_VALUE.reset(token)
            except ValueError as error:
                handler_errors.append(error)
            handler_closed.set()

    app = GrpcApp(
        host="127.0.0.1",
        port=0,
        interceptors=[
            AsyncContextInterceptor(
                [HeaderConfig("x-request-id", "request_id", context_setter=_bind_request_id)], bind_structlog=False
            ),
            AsyncRequestLoggerInterceptor(),
            AsyncTracingInterceptor(service_name="big", tracer=tracer),  # type: ignore[arg-type]
            AsyncExceptionHandlerInterceptor(),
        ],
    )
    handlers = {"Stream": grpc.unary_stream_rpc_method_handler(big_stream)}
    app.register(lambda raw: raw.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("t.Big", handlers),)))

    async with app, grpc.aio.insecure_channel(f"127.0.0.1:{app.bound_port}") as channel:
        call = channel.unary_stream("/t.Big/Stream")(b"go", metadata=(("x-request-id", "req-1"),))
        await call.read()
        await asyncio.sleep(0.2)  # the server fills the window and blocks

        # Act
        call.cancel()
        await asyncio.wait_for(handler_closed.wait(), timeout=5)
        await asyncio.sleep(0.1)

    # Assert
    messages = [record.getMessage() for record in caplog.records if "interceptors" in record.name]
    assert messages == ["gRPC request started", "gRPC request cancelled"]
    (span,) = tracer.spans
    assert span.ended
    assert span.attributes["rpc.grpc.status_code"] == grpc.StatusCode.CANCELLED.value[0]
    assert handler_errors == []
